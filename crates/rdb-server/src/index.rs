//! Server indices, shards and segments.
//!
//! An ES index = N shards (routing by `_id` as in ES: murmur3). A shard = a write buffer + a published
//! snapshot (a list of immutable segments with deleted-row maps). `_refresh` builds a new core
//! segment (doc values columns) from the buffer and atomically swaps the snapshot — readers see either the old version entirely
//! or the new one. `_source` is stored next to the segment in zstd blocks; text indices are built lazily.
use crate::analysis::Registry;
use crate::btree::BTreeMap;
use crate::error::{EsError, EsResult};
use crate::ixopts::IndicesOptions;
use crate::mapping::{FType, FieldDef, Given, IndexSort, Mapping, Settings};
use crate::text::TextField;
use crate::util;
use crate::vectors::{VecCol, VecDir};
use rdb_codec::compress::{self, Compression};
use rdb_codec::Bitmap;
use rdb_common::sync::{Arc, Mutex, RwLock};
use rdb_engine::scan::SegmentView;
use rdb_format::cache::CacheKey;
use rdb_format::segment::{KeywordOpts, PreparedCol, SegmentWriter, WriteOpts};
use rdb_format::storage::Storage;
use rdb_format::{BlockCache, ColType, SegmentReader, StrVec};
use roaring::RoaringBitmap;
use serde_json::Value as J;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// Document field value (after coercion to the mapping type).
#[derive(Clone, Debug, PartialEq)]
pub enum Val {
    I(i64),
    F(f64),
    S(String),
    /// geo_point (lat, lon)
    Geo(f64, f64),
    /// geo_shape: bounding rectangle (min_lat, max_lat, min_lon, max_lon) and the rings themselves (lon, lat)
    Shape([f64; 4], Arc<Vec<Vec<Vec<(f64, f64)>>>>),
    /// a value of a range field, lower and upper bound, until the document is complete: the bounds then go
    /// to the two columns of the field (see `ranges::split_columns`)
    Range(Box<[Val; 2]>),
    /// the vector of a `dense_vector` field, in its stored form
    Vector(Arc<crate::vectors::VecVal>),
}

impl Val {
    /// Bytes behind the value.
    fn heap(&self) -> usize {
        match self {
            Val::I(_) | Val::F(_) | Val::Geo(..) => 0,
            Val::S(s) => s.len(),
            // (a point is a part of its own, with three allocations)
            Val::Shape(_, parts) => parts
                .iter()
                .map(|p| 48 + p.iter().map(|r| 40 + r.len() * 16).sum::<usize>())
                .sum(),
            Val::Range(b) => 96 + b[0].heap() + b[1].heap(),
            Val::Vector(v) => match &**v {
                crate::vectors::VecVal::F32 { v, .. } => 48 + v.len() * 4,
                crate::vectors::VecVal::Bytes(b) => 48 + b.len(),
            },
        }
    }
}

/// Parsed document: doc-values by column and ignored fields
/// (text is indexed lazily from `_source`, see `Seg::text_field`).
#[derive(Clone, Debug, Default)]
pub struct ParsedDoc {
    /// one value per column: for a multi-valued field — its smallest value
    pub vals: Vec<(u32, Val)>,
    /// the further values of multi-valued fields, ascending within a column
    pub extra: Vec<(u32, Val)>,
    pub ignored: crate::btree::BTreeSet<String>,
    /// what parsing made since the memory of the process was looked at
    unseen: usize,
    /// `_routing`: the routing the document was written with
    pub routing: Option<String>,
    /// the document has values of range fields, still as [`Val::Range`]
    pub ranges: bool,
    /// a column received values from several places (`copy_to`, the keys of a flattened object): the values
    /// have to be regrouped before the document is stored
    mixed: bool,
    /// a key had a dot in it: the document may have the same field a second time, as an object
    dotted: bool,
    /// the objects of `nested` arrays directly inside this document (or nested object), in source order;
    /// each is a row of the table of its path (see `nested`)
    pub nested: Vec<NestedDoc>,
    /// values a `copy_to` sends from this nested object to a field of an enclosing level: (target, values)
    up_copies: Vec<(String, Arc<J>)>,
    /// the document is receiving the fields of a nested object a second time (`include_in_parent`,
    /// `include_in_root`)
    copying: bool,
    /// the columns of fields that take one value in a document and have it
    held_once: std::collections::HashSet<u32>,
}

/// One object of a `nested` array: a row of the table of `path`. Of the row, only the parsed fields and the
/// source (the object itself) are used.
#[derive(Clone, Debug)]
pub struct NestedDoc {
    /// (one string for all objects of the path in a document)
    pub path: Arc<str>,
    pub row: PendingDoc,
}

/// The longest path of a field, in bytes (a key as long as the longest term of Lucene, and then some).
const MAX_PATH: usize = 64 << 10;

fn path_length(n: usize) -> EsResult<()> {
    if n > MAX_PATH && !crate::memgov::is_acknowledged() {
        return Err(EsError::document_parsing(format!(
            "a field name of [{n}] bytes is longer than the limit of [{MAX_PATH}]"
        )));
    }
    Ok(())
}

/// What parsing one document has to carry across its nested objects.
struct NestState<'s> {
    /// nested objects created so far (`index.mapping.nested_objects.limit`)
    count: u64,
    /// objects of `include_in_root` levels below the first, parsed into the document at the end
    root_copies: Vec<(Arc<str>, &'s serde_json::Map<String, J>)>,
    names: Names,
}

/// The paths of nested objects met in a document, one string each: there may be 10,000 objects of one path.
type Names = HashMap<String, Arc<str>>;

fn one_name(names: &mut Names, path: &str) -> Arc<str> {
    if let Some(n) = names.get(path) {
        return n.clone();
    }
    let n: Arc<str> = path.into();
    names.insert(path.to_string(), n.clone());
    n
}

/// An object still to be parsed: the one of `key` in the object of path `parent` (without a key: the object of
/// that path itself). The path of its own is made when its turn comes. All siblings of a level wait at the same
/// time, and with a path each a megabyte of `{"<64 KB>":{"a":{},"b":{},...}}` took gigabytes.
struct Waiting<'s> {
    parent: Arc<str>,
    key: Option<&'s str>,
    obj: &'s serde_json::Map<String, J>,
}

impl<'s> Waiting<'s> {
    fn at(path: &Arc<str>, obj: &'s serde_json::Map<String, J>) -> Waiting<'s> {
        Waiting {
            parent: path.clone(),
            key: None,
            obj,
        }
    }

    fn below(parent: &Arc<str>, key: &'s str, obj: &'s serde_json::Map<String, J>) -> Waiting<'s> {
        Waiting {
            parent: parent.clone(),
            key: Some(key),
            obj,
        }
    }

    fn path(&self) -> Arc<str> {
        match self.key {
            None => self.parent.clone(),
            Some(k) if self.parent.is_empty() => k.into(),
            Some(k) => format!("{}.{k}", self.parent).into(),
        }
    }
}

/// A `copy_to` takes single values.
#[cold]
pub(crate) fn no_copy(f: &FieldDef, v: &J) -> EsError {
    let mut e = EsError::document_parsing(format!(
        "[{}] Cannot copy field [{}] to fields [{}]. Copy-to currently only works for value-type fields, not objects.",
        crate::error::DOC_POS,
        f.path,
        f.copy_to.join(", ")
    ));
    e.doc_at = Some(Box::new((f.path.clone(), v.clone())));
    e
}

/// The values of a field in a document, with its nulls (a point of two numbers is one value).
fn values_of<'v>(f: &FieldDef, v: &'v J) -> Vec<&'v J> {
    if matches!(f.ty, FType::GeoPoint) {
        points_of(v)
    } else {
        each_of(v)
    }
}

/// The points at a value: two numbers are one.
fn points_of(v: &J) -> Vec<&J> {
    match v {
        J::Array(a) if a.first().is_none_or(|x| !x.is_number()) => a.iter().collect(),
        x => vec![x],
    }
}

/// A value, or those in an array.
fn each_of(v: &J) -> Vec<&J> {
    match v {
        J::Array(a) => {
            let mut out = Vec::with_capacity(a.len());
            // (arrays in arrays are the values in them)
            fn each<'v>(a: &'v [J], out: &mut Vec<&'v J>) {
                for v in a {
                    match v {
                        J::Array(a) => each(a, out),
                        v => out.push(v),
                    }
                }
            }
            each(a, &mut out);
            out
        }
        x => vec![x],
    }
}

impl ParsedDoc {
    /// Before parsing makes `bytes` more: an error when the memory of the process does not allow them. The memory is
    /// looked at once a megabyte has come together, and once per document (`Index::parse_doc`).
    pub(crate) fn hold(&mut self, bytes: usize) -> EsResult<()> {
        const LOOK: usize = 1 << 20;
        self.unseen += bytes;
        if self.unseen >= LOOK {
            self.unseen = 0;
            crate::memgov::check_room(bytes, "<bulk>")?;
        }
        Ok(())
    }

    /// Takes over what a nested object holds.
    fn hold_child(&mut self, child: &mut ParsedDoc) -> EsResult<()> {
        self.hold(std::mem::take(&mut child.unseen))
    }

    fn ignore(&mut self, path: &str) -> EsResult<()> {
        if !self.ignored.contains(path) {
            self.hold(path.len() + 64)?;
            self.ignored.insert(path.to_string());
        }
        Ok(())
    }

    /// What the document takes in the indexing buffer, about, without its source: a value goes to every multi-field and
    /// `copy_to` target, so a small document can become a large one.
    pub(crate) fn bytes(&self) -> usize {
        let vals: usize = self.vals.iter().chain(&self.extra).map(|(_, v)| 48 + v.heap()).sum();
        let ignored: usize = self.ignored.iter().map(|p| p.len() + 48).sum();
        let nested: usize = self
            .nested
            .iter()
            .map(|n| n.row.source.len() + 96 + n.row.doc.bytes())
            .sum();
        vals + ignored + nested + self.routing.as_ref().map_or(0, |r| 2 * r.len())
    }

    /// The routing the document is written with: a term of the index, so no longer than one.
    pub(crate) fn set_routing(&mut self, routing: Option<String>) -> EsResult<()> {
        if let Some(r) = routing.as_ref().filter(|r| r.len() > MAX_TERM) {
            return Err(immense_term("_routing", r));
        }
        self.routing = routing;
        Ok(())
    }

    /// Whether a column has got a value twice.
    fn repeats(&self) -> bool {
        let mut cols: Vec<u32> = self.vals.iter().map(|(c, _)| *c).collect();
        cols.sort_unstable();
        cols.windows(2).any(|w| w[0] == w[1])
    }

    /// Restores "one value per column in `vals`, the further ones ascending in `extra`" after several objects
    /// of an array contributed values to the same columns.
    fn regroup(&mut self) -> EsResult<()> {
        let mut all: Vec<(u32, Val)> = std::mem::take(&mut self.vals);
        all.append(&mut self.extra);
        // stable: shapes of one column keep their order
        all.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| Val::cmp_scalar(&a.1, &b.1)));
        let mut prev: Option<(u32, Val)> = None;
        for (col, v) in all {
            match &prev {
                Some((c, p)) if *c == col => {
                    match (&v, p) {
                        // (they are parts of one)
                        (Val::Shape(..), Val::Shape(..)) => {
                            if let Some((_, one)) = self.vals.last_mut() {
                                let whole = std::mem::replace(one, Val::I(0)).joined(v);
                                *one = whole;
                            }
                            continue;
                        }
                        // keywords form a set
                        (Val::S(a), Val::S(b)) if a == b => continue,
                        // (and so do ranges)
                        (Val::Range(a), Val::Range(b)) if a == b => continue,
                        _ => {}
                    }
                    self.extra.push((col, v.clone()));
                }
                _ => self.vals.push((col, v.clone())),
            }
            prev = Some((col, v));
        }
        Ok(())
    }
}

impl Val {
    /// Two shapes of a field as one (the first of two other values).
    fn joined(self, other: Val) -> Val {
        match (self, other) {
            (Val::Shape(a, x), Val::Shape(b, y)) => {
                let mut parts = Arc::unwrap_or_clone(x);
                parts.append(&mut Arc::unwrap_or_clone(y));
                Val::Shape(
                    [a[0].min(b[0]), a[1].max(b[1]), a[2].min(b[2]), a[3].max(b[3])],
                    Arc::new(parts),
                )
            }
            (a, _) => a,
        }
    }

    /// Order of scalar values of one column (the doc-values order).
    fn cmp_scalar(a: &Val, b: &Val) -> std::cmp::Ordering {
        match (a, b) {
            (Val::I(x), Val::I(y)) => x.cmp(y),
            (Val::F(x), Val::F(y)) => x.total_cmp(y),
            (Val::S(x), Val::S(y)) => x.as_bytes().cmp(y.as_bytes()),
            (Val::Geo(a, b), Val::Geo(c, d)) => crate::geo::doc_value(*a, *b).cmp(&crate::geo::doc_value(*c, *d)),
            (Val::Range(x), Val::Range(y)) => Val::cmp_scalar(&x[0], &y[0]).then_with(|| Val::cmp_scalar(&x[1], &y[1])),
            _ => std::cmp::Ordering::Equal,
        }
    }
}

pub use crate::multival::{LegacyMultiCol, MultiCol, MvData, MvKind, MvVals};

/// Dictionary of a keyword column as the segment writer builds it: the distinct values, in byte order.
fn sorted_dict<'a>(values: impl Iterator<Item = &'a [u8]>) -> Vec<&'a [u8]> {
    let mut d: Vec<&[u8]> = values.collect();
    d.sort_unstable();
    d.dedup();
    d
}

/// Multi-value structures of a segment by column.
pub type MultiCols = HashMap<u32, Arc<MultiCol>>;

/// The points of a `geo_point` field in a segment: the first point of every row in the two columns, the
/// further ones (a document with an array of points) in the multi-value structures of both columns, in the
/// order of Elasticsearch's doc values (see `geo::doc_value`).
pub struct GeoPts {
    pub lat: Arc<Dv>,
    pub lon: Arc<Dv>,
    more: Option<(Arc<MultiCol>, Arc<MultiCol>)>,
}

impl GeoPts {
    pub fn open(seg: &Seg, col: u32) -> EsResult<GeoPts> {
        let more = match (seg.multi.get(&col), seg.multi.get(&(col + 1))) {
            (Some(a), Some(b)) => Some((a.clone(), b.clone())),
            _ => None,
        };
        Ok(GeoPts {
            lat: seg.dv(col)?,
            lon: seg.dv(col + 1)?,
            more,
        })
    }

    /// The first point of a row.
    #[inline]
    pub fn first(&self, row: u32) -> Option<(f64, f64)> {
        Some((self.lat.f64(row as usize)?, self.lon.f64(row as usize)?))
    }

    /// How many points a row has.
    pub fn len(&self, row: u32) -> usize {
        match (self.first(row), &self.more) {
            (None, _) => 0,
            (_, None) => 1,
            (_, Some((a, _))) => 1 + a.range(row).len(),
        }
    }

    /// The point `i` of a row, as [`GeoPts::each`] counts them.
    pub fn at(&self, row: u32, i: usize) -> Option<(f64, f64)> {
        let first = self.first(row)?;
        if i == 0 {
            return Some(first);
        }
        let (a, b) = self.more.as_ref()?;
        let k = a.range(row).nth(i - 1)?;
        match (a.vals(), b.vals()) {
            (MvVals::F(la), MvVals::F(lo)) => Some((la.get(k), lo.get(k))),
            _ => None,
        }
    }

    /// All points of a row, the first one first.
    pub fn each(&self, row: u32, mut f: impl FnMut(f64, f64)) {
        let Some((lat, lon)) = self.first(row) else { return };
        f(lat, lon);
        if let Some((a, b)) = &self.more {
            if let (MvVals::F(la), MvVals::F(lo)) = (a.vals(), b.vals()) {
                for i in a.range(row) {
                    f(la.get(i), lo.get(i));
                }
            }
        }
    }

    /// Whether a point of the row satisfies `test` (false for a row without points).
    pub fn any(&self, row: u32, test: impl Fn(f64, f64) -> bool) -> bool {
        let mut hit = false;
        self.each(row, |a, b| hit = hit || test(a, b));
        hit
    }

    /// Whether every point of the row satisfies `test` (false for a row without points).
    pub fn all(&self, row: u32, test: impl Fn(f64, f64) -> bool) -> bool {
        let mut n = 0;
        let mut ok = true;
        self.each(row, |a, b| {
            n += 1;
            ok = ok && test(a, b);
        });
        n > 0 && ok
    }
}

/// Segment meta file: `SegMeta`, then — only when the segment has multi-valued rows, vectors or nested
/// objects — the multi-value structures, then — only when it has vectors or nested objects — the directory of
/// its vector file, then — only when it has nested objects — the directory of their tables. Files written
/// before these existed simply end earlier.
///
/// The multi-value section lists the multi-valued columns; since the `.mv` files exist each entry is only a
/// marker ([`LegacyMultiCol::marker`]) and the data is in `{base}.mv{col}`. Older segments have the data itself
/// there.
#[cfg(test)]
fn encode_meta(
    meta: &SegMeta,
    multi: &[(u32, LegacyMultiCol)],
    vectors: &[VecDir],
    nested: &[NestedTable],
) -> EsResult<Vec<u8>> {
    let mut out = Vec::new();
    encode_meta_r(&mut out, meta, multi, vectors, nested, &HashMap::new())
        .map_err(|e| EsError::new(500, "exception", e.to_string()))?;
    Ok(out)
}

/// The meta-file entries of the multi-value structures of a segment kept in `.mv` files: markers, by column.
fn multi_markers(multi: &MultiCols) -> Vec<(u32, LegacyMultiCol)> {
    let mut cols: Vec<(u32, LegacyMultiCol)> = multi
        .iter()
        .map(|(c, m)| (*c, LegacyMultiCol::marker(m.kind())))
        .collect();
    cols.sort_by_key(|c| c.0);
    cols
}

/// The meta file with `_routing` values: a last section, after all the optional ones (written empty).
fn encode_meta_r(
    mut out: &mut dyn std::io::Write,
    meta: &SegMeta,
    multi: &[(u32, LegacyMultiCol)],
    vectors: &[VecDir],
    nested: &[NestedTable],
    routing: &HashMap<u32, Arc<str>>,
) -> Result<(), bincode::Error> {
    bincode::serialize_into(&mut out, meta)?;
    let routed = !routing.is_empty();
    if routed || !multi.is_empty() || !vectors.is_empty() || !nested.is_empty() {
        bincode::serialize_into(&mut out, multi)?;
    }
    if routed || !vectors.is_empty() || !nested.is_empty() {
        bincode::serialize_into(&mut out, vectors)?;
    }
    if routed || !nested.is_empty() {
        let dirs: Vec<&NestedDir> = nested.iter().map(|t| &t.dir).collect();
        bincode::serialize_into(&mut out, &dirs)?;
    }
    if routed {
        let mut rs: Vec<(u32, &str)> = routing.iter().map(|(r, v)| (*r, &**v)).collect();
        rs.sort_unstable();
        bincode::serialize_into(&mut out, &rs)?;
    }
    Ok(())
}

/// The length and the CRC-32 of a file as it was written.
type Sum = (u64, u32);

/// The files of a segment that are never written again once it is published, by suffix, with what they were then.
pub(crate) type Sums = Vec<(String, u64, u32)>;

/// Whether a file of a segment stays as it was written. (A text index may be built anew, in a file of its own.)
fn is_final(suffix: &str) -> bool {
    suffix == rdb_format::pack::EXT || ["seg", "src", "meta"].iter().any(|s| suffix.ends_with(s))
}

/// The sums of a segment that was just written: its tables' files, its own and its pack.
fn sums_of(nested: &[NestedTable], own: [(String, Sum); 3], pack: Option<Sum>) -> Sums {
    let tables = nested.iter().flat_map(|t| t.seg.sums.iter().cloned());
    let pack = pack.map(|p| (rdb_format::pack::EXT.to_string(), p));
    let own = own.into_iter().chain(pack).map(|(s, (len, crc))| (s, len, crc));
    tables.chain(own).collect()
}

/// Writes a meta file piece by piece: the shapes of a segment may be most of the memory it takes.
fn write_meta(
    storage: &dyn Storage,
    path: &str,
    f: impl FnOnce(&mut dyn std::io::Write) -> Result<(), bincode::Error>,
) -> EsResult<Sum> {
    let mut w = std::io::BufWriter::with_capacity(64 << 10, Written::new(storage.create(path)?));
    let done = f(&mut w).and_then(|()| Ok(std::io::Write::flush(&mut w)?));
    // (what is left in the buffer after an error is not written)
    let (mut w, _) = w.into_parts();
    if let Some(e) = w.failed.take() {
        return Err(e.into());
    }
    done.map_err(|e| EsError::new(500, "exception", e.to_string()))?;
    let len = w.to.finish()?;
    Ok((len, w.sum.finalize()))
}

#[cfg(test)]
fn decode_meta(raw: &[u8], base: &str) -> EsResult<(SegMeta, MetaMulti, Vec<VecDir>, Vec<NestedDir>)> {
    decode_meta_r(raw, raw.len() as u64, base).map(|(a, b, c, d, _)| (a, b, c, d))
}

/// A file of the storage, read from its beginning in large pieces, and how much of it is left.
pub(crate) struct StoredFile<'a> {
    storage: &'a dyn Storage,
    path: String,
    at: u64,
    size: u64,
}

impl<'a> StoredFile<'a> {
    /// The file `path` through a buffer; what cannot be read stays an error of the storage.
    pub(crate) fn open(storage: &'a dyn Storage, path: &str) -> EsResult<std::io::BufReader<StoredFile<'a>>> {
        let size = storage.size(path)?;
        let file = StoredFile {
            storage,
            path: path.to_string(),
            at: 0,
            size,
        };
        Ok(std::io::BufReader::with_capacity(256 << 10, file))
    }

    /// Reads the file as JSON straight into a `T`: a tree of its values would take many times as much as they do, and a
    /// server that could not hold it would not start again with what it has accepted.
    pub(crate) fn json<T: serde::de::DeserializeOwned>(storage: &'a dyn Storage, path: &str) -> EsResult<T> {
        let mut d = serde_json::Deserializer::from_reader(StoredFile::open(storage, path)?);
        // (it was written by this server, of what has limits)
        d.disable_recursion_limit();
        T::deserialize(&mut d)
            .and_then(|v| d.end().map(|_| v))
            .map_err(|e| EsError::new(500, "corrupt_index_exception", format!("{path}: {e}")))
    }
}

impl std::io::Read for StoredFile<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = (self.size - self.at).min(buf.len() as u64) as usize;
        if n == 0 {
            return Ok(0);
        }
        let piece = self
            .storage
            .read_at(&self.path, self.at, n)
            .map_err(std::io::Error::other)?;
        buf[..piece.len()].copy_from_slice(&piece);
        self.at += piece.len() as u64;
        Ok(piece.len())
    }
}

/// Reads the meta file of a segment entry by entry. What stays of it is in memory once; the text of the file may be
/// many times that (each row has the names of its ignored fields in full), and a server that must have both at once
/// may not start again with what it has accepted.
fn read_meta(storage: &dyn Storage, path: String, base: &str) -> EsResult<Decoded> {
    let file = StoredFile::open(storage, &path)?;
    let size = file.get_ref().size;
    decode_meta_r(file, size, base)
}

/// `_routing` by row, each value made one string as it is read.
struct Routings(HashMap<u32, Arc<str>>);

impl<'de> serde::Deserialize<'de> for Routings {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Routings, D::Error> {
        struct Rows;
        impl<'de> serde::de::Visitor<'de> for Rows {
            type Value = Routings;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("the routing by row")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut s: A) -> Result<Routings, A::Error> {
                let mut out = HashMap::new();
                while let Some((row, v)) = s.next_element::<(u32, String)>()? {
                    out.insert(row, Arc::from(v));
                }
                Ok(Routings(out))
            }
        }
        d.deserialize_seq(Rows)
    }
}

/// The multi-value section of a meta file: per column a marker or (old segments) the data.
type MetaMulti = Vec<(u32, LegacyMultiCol)>;

type Decoded = (SegMeta, MetaMulti, Vec<VecDir>, Vec<NestedDir>, HashMap<u32, Arc<str>>);

/// `size`: the bytes `raw` has.
fn decode_meta_r(raw: impl std::io::Read, size: u64, base: &str) -> EsResult<Decoded> {
    struct Counted<R>(R, u64);
    impl<R: std::io::Read> std::io::Read for Counted<R> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = self.0.read(buf)?;
            self.1 += n as u64;
            Ok(n)
        }
    }
    let bad = |e: bincode::Error| EsError::new(500, "corrupt_index_exception", format!("segment meta [{base}]: {e}"));
    /// The next part of the file, which takes no more than is left of it: a damaged length would ask for memory.
    fn part<T: serde::de::DeserializeOwned>(cur: &mut Counted<impl std::io::Read>, size: u64) -> bincode::Result<T> {
        use bincode::Options;
        let left = size.saturating_sub(cur.1);
        let how = bincode::options().with_fixint_encoding().allow_trailing_bytes();
        how.with_limit(left).deserialize_from(cur)
    }
    let mut cur = Counted(raw, 0);
    let meta: SegMeta = part(&mut cur, size).map_err(bad)?;
    let mut multi = MetaMulti::new();
    if cur.1 < size {
        multi = part(&mut cur, size).map_err(bad)?;
        for (c, m) in &multi {
            if !m.is_marker() && m.offs.len() != m.rows.len() + 1 {
                return Err(EsError::new(
                    500,
                    "corrupt_index_exception",
                    format!("segment meta [{base}]: multi-value offsets of column {c}"),
                ));
            }
        }
    }
    let mut vectors = Vec::new();
    if cur.1 < size {
        vectors = part(&mut cur, size).map_err(bad)?;
    }
    let mut nested: Vec<NestedDir> = Vec::new();
    if cur.1 < size {
        nested = part(&mut cur, size).map_err(bad)?;
    }
    let mut routing = HashMap::new();
    if cur.1 < size {
        routing = part::<Routings>(&mut cur, size).map_err(bad)?.0;
    }
    Ok((meta, multi, vectors, nested, routing))
}

/// The ids of a segment whose files with them are at `base`, the `_routing` of its rows, and how many it has.
pub(crate) fn ids_of(
    storage: &Arc<dyn Storage>,
    base: &str,
) -> EsResult<(crate::idtable::IdTable, HashMap<u32, Arc<str>>, u32)> {
    let (meta, .., routing) = read_meta(&**storage, format!("{base}.meta"), base)?;
    let file = format!("{base}.ids");
    let ids = match meta.ids.is_empty() && storage.exists(&file)? {
        true => crate::idtable::IdTable::open(storage.clone(), &file)?,
        // (written before the id file)
        false => crate::idtable::IdTable::mem(meta.ids, meta.vers),
    };
    Ok((ids, routing, meta.rows))
}

/// The multi-value structures of a segment from its meta-file section: a marker opens the column's `.mv` file
/// (`file` gives the path of a segment file by suffix), old data is converted into an owned buffer.
fn open_multi(storage: &dyn Storage, file: &dyn Fn(&str) -> String, list: MetaMulti) -> EsResult<MultiCols> {
    let mut out = MultiCols::new();
    for (c, m) in list {
        let path = file(&format!("mv{c}"));
        let col = if m.is_marker() {
            let col = MultiCol::open(storage, &path)?;
            if col.kind() != m.vals.kind() {
                return Err(EsError::new(
                    500,
                    "corrupt_index_exception",
                    format!("multi-value file [{path}]: value type differs from the segment meta"),
                ));
            }
            col
        } else {
            MultiCol::from_legacy(&m, &path)?
        };
        out.insert(c, Arc::new(col));
    }
    Ok(out)
}

/// The fields of a mapping that hold columns, in mapping order: no text fields and no aliases, a range field as
/// the two columns of its bounds.
pub(crate) fn column_defs(mapping: &Mapping) -> Vec<FieldDef> {
    let mut defs: Vec<FieldDef> = Vec::new();
    for f in mapping
        .fields
        .values()
        .filter(|f| !f.ty.is_text() && f.alias_of.is_none())
    {
        match &f.ty {
            FType::Range(kind) => crate::ranges::push_column_defs(f, kind, &mut defs),
            _ => defs.push(f.clone()),
        }
    }
    defs
}

/// Writes the multi-value structures built for a new segment to their `.mv` files and opens them there (so
/// nothing of them stays on the heap).
pub(crate) fn write_multi(
    storage: &dyn Storage,
    file: &dyn Fn(&str) -> String,
    multi: &MultiCols,
) -> EsResult<MultiCols> {
    let mut out = MultiCols::with_capacity(multi.len());
    for (c, m) in multi {
        let opened = m.write(storage, &file(&format!("mv{c}")))?;
        out.insert(*c, Arc::new(opened));
    }
    Ok(out)
}

fn no_altitude(z: f64) -> String {
    format!("found Z value [{z:?}] but [ignore_z_value] parameter is [false]")
}

/// A number type by the name of its class in Java.
fn java_number(t: &FType) -> &'static str {
    match t {
        FType::Integer => "Integer",
        FType::Short => "Short",
        // (read as an int)
        FType::Byte => "Integer",
        FType::Float | FType::HalfFloat => "Float",
        FType::Double => "Double",
        _ => "Long",
    }
}

/// With `coerce: false` a string is no number.
fn as_string(t: &FType) -> EsError {
    EsError::illegal(format!("{} value passed as String", java_number(t)))
}

/// An `unsigned_long` value (number or numeric string, one with a decimal part is refused). Values are stored
/// as `i64`: negatives are rejected like ES, values above `i64::MAX` are reported unsupported rather than clamped.
pub(crate) fn unsigned_long(v: &str) -> EsResult<i64> {
    let out = || EsError::illegal(format!("Value [{v}] is out of range for unsigned long."));
    if let Ok(u) = v.parse::<u64>() {
        return i64::try_from(u).map_err(|_| {
            EsError::new(
                400,
                "illegal_argument_exception",
                format!("unsigned_long values above 9223372036854775807 are not supported, got [{v}]"),
            )
        });
    }
    if v.parse::<i64>().is_ok_and(|i| i < 0) {
        return Err(out());
    }
    match v.parse::<f64>() {
        Ok(f) if f.is_finite() && !v.contains(|c: char| c.is_alphabetic() && c != 'e' && c != 'E') => {
            let t = f.trunc();
            if t != f && !crate::memgov::is_acknowledged() {
                return Err(EsError::illegal(format!("Value \"{v}\" has a decimal part")));
            }
            if t < 0.0 || t >= 1.8446744073709552e19 {
                Err(out())
            } else {
                match crate::util_fmt::whole_part(v) {
                    Some(whole) => unsigned_long(&whole.to_string()),
                    None => unsigned_long(&format!("{t:.0}")),
                }
            }
        }
        _ => Err(EsError::illegal(format!("For input string: \"{v}\""))),
    }
}

/// Cap on the distinct keys of `flattened` / `rank_features` fields an index keeps in its mapping.
const MAX_FLATTENED_KEYS: usize = 100_000;
fn too_many_flattened(key: &str) -> EsError {
    EsError::illegal(format!(
        "Limit of [{MAX_FLATTENED_KEYS}] distinct keys of flattened and rank_features fields has been exceeded while adding [{}]",
        crate::util::shortened(key)
    ))
}

/// A flattened field takes objects, in arrays too.
fn flattened_objects(root: &str, v: &J) -> EsResult<()> {
    match v {
        J::Object(_) | J::Null => Ok(()),
        J::Array(l) => l.iter().try_for_each(|x| {
            crate::util::paced(1);
            flattened_objects(root, x)
        }),
        other => {
            let why = format!(
                "Failed to parse object: expecting token of type [START_OBJECT] but found [{}]",
                crate::vectors::token_name(other)
            );
            let mut e = EsError::parsing(why);
            e.extra.push(("line".into(), J::String(crate::error::DOC_LINE.into())));
            e.extra.push(("col".into(), J::String(crate::error::DOC_COL.into())));
            Err(EsError::doc_field(root, "flattened", other, e))
        }
    }
}

/// A key of a flattened object is a term of the index together with its value: Lucene takes no longer ones.
fn flattened_length(root: &str, n: usize) -> EsResult<()> {
    if n > MAX_TERM && !crate::memgov::is_acknowledged() {
        return Err(EsError::document_parsing(format!(
            "Flattened field [{}] contains one immense field whose keyed encoding is longer than the allowed max length of {MAX_TERM} bytes",
            crate::util::shortened(root)
        )));
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub struct PendingDoc {
    pub id: String,
    pub source: Arc<[u8]>,
    pub doc: ParsedDoc,
    pub seq_no: u64,
    pub version: u64,
}

impl PendingDoc {
    /// Bytes a document takes in the indexing buffer: itself, its place in the list and its entry in the table of ids.
    const PLACE: usize = std::mem::size_of::<PendingDoc>() + std::mem::size_of::<(Box<str>, IdEntry)>();

    fn held(id: &str, source: &[u8], doc: &ParsedDoc) -> usize {
        Self::PLACE + source.len() + 2 * id.len() + doc.bytes()
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Loc {
    Pending(u32),
    Seg(u64, u32),
}

#[derive(Clone, Copy, Debug)]
pub struct IdEntry {
    pub version: u64,
    pub seq_no: u64,
    /// None — deleted (the record is kept for the version).
    pub loc: Option<Loc>,
}

/// The primary term reported for every operation of a single node (cluster mode reports the routing term).
pub const PRIMARY_TERM: u64 = 1;

/// In the place of a primary term: the other number is a version the client gives (`version_type=external`), and the
/// document must have a lower one. (No document has this term: a node of an older version refuses the write.)
pub const EXTERNAL: u64 = u64::MAX;
/// The same of `version_type=external_gte`: a lower one or this one.
pub const EXTERNAL_GTE: u64 = u64::MAX - 1;

/// The version a write gives the document: the one of the client, or the next.
fn version_of(prev: Option<&IdEntry>, want: Option<(u64, u64)>) -> u64 {
    match want {
        Some((v, EXTERNAL | EXTERNAL_GTE)) => v,
        _ => prev.map_or(1, |p| p.version + 1),
    }
}

/// Optimistic concurrency control (`if_seq_no` + `if_primary_term`): the write goes through only if the
/// document is still the version the client read, or one below the version it gives.
fn check_cas(id: &str, current: Option<&IdEntry>, want: Option<(u64, u64)>) -> EsResult<()> {
    let Some((seq, term)) = want else { return Ok(()) };
    if let (EXTERNAL | EXTERNAL_GTE, Some(c)) = (term, current) {
        let (refused, how) = match term {
            EXTERNAL => (c.version >= seq, "higher or equal to"),
            _ => (c.version > seq, "higher than"),
        };
        if refused {
            let v = c.version;
            return Err(EsError::new(
                409,
                "version_conflict_engine_exception",
                format!("[{id}]: version conflict, current version [{v}] is {how} the one provided [{seq}]"),
            ));
        }
    }
    if matches!(term, EXTERNAL | EXTERNAL_GTE) {
        return Ok(());
    }
    match current.filter(|c| c.loc.is_some()) {
        Some(c) if c.seq_no == seq && term == PRIMARY_TERM => Ok(()),
        Some(c) => Err(EsError::new(
            409,
            "version_conflict_engine_exception",
            format!(
                "[{id}]: version conflict, required seqNo [{seq}], primary term [{term}]. current document has seqNo [{}] and primary term [{PRIMARY_TERM}]",
                c.seq_no
            ),
        )),
        None => Err(EsError::new(
            409,
            "version_conflict_engine_exception",
            format!("[{id}]: version conflict, required seqNo [{seq}], primary term [{term}]. but no document was found"),
        )),
    }
}

/// `if_seq_no` / `if_primary_term` of a request: both or neither.
pub fn cas_of(seq: Option<u64>, term: Option<u64>) -> EsResult<Option<(u64, u64)>> {
    // (0 is no term, as in Elasticsearch)
    match (seq, term.filter(|t| *t != 0).map(|t| t.min(i64::MAX as u64))) {
        (None, None) => Ok(None),
        (Some(s), Some(t)) => Ok(Some((s, t))),
        (Some(_), None) => Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: ifSeqNo is set, but primary term is [0];",
        )),
        (None, Some(t)) => Err(EsError::new(
            400,
            "action_request_validation_exception",
            format!("Validation Failed: 1: ifSeqNo is unassigned, but primary term is [{t}];"),
        )),
    }
}

/// `_source` block: several consecutive documents.
pub struct SrcBlock {
    offs: Vec<u32>,
    data: Vec<u8>,
}

/// Tests: uuids of indexes whose segments are written in the layout from before id file version 2 (an `_id`
/// column, id file version 1, the `_source` block directory in the meta file, LZ4 blocks of 32 documents), to
/// test that such segments still open, answer and merge.
#[cfg(test)]
pub(crate) static LEGACY_LAYOUT: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Whether the segment at `base` is written in the old layout (tests only).
pub(crate) fn legacy_layout(base: &str) -> bool {
    #[cfg(test)]
    {
        let l = LEGACY_LAYOUT.lock().unwrap_or_else(|p| p.into_inner());
        l.iter().any(|u| base.starts_with(u.as_str()))
    }
    #[cfg(not(test))]
    {
        let _ = base;
        false
    }
}

/// Tests: base paths of merged segments whose keyword columns are encoded from the strings of the rows (the way
/// left for a source that stores the column as another type), to compare the files.
#[cfg(test)]
static MERGE_BY_STRINGS: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn merge_by_strings(base: &str) -> bool {
    #[cfg(test)]
    {
        let l = MERGE_BY_STRINGS.lock().unwrap_or_else(|p| p.into_inner());
        l.iter().any(|b| base == b)
    }
    #[cfg(not(test))]
    {
        let _ = base;
        false
    }
}

/// Documents per `_source` block at most.
const SRC_BLOCK_DOCS: usize = 128;
/// Background merges of one shard run side by side (on disjoint segments).
/// Never more than `memgov::Sizes::merges`; the same for the two limits below.
const MERGES_AT_ONCE: usize = 2;
/// Bytes of a source's `_source` blocks a merge asks to be read in ahead of the copy.
const SRC_READ_AHEAD: usize = 8 << 20;
/// Merges of one shard side by side in a `_forcemerge` of an index with fewer shards than are merged at once.
const MAX_MERGES_AT_ONCE: usize = 4;
/// Bytes per row a merge holds throughout (gather list, row map, id table), and for a column while it is encoded
/// (the codes of the sources, the numbers of their values in the new dictionary, the encoded column).
const MERGE_ROW_BYTES: usize = 20;
const MERGE_COL_BYTES: usize = 32;
/// A `_source` block is closed once its documents reach this many bytes.
const SRC_BLOCK_BYTES: usize = 64 * 1024;
/// Compression of the `_source` blocks written now (blocks of older segments keep theirs: the codec is in each
/// block's header).
const SRC_CODEC: Compression = Compression::Zstd;
/// zstd level of the `_source` blocks written now. Not stored: blocks of any level decode alike and as fast
/// (a level-9 block of geonames decodes no slower than a level-3 one), so a higher level costs write time only:
/// geonames `.src` -10..-11% against level 3, compression 4-5 times slower (paid once, at flush: merges copy
/// the blocks as they are).
const SRC_ZSTD_LEVEL: i32 = 9;
/// Last 8 bytes of a `.src` file whose block directory is in its tail.
const SRC_MAGIC: &[u8; 8] = b"RSRC0002";
/// Before the checksums of the blocks, which stand between the blocks and the directory: versions before 1.3.2 do not
/// look there.
const SRC_SUMS: &[u8; 8] = b"SRCSUM01";
/// In the place of [`SRC_SUMS`] where every document is without what nobody reads ([`crate::keptsource::Bare`]), and where
/// some are.
const SRC_BARE: &[u8; 8] = b"SRCSUM02";
const SRC_PART: &[u8; 8] = b"SRCSUM03";

/// Whether the documents of a `.src` file are as they were written.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Kept {
    Whole,
    /// some are, some are without what nobody reads
    Part,
    /// none is there with it
    Bare,
}

impl Kept {
    fn mark(self) -> &'static [u8; 8] {
        match self {
            Kept::Whole => SRC_SUMS,
            Kept::Part => SRC_PART,
            Kept::Bare => SRC_BARE,
        }
    }
}

/// Where the `_source` blocks of a segment are.
enum SrcDir {
    /// segments written before the directory moved into the file: (offset, length, first row) per block, from
    /// the meta file
    Meta(Vec<(u64, u32, u32)>),
    /// the tail of the `.src` file: `offsets (blocks + 1) × u64 | first rows blocks × u32 | blocks u64 | magic`
    Tail {
        nb: usize,
        offs_at: usize,
        firsts_at: usize,
    },
}

/// The `.src` file of a segment, mapped, with its block directory. A block, decompressed, is `count u32 |
/// offsets (count + 1) × u32 | documents`.
pub struct SrcFile {
    map: Arc<dyn rdb_format::storage::Mapped>,
    dir: SrcDir,
    rows: u32,
    /// where the checksums of the blocks are; files of older versions have none
    sums_at: Option<usize>,
    pub(crate) kept: Kept,
    /// The columns of the text indexes that were made while the texts were there, where not all are any more: after the
    /// checksums, `count u32 | columns`.
    texts: Vec<u32>,
}

fn u32_le(b: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_le_bytes(b.get(at..at + 4)?.try_into().ok()?))
}

impl SrcFile {
    /// Opens `.src` with the directory of the meta file (`meta`, empty for files that carry their own).
    fn open(storage: &dyn Storage, path: &str, meta: Vec<(u64, u32, u32)>, rows: u32) -> EsResult<SrcFile> {
        let map = storage.map(path)?;
        let b = map.bytes();
        let bad = || EsError::new(500, "exception", format!("{path}: corrupt source block directory"));
        let dir = if meta.is_empty() && b.len() >= 16 && &b[b.len() - 8..] == SRC_MAGIC {
            let nb = u64::from_le_bytes(b[b.len() - 16..b.len() - 8].try_into().unwrap_or_default()) as usize;
            let tail = nb
                .checked_mul(12)
                .and_then(|x| x.checked_add(8 + 16))
                .filter(|&t| t <= b.len())
                .ok_or_else(bad)?;
            let offs_at = b.len() - tail;
            SrcDir::Tail {
                nb,
                offs_at,
                firsts_at: offs_at + (nb + 1) * 8,
            }
        } else {
            SrcDir::Meta(meta)
        };
        let mut f = SrcFile {
            map,
            dir,
            rows,
            sums_at: None,
            kept: Kept::Whole,
            texts: Vec::new(),
        };
        if let SrcDir::Tail { nb, offs_at, .. } = f.dir {
            let end = f.off(nb);
            let after_it = |i: usize| f.off(i) <= f.off(i + 1) && f.first(i) < f.block_rows(i).end;
            if end as usize > offs_at || nb > 0 && f.first(0) != 0 || !(0..nb).all(after_it) {
                return Err(bad());
            }
            let at = end as usize + SRC_SUMS.len();
            let mark = f.map.bytes().get(end as usize..at);
            let kinds = [Kept::Whole, Kept::Part, Kept::Bare];
            let kept = kinds.into_iter().find(|k| mark == Some(k.mark()));
            let after = at + nb * 4;
            match kept {
                Some(Kept::Whole) if after == offs_at => f.sums_at = Some(at),
                // (a file from before the sums has nothing there)
                None if end as usize == offs_at => {}
                None | Some(Kept::Whole) => return Err(bad()),
                Some(kept) => {
                    let b = f.map.bytes();
                    let n = u32_le(b, after).ok_or_else(bad)? as usize;
                    if n.checked_mul(4).and_then(|x| x.checked_add(after + 4)) != Some(offs_at) {
                        return Err(bad());
                    }
                    f.texts = (0..n).filter_map(|i| u32_le(b, after + 4 + i * 4)).collect();
                    f.sums_at = Some(at);
                    f.kept = kept;
                }
            }
        }
        Ok(f)
    }

    fn off(&self, i: usize) -> u64 {
        let SrcDir::Tail { offs_at, .. } = self.dir else {
            return 0;
        };
        let at = offs_at + i * 8;
        self.map
            .bytes()
            .get(at..at + 8)
            .map_or(0, |x| u64::from_le_bytes(x.try_into().unwrap_or_default()))
    }

    fn first(&self, i: usize) -> u32 {
        match &self.dir {
            SrcDir::Meta(v) => v.get(i).map_or(0, |b| b.2),
            SrcDir::Tail { firsts_at, .. } => {
                let at = firsts_at + i * 4;
                self.map
                    .bytes()
                    .get(at..at + 4)
                    .map_or(0, |x| u32::from_le_bytes(x.try_into().unwrap_or_default()))
            }
        }
    }

    /// Number of blocks.
    pub fn blocks(&self) -> usize {
        match &self.dir {
            SrcDir::Meta(v) => v.len(),
            SrcDir::Tail { nb, .. } => *nb,
        }
    }

    /// The rows of block `i`.
    pub fn block_rows(&self, i: usize) -> std::ops::Range<u32> {
        let end = if i + 1 < self.blocks() {
            self.first(i + 1)
        } else {
            self.rows
        };
        self.first(i)..end
    }

    /// The block that holds `row`.
    pub fn block_of(&self, row: u32) -> usize {
        let (mut lo, mut hi) = (0, self.blocks());
        while lo < hi {
            let mid = (lo + hi) / 2;
            if self.first(mid) <= row {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo.saturating_sub(1)
    }

    /// Block `i` as stored, as it was written.
    fn whole(&self, i: usize) -> EsResult<&[u8]> {
        let stored = self
            .stored(i)
            .ok_or_else(|| EsError::new(500, "exception", "source block missing"))?;
        if let Some(at) = self.sums_at {
            if u32_le(self.map.bytes(), at + i * 4) != Some(crc32fast::hash(stored)) {
                rdb_common::metrics::METRICS.checksum_failures_total.inc();
                return Err(EsError::new(
                    500,
                    "corrupt_index_exception",
                    format!("the block {i} of a [_source] file is damaged: its checksum differs"),
                ));
            }
        }
        Ok(stored)
    }

    /// Block `i` as stored (compressed).
    fn stored(&self, i: usize) -> Option<&[u8]> {
        let (off, len) = match &self.dir {
            SrcDir::Meta(v) => v.get(i).map(|b| (b.0 as usize, b.1 as usize))?,
            SrcDir::Tail { nb, .. } => {
                if i >= *nb {
                    return None;
                }
                (self.off(i) as usize, (self.off(i + 1) - self.off(i)) as usize)
            }
        };
        self.map.bytes().get(off..off + len)
    }

    /// Starts reading in `bytes` of the file from offset `off` on (a merge copying blocks in order would
    /// otherwise fault the file in page by page).
    fn prefetch(&self, off: usize, bytes: usize) {
        self.map.will_need(off, bytes);
    }

    /// Whether the blocks were written with the current layout (a merge copies those as they are).
    fn current(&self) -> bool {
        matches!(self.dir, SrcDir::Tail { .. })
    }
}

/// A stored `_source` block: the count, the end offsets and the documents, compressed.
/// (`docs`: the bytes of all, in as many pieces as they are in)
fn src_block(lens: impl ExactSizeIterator<Item = u32>, docs: &[&[u8]], legacy: bool) -> Vec<u8> {
    let mut raw = Vec::with_capacity(docs.iter().map(|d| d.len()).sum::<usize>() + lens.len() * 4 + 8);
    raw.extend_from_slice(&(lens.len() as u32).to_le_bytes());
    let mut off = 0u32;
    raw.extend_from_slice(&off.to_le_bytes());
    for l in lens {
        off += l;
        raw.extend_from_slice(&off.to_le_bytes());
    }
    docs.iter().for_each(|d| raw.extend_from_slice(d));
    let mut stored = Vec::with_capacity(raw.len() / 3);
    compress::wrap_level(
        if legacy { Compression::Lz4 } else { SRC_CODEC },
        SRC_ZSTD_LEVEL,
        &raw,
        &mut stored,
    );
    stored
}

/// Writes the `.src` file of a segment: documents in row order, packed into blocks, or whole blocks of
/// another segment copied as they are.
struct SrcWriter {
    w: Box<dyn rdb_format::storage::StorageWrite>,
    /// the old layout (tests): blocks of 32 documents / 32 KB in LZ4, the directory goes to the meta file
    legacy: bool,
    pos: u64,
    offs: Vec<u64>,
    firsts: Vec<u32>,
    sums: Vec<u32>,
    /// of the whole file
    sum: crc32fast::Hasher,
    rows: u32,
    first: u32,
    lens: Vec<u32>,
    docs: Vec<u8>,
    kept: Kept,
    texts: Vec<u32>,
}

impl SrcWriter {
    fn create(storage: &dyn Storage, path: &str, legacy: bool) -> EsResult<SrcWriter> {
        Ok(SrcWriter {
            w: storage.create(path)?,
            legacy,
            pos: 0,
            offs: Vec::new(),
            firsts: Vec::new(),
            sums: Vec::new(),
            sum: crc32fast::Hasher::new(),
            rows: 0,
            first: 0,
            lens: Vec::with_capacity(SRC_BLOCK_DOCS),
            docs: Vec::with_capacity(SRC_BLOCK_BYTES * 2),
            kept: Kept::Whole,
            texts: Vec::new(),
        })
    }

    fn push(&mut self, doc: &[u8]) -> EsResult<()> {
        if self.lens.is_empty() {
            self.first = self.rows;
        }
        self.docs.extend_from_slice(doc);
        self.lens.push(doc.len() as u32);
        self.rows += 1;
        let (docs, bytes) = if self.legacy {
            (32, 32 * 1024)
        } else {
            (SRC_BLOCK_DOCS, SRC_BLOCK_BYTES)
        };
        if self.lens.len() >= docs || self.docs.len() >= bytes {
            self.close()?;
        }
        Ok(())
    }

    fn put(&mut self, stored: &[u8], first: u32) -> EsResult<()> {
        self.w.write_all(stored)?;
        self.offs.push(self.pos);
        self.firsts.push(first);
        self.sum.update(stored);
        self.sums.push(crc32fast::hash(stored));
        self.pos += stored.len() as u64;
        Ok(())
    }

    /// Writes the open block.
    fn close(&mut self) -> EsResult<()> {
        if self.lens.is_empty() {
            return Ok(());
        }
        let stored = src_block(self.lens.iter().copied(), &[&self.docs], self.legacy);
        self.put(&stored, self.first)?;
        self.lens.clear();
        self.docs.clear();
        Ok(())
    }

    /// Writes `docs` as `push` one by one would, compressing the blocks in parallel.
    fn push_all(&mut self, docs: &[&[u8]]) -> EsResult<()> {
        use rayon::prelude::*;
        if self.legacy || !self.lens.is_empty() {
            for d in docs {
                self.push(d)?;
            }
            return Ok(());
        }
        // the block boundaries `push` draws
        let mut cuts = vec![0usize];
        let (mut n, mut bytes) = (0usize, 0usize);
        for (i, d) in docs.iter().enumerate() {
            n += 1;
            bytes += d.len();
            if n >= SRC_BLOCK_DOCS || bytes >= SRC_BLOCK_BYTES {
                cuts.push(i + 1);
                (n, bytes) = (0, 0);
            }
        }
        if *cuts.last().unwrap_or(&0) != docs.len() {
            cuts.push(docs.len());
        }
        // a few hundred blocks at a time: the compressed bytes wait in memory for their turn
        for group in cuts.windows(2).collect::<Vec<_>>().chunks(256) {
            let stored: Vec<Vec<u8>> = group
                .par_iter()
                .map(|w| {
                    let part = &docs[w[0]..w[1]];
                    src_block(part.iter().map(|d| d.len() as u32), part, false)
                })
                .collect();
            for (w, b) in group.iter().zip(stored) {
                self.copy(&b, (w[1] - w[0]) as u32)?;
            }
        }
        Ok(())
    }

    /// Appends a whole stored block of `count` documents.
    fn copy(&mut self, stored: &[u8], count: u32) -> EsResult<()> {
        self.close()?;
        self.put(stored, self.rows)?;
        self.rows += count;
        Ok(())
    }

    /// Writes the directory into the tail of the file (the old layout: returns it for the meta file).
    fn finish(mut self) -> EsResult<(Vec<(u64, u32, u32)>, Sum)> {
        self.close()?;
        if self.legacy {
            let ends = self.offs.iter().skip(1).chain(std::iter::once(&self.pos));
            let dir = (self.offs.iter().zip(ends).zip(&self.firsts))
                .map(|((&a, &b), &f)| (a, (b - a) as u32, f))
                .collect();
            let len = self.w.finish()?;
            return Ok((dir, (len, self.sum.finalize())));
        }
        let nb = self.firsts.len();
        let mut tail = Vec::with_capacity((nb + 1) * 8 + nb * 8 + 24);
        tail.extend_from_slice(self.kept.mark());
        for s in &self.sums {
            tail.extend_from_slice(&s.to_le_bytes());
        }
        if self.kept != Kept::Whole {
            tail.extend_from_slice(&(self.texts.len() as u32).to_le_bytes());
            for c in &self.texts {
                tail.extend_from_slice(&c.to_le_bytes());
            }
        }
        for o in self.offs.iter().chain(std::iter::once(&self.pos)) {
            tail.extend_from_slice(&o.to_le_bytes());
        }
        for f in &self.firsts {
            tail.extend_from_slice(&f.to_le_bytes());
        }
        tail.extend_from_slice(&(nb as u64).to_le_bytes());
        tail.extend_from_slice(SRC_MAGIC);
        self.w.write_all(&tail)?;
        self.sum.update(&tail);
        let len = self.w.finish()?;
        Ok((Vec::new(), (len, self.sum.finalize())))
    }
}

/// Decoded doc values column (lazily, on demand).
pub enum Dv {
    F {
        vals: Vec<f64>,
        valid: Option<Bitmap>,
    },
    I {
        vals: Vec<i64>,
        valid: Option<Bitmap>,
    },
    K {
        codes: Vec<u32>,
        valid: Option<Bitmap>,
        dict: Arc<Vec<Arc<str>>>,
    },
    /// the values of the rows from `from` on alone, for those who go over a segment piece by piece
    Part {
        from: u32,
        dv: Box<Dv>,
    },
    Missing,
}

impl Dv {
    /// The column that has a row, and the place of the row there; `None`: the row is not in the part.
    #[inline]
    pub fn place(&self, row: usize) -> Option<(&Dv, usize)> {
        match self {
            Dv::Part { from, dv } => {
                let at = row.checked_sub(*from as usize)?;
                (at < dv.rows()).then_some((dv, at))
            }
            dv => Some((dv, row)),
        }
    }

    /// The column itself, where the numbers of the rows do not matter: for its type and its dictionary.
    pub fn whole(&self) -> &Dv {
        match self {
            Dv::Part { dv, .. } => dv,
            dv => dv,
        }
    }

    pub fn rows(&self) -> usize {
        match self {
            Dv::F { vals, .. } => vals.len(),
            Dv::I { vals, .. } => vals.len(),
            Dv::K { codes, .. } => codes.len(),
            Dv::Part { from, dv } => *from as usize + dv.rows(),
            Dv::Missing => 0,
        }
    }

    // Reading a row is inlined into the loops over rows. So what is in a part is asked for elsewhere: a function that
    // calls itself is not inlined at all.
    #[inline(always)]
    fn has_here(&self, row: usize) -> bool {
        match self {
            Dv::F { valid, .. } | Dv::I { valid, .. } | Dv::K { valid, .. } => {
                valid.as_ref().is_none_or(|v| v.get(row))
            }
            Dv::Part { .. } | Dv::Missing => false,
        }
    }
    #[inline(always)]
    fn f64_here(&self, row: usize) -> Option<f64> {
        match self {
            Dv::F { vals, .. } if self.has_here(row) => Some(vals[row]),
            Dv::I { vals, .. } if self.has_here(row) => Some(vals[row] as f64),
            _ => None,
        }
    }
    #[inline(always)]
    fn i64_here(&self, row: usize) -> Option<i64> {
        match self {
            Dv::I { vals, .. } if self.has_here(row) => Some(vals[row]),
            _ => None,
        }
    }
    #[inline(always)]
    fn code_here(&self, row: usize) -> Option<u32> {
        match self {
            Dv::K { codes, .. } if self.has_here(row) => Some(codes[row]),
            _ => None,
        }
    }

    #[inline(never)]
    fn has_part(&self, row: usize) -> bool {
        self.place(row).is_some_and(|(dv, r)| dv.has_here(r))
    }
    #[inline(never)]
    fn f64_part(&self, row: usize) -> Option<f64> {
        self.place(row).and_then(|(dv, r)| dv.f64_here(r))
    }
    #[inline(never)]
    fn i64_part(&self, row: usize) -> Option<i64> {
        self.place(row).and_then(|(dv, r)| dv.i64_here(r))
    }
    #[inline(never)]
    fn code_part(&self, row: usize) -> Option<u32> {
        self.place(row).and_then(|(dv, r)| dv.code_here(r))
    }

    #[inline]
    pub fn has(&self, row: usize) -> bool {
        match self {
            Dv::Part { .. } => self.has_part(row),
            dv => dv.has_here(row),
        }
    }
    #[inline]
    pub fn f64(&self, row: usize) -> Option<f64> {
        match self {
            Dv::Part { .. } => self.f64_part(row),
            dv => dv.f64_here(row),
        }
    }
    /// The numbers of rows that follow each other; `None` where one has none. (What the column is is asked once.)
    pub fn f64s(&self, rows: std::ops::Range<usize>) -> Option<Vec<f64>> {
        match self {
            Dv::F { vals, valid: None } => Some(vals[rows].to_vec()),
            Dv::I { vals, valid: None } => Some(vals[rows].iter().map(|v| *v as f64).collect()),
            _ => rows.map(|r| self.f64(r)).collect(),
        }
    }
    #[inline]
    pub fn i64(&self, row: usize) -> Option<i64> {
        match self {
            Dv::Part { .. } => self.i64_part(row),
            dv => dv.i64_here(row),
        }
    }
    #[inline]
    /// Estimate of occupied memory (for the weight in the cache).
    pub fn bytes(&self) -> usize {
        let bm = |v: &Option<Bitmap>| v.as_ref().map_or(0, |b| b.len() / 8);
        match self {
            Dv::F { vals, valid } => vals.len() * 8 + bm(valid),
            Dv::I { vals, valid } => vals.len() * 8 + bm(valid),
            Dv::K { codes, valid, dict } => {
                codes.len() * 4 + bm(valid) + dict.iter().map(|s| s.len() + 32).sum::<usize>()
            }
            Dv::Part { dv, .. } => dv.bytes(),
            Dv::Missing => 16,
        }
    }

    /// Keyword value as a shared pointer (without copying the string).
    #[inline]
    pub fn str_arc(&self, row: usize) -> Option<Arc<str>> {
        match self {
            Dv::K { codes, dict, .. } if self.has_here(row) => dict.get(codes[row] as usize).cloned(),
            Dv::Part { dv, .. } => match (&**dv, self.code_part(row)) {
                (Dv::K { dict, .. }, Some(c)) => dict.get(c as usize).cloned(),
                _ => None,
            },
            _ => None,
        }
    }
    pub fn str(&self, row: usize) -> Option<&str> {
        match self {
            Dv::K { codes, dict, .. } if self.has_here(row) => dict.get(codes[row] as usize).map(|s| &**s),
            Dv::Part { dv, .. } => match (&**dv, self.code_part(row)) {
                (Dv::K { dict, .. }, Some(c)) => dict.get(c as usize).map(|s| &**s),
                _ => None,
            },
            _ => None,
        }
    }
    #[inline]
    pub fn code(&self, row: usize) -> Option<u32> {
        match self {
            Dv::Part { .. } => self.code_part(row),
            dv => dv.code_here(row),
        }
    }
}

/// The `_ignored` fields of the rows that have any. They stay in memory with the segment, and many rows have the same
/// ones: equal lists are one, and equal names.
#[derive(Clone, Debug, Default)]
pub struct Ignored {
    rows: HashMap<u32, Arc<[Arc<str>]>>,
}

impl serde::Serialize for Ignored {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.rows.serialize(s)
    }
}

impl std::ops::Deref for Ignored {
    type Target = HashMap<u32, Arc<[Arc<str>]>>;
    fn deref(&self) -> &Self::Target {
        &self.rows
    }
}

/// Makes an [`Ignored`].
#[derive(Default)]
struct IgnoredRows {
    out: Ignored,
    lists: std::collections::HashSet<Arc<[Arc<str>]>>,
    names: std::collections::HashSet<Arc<str>>,
}

impl IgnoredRows {
    fn add<'a>(&mut self, row: u32, names: impl Iterator<Item = &'a str>) {
        let list: Vec<Arc<str>> = names
            .map(|n| match self.names.get(n) {
                Some(n) => n.clone(),
                None => {
                    let n: Arc<str> = n.into();
                    self.names.insert(n.clone());
                    n
                }
            })
            .collect();
        if list.is_empty() {
            return;
        }
        let list = match self.lists.get(&list[..]) {
            Some(l) => l.clone(),
            None => {
                let l: Arc<[Arc<str>]> = list.into();
                self.lists.insert(l.clone());
                l
            }
        };
        self.out.rows.insert(row, list);
    }
}

impl<'de> serde::Deserialize<'de> for Ignored {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Ignored, D::Error> {
        struct Rows;
        impl<'de> serde::de::Visitor<'de> for Rows {
            type Value = Ignored;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("the ignored fields by row")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut m: A) -> Result<Ignored, A::Error> {
                let mut out = IgnoredRows::default();
                while let Some((row, names)) = m.next_entry::<u32, Vec<String>>()? {
                    out.add(row, names.iter().map(String::as_str));
                }
                Ok(out.out)
            }
        }
        d.deserialize_map(Rows)
    }
}

/// Rings per row, by field path.
pub type Shapes = HashMap<String, Arc<Vec<Option<Arc<Vec<Rings>>>>>>;

pub struct Seg {
    pub id: u64,
    /// segment file path without extension: `{uuid}/{shard}/seg-{id}` (.seg, .src, .meta)
    pub base: String,
    pub rows: u32,
    pub reader: Arc<SegmentReader>,
    /// `_id` and (version, seq_no) per row, on disk (`{base}.ids`)
    pub idt: crate::idtable::IdTable,
    /// `_source` blocks (`src_path`)
    pub src: SrcFile,
    src_path: String,
    pub ignored: Arc<Ignored>,
    /// `_routing` of the rows written with one
    pub routing: HashMap<u32, Arc<str>>,
    /// geo_shape: rings per row, by field path.
    pub shapes: Arc<Shapes>,
    /// further values of multi-valued columns (empty for most segments)
    pub multi: MultiCols,
    /// directory of the vector file `{base}.vec` (empty — the segment has no vectors and no such file)
    pub vectors: Vec<VecDir>,
    /// the tables of the nested objects of the rows, one per nested path that has objects here (empty —
    /// none, as in every segment of an index without `nested` fields). An enclosing path comes before the
    /// paths inside it.
    pub nested: Vec<NestedTable>,
    /// set when the segment is itself such a table: its rows are nested objects, not documents
    pub child: Option<Box<ChildOf>>,
    /// the value indexes opened so far (`Seg::vix`)
    pub(crate) vix_cache: crate::vixpart::VixCache,
    /// bytes on disk of all files of the segment (its tables included), with how many files were added by then
    /// (`Seg::store_bytes`)
    store_bytes: Mutex<Option<(u64, u64)>>,
    /// the files added since it was published (a text index built on first use)
    added: AtomicU64,
    /// the largest sequence number of its rows, once it was asked for
    newest: rdb_common::sync::OnceLock<u64>,
    /// the columns with long values ([`Seg::long_values`])
    long_values: rdb_common::sync::OnceLock<Vec<(u32, LongValues)>>,
    /// what its files were when they were written (none of a segment of a version that did not note it)
    sums: Sums,
    /// the files stay when the segment is dropped ([`Index::keep_files`])
    keep: std::sync::atomic::AtomicBool,
    storage: Arc<dyn Storage>,
    cache: Arc<BlockCache>,
    mapping: SharedMapping,
    /// counts what searches read of it
    pub(crate) usage: Arc<crate::usage::Tracker>,
}

/// What the long values of a column take: the widest chunk of its dictionary as it is read, and all of them as stored.
#[derive(Clone, Copy, Default, Debug)]
struct LongValues {
    widest: u64,
    stored: u64,
}

/// What a table of nested objects is a table of.
#[derive(Clone, Debug)]
pub struct ChildOf {
    /// the nested path
    pub path: String,
    /// prefix of the file suffixes of the table: its files are `{base}.{tag}seg`, `{base}.{tag}src`, ...
    pub tag: String,
}

/// A table of nested objects in the meta file of the segment of their documents.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub struct NestedDir {
    pub path: String,
    pub tag: String,
    /// row of the document of every object; never decreases, the objects of a document are together
    pub root: Vec<u32>,
    /// for a path inside another nested path: the index of the table of the enclosing path and, per object,
    /// the row of the object it is in there (never decreases either)
    pub parent: Option<(u32, Vec<u32>)>,
}

impl NestedDir {
    /// What it takes in the meta file.
    pub(crate) fn bytes(&self) -> u64 {
        bincode::serialized_size(self).unwrap_or(0)
    }

    /// Whether its `n` objects are in the `docs` documents of the segment and in the objects of the tables `before` it, in
    /// order: what reads them relies on it.
    fn belongs(&self, n: u32, docs: u32, before: &[NestedTable]) -> bool {
        let within = |rows: &[u32], of: u32| {
            rows.len() == n as usize && rows.is_sorted() && rows.last().is_none_or(|last| *last < of)
        };
        within(&self.root, docs)
            && self.parent.as_ref().is_none_or(|(table, rows)| {
                let of = before.get(*table as usize);
                of.is_some_and(|t| within(rows, t.seg.rows))
            })
    }
}

#[cfg(test)]
#[test]
fn objects_belong_to_documents() {
    let dir = |root: &[u32], parent: Option<(u32, Vec<u32>)>| NestedDir {
        path: "a".into(),
        tag: "n0".into(),
        root: root.to_vec(),
        parent,
    };
    assert!(dir(&[0, 0, 2], None).belongs(3, 3, &[]));
    assert!(dir(&[], None).belongs(0, 3, &[]));
    // (too few, one of no document, not in order, in a table that is not before it)
    assert!(!dir(&[0, 0], None).belongs(3, 3, &[]));
    assert!(!dir(&[0, 0, 3], None).belongs(3, 3, &[]));
    assert!(!dir(&[0, 2, 1], None).belongs(3, 3, &[]));
    assert!(!dir(&[0, 0, 2], Some((0, vec![0, 1, 2]))).belongs(3, 3, &[]));
}

/// The nested objects of one path of a segment: a segment of their own (columns, text indices, the objects
/// themselves as `_source`) and where each object belongs.
pub struct NestedTable {
    pub dir: NestedDir,
    pub seg: Arc<Seg>,
}

/// Path of a segment file: `{base}.{ext}`, for a table of nested objects `{base}.{tag}{ext}`.
fn seg_file(base: &str, child: Option<&ChildOf>, ext: &str) -> String {
    match child {
        None => format!("{base}.{ext}"),
        Some(c) => format!("{base}.{}{ext}", c.tag),
    }
}

/// The answer to whatever read a mapped file whose pages the disk did not give.
pub fn unreadable() -> EsError {
    let why = "a file of an index cannot be read from the disk";
    EsError::new(503, "no_shard_available_action_exception", why)
}

/// The files of a segment that is being written. One that fails, for want of memory or of room on the disk, is written
/// again under another number: what there was of it is deleted.
struct Unfinished<'a> {
    storage: &'a dyn Storage,
    dir: String,
    /// what the names of the files begin with
    name: String,
    done: bool,
}

impl Drop for Unfinished<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let _firm = rdb_common::sync::Firm::new();
        let start = format!("{}{}", self.dir, self.name);
        let files = self.storage.list(&self.dir).unwrap_or_default();
        for f in files.iter().filter(|f| f.starts_with(&start)) {
            let _ = self.storage.delete(f);
        }
    }
}

/// The `Seg` objects of the process that are open over the files of each segment. Files are deleted when the last one is
/// closed: a shard copy removed from the node and returned to it opens the same files, while the old objects are still
/// alive in queries and pinned contexts (ADR-0032).
#[derive(Default)]
struct OpenSegs {
    /// by the files of a segment, or of a table of nested objects of one
    open: HashMap<String, usize>,
    /// by the base path of a segment: who is about to open its files ([`hold_files`]), and how many of its objects are
    /// deleting theirs
    files: HashMap<String, (usize, usize)>,
}

static OPEN_SEGS: rdb_common::sync::LazyLock<Mutex<OpenSegs>> = rdb_common::sync::LazyLock::new(Default::default);
static FILES_GONE: rdb_common::sync::Condvar = rdb_common::sync::Condvar::new();

fn seg_opened(base: &str, child: Option<&ChildOf>) {
    let mut m = OPEN_SEGS.lock().unwrap_or_else(|p| p.into_inner());
    *m.open.entry(seg_file(base, child, "")).or_default() += 1;
}

/// The files of a segment are not deleted as long as this is there.
pub(crate) struct HeldFiles(String);

/// For who fetches or opens the files of a segment: waits until an object closed before has deleted them, and keeps the
/// others from it.
pub(crate) fn hold_files(base: &str) -> HeldFiles {
    let m = OPEN_SEGS.lock().unwrap_or_else(|p| p.into_inner());
    let going = |m: &mut OpenSegs| m.files.get(base).is_some_and(|f| f.1 > 0);
    let mut m = FILES_GONE.wait_while(m, going).unwrap_or_else(|p| p.into_inner());
    m.files.entry(base.to_string()).or_default().0 += 1;
    HeldFiles(base.to_string())
}

/// One fewer holds (`.0`) or deletes (`.1`) the files of a segment.
fn files_left(base: &str, which: fn(&mut (usize, usize)) -> &mut usize) {
    let mut m = OPEN_SEGS.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(f) = m.files.get_mut(base) {
        *which(f) -= 1;
        if *f == (0, 0) {
            m.files.remove(base);
        }
    }
    drop(m);
    FILES_GONE.notify_all();
}

impl Drop for HeldFiles {
    fn drop(&mut self) {
        files_left(&self.0, |f| &mut f.0);
    }
}

/// The files of a segment are being deleted.
struct Deleting<'a>(&'a str);

impl Drop for Deleting<'_> {
    fn drop(&mut self) {
        files_left(self.0, |f| &mut f.1);
    }
}

impl Drop for Seg {
    fn drop(&mut self) {
        let _firm = rdb_common::sync::Firm::new();
        let _deleting = {
            let mut m = OPEN_SEGS.lock().unwrap_or_else(|p| p.into_inner());
            let key = seg_file(&self.base, self.child.as_deref(), "");
            match m.open.get_mut(&key) {
                Some(n) if *n > 1 => {
                    *n -= 1;
                    return;
                }
                _ => m.open.remove(&key),
            };
            let files = m.files.entry(self.base.clone()).or_default();
            if files.0 > 0 {
                return;
            }
            files.1 += 1;
            Deleting(&self.base)
        };
        if self.keep.load(Ordering::SeqCst) {
            return;
        }
        let _ = self
            .storage
            .delete(&seg_file(&self.base, self.child.as_deref(), "meta"));
        // the files of the segment parts (ids, vectors, multi-values, text indexes, ...), and their pack
        crate::segparts::remove_all(self);
        if self.child.is_none() {
            let _ = self.storage.delete(&format!("{}.{}", self.base, rdb_format::pack::EXT));
        }
        let _ = self.storage.delete(&self.src_path);
        let _ = self.storage.delete(self.reader.path());
        self.cache.purge_file(self.reader.file_id());
        self.cache.purge_file(self.reader.file_id() ^ 0x5352_4300);
        STRUCTS.purge(self.reader.file_id());
        if !self.vectors.is_empty() {
            crate::vectors::drop_fresh(&self.vec_base());
        }
    }
}

impl Seg {
    fn keep_files(&self, keep: bool) {
        self.keep.store(keep, Ordering::SeqCst);
        for t in &self.nested {
            t.seg.keep_files(keep);
        }
    }

    /// The largest sequence number of its rows.
    fn newest(&self) -> EsResult<u64> {
        if let Some(n) = self.newest.get() {
            return Ok(*n);
        }
        let all = (0..self.rows).map(|r| self.idt.ver(r).1);
        let n = all.max().unwrap_or(0);
        Ok(*self.newest.get_or_init(|| n))
    }

    /// Bytes on disk of all files of the segment: core files, part files (ids, text, value and geo indexes,
    /// vectors, ...) and the files of its tables of nested objects, i.e. every `{base}.*` file. Counted once
    /// and cached until a file is added to it ([`Seg::added`]). `listing`: the files of the
    /// segment's directory, when the caller has listed it already.
    pub fn store_bytes(&self, listing: Option<&[String]>) -> u64 {
        let epoch = self.files_added();
        let mut c = self.store_bytes.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((e, n)) = *c {
            if e == epoch {
                return n;
            }
        }
        let Some((dir, name)) = self.base.rsplit_once('/') else {
            return 0;
        };
        // (what could not be looked at is asked for again)
        let mut sure = true;
        let own;
        let list = match listing {
            Some(l) => l,
            None => {
                own = self.storage.list(dir).unwrap_or_else(|_| {
                    sure = false;
                    Vec::new()
                });
                &own
            }
        };
        let lead = format!("{name}.");
        let n = list
            .iter()
            .filter(|f| f.rsplit('/').next().is_some_and(|x| x.starts_with(&lead)))
            .map(|f| {
                let p = if f.contains('/') {
                    f.clone()
                } else {
                    format!("{dir}/{f}")
                };
                self.storage.size(&p).unwrap_or_else(|_| {
                    sure = false;
                    0
                })
            })
            .sum();
        *c = sure.then_some((epoch, n));
        n
    }

    /// How many files were added to the segment since it was opened, its tables of nested objects included.
    fn files_added(&self) -> u64 {
        let below: u64 = self.nested.iter().map(|t| t.seg.files_added()).sum();
        self.added.load(Ordering::Relaxed) + below
    }

    /// Whether [`Seg::store_bytes`] has a valid cached count.
    fn store_bytes_cached(&self) -> bool {
        let epoch = self.files_added();
        matches!(*self.store_bytes.lock().unwrap_or_else(|p| p.into_inner()), Some((e, _)) if e == epoch)
    }

    pub fn view(&self, deletes: &Option<Arc<RoaringBitmap>>) -> SegmentView {
        SegmentView {
            reader: self.reader.clone(),
            deletes: deletes.clone(),
            profile: None,
            par: false,
        }
    }

    /// Notes that a search reads `kinds` of a column, if the segment has it ([`crate::usage`]).
    #[inline]
    pub(crate) fn reads(&self, col: u32, kinds: crate::usage::Kinds) {
        if crate::usage::current().is_some() && self.reader.column_type(col).is_some() {
            self.usage.read(col, kinds);
        }
    }

    /// Doc values column (cached in the segment).
    /// Decoded column: structure cache (own memory quota, LRU, one build per key; ADR-0030).
    pub fn dv(&self, col: u32) -> EsResult<Arc<Dv>> {
        self.reads(col, crate::usage::DOC_VALUES);
        STRUCTS.get_or_build((self.reader.file_id(), 10, col), || {
            if let Some(meta) = self.reader.column(col)? {
                // (codes and, per value of the dictionary, a string of its own)
                let bytes = match &meta.kw {
                    Some(k) => self.rows as usize * 4 + k.dict_count as usize * 56,
                    None => self.rows as usize * 8,
                };
                // (twice as strings: as they are read, and one by one)
                let text = self.reader.dict_text_bytes(&meta)?.saturating_mul(3);
                if bytes + text > 1 << 20 {
                    crate::memgov::check_room(bytes + text, "<fielddata>")?;
                }
            }
            let d = self.decode_col(col)?;
            let w = d.bytes();
            Ok((d, w))
        })
    }

    /// For a keyword column: how many rows hold each code (their first value), and how many rows have a value.
    /// The term statistics of a keyword query read it instead of counting the column on every request.
    pub fn code_counts(&self, col: u32) -> EsResult<Option<Arc<(Vec<u32>, u64)>>> {
        let dv = self.dv(col)?;
        let Dv::K { codes, valid, dict } = &*dv else {
            return Ok(None);
        };
        STRUCTS
            .get_or_build((self.reader.file_id(), 13, col), || {
                let mut n = vec![0u32; dict.len()];
                let mut total = 0u64;
                match valid {
                    None => {
                        codes.iter().for_each(|c| n[*c as usize] += 1);
                        total = codes.len() as u64;
                    }
                    Some(v) => v.iter_ones().for_each(|r| {
                        n[codes[r] as usize] += 1;
                        total += 1;
                    }),
                }
                let w = n.len() * 4 + 16;
                Ok(((n, total), w))
            })
            .map(Some)
    }

    /// The characters of every value of a keyword column's dictionary `dict` as sets
    /// ([`crate::multiterm::letters`]), for fuzzy searches over it.
    pub fn dict_letters(&self, col: u32, dict: &[Arc<str>]) -> EsResult<Arc<crate::multiterm::LetterSets>> {
        STRUCTS.get_or_build((self.reader.file_id(), 18, col), || {
            let sets = crate::multiterm::LetterSets::of(dict.iter().map(|t| &**t), dict.len());
            let w = sets.heap_bytes();
            Ok((sets, w))
        })
    }

    /// Column without putting it into the cache (merge: each column is needed once).
    pub fn dv_uncached(&self, col: u32) -> EsResult<Arc<Dv>> {
        match STRUCTS.get::<Dv>((self.reader.file_id(), 10, col)) {
            Some(d) => Ok(d),
            None => Ok(Arc::new(self.decode_col(col)?)),
        }
    }

    fn decode_col(&self, col: u32) -> EsResult<Dv> {
        let Some(meta) = self.reader.column(col)? else {
            return Ok(Dv::Missing);
        };
        let n = self.rows as usize;
        let br = self.reader.block_rows();
        let mut valid = Bitmap::new(n, true);
        let mut any_null = false;
        let mut mark = |b: usize, v: Option<Bitmap>| {
            if let Some(v) = v {
                any_null = true;
                for i in 0..v.len() {
                    if !v.get(i) {
                        valid.clear(b * br + i);
                    }
                }
            }
        };
        let out = match meta.ty {
            ColType::F64 => {
                let mut vals = Vec::with_capacity(n);
                let mut tmp = Vec::new();
                for b in 0..self.reader.num_blocks() {
                    let blk = self.reader.block(&meta, b)?;
                    blk.decode_f64(&mut tmp)?;
                    vals.extend_from_slice(&tmp);
                    mark(b, blk.validity());
                }
                Dv::F {
                    vals,
                    valid: any_null.then_some(valid),
                }
            }
            ColType::I64 => {
                let mut vals = Vec::with_capacity(n);
                let mut tmp = Vec::new();
                for b in 0..self.reader.num_blocks() {
                    let blk = self.reader.block(&meta, b)?;
                    blk.decode_i64(&mut tmp)?;
                    vals.extend_from_slice(&tmp);
                    mark(b, blk.validity());
                }
                Dv::I {
                    vals,
                    valid: any_null.then_some(valid),
                }
            }
            ColType::Keyword => {
                let (codes, valid) = self.decode_codes(&meta)?;
                let all = self.reader.dict_all(&meta)?;
                let dict: Vec<Arc<str>> = all
                    .iter()
                    .map(|s| Arc::from(String::from_utf8_lossy(s).as_ref()))
                    .collect();
                Dv::K {
                    codes,
                    valid,
                    dict: Arc::new(dict),
                }
            }
        };
        Ok(out)
    }

    /// The codes of a keyword column, and which rows have one (`None`: all).
    fn decode_codes(&self, meta: &rdb_format::segment::ColumnMeta) -> EsResult<(Vec<u32>, Option<Bitmap>)> {
        let n = self.rows as usize;
        let br = self.reader.block_rows();
        let mut codes = Vec::with_capacity(n);
        let mut valid: Option<Bitmap> = None;
        let mut tmp = Vec::new();
        for b in 0..self.reader.num_blocks() {
            let blk = self.reader.block(meta, b)?;
            blk.decode_u32(&mut tmp)?;
            codes.extend_from_slice(&tmp);
            if let Some(v) = blk.validity() {
                let all = valid.get_or_insert_with(|| Bitmap::new(n, true));
                for i in (0..v.len()).filter(|i| !v.get(*i)) {
                    all.clear(b * br + i);
                }
            }
        }
        Ok((codes, valid))
    }

    /// Suffixes of the files the segment consists of (what a copy of the segment has to carry): the core
    /// files, the files of the segment parts (`segparts`), then the same for each table of nested objects.
    /// A file is listed once even when two tables name it.
    pub fn file_suffixes(&self) -> EsResult<Vec<String>> {
        let mut out = self.own_suffixes()?;
        for t in &self.nested {
            for s in t.seg.own_suffixes()? {
                if !out.contains(&s) {
                    out.push(s);
                }
            }
        }
        Ok(out)
    }

    /// What a file of the segment was when it was written, if that was noted.
    pub(crate) fn sum_of(&self, suffix: &str) -> Option<(u64, u32)> {
        let s = self.sums.iter().find(|x| x.0 == suffix)?;
        Some((s.1, s.2))
    }

    /// Suffixes of the files a copy of the segment is made of: those of [`Seg::file_suffixes`], with the pack in the place of
    /// what is in it. (A segment with thousands of columns is a few files on the disk, and stays that on its way.)
    pub fn carried_suffixes(&self) -> EsResult<Vec<String>> {
        let mut out = self.file_suffixes()?;
        let packed: std::collections::HashSet<String> = self.storage.packed(&self.base)?.into_iter().collect();
        if packed.is_empty() {
            return Ok(out);
        }
        // (a file of its own wins over the member of that name)
        let dir = self.base.rsplit_once('/').map_or("", |x| x.0);
        let lead = format!("{}.", self.base);
        let all = self.storage.list(dir)?;
        let own: std::collections::HashSet<&str> = all.iter().filter_map(|f| f.strip_prefix(&lead)).collect();
        out.retain(|s| !packed.contains(s) || own.contains(s.as_str()));
        out.push(rdb_format::pack::EXT.into());
        Ok(out)
    }

    /// The core files and the part files of this segment or table, without its tables.
    pub(crate) fn own_suffixes(&self) -> EsResult<Vec<String>> {
        let mut out: Vec<String> = ["seg", "src", "meta"].iter().map(|s| self.suffix(s)).collect();
        for s in crate::segparts::suffixes(self)? {
            if !out.contains(&s) {
                out.push(s);
            }
        }
        Ok(out)
    }

    /// Suffix (relative to `base`) of a file of this segment: for a table of nested objects with its tag.
    pub(crate) fn suffix(&self, ext: &str) -> String {
        match &self.child {
            None => ext.to_string(),
            Some(c) => format!("{}{ext}", c.tag),
        }
    }

    /// The prefix of the names of the vector files (see `vectors`).
    pub(crate) fn vec_base(&self) -> String {
        format!("{}.{}", self.base, self.suffix(""))
    }

    /// The storage the segment's files are in.
    pub(crate) fn storage(&self) -> &Arc<dyn Storage> {
        &self.storage
    }

    /// The value index of a column (`vix.rs`), opened once and cached in the segment. `None`: the segment has
    /// no index of the column — the column is not covered (`vixpart::covered`), no row of the segment has a
    /// value in it, or the segment was written before value indexes (it gets them when merged); readers fall
    /// back to the column then.
    pub fn vix(&self, col: u32) -> EsResult<Option<Arc<crate::vix::ValueIndex>>> {
        let v = crate::vixpart::open_vix(self, col)?;
        if v.is_some() {
            // (of strings it is what an inverted index is)
            let strings = self.reader.column_type(col) == Some(ColType::Keyword);
            self.reads(
                col,
                if strings {
                    crate::usage::TERMS | crate::usage::POSTINGS
                } else {
                    crate::usage::POINTS
                },
            );
        }
        Ok(v)
    }

    /// What the rings of each `geo_shape` field take in the meta file.
    pub(crate) fn shapes_bytes(&self) -> Vec<(String, u64)> {
        let size = |rows: &Vec<Option<Arc<Vec<Rings>>>>| bincode::serialized_size(rows).unwrap_or(0);
        self.shapes.iter().map(|(f, rows)| (f.clone(), size(rows))).collect()
    }

    /// Suffixes of the `.mv` files of the segment (with the tag of a table of nested objects), by column.
    /// Segments written before these files keep the data in their meta file and have none.
    pub(crate) fn multi_suffixes(&self) -> Vec<String> {
        let mut cols: Vec<u32> = self
            .multi
            .iter()
            .filter(|(_, m)| m.in_file())
            .map(|(c, _)| *c)
            .collect();
        cols.sort_unstable();
        cols.into_iter().map(|c| self.suffix(&format!("mv{c}"))).collect()
    }

    /// The vectors of a `dense_vector` column (`None` — no row of the segment has one), decoded once and
    /// kept in the structure cache.
    pub fn vector_col(&self, col: u32) -> EsResult<Option<Arc<VecCol>>> {
        let Some(dir) = self.vectors.iter().find(|d| d.col == col) else {
            return Ok(None);
        };
        self.usage.read(col, crate::usage::VECTORS);
        STRUCTS
            .get_or_build((self.reader.file_id(), 12, col), || {
                if dir.len > 1 << 20 {
                    crate::memgov::check_room(dir.len as usize, "<vectors>")?;
                }
                let c = crate::vectors::read_col(&*self.storage, &self.vec_base(), dir)?;
                let w = c.bytes();
                Ok((c, w))
            })
            .map(Some)
    }

    /// The vector of one row, alone in a column, straight from the file.
    pub fn vector_of(&self, col: u32, row: u32) -> EsResult<Option<VecCol>> {
        match self.vectors.iter().find(|d| d.col == col) {
            Some(dir) => {
                self.usage.read(col, crate::usage::VECTORS);
                crate::vectors::read_one(&*self.storage, &self.vec_base(), dir, row)
            }
            None => Ok(None),
        }
    }

    /// Whether the vectors of a column are in the structure cache (a segment without them: `true`).
    pub fn vector_col_cached(&self, col: u32) -> bool {
        !self.vectors.iter().any(|d| d.col == col) || STRUCTS.get::<VecCol>((self.reader.file_id(), 12, col)).is_some()
    }

    /// The HNSW graph of a `dense_vector` column (`None` inside — the segment has none for it), read once and
    /// kept in the structure cache.
    pub fn vector_graph(&self, col: u32) -> EsResult<Option<Arc<crate::vectors::VecGraph>>> {
        let Some(dir) = self.vectors.iter().find(|d| d.col == col) else {
            return Ok(None);
        };
        self.usage.read(col, crate::usage::VECTORS);
        let key = (self.reader.file_id(), 14, col);
        if let Some(g) = STRUCTS.get::<crate::vectors::VecGraph>(key) {
            return Ok(Some(g));
        }
        // a graph built after the segment (flush) is cached once its file is there
        if !crate::vectors::graph_expected(dir) {
            return Ok(None);
        }
        if !self.storage.exists(&format!("{}vgr", self.vec_base()))? {
            // meanwhile the segment is scanned on the int8 form of its float vectors (no graph inside)
            return STRUCTS
                .get_or_build((self.reader.file_id(), 15, col), || {
                    let vecs = self.vector_col(col)?;
                    let g = crate::vectors::scan_form(vecs.as_deref());
                    let w = g.bytes();
                    Ok((g, w))
                })
                .map(Some);
        }
        STRUCTS
            .get_or_build(key, || {
                // (built after the flush and still in memory: neither the file nor the vectors are read again)
                if let Some(g) = crate::vectors::take_fresh(&self.vec_base(), col) {
                    let w = g.bytes();
                    return Ok((g, w));
                }
                let vecs = self.vector_col(col)?;
                let g = crate::vectors::read_graph(&*self.storage, &self.vec_base(), col, vecs.as_deref())?;
                let w = g.bytes();
                Ok((g, w))
            })
            .map(|g| {
                // the int8 form the segment was scanned on meanwhile is in the graph's entry now
                STRUCTS.remove((self.reader.file_id(), 15, col));
                Some(g)
            })
    }

    /// The same without putting the vectors into the cache (merge: each field is needed once).
    pub fn vector_col_uncached(&self, col: u32) -> EsResult<Option<Arc<VecCol>>> {
        let Some(dir) = self.vectors.iter().find(|d| d.col == col) else {
            return Ok(None);
        };
        match STRUCTS.get::<VecCol>((self.reader.file_id(), 12, col)) {
            Some(c) => Ok(Some(c)),
            None => Ok(Some(Arc::new(crate::vectors::read_col(
                &*self.storage,
                &self.vec_base(),
                dir,
            )?))),
        }
    }

    /// What the mapping lets be seen of the source of a row; `raw`: the source.
    pub fn seen_of<'a>(&self, raw: &'a [u8]) -> EsResult<std::borrow::Cow<'a, [u8]>> {
        let mapping = self.mapping.0.read().unwrap_or_else(|p| p.into_inner()).clone();
        self.seen_by(&mapping, raw)
    }

    /// As [`Self::seen_of`], by the mapping the caller has: who goes through many rows, on several threads at once, asks
    /// for it once.
    pub fn seen_by<'a>(&self, mapping: &Mapping, raw: &'a [u8]) -> EsResult<std::borrow::Cow<'a, [u8]>> {
        mapping.source.of(raw, self.child.as_deref().map(|c| c.path.as_str()))
    }

    /// The `_source` of a row for who asks for it: without what the mapping leaves out.
    pub fn seen(&self, row: u32) -> EsResult<Arc<[u8]>> {
        let raw = self.source(row)?;
        Ok(match self.seen_of(&raw)? {
            std::borrow::Cow::Borrowed(s) if s.len() == raw.len() => raw,
            s => Arc::from(&*s),
        })
    }

    /// The source of a row as it was written (raw JSON bytes), for the index itself.
    pub fn source(&self, row: u32) -> EsResult<Arc<[u8]>> {
        #[cfg(test)]
        for (base, n) in TEST_SOURCES.lock().unwrap_or_else(|p| p.into_inner()).iter_mut() {
            *n += self.base.starts_with(&**base) as u64;
        }
        let mut memo = None;
        let raw = self.source_in(row, &mut memo)?;
        // vectors kept in the vector file only are put back
        if !self.vectors.is_empty() {
            if let Some(full) = crate::vectors::restore_source(self, row, raw)? {
                return Ok(Arc::from(full));
            }
        }
        Ok(Arc::from(raw))
    }

    /// `_source` of a row borrowed from its decoded block, which `memo` keeps for the next rows: a page of hits
    /// decodes (or looks up in the cache) each block once, and copies nothing. `memo` must be used with this
    /// segment only.
    pub fn source_in<'m>(&self, row: u32, memo: &'m mut Option<(usize, Arc<SrcBlock>)>) -> EsResult<&'m [u8]> {
        // (rows of a page in a segment mostly follow each other: the kept block is tried before the directory
        // is searched)
        let kept = memo
            .as_ref()
            .map(|(b, _)| (*b, self.src.block_rows(*b)))
            .filter(|(_, rows)| rows.contains(&row));
        let (bi, first) = match kept {
            Some((b, rows)) => (b, rows.start),
            None => {
                let bi = self.src.block_of(row);
                (bi, self.src.block_rows(bi).start)
            }
        };
        if !matches!(memo, Some((b, _)) if *b == bi) {
            *memo = Some((bi, self.src_block(bi)?));
        }
        let Some((_, blk)) = memo.as_ref() else { return Ok(&[]) };
        let i = (row - first) as usize;
        let of = blk.offs.get(i).zip(blk.offs.get(i + 1));
        of.and_then(|(s, e)| blk.data.get(*s as usize..*e as usize))
            .ok_or_else(|| {
                EsError::new(
                    500,
                    "corrupt_index_exception",
                    format!("the block {bi} of a [_source] file does not have the row [{row}]"),
                )
            })
    }

    fn src_key(&self, bi: usize) -> CacheKey {
        CacheKey {
            file: self.reader.file_id() ^ 0x5352_4300,
            kind: 9,
            a: bi as u32,
            b: 0,
        }
    }

    /// The `_source` block of a row, if it is not in the cache.
    pub fn cold_source(&self, row: u32) -> Option<usize> {
        let bi = self.src.block_of(row);
        self.cache.get_as::<SrcBlock>(&self.src_key(bi)).is_none().then_some(bi)
    }

    /// The `_source` block of a row, and its bytes when it is decoded: they are told with it, it is not read for that.
    pub fn source_block(&self, row: u32) -> (usize, usize) {
        let bi = self.src.block_of(row);
        (bi, self.src.stored(bi).map_or(0, compress::unwrapped_len))
    }

    /// Decodes a `_source` block into the cache.
    pub fn warm_source(&self, bi: usize) -> EsResult<()> {
        self.src_block(bi).map(|_| ())
    }

    /// A decoded `_source` block (from the cache, or decoded into it).
    fn src_block(&self, bi: usize) -> EsResult<Arc<SrcBlock>> {
        self.usage.read(crate::usage::SOURCE, crate::usage::STORED);
        let key = self.src_key(bi);
        let blk = match self.cache.get_as::<SrcBlock>(&key) {
            Some(b) => b,
            None => {
                let stored = self.src.whole(bi)?;
                // (the offsets are moved past the header: the decoded block is kept whole, without a copy)
                let data = compress::unwrap(stored)?.into_owned();
                let mut r = rdb_codec::Rd::new(&data);
                let cnt = r.u32()? as usize;
                if cnt >= data.len() / 4 {
                    return Err(EsError::new(
                        500,
                        "corrupt_index_exception",
                        format!("the block {bi} of a [_source] file is damaged: it names {cnt} documents"),
                    ));
                }
                let hdr = (4 + (cnt + 1) * 4) as u32;
                let mut offs = Vec::with_capacity(cnt + 1);
                for _ in 0..=cnt {
                    offs.push(r.u32()?.saturating_add(hdr));
                }
                let w = data.len() + offs.len() * 4 + 64;
                let b = Arc::new(SrcBlock { offs, data });
                self.cache.insert(key, b.clone(), w);
                b
            }
        };
        Ok(blk)
    }

    /// String values of field `path` of row `row` from `_source` (None — no such field). `stored`: the field keeps its values
    /// itself (`store: true`), whatever the mapping leaves out of the source.
    /// The values of the row at any of the `paths`; `read`: the source of the row once it is read, as it is seen and as it
    /// is stored.
    pub fn text_values(
        &self,
        paths: &[&str],
        row: u32,
        stored: bool,
        read: &mut [Option<J>; 2],
    ) -> EsResult<Option<Vec<String>>> {
        // the source of a nested object is the object: paths inside it are relative to its own
        let own = |path| match &self.child {
            None => Some(path),
            Some(c) => str::strip_prefix(path, c.path.as_str()).and_then(|p| p.strip_prefix('.')),
        };
        let paths: Vec<&str> = paths.iter().copied().filter_map(own).collect();
        if paths.is_empty() {
            return Ok(None);
        }
        let read = &mut read[usize::from(stored)];
        if read.is_none() {
            let src = if stored { self.source(row)? } else { self.seen(row)? };
            let v = crate::jsonin::from_slice(&src).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
            *read = Some(v);
        }
        let mut out = Vec::new();
        for path in paths {
            let parts: Vec<&str> = path.split('.').collect();
            read.iter().for_each(|v| collect_path(v, &parts, &mut out));
        }
        Ok(if out.is_empty() { None } else { Some(out) })
    }

    /// The keyword columns whose dictionary has chunks of a mebibyte and more: as many values make a chunk, however long
    /// they are.
    fn long_values(&self, mapping: &Mapping) -> &[(u32, LongValues)] {
        const LONG: u64 = 1 << 20;
        self.long_values.get_or_init(|| {
            // (what is cut off at a kilobyte does not come to that)
            let may = |f: &&FieldDef| f.ty.is_keyword_column() && f.longest() > 1024;
            let mut out = Vec::new();
            for f in mapping.fields.values().filter(may) {
                let Ok(Some(meta)) = self.reader.column(f.col) else {
                    continue;
                };
                let widest = self.reader.dict_widest(&meta).unwrap_or(0) as u64;
                if widest >= LONG && !out.iter().any(|(c, _)| *c == f.col) {
                    let stored = self.reader.dict_bytes(&meta).unwrap_or(0) as u64;
                    out.push((f.col, LongValues { widest, stored }));
                }
            }
            out
        })
    }

    /// Text index of a field (built on first access).
    pub fn text_field(&self, f: &FieldDef, reg: &Registry) -> EsResult<Arc<TextField>> {
        let key = (self.reader.file_id(), 11, f.col);
        STRUCTS.get_or_build(key, || {
            let t = match self.load_text(f.col)? {
                Some(t) => t,
                None => {
                    // (the lock of the entry is held here)
                    let _apart = crate::usage::apart();
                    off_pool(|| self.build_text(f, reg))?;
                    self.load_text(f.col)?.ok_or_else(|| {
                        EsError::new(500, "exception", format!("text index of [{}] was not written", f.path))
                    })?
                }
            };
            let w = t.bytes();
            let _ = t.cache_key.set(key);
            let _ = t.usage.set((self.usage.clone(), f.col));
            Ok((t, w))
        })
    }

    /// The postings of a `sparse_vector` field.
    pub fn sparse_col(&self, f: &FieldDef) -> EsResult<Arc<crate::sparse::SparseCol>> {
        use crate::usage::{FREQS, POSTINGS, TERMS};
        self.usage.read(f.col, TERMS | POSTINGS | FREQS);
        STRUCTS.get_or_build((self.reader.file_id(), 19, f.col), || {
            // (the source of a nested object is the object; the lock of the entry is held here)
            let _apart = crate::usage::apart();
            let path = match &self.child {
                None => Some(f.source_path.as_str()),
                Some(c) => f
                    .source_path
                    .strip_prefix(c.path.as_str())
                    .and_then(|p| p.strip_prefix('.')),
            };
            let col = match path {
                // (kept for all requests: one that ran out of time would leave the next one to begin anew, and none would end)
                Some(p) => crate::util::without_end(|| off_pool(|| crate::sparse::SparseCol::build(self, p)))?,
                None => crate::sparse::SparseCol::default(),
            };
            let w = col.bytes();
            Ok((col, w))
        })
    }

    pub(crate) fn text_path(&self, col: u32) -> String {
        seg_file(&self.base, self.child.as_deref(), &format!("tx{col}c"))
    }

    /// Text index from disk (built during a merge or on the first query).
    fn load_text(&self, col: u32) -> EsResult<Option<TextField>> {
        let p = self.text_path(col);
        // (a file that cannot be looked at is not one that is missing)
        if !self.storage.exists(&p)? {
            // (never an empty one in its place: nobody would know that documents are not found)
            if self.src.texts.contains(&col) {
                return Err(EsError::new(
                    500,
                    "corrupt_index_exception",
                    format!("the text index [{p}] is missing, and its texts are not in the [_source] files any more"),
                ));
            }
            return Ok(None);
        }
        // unreadable file (another format version) — the index will be rebuilt, if the texts are still there
        match TextField::open(self.storage.clone(), &p) {
            Err(e) if self.src.kept != Kept::Whole || e.typ != "corrupt_index_exception" => Err(e),
            t => Ok(t.ok()),
        }
    }

    /// Builds the text index of a field from `_source` into its file (values are read a window of rows at a
    /// time; see [`TextField::build_to`]).
    fn build_text(&self, f: &FieldDef, reg: &Registry) -> EsResult<()> {
        let path = self.text_path(f.col);
        if (f.nested.is_some() || self.child.is_some()) && !f.in_scope(self.child.as_deref().map(|c| c.path.as_str())) {
            // the field belongs to another level (a nested object, or the document): no row here has it
            let r = TextField::build_to(f, reg, self.rows, &|_| Ok(None), &self.storage, &path);
            self.added.fetch_add(1, Ordering::Relaxed);
            return r;
        }
        // (with the values other fields copy into this one)
        let get = |r: u32| -> EsResult<Option<Vec<Arc<str>>>> {
            let src = self.source(r)?;
            let v: J = crate::jsonin::from_slice(&src).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
            Ok(text_values_in(self.child.as_deref(), f, &v))
        };
        let r = TextField::build_to(f, reg, self.rows, &get, &self.storage, &path);
        self.added.fetch_add(1, Ordering::Relaxed);
        r
    }

    /// Build and save the text indexes of fields of this level that are not there (without putting them into the cache).
    pub fn prebuild_text(&self, fields: &[FieldDef], reg: &Registry) -> EsResult<()> {
        let mut missing = Vec::new();
        for f in fields {
            // (one that cannot be read is an error where its texts are gone)
            if self.load_text(f.col)?.is_none() {
                missing.push(f.clone());
            }
        }
        if missing.is_empty() {
            return Ok(());
        }
        let r = crate::text::build_fields(
            self.child.as_deref(),
            &missing,
            reg,
            self.rows,
            &|r| self.source(r),
            &self.storage,
            &|f| self.text_path(f.col),
        );
        self.added.fetch_add(1, Ordering::Relaxed);
        r
    }
}

/// Rows per column block of the segments written to `storage` (tests may lower it for their own storage, to
/// exercise multi-block code paths on small data: `TEST_BLOCK_ROWS`).
fn block_rows(storage: &Arc<dyn Storage>) -> u32 {
    #[cfg(test)]
    {
        let key = Arc::as_ptr(storage) as *const () as usize;
        let list = TEST_BLOCK_ROWS.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((_, n)) = list.iter().find(|(k, _)| *k == key) {
            return *n;
        }
    }
    let _ = storage;
    8192
}

/// Test override of the rows per column block: (address of the storage, rows).
#[cfg(test)]
pub(crate) static TEST_BLOCK_ROWS: rdb_common::sync::Mutex<Vec<(usize, u32)>> =
    rdb_common::sync::Mutex::new(Vec::new());

/// The sources read of segments whose files begin so, counted for tests.
#[cfg(test)]
pub(crate) static TEST_SOURCES: Mutex<Vec<(String, u64)>> = Mutex::new(Vec::new());

#[derive(Clone)]
pub struct SegState {
    pub seg: Arc<Seg>,
    pub deletes: Option<Arc<RoaringBitmap>>,
}

impl SegState {
    pub fn live(&self, row: u32) -> bool {
        self.deletes.as_ref().is_none_or(|d| !d.contains(row))
    }
    pub fn live_count(&self) -> u64 {
        self.seg.rows as u64 - self.deletes.as_ref().map_or(0, |d| d.len())
    }
    pub fn view(&self) -> SegmentView {
        self.seg.view(&self.deletes)
    }
}

#[derive(Clone, Default)]
pub struct ShardSnapshot {
    pub segs: Vec<SegState>,
    pub version: u64,
    /// the tables of nested objects of the segments, as one snapshot per nested path (built on first use)
    nested: rdb_common::sync::OnceLock<Vec<(String, Arc<ShardSnapshot>)>>,
}

impl ShardSnapshot {
    /// The bytes on disk of each segment ([`Seg::store_bytes`]), with one look at their directory for those that are
    /// not counted yet.
    pub(crate) fn store_bytes(&self) -> Vec<u64> {
        let dir = |s: &SegState| s.seg.base.rsplit_once('/').map(|(d, _)| d.to_string());
        let new = self.segs.iter().find(|s| !s.seg.store_bytes_cached());
        let listed = new.and_then(|s| Some((dir(s)?, s.seg.storage.list(&dir(s)?).ok()?)));
        let of = |s: &SegState| {
            let here = listed.as_ref().filter(|(d, _)| Some(d) == dir(s).as_ref());
            s.seg.store_bytes(here.map(|(_, files)| &files[..]))
        };
        self.segs.iter().map(of).collect()
    }

    pub fn new(segs: Vec<SegState>, version: u64) -> Self {
        ShardSnapshot {
            segs,
            version,
            nested: rdb_common::sync::OnceLock::new(),
        }
    }

    /// The nested objects of `path` in this snapshot: their tables as the segments of a snapshot (`None` —
    /// no segment has such objects).
    pub fn nested_snap(&self, path: &str) -> Option<&Arc<ShardSnapshot>> {
        self.nested
            .get_or_init(|| {
                let mut by_path: Vec<(String, Vec<SegState>)> = Vec::new();
                for st in &self.segs {
                    for t in &st.seg.nested {
                        let state = SegState {
                            seg: t.seg.clone(),
                            deletes: None,
                        };
                        match by_path.iter_mut().find(|(p, _)| *p == t.dir.path) {
                            Some((_, list)) => list.push(state),
                            None => by_path.push((t.dir.path.clone(), vec![state])),
                        }
                    }
                }
                by_path
                    .into_iter()
                    .map(|(p, segs)| (p, Arc::new(ShardSnapshot::new(segs, self.version))))
                    .collect()
            })
            .iter()
            .find(|(p, _)| p == path)
            .map(|(_, s)| s)
    }

    pub fn docs(&self) -> u64 {
        self.segs.iter().map(|s| s.live_count()).sum()
    }
}

/// Batches of a shard written out at the same time without the lock (a build is partly sequential: several keep
/// the cores busier). Node-wide no more than [`inflight_cap`] are written out at once: a shard whose batches take
/// long does not hold up the writers of the others, and the memory held stays bounded.
const MAX_INFLIGHT: usize = 4;
/// Batches being written out without the lock, all shards of the process, and their bytes (also in
/// [`PENDING_TOTAL`]).
static INFLIGHT_TOTAL: AtomicUsize = AtomicUsize::new(0);
static INFLIGHT_BYTES: AtomicUsize = AtomicUsize::new(0);

/// Batches written out at once node-wide: one per thread of the build pool (at least two per shard of a small
/// index's worth, as before).
fn inflight_cap() -> usize {
    rayon::current_num_threads().max(4)
}

/// Threads of the pool one segment build runs in (`RYNTAR_BUILD_THREADS`).
fn build_threads() -> usize {
    static N: rdb_common::sync::OnceLock<usize> = rdb_common::sync::OnceLock::new();
    *N.get_or_init(|| env_count("RYNTAR_BUILD_THREADS").unwrap_or(3))
}

fn env_count(name: &str) -> Option<usize> {
    std::env::var(name).ok().and_then(|v| v.parse().ok()).filter(|n| *n > 0)
}
/// Runs `f`, which hands work to a thread pool, for a caller that holds a lock. A thread of the search pool that waits
/// for tasks takes other tasks of the pool meanwhile, and one of them may want the same lock: from such a thread `f`
/// runs in a thread and a pool of its own, and the caller only blocks.
/// These threads hold no lock: they may be refused memory as the request is, which the caller, with its lock, is not. And
/// they have the end of the request.
fn off_pool<R: Send>(f: impl FnOnce() -> EsResult<R> + Send) -> EsResult<R> {
    let mode = crate::exec::Mode::current();
    let f = || mode.run(f);
    let on = crate::memgov::is_stoppable();
    let begin = move |_| {
        if on {
            crate::memgov::always_stoppable()
        }
    };
    let run = crate::memgov::along(|| {
        crate::memgov::guarded(|| {
            match rayon::ThreadPoolBuilder::new()
                .num_threads(build_threads())
                .stack_size(rdb_common::thread::STACK)
                .start_handler(begin)
                .build()
            {
                Ok(p) => p.install(f),
                Err(_) => f(),
            }
        })
    });
    rdb_common::thread::scope(|s| match s.spawn(run).join() {
        Ok(r) => r,
        Err(panic) => std::panic::resume_unwind(panic),
    })
}

/// Idle build pools kept for the next builds.
static BUILD_POOLS: Mutex<Vec<rayon::ThreadPool>> = Mutex::new(Vec::new());

/// Runs a segment build in a small thread pool of its own. In a pool shared by the builds (and the merges) a
/// worker that waits for a part of its build takes up parts of other builds meanwhile, and they wait in turn:
/// under a steady bulk stream the first build of a worker stayed under the later ones until the stream paused,
/// its batch held in memory and unpublished all that time.
fn in_build_pool<R: Send>(f: impl FnOnce() -> R + Send) -> R {
    // builds at once (`RYNTAR_BUILD_SLOTS`): each holds the term maps of its text fields in memory
    static SLOTS: rdb_common::sync::OnceLock<(Option<usize>, usize)> = rdb_common::sync::OnceLock::new();
    let (given, by_cores) = *SLOTS.get_or_init(|| {
        let cores = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4);
        // (measured on pmc, 10 cores: 4 builds at once load in 239 s with a peak footprint of 4.4 GB, 6 in
        // 207 s with 5.2 GB, unbounded in 201 s with 8.5 GB)
        (env_count("RYNTAR_BUILD_SLOTS"), (cores * 3).div_ceil(5).max(2))
    });
    let slots = given.unwrap_or(by_cores.min(crate::memgov::sizes().builds));
    {
        let mut running = BUILDS.0.lock().unwrap_or_else(|p| p.into_inner());
        while *running >= slots {
            running = BUILDS.1.wait(running).unwrap_or_else(|p| p.into_inner());
        }
        *running += 1;
    }
    struct Slot;
    impl Drop for Slot {
        fn drop(&mut self) {
            *BUILDS.0.lock().unwrap_or_else(|p| p.into_inner()) -= 1;
            BUILDS.1.notify_one();
        }
    }
    let _slot = Slot;
    let cached = BUILD_POOLS.lock().ok().and_then(|mut p| p.pop());
    let pool = match cached {
        Some(p) => p,
        None => match rayon::ThreadPoolBuilder::new()
            .num_threads(build_threads())
            .thread_name(|i| format!("build-{i}"))
            .stack_size(rdb_common::thread::STACK)
            .build()
        {
            Ok(p) => p,
            // no threads to be had: in the caller's
            Err(_) => return f(),
        },
    };
    let out = pool.install(f);
    if let Ok(mut p) = BUILD_POOLS.lock() {
        p.push(pool);
    }
    out
}
/// Segment builds running now (see `in_build_pool`).
static BUILDS: (Mutex<usize>, rdb_common::sync::Condvar) = (Mutex::new(0), rdb_common::sync::Condvar::new());

/// Another batch of this shard may be written out without the lock now: batches being written out hold memory
/// too, their bytes at most half the indexing buffer budget of the node ([`inflight_bytes_room`]).
fn inflight_room(w: &ShardWrite) -> bool {
    w.holds == 0
        && w.inflight.len() < MAX_INFLIGHT
        && INFLIGHT_TOTAL.load(Ordering::Relaxed) < inflight_cap()
        && inflight_bytes_room(
            INFLIGHT_BYTES.load(Ordering::Relaxed),
            PENDING_BUDGET.load(Ordering::Relaxed),
        )
}

/// Batches of `inflight` bytes being written out leave room for another under a node buffer budget of `budget`:
/// up to half the budget (a build holds a few times its batch's bytes; at twice the budget, the old bound, a
/// geonames load at a 1500 MB limit outgrew its 2.5 GB container). One batch always may.
fn inflight_bytes_room(inflight: usize, budget: usize) -> bool {
    inflight.saturating_mul(2) < budget || inflight == 0
}
/// An index not searched for this long is search-idle (`Index::search_idle`): 30 s, as in Elasticsearch.
const SEARCH_IDLE_MS: u64 = 30_000;
/// How long a write on a single node is in the memory only, whatever `refresh_interval` says.
pub const WRITTEN_OUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Indexing buffers of all shards of the process (estimate) and the node-wide budget for them: above the budget a
/// shard flushes its buffer once it holds at least 4 MiB (many shards × 48 MiB used to exceed the container limit).
pub static PENDING_TOTAL: AtomicUsize = AtomicUsize::new(0);
pub static PENDING_BUDGET: AtomicUsize = AtomicUsize::new(usize::MAX);

/// (Batches being written out are not counted against the budget here: writing out the buffer early does not
/// free them, it only makes small segments; [`inflight_room`] bounds them.)
fn over_pending_budget(w: &ShardWrite) -> bool {
    w.pending_bytes >= w.flush_bytes
        || (w.pending_bytes >= crate::memgov::sizes().flush_min.min(w.flush_bytes)
            && PENDING_TOTAL
                .load(Ordering::Relaxed)
                .saturating_sub(INFLIGHT_BYTES.load(Ordering::Relaxed))
                > PENDING_BUDGET.load(Ordering::Relaxed))
}

/// The buffers and the batches being written out of the whole node are over twice their budget: a writer of a
/// shard with a buffer of its own waits for room to write it out (see `after_insert`), so that a bulk stream
/// faster than the segment builds does not grow the buffers past the budget (it did to about three times it:
/// geonames at a 1500 MB limit held 300-570 MB of buffers against a budget of 150 MB, and the server outgrew
/// its 2.5 GB container).
fn over_node_pending(w: &ShardWrite) -> bool {
    node_pending_over(
        w.pending_bytes,
        w.flush_bytes,
        PENDING_TOTAL.load(Ordering::Relaxed),
        PENDING_BUDGET.load(Ordering::Relaxed),
    )
}

/// [`over_node_pending`] for a shard buffer of `pending` bytes (written out at `flush`), node buffers and batches of
/// `total` bytes and a node budget of `budget`.
fn node_pending_over(pending: usize, flush: usize, total: usize, budget: usize) -> bool {
    pending >= crate::memgov::sizes().flush_min.min(flush) && total / 2 > budget
}

/// The current version of a document: the buffer's record (buffered writes, deletes) or, failing that, the live row
/// with the highest seq_no among the given segments. Rows of documents written over later and not yet marked deleted
/// have lower seq_nos, so they never win.
fn lookup_in<'a>(
    ids: &HashMap<Box<str>, IdEntry>,
    segs: impl Iterator<Item = &'a SegState>,
    id: &str,
) -> Option<IdEntry> {
    if let Some(e) = ids.get(id) {
        return Some(*e);
    }
    let mut best: Option<IdEntry> = None;
    for st in segs {
        if let Some(r) = st.seg.idt.row_of(id) {
            if st.live(r) {
                let (version, seq_no) = st.seg.idt.ver(r);
                if best.is_none_or(|b| seq_no > b.seq_no) {
                    best = Some(IdEntry {
                        version,
                        seq_no,
                        loc: Some(Loc::Seg(st.seg.id, r)),
                    });
                }
            }
        }
    }
    best
}

impl Shard {
    /// The most rows of a merge, by what the last ones had memory for.
    fn fewer_rows(&self) -> u64 {
        let f = *self.fewer.lock().unwrap_or_else(|p| p.into_inner());
        f.filter(|f| std::time::Instant::now() < f.1).map_or(u64::MAX, |f| f.0)
    }

    /// Whether a merge of the shard runs now (index stats: `merges.current`).
    pub(crate) fn written(&self) -> u64 {
        self.written.load(Ordering::Relaxed)
    }

    /// The operations the shard has had: the number the next one gets.
    ///
    /// (While a write holds the shard, which can take long, what it was when this was asked last.)
    pub(crate) fn operations(&self) -> Option<u64> {
        let now = match self.write.try_lock() {
            Ok(w) => w.next_seq,
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner().next_seq,
            Err(std::sync::TryLockError::WouldBlock) => {
                let n = self.operations.load(Ordering::Relaxed);
                return (n > 0).then_some(n);
            }
        };
        self.operations.store(now, Ordering::Relaxed);
        Some(now)
    }

    fn count_write(&self) {
        self.written.fetch_add(1, Ordering::Relaxed);
        rdb_common::metrics::METRICS.documents_written_total.inc();
    }

    pub fn merging_now(&self) -> bool {
        self.merging.is_taken()
    }

    /// [`lookup_in`] over the written-out and the published segments of the shard.
    fn lookup(&self, w: &ShardWrite, id: &str) -> Option<IdEntry> {
        if let Some(e) = w.ids.get(id) {
            return Some(*e);
        }
        let snap = self.snapshot();
        lookup_in(&w.ids, w.flushed.iter().chain(snap.segs.iter()), id)
    }
}

/// The ids of new segments, which are also the names of their files, here and in the object store: later ones are higher,
/// and no two copies of a shard give the same one. They did when they counted on from the segments they had in common:
/// a replica that wrote out its buffer then had another segment under the name of the next one of the primary.
struct SegIds {
    /// the upper bits of the last one: a time in milliseconds, or more than that
    last: AtomicU64,
    /// the lower bits of all of them, drawn once
    copy: u64,
}

impl SegIds {
    const COPY_BITS: u32 = 22;

    fn new() -> SegIds {
        use std::hash::{BuildHasher, Hasher};
        // (its keys come from the system, and are others each time)
        let drawn = std::hash::RandomState::new().build_hasher().finish();
        SegIds {
            last: AtomicU64::new(0),
            copy: drawn >> (64 - Self::COPY_BITS),
        }
    }

    fn next(&self) -> u64 {
        let now = util::now_ms() as u64;
        let after = |last: u64| now.max(last + 1);
        let last = self
            .last
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |l| Some(after(l)));
        after(last.unwrap_or_else(|l| l)) << Self::COPY_BITS | self.copy
    }

    /// Those that follow are higher than `id`.
    fn after(&self, id: u64) {
        self.last.fetch_max(id >> Self::COPY_BITS, Ordering::SeqCst);
    }
}

/// How long the version of a deleted document is remembered: `index.gc_deletes` of Elasticsearch.
const GC_DELETES: std::time::Duration = std::time::Duration::from_secs(60);
/// Deleted documents remembered at most, once published.
const MAX_TOMBS: usize = 500_000;

impl ShardWrite {
    /// Before an operation: the lists it is noted in grow by doubling, so one of very many has to find room for twice all
    /// of them. (Nobody waits here for memory: the lock is what those need that make some.)
    fn may_grow(&self) -> EsResult<()> {
        fn more<T>(len: usize, there: usize) -> usize {
            if len < there {
                return 0;
            }
            2 * len.max(8) * (std::mem::size_of::<T>() + 1)
        }
        let bytes = more::<PendingDoc>(self.pending.len(), self.pending.capacity())
            // (a table is an eighth larger than what goes into it)
            + more::<(Box<str>, IdEntry)>(self.ids.len(), self.ids.capacity()) / 7 * 8
            + more::<(std::time::Instant, u64, Box<str>)>(self.tombs.len(), self.tombs.capacity())
            + more::<(u64, u32)>(self.pending_deletes.len(), self.pending_deletes.capacity())
            + more::<((u64, u32), u64)>(self.replaced_by.len(), self.replaced_by.capacity()) / 7 * 8;
        if bytes > 1 << 20 && !crate::memgov::must() && crate::memgov::left() < bytes {
            return Err(crate::memgov::too_much_held(bytes));
        }
        crate::memgov::granted(bytes);
        Ok(())
    }

    /// Remembers a deleted document.
    fn bury(&mut self, id: &str, version: u64, seq_no: u64) {
        self.ids.insert(
            id.into(),
            IdEntry {
                version,
                seq_no,
                loc: None,
            },
        );
        self.tombs.push_back((std::time::Instant::now(), seq_no, id.into()));
    }

    /// Forgets the documents deleted a while ago, once their deletes are published: a map that only grows would hold
    /// every `_id` ever deleted.
    fn forget_tombs(&mut self) {
        if !self.pending_deletes.is_empty() {
            // (a row whose delete waits would be the document again)
            return;
        }
        // (nothing waits to be published: what was deleted was not there)
        let all = self.pending.is_empty() && self.inflight.is_empty() && self.flushed.is_empty();
        while let Some((at, seq, _)) = self.tombs.front() {
            if (*seq > self.published_seq && !all) || (at.elapsed() < GC_DELETES && self.tombs.len() <= MAX_TOMBS) {
                break;
            }
            if let Some((_, seq, id)) = self.tombs.pop_front() {
                if matches!(self.ids.get(&id), Some(IdEntry { loc: None, seq_no, .. }) if *seq_no == seq) {
                    self.ids.remove(&id);
                }
            }
        }
        if self.tombs.is_empty() && self.tombs.capacity() > 1024 {
            self.tombs.shrink_to_fit();
            self.ids.shrink_to_fit();
        }
    }

    fn sync_pending(&mut self) {
        if self.pending_bytes >= self.accounted {
            PENDING_TOTAL.fetch_add(self.pending_bytes - self.accounted, Ordering::Relaxed);
        } else {
            PENDING_TOTAL.fetch_sub(self.accounted - self.pending_bytes, Ordering::Relaxed);
        }
        self.accounted = self.pending_bytes;
    }
}

impl Drop for ShardWrite {
    fn drop(&mut self) {
        PENDING_TOTAL.fetch_sub(self.accounted, Ordering::Relaxed);
    }
}

/// A document of a bulk request for [`Index::index_docs`].
pub struct NewDoc {
    pub id: String,
    pub source: Arc<[u8]>,
    pub doc: ParsedDoc,
    pub create: bool,
    pub if_seq: Option<(u64, u64)>,
    /// the `_id` was generated for this write: no earlier version can exist, so none is looked up
    pub auto_id: bool,
}

impl NewDoc {
    /// What a document of a bulk takes, beside its text, its values and its `_id`, on the way from the request into the
    /// buffer of its shard: it is put into some lists one after the other, of which the last two grow by doubling.
    pub const HANDED_ON: usize = 5 * std::mem::size_of::<NewDoc>() + 4 * PendingDoc::PLACE + 200;
}

pub struct ShardWrite {
    /// seq_no up to which operations were published by the last refresh, inclusive
    published_seq: u64,
    /// the operations below this number are in the segments of the manifest: the journal is not needed for them
    settled: u64,
    pending: Vec<PendingDoc>,
    /// buffer memory estimate
    pending_bytes: usize,
    /// part of `pending_bytes` already added to PENDING_TOTAL
    accounted: usize,
    /// segments flushed from the buffer but not yet published (become visible on refresh)
    flushed: Vec<SegState>,
    pending_deletes: Vec<(u64, u32)>,
    /// queued deletes of rows whose document was written again: the seq_no of the write that replaced the row.
    /// A refresh that publishes while that write is still buffered keeps the delete back (the document would
    /// vanish from search between the two refreshes otherwise).
    replaced_by: HashMap<(u64, u32), u64>,
    ids: HashMap<Box<str>, IdEntry>,
    /// the deleted documents in `ids`: when, and the seq_no of the delete
    tombs: std::collections::VecDeque<(std::time::Instant, u64, Box<str>)>,
    next_seq: u64,
    dirty: bool,
    /// `Loc::Pending(n)` numbers the buffered documents of the shard: `pending[i]` is `base + i`, and the
    /// numbers below `base` are in the batches being written out (`inflight`)
    base: u32,
    /// batches taken from the buffer and being built into a segment without the lock: (first number, documents,
    /// their share of PENDING_TOTAL)
    inflight: Vec<(u32, Arc<Vec<PendingDoc>>, usize, u64)>,
    /// batches taken from the buffer so far: the last one's serial (the fourth field of `inflight`)
    batches_taken: u64,
    /// batches that could not be written out and went back into the buffer
    build_failures: u64,
    /// those since the last batch that was written, when the last one failed and why
    failing: Option<(u32, std::time::Instant, String)>,
    /// the buffer size at which it is written out (48 MB, less with little memory: `memgov::Sizes::flush`; tests lower it)
    flush_bytes: usize,
    /// repository snapshots waiting for the batches in flight: no new batch is started (`capture_shard`)
    holds: usize,
    /// A manifest of the shard is being written without the lock ([`Index::publish`]). Operations and batches go on; what
    /// changes the published segments, or the lists of what waits to be published other than by adding to them, waits.
    publishing: bool,
}

impl ShardWrite {
    /// Refuses a write while the buffer is full and cannot be written out (a full disk): memory would hold ever more
    /// of what is acknowledged. A write now and then goes through: it tries again. (What is being written out counts as
    /// buffered: it comes back when that fails, and until then every other write would find an empty buffer.)
    fn check_writable(&self) -> EsResult<()> {
        let full = || {
            let taken: usize = self.inflight.iter().map(|b| b.2).sum();
            self.pending_bytes + taken >= self.flush_bytes || over_pending_budget(self)
        };
        match &self.failing {
            Some((n, at, why)) if *n >= 3 && full() && (at.elapsed().as_secs() < 5 || !self.inflight.is_empty()) => {
                Err(EsError::new(
                    429,
                    "cluster_block_exception",
                    format!("the buffer of the shard is full and cannot be written to the disk: {why}"),
                ))
            }
            _ => Ok(()),
        }
    }

    /// The buffered document numbered `n` (see `base`).
    fn pending_doc(&self, n: u32) -> Option<&PendingDoc> {
        if n >= self.base {
            return self.pending.get((n - self.base) as usize);
        }
        self.inflight
            .iter()
            .find(|(start, b, _, _)| n >= *start && ((n - start) as usize) < b.len())
            .map(|(start, b, _, _)| &b[(n - start) as usize])
    }

    /// What [`Index::staged`] notes of the queued deletes until it is done.
    fn staging(&self) -> usize {
        250 * self.pending_deletes.len() + 350 * self.replaced_by.len()
    }

    /// The first operation that is not in a segment yet.
    fn first_waiting(&self) -> u64 {
        let taken = self.inflight.iter().flat_map(|(_, b, _, _)| b.iter());
        let waiting = taken.chain(self.pending.iter());
        waiting.map(|p| p.seq_no).min().unwrap_or(self.next_seq)
    }

    /// The number the next buffered document gets.
    fn next_pending(&self) -> u32 {
        self.base + self.pending.len() as u32
    }
}

pub struct Shard {
    pub id: u32,
    write: Mutex<ShardWrite>,
    /// signalled when a batch written out without the lock is installed
    settled: rdb_common::sync::Condvar,
    /// held while a merge of the shard runs: a forced merge and a background one do not merge the same segments
    /// side by side (one of them would be thrown away, its sources kept on disk until it is)
    merging: rdb_common::sync::Turn,
    /// before when the background ones are not tried again, after one that did not fit into the memory
    merge_pause: Mutex<Option<std::time::Instant>>,
    /// Background merges that failed one after the other.
    merge_fails: std::sync::atomic::AtomicU32,
    /// After a merge there was no memory for: the most rows of the next ones, and until when.
    fewer: Mutex<Option<(u64, std::time::Instant)>>,
    /// operations of clients on this primary since the index was opened
    written: AtomicU64,
    /// what [`Shard::operations`] said last
    operations: AtomicU64,
    /// Operations below this number are in every copy that there will be: a merge may leave out of their sources what nobody
    /// reads. Those from it on a copy may have to take apart again ([`Index::newer_rows`]). In a cluster: what the last
    /// stored manifest has; `u64::MAX` where there are no copies.
    stored: AtomicU64,
    snap: RwLock<Arc<ShardSnapshot>>,
    /// what searches read of its fields
    pub(crate) usage: Arc<crate::usage::Tracker>,
}

/// The size of the journal from which unpublished segments get into the manifest ([`Index::keep_flushed`]).
const KEEP_FROM: u64 = if cfg!(test) { 1 } else { 32 << 20 };
/// A merge that was refused for want of memory filled it before: it is not tried again at once.
const MERGE_AGAIN: std::time::Duration = std::time::Duration::from_secs(20);
/// For how long merges are smaller after one there was no memory for: what took the memory may be gone.
const MERGE_LESS: std::time::Duration = std::time::Duration::from_secs(600);
/// Merges of so many rows are not made smaller.
const MERGE_ALWAYS: u64 = crate::merge_policy::MERGE_FACTOR as u64 * crate::merge_policy::FLOOR_ROWS;
/// The memory those may take: rows with vectors are fewer.
const MERGE_ALWAYS_BYTES: f64 = (32 << 20) as f64;

impl Shard {
    /// The write state once no manifest is being written out without the lock.
    fn lock_unpublishing(&self) -> EsResult<rdb_common::sync::MutexGuard<'_, ShardWrite>> {
        let poisoned = |_| EsError::new(500, "exception", "shard lock");
        let w = self.write.lock().map_err(poisoned)?;
        self.settled.wait_while(w, |w| w.publishing).map_err(poisoned)
    }

    /// The write state once no batch is being written out, and no manifest: what a refresh, a recovery or a replica
    /// operation changes must not race an install.
    fn lock_settled(&self) -> EsResult<rdb_common::sync::MutexGuard<'_, ShardWrite>> {
        let mut w = self
            .write
            .lock()
            .map_err(|_| EsError::new(500, "exception", "shard lock"))?;
        while !w.inflight.is_empty() || w.publishing {
            w = self
                .settled
                .wait(w)
                .map_err(|_| EsError::new(500, "exception", "shard lock"))?;
        }
        Ok(w)
    }

    /// The write state once another batch may be written out (see [`inflight_room`]). Batches of other shards
    /// finish without signalling this one: the wait wakes up now and then to look.
    fn lock_room(&self) -> EsResult<rdb_common::sync::MutexGuard<'_, ShardWrite>> {
        let mut w = self
            .write
            .lock()
            .map_err(|_| EsError::new(500, "exception", "shard lock"))?;
        while !inflight_room(&w) {
            w = self
                .settled
                .wait_timeout(w, std::time::Duration::from_millis(10))
                .map_err(|_| EsError::new(500, "exception", "shard lock"))?
                .0;
        }
        Ok(w)
    }

    pub fn snapshot(&self) -> Arc<ShardSnapshot> {
        match self.snap.read() {
            Ok(s) => s.clone(),
            Err(p) => p.into_inner().clone(),
        }
    }
}

/// The mapping of an index, replaced as a whole. Readers take a snapshot and hold no lock. A search used to hold the
/// read lock while it waited for its tasks in the search pool, and a waiting pool thread takes other tasks: the parse
/// of a bulk's document, which needs the same lock. With a writer queued between the two both waited for ever.
///
/// The number goes up with every change that may alter the answer of a search over the same segments: a part of the
/// keys of cached results. The third counts those of the changes that were a new key of a flattened field and no more.
pub struct MappingCell(Arc<RwLock<Arc<Mapping>>>, AtomicU64, AtomicU64);

impl MappingCell {
    pub fn new(m: Mapping) -> Self {
        MappingCell::restored(m, 0)
    }

    /// The mapping as it is at any time, for the segments of the index.
    fn shared(&self) -> SharedMapping {
        SharedMapping(self.0.clone())
    }

    pub fn generation(&self) -> u64 {
        self.1.load(Ordering::Acquire)
    }

    /// A mapping read from the disk, with the number it was written with.
    fn restored(mut m: Mapping, generation: u64) -> Self {
        m.set_weight();
        MappingCell(
            Arc::new(RwLock::new(Arc::new(m))),
            AtomicU64::new(generation),
            AtomicU64::new(0),
        )
    }

    /// The mapping together with its number (a change moves the number under the write lock).
    pub fn stamped(&self) -> (u64, Arc<Mapping>) {
        let m = self.0.read().unwrap_or_else(|p| p.into_inner());
        (self.generation(), m.clone())
    }

    /// The mapping with its number, and how many keys of flattened fields were added until then.
    fn counted(&self) -> ((u64, u64), Arc<Mapping>) {
        let m = self.0.read().unwrap_or_else(|p| p.into_inner());
        ((self.generation(), self.2.load(Ordering::Acquire)), m.clone())
    }

    pub fn snapshot(&self) -> Arc<Mapping> {
        self.0.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Changes a mapping nobody else has (see [`Index::learner`]): not under the lock, so the change may be ended. It is
    /// lost with the mapping then.
    fn change_own<T>(&self, f: impl FnOnce(&mut Mapping) -> T) -> T {
        let mut m = std::mem::take(&mut *self.0.write().unwrap_or_else(|p| p.into_inner()));
        let r = f(Arc::make_mut(&mut m));
        self.put_own(m);
        r
    }

    pub(crate) fn put_own(&self, m: Arc<Mapping>) {
        *self.0.write().unwrap_or_else(|p| p.into_inner()) = m;
    }

    pub fn write(&self) -> Result<MappingWrite<'_>, rdb_common::sync::PoisonError<MappingWrite<'_>>> {
        match self.0.write() {
            Ok(g) => Ok(MappingWrite(g, &self.1)),
            Err(p) => Err(rdb_common::sync::PoisonError::new(MappingWrite(
                p.into_inner(),
                &self.1,
            ))),
        }
    }
}

/// The mapping of the index a segment is of.
struct SharedMapping(Arc<RwLock<Arc<Mapping>>>);

/// The mapping under its write lock. The first change copies the mapping if a snapshot of it is in use.
pub struct MappingWrite<'a>(rdb_common::sync::RwLockWriteGuard<'a, Arc<Mapping>>, &'a AtomicU64);

impl std::ops::Deref for MappingWrite<'_> {
    type Target = Mapping;
    fn deref(&self) -> &Mapping {
        &self.0
    }
}

impl MappingWrite<'_> {
    /// Puts `m` in place of the mapping, of which no copy is made.
    pub fn replace(&mut self, mut m: Mapping) {
        m.sync_aliases();
        m.set_weight();
        self.1.fetch_add(1, Ordering::AcqRel);
        *self.0 = Arc::new(m);
    }
}

impl std::ops::DerefMut for MappingWrite<'_> {
    fn deref_mut(&mut self) -> &mut Mapping {
        self.1.fetch_add(1, Ordering::AcqRel);
        Arc::make_mut(&mut self.0)
    }
}

pub struct Index {
    pub name: String,
    pub uuid: String,
    /// (replaced as a whole: who writes them down needs no copy)
    pub settings: Arc<RwLock<Arc<Settings>>>,
    pub mapping: MappingCell,
    pub analyzers: Arc<Registry>,
    pub shards: Vec<Shard>,
    seg_ids: SegIds,
    storage: Arc<dyn Storage>,
    cache: Arc<BlockCache>,
    /// Its metrics go with it.
    _series: crate::obs::Series,
    /// Time of the last refresh (for refresh_interval).
    pub last_refresh: Mutex<std::time::Instant>,
    /// when the index was last searched (or created), in milliseconds since the epoch: see `search_idle`
    last_search: AtomicU64,
    /// held by the search that refreshes an idle index: see `note_search`
    waking: rdb_common::sync::Turn,
    /// why the index cannot be used: see `load_local`
    broken: rdb_common::sync::OnceLock<String>,
    /// Its files are being opened, and nobody has said yet that all went well ([`Self::opened`]): what is dropped
    /// meanwhile leaves its files on the disk.
    opening: std::sync::atomic::AtomicBool,
    /// It is deleted: its folder goes with it ([`Self::give_up`]).
    given_up: std::sync::atomic::AtomicBool,
    /// The index has, or has had, a `dense_vector` field with values: `_source` is then looked at for
    /// vectors before it is returned (see `vectors::hit_source`). Never reset.
    pub has_vectors: Arc<std::sync::atomic::AtomicBool>,
    /// The index itself, when it is shared ([`Index::into_shared`]): batches over the buffer budget are then
    /// written out in threads of their own, and the request that filled the buffer does not wait for them.
    this: rdb_common::sync::OnceLock<rdb_common::sync::Weak<Index>>,
    /// The aliases and data streams it is in (`_index` in a query matches them too), kept by [`CatalogWrite::put`].
    names: RwLock<Arc<Vec<String>>>,
    /// the number of the mapping in `{uuid}/mapping.json` (see [`Index::keep_mapping`])
    /// and how many keys of flattened fields it has of those added since the start
    mapping_kept: Mutex<Option<(u64, u64)>>,
    /// the documents that bring new fields, one after another (see [`Index::learn`])
    learning: rdb_common::sync::Turn,
    /// it is a copy that takes the new fields of a document (see [`Index::learner`])
    learns: bool,
    /// on a single node: the writes that are not in segments yet
    journal: rdb_common::sync::OnceLock<crate::journal::Journal>,
    /// when the journal was last synced on its own, and looked at
    journal_seen: Mutex<(std::time::Instant, std::time::Instant)>,
}

/// A file of the storage as a writer of `std`; the error of the storage is kept.
struct Written {
    to: Box<dyn rdb_format::storage::StorageWrite>,
    failed: Option<rdb_common::Error>,
    sum: crc32fast::Hasher,
}

impl Written {
    fn new(to: Box<dyn rdb_format::storage::StorageWrite>) -> Written {
        Written {
            to,
            failed: None,
            sum: crc32fast::Hasher::new(),
        }
    }
}

impl std::io::Write for Written {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        match self.to.write_all(b) {
            Ok(()) => {
                self.sum.update(b);
                Ok(b.len())
            }
            Err(e) => {
                self.failed = Some(e);
                Err(std::io::ErrorKind::Other.into())
            }
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Puts `v` in the place of the file `path`, as JSON. It is written as it is made: this cannot be refused.
pub(crate) fn write_json(storage: &dyn Storage, path: &str, v: &impl serde::Serialize) -> EsResult<()> {
    let tmp = format!("{path}.tmp");
    let mut w = Written::new(storage.create_small(&tmp)?);
    let done = {
        let mut out = std::io::BufWriter::with_capacity(64 << 10, &mut w);
        serde_json::to_writer(&mut out, v)
            .map_err(|e| e.to_string())
            .and_then(|_| std::io::Write::flush(&mut out).map_err(|e| e.to_string()))
    };
    if let Err(why) = done {
        return Err(match w.failed {
            Some(e) => e.into(),
            None => EsError::new(500, "exception", why),
        });
    }
    w.to.finish()?;
    storage.rename(&tmp, path)?;
    Ok(())
}

/// What a new mapping is checked for (an index that exists is opened as it is): its analyzers exist, and no
/// field is indexed with one that is for searches only.
/// The similarities a mapping names are those of the settings, `BM25` and `boolean`; it has one join field at most.
/// (`now`: the mapping before the change. What it has already does not stand in the way of another one.)
pub fn check_similarities(mapping: &Mapping, now: Option<&Mapping>, settings: &Settings) -> EsResult<()> {
    crate::join::check_one(mapping, now)?;
    let mut flat = Default::default();
    crate::mapping::flatten_settings("", &settings.raw, &mut flat);
    let of_settings: std::collections::HashSet<String> = {
        let own = |k: &str| {
            k.strip_prefix("index.")
                .unwrap_or(k)
                .strip_prefix("similarity.")?
                .split('.')
                .next()
                .map(String::from)
        };
        flat.keys().filter_map(|k| own(k)).collect()
    };
    for f in mapping
        .fields
        .values()
        .filter(|f| !matches!(f.ty, FType::DenseVector(_)))
    {
        let Some(s) = f.extra.get("similarity").filter(|s| !s.is_null()) else {
            continue;
        };
        let old = now.and_then(|m| m.fields.get(&f.path)?.extra.get("similarity"));
        if old == Some(s) {
            continue;
        }
        let name = crate::mapping::json_word(s);
        if !matches!(name.as_str(), "BM25" | "boolean") && !of_settings.contains(&name) {
            let of = f.path.rsplit('.').next().unwrap_or_default();
            return Err(crate::mapcheck::failed(EsError::mapper_parsing(format!(
                "Unknown Similarity type [{name}] for field [{of}]"
            ))));
        }
    }
    Ok(())
}

pub fn check_analyzers(mapping: &Mapping, analyzers: &Registry) -> EsResult<()> {
    let for_index = |name: &str| {
        analyzers.get_for_index(name).map_err(|e| {
            if e.typ != "mapper_exception" {
                return e;
            }
            let mut outer = EsError::new(
                400,
                "mapper_parsing_exception",
                format!("Failed to parse mapping: {}", e.reason),
            );
            outer.extra.push(("caused_by".into(), J::Object(e.cause())));
            outer.inner = Some(Box::new(e));
            outer
        })
    };
    for f in mapping.fields.values() {
        match &f.ty {
            FType::Text { analyzer, .. } | FType::SearchAsYouType { analyzer } => {
                for_index(analyzer)?;
                analyzers.get(f.search_analyzer().unwrap_or(analyzer))?;
                if let Some(quoted) = f.extra.get("search_quote_analyzer").and_then(|a| a.as_str()) {
                    if analyzers.get(quoted).is_err() && !crate::memgov::is_acknowledged() {
                        return Err(EsError::illegal(format!(
                            "analyzer [{quoted}] has not been configured in mappings"
                        )));
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// What dynamic templates name has to be there when they are given: a document that brings a field finds out else.
pub fn check_templates<'a>(
    templates: impl Iterator<Item = &'a (String, J)>,
    analyzers: &Registry,
    settings: &Settings,
) -> EsResult<()> {
    fn missing(field: &str, m: &J, analyzers: &Registry, settings: &Settings) -> Option<EsError> {
        for (k, name) in m.as_object()?.iter().filter_map(|(k, v)| Some((k, v.as_str()?))) {
            // (`{name}`: every field has another)
            if name.contains('{') {
                continue;
            }
            match k.as_str() {
                "normalizer" if name != "lowercase" && settings.analysis["normalizer"].get(name).is_none() => {
                    let why = format!("normalizer [{name}] not found for field [{field}]");
                    return Some(EsError::mapper_parsing(why));
                }
                "analyzer" | "search_analyzer" | "search_quote_analyzer" => {
                    if let Err(e) = analyzers.get(name) {
                        return Some(e);
                    }
                }
                _ => {}
            }
        }
        let part = |k: &str| m.get(k).and_then(J::as_object).into_iter().flatten();
        let mut below = part("fields").chain(part("properties"));
        below.find_map(|(k, m)| missing(k, m, analyzers, settings))
    }
    for (name, t) in templates {
        crate::util::in_time();
        if let Some(cause) = missing(name, &t["mapping"], analyzers, settings) {
            return Err(crate::mapcheck::invalid_template(name, t, cause));
        }
    }
    Ok(())
}

/// A batch taken from a shard's buffer to be written out without the lock (see `Index::flush_unlocked`).
struct Batch {
    /// the number of its first document
    start: u32,
    docs: Arc<Vec<PendingDoc>>,
    /// its share of PENDING_TOTAL
    bytes: usize,
    /// the documents that were the live version of their `_id` when it was taken
    live: Vec<usize>,
    /// its number among the batches taken from the shard
    serial: u64,
}

pub enum OpResult {
    Created,
    Updated,
    Deleted,
    NotFound,
    Noop,
}

impl OpResult {
    pub fn name(&self) -> &'static str {
        match self {
            OpResult::Created => "created",
            OpResult::Updated => "updated",
            OpResult::Deleted => "deleted",
            OpResult::NotFound => "not_found",
            OpResult::Noop => "noop",
        }
    }
}

pub struct OpOutcome {
    pub result: OpResult,
    pub version: u64,
    pub seq_no: u64,
}

fn json_f64(v: &J) -> Option<f64> {
    match v {
        J::Number(n) => n.as_f64(),
        J::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

/// Date → epoch milliseconds. ISO-8601 (date, date-time, zone) and epoch_millis are supported.
/// A date of a document that was accepted.
pub fn parse_date(v: &J) -> Option<i64> {
    match v {
        J::Number(n) => n
            .as_i64()
            .or_else(|| n.as_f64().filter(|f| f.abs() < 9.2e18).map(|f| f.floor() as i64)),
        J::String(s) => parse_date_str(s),
        _ => None,
    }
}

/// A date value read by the `format` of its field. The default format takes ISO-8601 and epoch
/// milliseconds; another one takes exactly what it describes.
pub fn parse_date_as(v: &J, format: &str) -> Option<i64> {
    if format == "strict_date_optional_time||epoch_millis" || format.is_empty() {
        return match v {
            // (what an older version took is there to stay)
            _ if crate::memgov::is_acknowledged() => parse_date(v),
            // (a number is read as its text: of four digits it is a year)
            J::Number(n) => match n.as_i64() {
                Some(ms) if !(1000..=9999).contains(&ms.unsigned_abs()) => Some(ms),
                _ => crate::datemath::parse_default(&n.to_string()),
            },
            J::String(s) => crate::datemath::parse_default(s),
            _ => None,
        };
    }
    let formats: Vec<&str> = format.split("||").map(str::trim).collect();
    match v {
        // (a number is read as its text by the first format that takes it: 20241231 by yyyyMMdd)
        J::Number(n) if !crate::memgov::is_acknowledged() => parse_date_as(&J::String(n.to_string()), format),
        J::Number(n) => {
            let x = n
                .as_i64()
                .or_else(|| n.as_f64().filter(|f| f.abs() < 9.2e18).map(|f| f as i64))?;
            if formats.contains(&"epoch_millis") {
                Some(x)
            } else if formats.contains(&"epoch_second") {
                x.checked_mul(1000)
            } else {
                None
            }
        }
        J::String(s) if crate::memgov::is_acknowledged() => {
            let read = date_of_text(s, format);
            read.or_else(|| crate::datemath::parse_as_before(s.trim(), format))
        }
        J::String(s) => date_of_text(s, format),
        _ => None,
    }
}

/// A text of a document by the format of its field.
fn date_of_text(s: &str, format: &str) -> Option<i64> {
    let s = s.trim();
    // date math belongs to queries, not to documents
    if s.starts_with("now") || s.contains("||") {
        return None;
    }
    let opts = crate::datemath::DateOpts {
        format: Some(format.to_string()),
        zone: crate::tz::Zone::UTC,
        now: 0,
        texts: true,
    };
    crate::datemath::resolve(&J::String(s.to_string()), false, &opts).ok()
}

pub fn parse_date_str(s: &str) -> Option<i64> {
    crate::datemath::parse_default(s).or_else(|| match crate::memgov::is_acknowledged() {
        true => parse_date_loosely(s),
        false => None,
    })
}

/// A date as versions before 1.3.2 read it, for the documents they took: whatever came after what they knew was left out.
fn parse_date_loosely(s: &str) -> Option<i64> {
    let s = s.trim();
    if !s.is_ascii() {
        return None; // (the fixed byte offsets below need ASCII; no date format takes other characters)
    }
    if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit() || b == b'-') && !s[1..].contains('-') {
        return s.parse().ok();
    }
    let b = s.as_bytes();
    let num = |a: usize, l: usize| -> Option<i64> { std::str::from_utf8(b.get(a..a + l)?).ok()?.parse().ok() };
    let year = num(0, 4)?;
    let (month, day) = if b.len() >= 7 {
        (num(5, 2)?, if b.len() >= 10 { num(8, 2)? } else { 1 })
    } else {
        (1, 1)
    };
    let (mut h, mut mi, mut sec, mut ms, mut off) = (0i64, 0i64, 0i64, 0i64, 0i64);
    if b.len() > 10 {
        let t = &s[11..];
        let tb = t.as_bytes();
        h = std::str::from_utf8(tb.get(0..2)?).ok()?.parse().ok()?;
        if tb.len() >= 5 {
            mi = std::str::from_utf8(&tb[3..5]).ok()?.parse().ok()?;
        }
        if tb.len() >= 8 && tb[5] == b':' {
            sec = std::str::from_utf8(&tb[6..8]).ok()?.parse().ok()?;
        }
        let mut rest = if tb.len() > 8 { &t[8..] } else { "" };
        if let Some(fr) = rest.strip_prefix('.') {
            let digits: String = fr.chars().take_while(|c| c.is_ascii_digit()).collect();
            let d3 = format!("{:0<3}", &digits[..digits.len().min(3)]);
            ms = d3.parse().ok()?;
            rest = &fr[digits.len()..];
        }
        if rest.starts_with(['+', '-']) && rest.len() >= 6 {
            let sign = if rest.starts_with('-') { -1 } else { 1 };
            let oh: i64 = rest[1..3].parse().ok()?;
            let om: i64 = rest[4..6].parse().ok()?;
            off = sign * (oh * 60 + om);
        }
    }
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let month_days = [31, if leap { 29 } else { 28 }, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    if !(1..=12).contains(&month)
        || !(1..=month_days[(month - 1) as usize]).contains(&day)
        || !(0..24).contains(&h)
        || !(0..60).contains(&mi)
        || !(0..60).contains(&sec)
        || !(-18 * 60..=18 * 60).contains(&off)
    {
        return None;
    }
    // days since the epoch (days_from_civil algorithm)
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe - 719468;
    Some(((days * 24 + h) * 60 + mi - off) * 60_000 + sec * 1000 + ms)
}

type Rings = Vec<Vec<(f64, f64)>>;

/// The parts of a WKT text that is not one of [`crate::esql::wkt_geojson`]: several points, or several shapes.
fn wkt_parts(s: &str, level: usize, close: bool, clockwise: bool) -> Option<Vec<Rings>> {
    let s = s.trim();
    let open = s.find('(')?;
    let inner = s[open..].strip_prefix('(')?.strip_suffix(')')?;
    let mut parts = vec![0];
    let mut deep = 0i32;
    for (i, c) in inner.char_indices() {
        match c {
            '(' => deep += 1,
            ')' => deep -= 1,
            ',' if deep == 0 => parts.push(i + 1),
            _ => {}
        }
    }
    parts.push(inner.len() + 1);
    let of = parts.windows(2).map(|w| inner[w[0]..w[1] - 1].trim());
    let all: Vec<Vec<Rings>> = match s[..open].trim().to_ascii_uppercase().as_str() {
        "MULTIPOINT" => of
            .map(|p| {
                let p = p.strip_prefix('(').and_then(|p| p.strip_suffix(')')).unwrap_or(p);
                parse_shape(&J::String(format!("POINT ({p})")), false, false)
            })
            .collect::<Option<_>>()?,
        "GEOMETRYCOLLECTION" if level < 20 => of
            .map(|p| match crate::esql::wkt_geojson(p, close) {
                Some(g) => parse_shape(&g, close, clockwise),
                None => wkt_parts(p, level + 1, close, clockwise),
            })
            .collect::<Option<_>>()?,
        _ => return None,
    };
    Some(all.concat())
}

/// Whether the index takes `v` for a shape of the field.
pub(crate) fn is_shape(f: &FieldDef, v: &J) -> bool {
    let (close, clockwise) = shape_ways(f);
    parse_shape(v, close, clockwise).is_some()
}

/// What `coerce` and `orientation` of a field of shapes say: see [`parse_shape`].
fn shape_ways(f: &FieldDef) -> (bool, bool) {
    let word = |k: &str| f.extra.get(k).map(crate::mapping::json_word);
    (
        word("coerce").is_some_and(|c| c == "true"),
        word("orientation").is_some_and(|w| is_clockwise(&w)),
    )
}

/// The parts of a shape: polygons, lines ([`crate::geo::line_part`]) and points. An array of shapes is one of all
/// their parts. `close`: a ring of a polygon that is not closed is closed (`coerce`), and not refused.
/// `clockwise`: the outer rings that say nothing of it go that way (`orientation` of the field).
pub fn parse_shape(v: &J, close: bool, clockwise: bool) -> Option<Vec<Rings>> {
    // (a document that was accepted is read as it was then)
    let as_before = crate::memgov::is_acknowledged();
    if let J::String(s) = v {
        return match crate::esql::wkt_geojson(s, close && !as_before) {
            Some(g) => parse_shape(&g, close, clockwise),
            None => wkt_parts(s, 0, close && !as_before, clockwise),
        };
    }
    let all = |of: &J| -> Option<Vec<Rings>> {
        let each: Option<Vec<Vec<Rings>>> = of
            .as_array()?
            .iter()
            .map(|s| parse_shape(s, close, clockwise))
            .collect();
        each.map(|e| e.concat())
    };
    if v.is_array() {
        return all(v);
    }
    let t = v.get("type")?.as_str()?.to_ascii_lowercase();
    let pt = |p: &J| -> Option<(f64, f64)> {
        let a = p.as_array()?;
        // (numbers only, with an altitude at most: a text might also be `NaN`)
        if !as_before && !(a.len() <= 3 && a.iter().all(J::is_number)) {
            return None;
        }
        Some((json_f64(a.first()?)?, json_f64(a.get(1)?)?))
    };
    let ring = |r: &J| -> Option<Vec<(f64, f64)>> { r.as_array()?.iter().map(pt).collect() };
    let left = v
        .get("orientation")
        .and_then(|o| o.as_str())
        .map_or(clockwise, is_clockwise);
    let poly = |p: &J| -> Option<Vec<Rings>> {
        let mut rings: Rings = p.as_array()?.iter().map(ring).collect::<Option<_>>()?;
        if rings.is_empty() || rings.iter().any(Vec::is_empty) {
            return None;
        }
        for r in rings.iter_mut().filter(|_| !as_before) {
            if close && r.first() != r.last() {
                r.push(r[0]);
            }
            if r.len() < 4 || r.first() != r.last() {
                return None;
            }
        }
        Some(crate::geo::polygon(rings, left))
    };
    let c = v.get("coordinates");
    let line = |l: &J| ring(l).filter(|l| as_before || l.len() >= 2).map(crate::geo::line_part);
    // (nothing is a shape only as text)
    let of = if t == "geometrycollection" {
        v.get("geometries")
    } else {
        c
    };
    if !as_before && of?.as_array()?.is_empty() {
        return None;
    }
    Some(match t.as_str() {
        "polygon" => poly(c?)?,
        "multipolygon" => c?.as_array()?.iter().map(poly).collect::<Option<Vec<_>>>()?.concat(),
        "point" => vec![vec![vec![pt(c?)?]]],
        "envelope" => {
            let a = c?.as_array()?;
            let (p1, p2) = (pt(a.first()?)?, pt(a.get(1)?)?);
            // (the top left corner, then the bottom right one)
            if !as_before && (a.len() != 2 || p1.1 < p2.1) {
                return None;
            }
            crate::geo::envelope(p1.0, p1.1, p2.0, p2.1)
        }
        "geometrycollection" => all(v.get("geometries")?)?,
        "linestring" => vec![line(c?).filter(|l| !l.iter().all(Vec::is_empty))?],
        "multipoint" => c?
            .as_array()?
            .iter()
            .map(|q| pt(q).map(|q| vec![vec![q]]))
            .collect::<Option<Vec<_>>>()?,
        // every line a part of its own
        "multilinestring" => c?.as_array()?.iter().map(line).collect::<Option<Vec<_>>>()?,
        _ => return None,
    })
}

/// Whether a field of shapes closes the open rings of its polygons (`coerce`).
pub(crate) fn closes_rings(f: &FieldDef) -> bool {
    shape_ways(f).0
}

fn is_clockwise(orientation: &str) -> bool {
    matches!(orientation.to_ascii_lowercase().as_str(), "left" | "cw" | "clockwise")
}

/// The mapping for the time of one value: under its lock, or without.
enum MappingRead<B> {
    Brief(B),
    Own(Arc<Mapping>),
}

impl<B: std::ops::Deref<Target = Arc<Mapping>>> std::ops::Deref for MappingRead<B> {
    type Target = Mapping;

    fn deref(&self) -> &Mapping {
        match self {
            MappingRead::Brief(m) => m,
            MappingRead::Own(m) => m,
        }
    }
}

/// Index blocks (`index.blocks.*`): (setting, its key, id, description), in the order Elasticsearch reports them. That of
/// a full disk says `TOO_MANY_REQUESTS`, the others `FORBIDDEN`.
const BLOCKS: [(&str, &str, u8, &str); 5] = [
    ("write", "index.blocks.write", 8, "index write (api)"),
    ("read_only", "index.blocks.read_only", 5, "index read-only (api)"),
    (
        "read_only_allow_delete",
        "index.blocks.read_only_allow_delete",
        FULL_DISK,
        "disk usage exceeded flood-stage watermark, index has read-only-allow-delete block; for more information, see \
         https://www.elastic.co/docs/troubleshoot/elasticsearch/fix-watermark-errors?version=9.5",
    ),
    ("metadata", "index.blocks.metadata", 9, "index metadata (api)"),
    ("read", "index.blocks.read", 7, "index read (api)"),
];

/// The id of the block a full disk sets.
const FULL_DISK: u8 = 12;

/// Whether the settings set the block of the key `index.blocks.<name>`.
fn block_set(raw: &J, key: &str) -> bool {
    match raw.get(key) {
        Some(J::Bool(b)) => *b,
        Some(J::String(s)) => s == "true",
        _ => false,
    }
}

/// What a `_forcemerge` asks of each shard.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Forced {
    /// what the merge policy asks for (no parameters, as in Elasticsearch)
    Needed,
    /// at most so many segments (`max_num_segments`)
    To(usize),
    /// segments with many deleted documents are written again (`only_expunge_deletes`)
    Expunge,
}

impl Forced {
    pub fn of(req: &crate::http::Request) -> EsResult<Forced> {
        let expunge = match req.param("only_expunge_deletes") {
            None | Some("false") => false,
            Some("" | "true") => true,
            Some(other) => {
                return Err(EsError::illegal(format!(
                    "Failed to parse value [{other}] as only [true] or [false] are allowed."
                )))
            }
        };
        let max = req.param("max_num_segments").map(|x| {
            x.parse::<i32>().map_err(|_| {
                EsError::illegal(format!(
                    "Failed to parse int parameter [max_num_segments] with value [{x}]"
                ))
            })
        });
        match max.transpose()?.filter(|m| *m != -1) {
            Some(_) if expunge => Err(EsError::new(
                400,
                "action_request_validation_exception",
                "Validation Failed: 1: cannot set only_expunge_deletes and max_num_segments at the same time, those two \
                 parameters are mutually exclusive;",
            )),
            Some(m) if m > 0 => Ok(Forced::To(m as usize)),
            _ if expunge => Ok(Forced::Expunge),
            _ => Ok(Forced::Needed),
        }
    }

    /// As one node asks another (one of before 1.3.2 knows `max` alone).
    pub fn shown(self) -> J {
        match self {
            Forced::Needed => serde_json::json!({"needed": true}),
            Forced::To(max) => serde_json::json!({ "max": max }),
            Forced::Expunge => serde_json::json!({"expunge": true}),
        }
    }

    pub fn read(v: &J) -> Forced {
        match v {
            _ if v["needed"] == J::Bool(true) => Forced::Needed,
            _ if v["expunge"] == J::Bool(true) => Forced::Expunge,
            _ => Forced::To(v["max"].as_u64().unwrap_or(1) as usize),
        }
    }
}

/// A row of a segment with its version and its sequence number.
type NewerRow = (Arc<Seg>, u32, u64, u64);

impl Index {
    /// What `index.query.default_field` names: every field, unless it is set.
    pub(crate) fn default_field_names(&self) -> Vec<String> {
        let set = self
            .settings
            .read()
            .map(|s| s.shown(&self.name, true))
            .unwrap_or(J::Null);
        match &set["index.query.default_field"] {
            J::Array(a) => a.iter().map(crate::query::value_text).collect(),
            J::String(s) => s.split(',').map(|f| f.trim().to_string()).collect(),
            _ => vec!["*".into()],
        }
    }

    /// [`Index::default_field_names`] with their boosts.
    pub(crate) fn default_fields(&self) -> Vec<(String, f32)> {
        let all = self.default_field_names().into_iter();
        // (a boost that is none leaves the field without)
        all.map(|f| crate::query::field_spec(&J::String(f.clone())).unwrap_or((f, 1.0)))
            .collect()
    }

    /// The memory budget of the node, where requests reserve what they materialize (`qmem`).
    pub(crate) fn query_budget(&self) -> Arc<rdb_common::mem::MemoryBudget> {
        self.cache.budget().clone()
    }
}

impl Index {
    /// The `cluster_block_exception` of the set blocks among `names`, if any. (Asked for every document written:
    /// one look at the settings, no allocation unless a block is set.)
    pub fn check_blocks(&self, names: &[&str]) -> EsResult<()> {
        let s = self.settings.read().unwrap_or_else(|p| p.into_inner());
        Self::check_blocks_of(&self.name, names, |key| block_set(&s.raw, key))
    }

    /// The same for an index that is only in the state of the cluster: `is_set` tells of a setting.
    pub(crate) fn check_blocks_of(name: &str, names: &[&str], is_set: impl Fn(&str) -> bool) -> EsResult<()> {
        let set = |n: &&str, key: &str| names.contains(n) && is_set(key);
        if !BLOCKS.iter().any(|(n, key, _, _)| set(n, key)) {
            return Ok(());
        }
        let hit = || BLOCKS.iter().filter(|(n, key, _, _)| set(n, key));
        // (may be tried again only where nothing but the full disk is in the way)
        let status = if hit().all(|b| b.2 == FULL_DISK) { 429 } else { 403 };
        let hit: Vec<String> = hit()
            .map(|(_, _, id, d)| match *id {
                FULL_DISK => format!("TOO_MANY_REQUESTS/{id}/{d}"),
                _ => format!("FORBIDDEN/{id}/{d}"),
            })
            .collect();
        Err(EsError::new(
            status,
            "cluster_block_exception",
            format!("index [{name}] blocked by: [{}];", hit.join(", ")),
        ))
    }

    /// The blocks of the index as the state of the cluster shows them: the number of each, and what it keeps out.
    pub fn blocks_shown(&self) -> serde_json::Map<String, J> {
        let s = self.settings.read().unwrap_or_else(|p| p.into_inner());
        let shown = |id: u8, what: &str, levels: &[&str]| {
            let b = serde_json::json!({"description": what, "retryable": false, "levels": levels});
            (id.to_string(), b)
        };
        let set = BLOCKS.iter().filter(|(_, key, _, _)| block_set(&s.raw, key));
        let set = set.map(|(name, _, id, what)| {
            let levels: &[&str] = match *name {
                "read_only" => &["write", "metadata_write"],
                "read_only_allow_delete" => &["write", "metadata_write"],
                "metadata" => &["metadata_read", "metadata_write"],
                "read" => &["read"],
                _ => &["write"],
            };
            shown(*id, what, levels)
        });
        let closed = s.is_closed().then(|| shown(4, "index closed", &["read", "write"]));
        set.chain(closed).collect()
    }

    /// Whether the index is closed (`_close`): what it has stays, no document is read or written.
    pub fn is_closed(&self) -> bool {
        self.settings.read().unwrap_or_else(|p| p.into_inner()).is_closed()
    }

    /// `open` or `close`, as the listings of indices tell it.
    pub fn state(&self) -> &'static str {
        match self.is_closed() {
            true => "close",
            false => "open",
        }
    }

    /// Writes of documents are refused by a closed index and under a write or read-only block.
    pub fn check_write_block(&self) -> EsResult<()> {
        if self.is_closed() {
            return Err(EsError::index_closed(&self.name, &self.uuid));
        }
        self.check_whole()?;
        self.check_blocks(&["write", "read_only", "read_only_allow_delete"])
    }

    /// Reads of mappings and settings are refused under a metadata block.
    pub fn check_metadata_read_block(&self) -> EsResult<()> {
        self.check_blocks(&["metadata"])
    }

    /// Deleting the index is refused under a read-only or metadata block.
    pub fn check_delete_block(&self) -> EsResult<()> {
        self.check_blocks(&Self::KEEP)
    }

    /// The blocks that keep an index from being deleted.
    pub(crate) const KEEP: [&'static str; 2] = ["read_only", "metadata"];

    /// Changes of a mapping are refused under a read-only or metadata block, and not for a full disk.
    pub fn check_mapping_block(&self) -> EsResult<()> {
        self.check_whole()?;
        self.check_blocks(&Self::KEEP)
    }

    /// Changes of the aliases and of the state (open or closed) are refused under a read-only or metadata block; the one
    /// that a full disk sets does not hold them back.
    pub(crate) fn check_kept(&self) -> EsResult<()> {
        self.check_blocks(&Self::KEEP)
    }

    /// Changes of settings are refused under a read-only or metadata block.
    pub fn check_metadata_block(&self) -> EsResult<()> {
        self.check_whole()?;
        self.check_blocks(&["read_only", "read_only_allow_delete", "metadata"])
    }

    /// Reads the files and synonym sets of the `updateable` filters again: the files of the index with the new ones.
    /// Nothing changes before [`Index::set_analysis_files`].
    pub fn reread_analysis_files(&self, sets: crate::analysis_files::Sets) -> EsResult<crate::analysis_files::Files> {
        let settings = self
            .settings
            .read()
            .map_err(|_| EsError::new(500, "exception", "settings lock"))?
            .clone();
        let newer = crate::analysis_files::collect_updateable(&settings.analysis, sets)?;
        let files = settings.analysis_files.updated(&newer);
        crate::api::guarded_reading(|| Registry::new(&settings.analysis, settings.analysis_version, &files))?;
        Ok(files)
    }

    /// Merges the `body` of a mapping request into the mapping. The new one is built beside the old one, outside of the
    /// lock and as work that may end; `keep` puts it in place, or says that the mapping has changed meanwhile.
    pub fn update_mapping(&self, body: &J, keep: impl Fn(u64, Mapping) -> EsResult<bool>) -> EsResult<()> {
        loop {
            let (generation, copy) = self.updated_mapping(body)?;
            if keep(generation, copy)? {
                return Ok(());
            }
        }
    }

    /// The mapping with the `body` of a mapping request, and the number of the one it was made of.
    pub fn updated_mapping(&self, body: &J) -> EsResult<(u64, Mapping)> {
        let (generation, now) = self.mapping.stamped();
        Ok((generation, self.mapping_over(&now, body)?))
    }

    /// `now`, a mapping of this index, with the `body` of a mapping request.
    pub fn mapping_over(&self, now: &Mapping, body: &J) -> EsResult<Mapping> {
        crate::api::guarded_reading(|| {
            let settings = self
                .settings
                .read()
                .map_err(|_| EsError::new(500, "exception", "settings lock"))?
                .clone();
            let mut copy = now.clone();
            copy.update(body)?;
            copy.resolve(&settings)?;
            check_analyzers(&copy, &self.analyzers)?;
            let new = |t: &(String, J)| !now.dynamic_templates.contains(t);
            check_templates(
                copy.dynamic_templates.iter().filter(|t| new(t)),
                &self.analyzers,
                &settings,
            )?;
            check_similarities(&copy, Some(now), &settings)?;
            crate::nested::check_fields_limit(&copy, &settings)?;
            Ok(copy)
        })
    }

    /// The mappings of several indices with the `body` of a mapping request, each with the number of the one it was made
    /// of: all of them, before the first is changed.
    fn updated_mappings(list: &[Arc<Index>], body: &J) -> EsResult<Vec<(u64, Mapping)>> {
        list.iter().map(|i| i.updated_mapping(body)).collect()
    }

    /// [`Index::put_mapping`] of several indices: one that does not take it, or no memory for all of them, leaves
    /// every one as it was.
    pub fn put_mappings(list: &[Arc<Index>], body: &J) -> EsResult<()> {
        let made = Self::updated_mappings(list, body)?;
        for (i, (generation, new)) in list.iter().zip(made) {
            // (changed by another request meanwhile: once more)
            if !i.adopt(generation, new)? {
                i.put_mapping(body)?;
            }
        }
        Ok(())
    }

    /// [`Index::update_mapping`] of this process alone.
    pub fn put_mapping(&self, body: &J) -> EsResult<()> {
        self.update_mapping(body, |generation, copy| self.adopt(generation, copy))
    }

    /// Changes the settings of all these indices as `v` says, or of none. `only`: of those that have this setting with
    /// this value when it is done.
    pub fn change_settings(list: &[Arc<Index>], v: &J, only: Option<(&str, &str)>) -> EsResult<()> {
        let failed = || EsError::new(500, "exception", "settings lock");
        let changed = |now: &Settings| {
            let mut s = now.clone();
            s.update(v)?;
            Ok::<_, EsError>(Arc::new(s))
        };
        let mut new = Vec::with_capacity(list.len());
        for i in list {
            let now = Arc::clone(&*i.settings.read().map_err(|_| failed())?);
            new.push((i, changed(&now)?, now));
        }
        crate::memgov::commit();
        for (i, s, was) in new {
            let mut now = i.settings.write().map_err(|_| failed())?;
            // (another request may have changed them meanwhile)
            let has = |(k, v): (&str, &str)| now.raw.get(k).is_some_and(|x| crate::mapping::json_word(x) == v);
            if !only.is_none_or(has) {
                continue;
            }
            *now = if Arc::ptr_eq(&now, &was) { s } else { changed(&now)? };
        }
        Ok(())
    }

    /// Builds the analyzers from `files` and keeps them.
    pub fn set_analysis_files(&self, files: crate::analysis_files::Files) -> EsResult<()> {
        let failed = |_| EsError::new(500, "exception", "settings lock");
        loop {
            // (read outside of the write lock: it takes long and much)
            let (analysis, version) = {
                let s = self.settings.read().map_err(|_| failed(()))?;
                (s.analysis.clone(), s.analysis_version)
            };
            // (also after another index has got its own: that one is not taken back)
            let analyzers = crate::api::guarded_reading(|| Registry::new(&analysis, version, &files))?;
            crate::memgov::commit();
            let mut settings = self.settings.write().map_err(|_| failed(()))?;
            // (changed by another request meanwhile: once more)
            if settings.analysis == analysis && settings.analysis_version == version {
                Arc::make_mut(&mut settings).analysis_files = files;
                self.analyzers.replace(analyzers);
                return Ok(());
            }
        }
    }

    /// It is in the catalog: its metrics go when it does. (One that is made for a moment has none of its own.)
    pub fn listed(&self) {
        self._series.listed();
    }

    pub fn new(
        name: &str,
        settings: Settings,
        mut mapping: Mapping,
        storage: Arc<dyn Storage>,
        cache: Arc<BlockCache>,
    ) -> EsResult<Index> {
        mapping.resolve(&settings)?;
        let analyzers = Registry::new(&settings.analysis, settings.analysis_version, &settings.analysis_files)?;
        let series = name.to_string();
        // all mapping analyzers must exist
        for f in mapping.fields.values_mut() {
            if let FType::Text {
                analyzer,
                search_analyzer,
            } = &mut f.ty
            {
                // (an index that is there has to open: a version before took the name from a dynamic template unseen)
                let there = crate::memgov::is_acknowledged();
                match analyzers.get(analyzer) {
                    Err(e) if e.status < 500 && there => {
                        crate::mapping::mended(&f.path, "analyzer", analyzer);
                        *analyzer = "standard".into();
                    }
                    r => drop(r?),
                }
                match search_analyzer.as_ref().map(|s| analyzers.get(s)) {
                    Some(Err(e)) if e.status < 500 && there => {
                        crate::mapping::mended(
                            &f.path,
                            "search_analyzer",
                            search_analyzer.as_deref().unwrap_or_default(),
                        );
                        *search_analyzer = None;
                    }
                    r => drop(r.transpose()?),
                }
            }
        }
        let has_vectors = mapping
            .fields
            .values()
            .any(|f| matches!(f.ty, FType::DenseVector(_)) || crate::sparse::is_sparse(f));
        mapping.vectors_in_source = crate::vectors::kept_in_source(&settings);
        let shards = (0..settings.shards)
            .map(|id| Shard {
                id,
                write: Mutex::new(ShardWrite {
                    published_seq: 0,
                    settled: 0,
                    tombs: Default::default(),
                    pending: Vec::new(),
                    pending_bytes: 0,
                    accounted: 0,
                    flushed: Vec::new(),
                    pending_deletes: Vec::new(),
                    replaced_by: HashMap::new(),
                    batches_taken: 0,
                    build_failures: 0,
                    failing: None,
                    flush_bytes: crate::memgov::sizes().flush,
                    holds: 0,
                    publishing: false,
                    ids: HashMap::new(),
                    next_seq: 0,
                    dirty: false,
                    base: 0,
                    inflight: Vec::new(),
                }),
                settled: rdb_common::sync::Condvar::new(),
                merging: rdb_common::sync::Turn::new(),
                merge_pause: Mutex::new(None),
                merge_fails: Default::default(),
                fewer: Mutex::new(None),
                written: AtomicU64::new(0),
                operations: AtomicU64::new(0),
                stored: AtomicU64::new(u64::MAX),
                snap: RwLock::new(Arc::new(ShardSnapshot::default())),
                usage: Arc::new(crate::usage::Tracker::new()),
            })
            .collect();
        Ok(Index {
            name: name.to_string(),
            uuid: settings.uuid.clone(),
            settings: Arc::new(RwLock::new(Arc::new(settings))),
            mapping: MappingCell::new(mapping),
            analyzers: Arc::new(analyzers),
            shards,
            seg_ids: SegIds::new(),
            storage,
            cache,
            _series: crate::obs::Series::new(series),
            last_refresh: Mutex::new(std::time::Instant::now()),
            last_search: AtomicU64::new(crate::util::now_ms() as u64),
            waking: Default::default(),
            broken: Default::default(),
            opening: Default::default(),
            given_up: Default::default(),
            has_vectors: Arc::new(std::sync::atomic::AtomicBool::new(has_vectors)),
            names: Default::default(),
            mapping_kept: Mutex::new(None),
            this: rdb_common::sync::OnceLock::new(),
            learning: Default::default(),
            learns: false,
            journal: Default::default(),
            journal_seen: Mutex::new((std::time::Instant::now(), std::time::Instant::now())),
        })
    }

    /// This index without its documents and with a mapping of its own, `mapping`: that takes the new fields of a
    /// document parsed with it. Nobody sees them there.
    pub fn learner(&self, mapping: Arc<Mapping>) -> Index {
        Index {
            name: self.name.clone(),
            uuid: self.uuid.clone(),
            settings: self.settings.clone(),
            mapping: MappingCell(Arc::new(RwLock::new(mapping)), AtomicU64::new(0), AtomicU64::new(0)),
            analyzers: self.analyzers.clone(),
            shards: Vec::new(),
            seg_ids: SegIds::new(),
            storage: self.storage.clone(),
            cache: self.cache.clone(),
            // (the metrics are those of the index it stands for)
            _series: crate::obs::Series::new(String::new()),
            last_refresh: Mutex::new(std::time::Instant::now()),
            last_search: AtomicU64::new(0),
            waking: Default::default(),
            broken: Default::default(),
            opening: Default::default(),
            given_up: Default::default(),
            has_vectors: self.has_vectors.clone(),
            names: Default::default(),
            mapping_kept: Mutex::new(None),
            this: rdb_common::sync::OnceLock::new(),
            learning: Default::default(),
            learns: true,
            journal: Default::default(),
            journal_seen: Mutex::new((std::time::Instant::now(), std::time::Instant::now())),
        }
    }

    /// Parses a document that has fields the mapping has not, as of its number `seen`. As in Elasticsearch it gets them
    /// all once the whole document is good, and none of a document that is refused: they are found on a copy, in work
    /// that may be ended, and the copy is then put in place.
    fn learn(&self, root: &serde_json::Map<String, J>, mut seen: u64) -> EsResult<ParsedDoc> {
        let _turn = self.learning.wait_while(|| {
            crate::util::in_time();
            Ok::<_, EsError>(())
        })?;
        loop {
            // (the document before may have brought them)
            if self.mapping.generation() != seen {
                seen = self.mapping.generation();
                match self.parse_root(root) {
                    Err(e) if crate::mapping::is_not_agreed(&e) => {}
                    r => return r,
                }
            }
            let (generation, known) = self.mapping.stamped();
            let copy = self.learner(known.clone());
            let doc = copy.parse_root(root)?;
            let learned = copy.mapping();
            drop(copy);
            if !learned.learned_over(&known) {
                return Ok(doc);
            }
            learned.check_learned(&known)?;
            let mut learned = Arc::try_unwrap(learned).unwrap_or_else(|m| (*m).clone());
            // (as a request that brings these fields: what is refused there would be a mapping that nobody can read)
            learned.resolve(&*self.settings.read().map_err(|_| EsError::illegal("settings"))?)?;
            drop(known);
            // (the fields stay whatever becomes of the document)
            if crate::memgov::apart(|| self.adopt(generation, learned))? {
                return Ok(doc);
            }
        }
    }

    /// Puts `new` in place of the mapping, or says that this is another one than that of the number `generation`.
    fn adopt(&self, generation: u64, new: Mapping) -> EsResult<bool> {
        crate::memgov::commit();
        let mut m = self
            .mapping
            .write()
            .map_err(|_| EsError::new(500, "exception", "mapping lock"))?;
        if self.mapping.generation() != generation {
            return Ok(false);
        }
        m.replace(new);
        Ok(true)
    }

    /// Writes the mapping next to the shards when it has changed. A manifest names segments whose columns the mapping
    /// gives a field to, and the catalog, which has the mapping too, is written later: after a crash in between the
    /// columns would have no field, and the next new field would be given the column of another one.
    fn keep_mapping(&self) -> EsResult<()> {
        self.keep_mapping_for(false)
    }

    /// `journal`: for operations that are to be in the journal only. Who does them again finds the keys of the flattened
    /// fields in the documents, and gives them columns anew: no segment has those of before, as none is named without the
    /// whole mapping. So new keys alone are not written down (any document may have some, and the mapping is large then).
    fn keep_mapping_for(&self, journal: bool) -> EsResult<()> {
        let mut kept = self.mapping_kept.lock().unwrap_or_else(|p| p.into_inner());
        let ((generation, keys), mapping) = self.mapping.counted();
        if kept.is_some_and(|(of, had)| of == generation || journal && generation - of == keys - had) {
            return Ok(());
        }
        #[derive(serde::Serialize)]
        struct Kept<'a> {
            generation: u64,
            mapping: &'a Mapping,
        }
        let mapping = &*mapping;
        write_json(
            &*self.storage,
            &format!("{}/mapping.json", self.uuid),
            &Kept { generation, mapping },
        )?;
        *kept = Some((generation, keys));
        Ok(())
    }

    /// The mapping of an index after a restart: that of the catalog, with its number, or the one written with the
    /// shards when that is the later one.
    pub fn later_mapping(storage: &dyn Storage, uuid: &str, catalog: (u64, Mapping)) -> EsResult<(u64, Mapping)> {
        let path = format!("{uuid}/mapping.json");
        #[derive(serde::Deserialize)]
        struct Kept<M> {
            #[serde(default)]
            generation: u64,
            mapping: M,
        }
        if !storage.exists(&path)? {
            return Ok(catalog);
        }
        // (twice: the two mappings are not there at once)
        let stamp: Kept<serde::de::IgnoredAny> = StoredFile::json(storage, &path)?;
        let Kept { generation, .. } = stamp;
        if generation <= catalog.0 {
            return Ok(catalog);
        }
        drop(catalog);
        Ok((generation, StoredFile::json::<Kept<Mapping>>(storage, &path)?.mapping))
    }

    /// Goes on counting the changes of the mapping where the files on the disk ended.
    pub fn with_generation(mut self, generation: u64) -> Index {
        let mapping = Mapping::clone(&self.mapping.snapshot());
        self.mapping = MappingCell::restored(mapping, generation);
        self
    }

    /// The buffer size at which the shards write their buffer out (tests: small batches).
    #[cfg(test)]
    pub(crate) fn set_flush_bytes(&self, n: usize) {
        for sh in &self.shards {
            sh.write.lock().unwrap().flush_bytes = n;
        }
    }

    /// The index behind an `Arc`, knowing it (see `this`).
    pub fn into_shared(self) -> Arc<Index> {
        let me = Arc::new(self);
        let _ = me.this.set(Arc::downgrade(&me));
        me
    }

    pub fn shard_count(&self) -> u32 {
        self.shards.len() as u32
    }

    /// The mapping as it is now. No lock is held by the caller: see [`MappingCell`].
    pub fn mapping(&self) -> Arc<Mapping> {
        self.mapping.snapshot()
    }

    /// The mapping under its read lock, for the parse of one document: no reference count is touched per key.
    /// Never hold it over work given to a thread pool, nor over an analysis that may take long: a writer that waits
    /// for it lets no search in.
    fn mapping_brief(&self) -> impl std::ops::Deref<Target = Arc<Mapping>> + '_ {
        self.mapping.0.read().unwrap_or_else(|p| p.into_inner())
    }

    pub fn doc_count(&self) -> u64 {
        self.shards.iter().map(|s| s.snapshot().docs()).sum()
    }

    /// Parse `_source` according to the mapping (extending it dynamically if needed).
    pub fn parse_doc(&self, src: &J) -> EsResult<ParsedDoc> {
        let J::Object(root) = src else {
            return Err(EsError::document_parsing(
                "[1:1] failed to parse: root must be an object",
            ));
        };
        crate::memgov::check_search("<bulk>")?;
        // (an error that is raised from below ends here: an analyzer that makes too much)
        crate::api::guarded_reading(|| {
            let seen = self.mapping.generation();
            match self.parse_root(root) {
                // (in a cluster the caller asks the masters for the fields)
                Err(e) if crate::mapping::is_not_agreed(&e) && !self.learns && !crate::mapping::is_fixed() => {
                    self.learn(root, seen)
                }
                r => r,
            }
            .and_then(|mut doc| {
                self.run_scripts(src, &mut doc)?;
                // (what is kept of it is built into a segment by work that cannot be ended, and there it is copied)
                let (most, bytes) = (crate::memgov::GOV.ceiling() / 8, doc.bytes());
                if most != 0 && bytes > most && !crate::memgov::is_acknowledged() {
                    return Err(EsError::document_parsing(format!(
                        "the values of the document take [{bytes}] bytes, more than the limit of [{most}] on this node"
                    )));
                }
                Ok(doc)
            })
        })
    }

    fn parse_root(&self, root: &serde_json::Map<String, J>) -> EsResult<ParsedDoc> {
        match self.parse_known(root)? {
            Some(out) => Ok(out),
            None => self.parse_slow(root),
        }
    }

    /// `parse_doc` for a document that was accepted before: it comes from a segment or from another copy, and a
    /// limit that would refuse it as a new one must not lose it. (Nor may memory that is short right now, where the
    /// caller has no other copy of it: that is up to the caller, see [`crate::memgov::acknowledged`].)
    pub fn parse_stored(&self, src: &J) -> EsResult<ParsedDoc> {
        crate::memgov::accepted(|| self.parse_doc(src))
    }

    /// `parse_doc` key by key, for any mapping. A field that is not in it is an error ([`crate::mapping::not_agreed`]),
    /// but for a [`Index::learner`], which gets it.
    pub(crate) fn parse_slow(&self, root: &serde_json::Map<String, J>) -> EsResult<ParsedDoc> {
        let spelled = crate::fieldnames::spelled_out(&self.mapping(), root)?;
        let root = spelled.as_ref().unwrap_or(root);
        let mut out = ParsedDoc::default();
        let mut state = NestState {
            count: 0,
            root_copies: Vec::new(),
            names: Names::new(),
        };
        self.parse_into("".into(), root, &mut out, None, &mut state)?;
        if !self.mapping_brief().semantic.is_empty() {
            crate::semantic::index(self, root, &mut out, state.count)?;
        }
        // the fields of `include_in_root` objects from deeper levels
        for (path, obj) in std::mem::take(&mut state.root_copies) {
            out.copying = true;
            self.parse_into(path, obj, &mut out, None, &mut state)?;
            out.copying = false;
            out.mixed = true;
        }
        self.finish_doc(&mut out, None)?;
        Ok(out)
    }

    /// The common case of `parse_doc` under one read of the mapping: every key is a mapped field, a mapped
    /// object or a `nested` field without `include_in_parent`/`include_in_root`, and no field has `copy_to`, is
    /// an alias, a range or a vector; the mapping has no flattened fields. `None` — something else was met, and
    /// the document is parsed again by `parse_into`. Bulk indexing runs this on
    /// every core: a read of the mapping lock per key made all of them contend on its counter.
    pub(crate) fn parse_known(&self, root: &serde_json::Map<String, J>) -> EsResult<Option<ParsedDoc>> {
        let mut out = ParsedDoc::default();
        {
            // (the texts are analyzed meanwhile, see `check_analysis`: not under the lock)
            let m = self.mapping();
            if !m.flattened.is_empty() {
                return Ok(None);
            }
            let limit = if m.nested.is_empty() {
                0
            } else {
                crate::nested::objects_limit(&self.settings)
            };
            let mut count = 0u64;
            let mut names = Names::new();
            if !self.known_into(&m, "".into(), root, &mut out, &mut count, limit, &mut names)? {
                return Ok(None);
            }
            // (by the same mapping)
            self.finish_with(&m, &mut out, None)?;
        }
        Ok(Some(out))
    }

    /// The body of `parse_known` for the document or one of its nested objects (`prefix`: its path), in the order
    /// `parse_into` takes the keys and objects in; `false` — something `parse_known` leaves to `parse_into`.
    #[allow(clippy::too_many_arguments)]
    fn known_into(
        &self,
        m: &Mapping,
        prefix: Arc<str>,
        obj: &serde_json::Map<String, J>,
        out: &mut ParsedDoc,
        count: &mut u64,
        limit: u64,
        names: &mut Names,
    ) -> EsResult<bool> {
        let has_disabled = !m.disabled.is_empty();
        let has_nested = !m.nested.is_empty();
        // (keys with a dot may lead into such an object, see `fieldnames`)
        let has_special = has_disabled || has_nested;
        let mut stack = vec![Waiting::at(&prefix, obj)];
        let mut key = String::new();
        // the path of a key below the top: built in one buffer
        let mut deep = String::new();
        while let Some(next) = stack.pop() {
            let prefix = next.path();
            for (k, v) in next.obj {
                if k == crate::doccount::FIELD && prefix.is_empty() {
                    return Ok(false);
                }
                out.dotted |= k.contains('.');
                let path: &str = if prefix.is_empty() {
                    k
                } else {
                    deep.clear();
                    deep.push_str(&prefix);
                    deep.push('.');
                    deep.push_str(k);
                    &deep
                };
                if has_special && k.contains('.') && crate::fieldnames::special_above(m, &prefix, k).is_some() {
                    return Ok(false);
                }
                if has_disabled && m.disabled.contains(path) {
                    if m.is_binary(path) && (v.is_object() || v.is_array() || m.subs(path).next().is_some()) {
                        return Ok(false);
                    }
                    continue;
                }
                if has_nested {
                    if let Some(def) = m.nested.get(path) {
                        if def.include_in_parent || def.include_in_root {
                            return Ok(false);
                        }
                        // as in `index_nested`
                        let items: Vec<&J> = match v {
                            J::Array(a) => a.iter().collect(),
                            x => vec![x],
                        };
                        let name = one_name(names, path);
                        for item in items {
                            let o = match item {
                                J::Null => continue,
                                J::Object(o) => o,
                                _ => return Ok(false),
                            };
                            *count += 1;
                            if *count > limit {
                                return Ok(false);
                            }
                            let mut child = ParsedDoc::default();
                            if !self.known_into(m, name.clone(), o, &mut child, count, limit, names)? {
                                return Ok(false);
                            }
                            self.finish_with(m, &mut child, Some(&name))?;
                            out.hold_child(&mut child)?;
                            out.ignored.append(&mut child.ignored);
                            let source =
                                serde_json::to_vec(item).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
                            out.hold(source.len() + std::mem::size_of::<NestedDoc>())?;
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
                        continue;
                    }
                }
                let Some(f) = m.get(path) else {
                    // (most names are told at a glance to be good; the others are looked at by `parse_into`)
                    let plain = |b: u8| b.is_ascii_alphanumeric();
                    match v {
                        J::Null if k.bytes().next().is_some_and(plain) && !k.contains('.') => continue,
                        J::Object(o) if m.objects.contains(path) => {
                            stack.push(Waiting::below(&prefix, k, o));
                            continue;
                        }
                        _ => return Ok(false),
                    }
                };
                if f.alias_of.is_some()
                    || crate::fieldscript::of(f).is_some()
                    || !f.copy_to.is_empty()
                    || matches!(f.ty, FType::Range(_) | FType::DenseVector(_))
                {
                    return Ok(false);
                }
                // (a multi-field has no name of its own in a document, and few fields are written as objects)
                let object = |v: &J| v.is_object() || matches!(v, J::Array(a) if a.iter().any(|x| x.is_object()));
                if !f.source_path.is_empty() && f.source_path != path
                    || !matches!(f.ty, FType::GeoPoint | FType::GeoShape | FType::Ip)
                        && f.declared.as_deref() != Some("completion")
                        && object(v)
                {
                    return Ok(false);
                }
                let values = values_of(f, v);
                if values.is_empty() {
                    continue;
                }
                key.clear();
                key.push_str(path);
                key.push('.');
                let subs = m
                    .fields
                    .range::<str, _>((std::ops::Bound::Excluded(key.as_str()), std::ops::Bound::Unbounded))
                    .take_while(|(k, _)| k.starts_with(key.as_str()))
                    .map(|(_, s)| s)
                    .filter(|s| s.source_path == path && !s.hidden && s.alias_of.is_none());
                self.index_defs(std::iter::once(f).chain(subs), &values, out)?;
            }
        }
        Ok(true)
    }

    /// Parses the fields of an object into `out`: the document, or (`scope`) the nested object of that path.
    /// An array of objects that is not `nested` is flattened into `out` (`out.mixed`: one column may then
    /// have received values several times).
    fn parse_into<'s>(
        &self,
        prefix: Arc<str>,
        obj: &'s serde_json::Map<String, J>,
        out: &mut ParsedDoc,
        scope: Option<&str>,
        state: &mut NestState<'s>,
    ) -> EsResult<()> {
        let mut stack = vec![Waiting::at(&prefix, obj)];
        // most mappings have none of these: the checks then cost nothing per key
        let has = || {
            let m = self.mapping_brief();
            (!m.disabled.is_empty(), !m.flattened.is_empty(), !m.nested.is_empty())
        };
        let (mut has_disabled, mut has_flattened, mut has_nested) = has();
        let mut learned = false;
        while let Some(next) = stack.pop() {
            let prefix = next.path();
            for (k, v) in next.obj {
                if std::mem::take(&mut learned) {
                    (has_disabled, has_flattened, has_nested) = has();
                }
                if k == crate::semantic::KEY && prefix.is_empty() && !self.mapping_brief().semantic.is_empty() {
                    continue;
                }
                if k == crate::doccount::FIELD && prefix.is_empty() {
                    if !out.copying {
                        self.index_count(v, out)?;
                    }
                    continue;
                }
                path_length(prefix.len() + 1 + k.len())?;
                out.dotted |= k.contains('.');
                let path = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                if has_nested {
                    if self.mapping_brief().nested.contains_key(&path) {
                        if !(has_disabled && self.mapping_brief().disabled.contains(&path)) {
                            self.index_nested(&path, v, out, scope, state, &mut stack)?;
                        }
                        continue;
                    }
                    // a second pass over a nested object takes the fields this level holds too
                    if out.copying && self.mapping_brief().get(&path).is_some_and(|f| !f.in_scope(scope)) {
                        continue;
                    }
                }
                // `enabled: false` and binary fields are kept in `_source` only
                if has_disabled && self.mapping_brief().disabled.contains(&path) {
                    if !crate::memgov::is_acknowledged() {
                        let object = v.is_object() || v.as_array().is_some_and(|a| a.iter().any(J::is_object));
                        if object && self.mapping_brief().is_binary(&path) {
                            let why = "Malformed content, found extra data after parsing: END_OBJECT";
                            return Err(EsError::illegal(why));
                        }
                    }
                    self.index_binary(&path, v, out, scope)?;
                    continue;
                }
                if has_flattened && self.mapping_brief().flattened.contains(&path) {
                    self.index_flattened(&path, v, out)?;
                    continue;
                }
                let known = self.mapping_brief().get(&path).is_some();
                if !known {
                    crate::fieldnames::check(&prefix, k, v)?;
                    if k.contains('.') && self.within_a_field(&prefix, k, &path, v, out)? {
                        continue;
                    }
                    if let J::Object(o) = v {
                        // (another document may have brought the field in the meantime)
                        let mut as_field = self.mapping_brief().get(&path).is_some();
                        let mut as_nested = false;
                        if !as_field && self.new_object(&path) {
                            self.add_dynamic(&path, v)?;
                            learned = true;
                            let m = self.mapping_brief();
                            // a dynamic template may map the object as a field that is written as one
                            as_field = m.get(&path).is_some();
                            as_nested = m.nested.contains_key(&path);
                        }
                        if as_nested {
                            self.index_nested(&path, v, out, scope, state, &mut stack)?;
                        } else if as_field {
                            self.index_new(&path, v, out)?;
                        } else {
                            stack.push(Waiting::below(&prefix, k, o));
                        }
                        continue;
                    }
                    if v.is_null() {
                        continue;
                    }
                    // a concrete value where the mapping has an object
                    // (one that no more than its fields tell of did not always count: a document from then is read again)
                    let is_object = match crate::memgov::is_acknowledged() {
                        true => self.mapping_brief().objects.contains(&path),
                        false => !self.new_object(&path),
                    };
                    if is_object {
                        let concrete = match v {
                            J::Array(a) => a.iter().find(|x| !x.is_null() && !x.is_object()),
                            x if !x.is_object() => Some(x),
                            _ => None,
                        };
                        if let Some(c) = concrete {
                            let named = if v.is_array() { "null" } else { path.as_str() };
                            let mut e = EsError::document_parsing(format!(
                                "[{}] object mapping for [{path}] tried to parse field [{named}] as object, but found a concrete value",
                                crate::error::DOC_POS
                            ));
                            e.doc_at = Some(Box::new((path.clone(), c.clone())));
                            return Err(e);
                        }
                    }
                    let probe = match v {
                        J::Array(a) => a.iter().find(|x| !x.is_null()),
                        x => Some(x),
                    };
                    let Some(probe) = probe else { continue };
                    if let J::Object(o) = probe {
                        let J::Array(items) = v else {
                            stack.push(Waiting::below(&prefix, k, o));
                            continue;
                        };
                        // An array of objects (type `object`, not `nested`) is flattened, as in Elasticsearch:
                        // every leaf field collects its values from all the objects.
                        if self.new_object(&path) {
                            if self.mapping_brief().get(&path).is_none() {
                                self.add_dynamic(&path, probe)?;
                            }
                            learned = true;
                            let (as_field, as_nested) = {
                                let m = self.mapping_brief();
                                (m.get(&path).is_some(), m.nested.contains_key(&path))
                            };
                            if as_field {
                                // mapped by a dynamic template as a field that is written as an object
                                self.index_new(&path, v, out)?;
                                continue;
                            }
                            if as_nested {
                                self.index_nested(&path, v, out, scope, state, &mut stack)?;
                                continue;
                            }
                        }
                        // (one path for all of them)
                        let shared: Arc<str> = path.as_str().into();
                        for item in items {
                            match item {
                                J::Object(o) => stack.push(Waiting::at(&shared, o)),
                                J::Null => {}
                                _ => {
                                    return Err(EsError::document_parsing(format!(
                                        "[1:1] object mapping for [{path}] tried to parse field [{path}] as object, but found a concrete value"
                                    )))
                                }
                            }
                        }
                        out.mixed = true;
                        continue;
                    }
                    if !self.add_dynamic(&path, probe)? {
                        continue; // dynamic: false
                    }
                    learned = true;
                    if self.mapping_brief().is_binary(&path) {
                        self.index_binary(&path, v, out, scope)?;
                        continue;
                    }
                    if self.mapping_brief().flattened.contains(&path) {
                        self.index_flattened(&path, v, out)?;
                        continue;
                    }
                }
                let multi = {
                    let m = self.mapping_brief();
                    let sub = m.get(&path).filter(|f| {
                        !f.source_path.is_empty() && f.source_path != path && !f.hidden && f.alias_of.is_none()
                    });
                    sub.and_then(|f| m.get(&f.source_path).cloned())
                };
                // (a multi-field is written with its field; a name of its own puts an object in the place of that)
                if let Some(f) = multi {
                    let inner = path.strip_prefix(&format!("{}.", f.path)).unwrap_or(&path);
                    let typ = f.declared.clone().unwrap_or_else(|| f.ty.name().to_string());
                    let found = EsError::illegal(format!(
                        "Expected text at {} but found START_OBJECT",
                        crate::error::DOC_START
                    ));
                    return Err(EsError::doc_field(
                        &f.path,
                        &typ,
                        &serde_json::json!({ inner: v }),
                        found,
                    ));
                }
                if let J::Object(o) = v {
                    // an object in place of a declared field (geo_point/geo_shape are parsed below)
                    let (ty, completion) = self
                        .mapping_brief()
                        .get(&path)
                        .map(|f| (Some(f.ty.clone()), f.declared.as_deref() == Some("completion")))
                        .unwrap_or((None, false));
                    let declared = self.mapping_brief().get(&path).and_then(|f| f.declared.clone());
                    // a plain scalar field cannot take an object: its conversion raises the error
                    let scalar = declared.as_deref().is_none_or(|d| {
                        matches!(d, "scaled_float" | "wildcard" | "constant_keyword" | "unsigned_long")
                    }) && ty.as_ref().is_some_and(|t| {
                        t.is_text()
                            || t.is_keyword_column()
                            || t.is_integer()
                            || t.is_float()
                            || matches!(t, FType::Date { .. } | FType::Boolean)
                    });
                    if scalar && ty.as_ref().is_some_and(|t| t.is_text()) {
                        let typ =
                            declared.unwrap_or_else(|| ty.as_ref().map(|t| t.name().to_string()).unwrap_or_default());
                        return Err(EsError::doc_field(
                            &path,
                            &typ,
                            v,
                            EsError::illegal(format!(
                                "Expected text at {} but found START_OBJECT",
                                crate::error::DOC_START
                            )),
                        ));
                    }
                    // (up to 1.5.2 the object given to such a field became fields below it, and a document from then is
                    // read as it was; now the field takes it or refuses it, as every other)
                    if crate::memgov::is_acknowledged()
                        && !completion
                        && !scalar
                        && !matches!(
                            ty,
                            Some(
                                FType::GeoPoint | FType::GeoShape | FType::Ip | FType::Range(_) | FType::DenseVector(_)
                            )
                        )
                    {
                        stack.push(Waiting::below(&prefix, k, o));
                        continue;
                    }
                }
                self.index_value(&path, v, out)?;
            }
        }
        Ok(())
    }

    /// A key with dots that leads into a field (`k.x` where `k` is a value): the field gets the object it stands for,
    /// which most of them refuse. `false`: it leads into none.
    fn within_a_field(&self, prefix: &str, k: &str, path: &str, v: &J, out: &mut ParsedDoc) -> EsResult<bool> {
        if crate::memgov::is_acknowledged() {
            return Ok(false);
        }
        let start = path.len() - k.len();
        debug_assert!(start == 0 || start == prefix.len() + 1);
        let found = {
            let m = self.mapping_brief();
            let mut dots = k.match_indices('.');
            dots.find_map(|(i, _)| m.get(&path[..start + i]).map(|f| (i, f.clone())))
        };
        let Some((dot, f)) = found else { return Ok(false) };
        let field = &path[..start + dot];
        let object = crate::fieldnames::below(k, dot, v.clone());
        let done = match f.alias_of.is_none() && (f.ty.is_text() || f.ty.is_keyword_column()) {
            true => {
                let typ = f.declared.as_deref().unwrap_or(f.ty.name());
                let why = format!("Can't get text on a START_OBJECT at {}", crate::error::DOC_KEY);
                let cause = EsError::new(400, "illegal_state_exception", why);
                Err(EsError::doc_field(field, typ, &object, cause))
            }
            false => self.index_value(field, &object, out),
        };
        // (its place in the text is that of the value)
        done.map(|()| true).map_err(|mut e| {
            if e.doc_at.is_some() {
                e.doc_at = Some(Box::new((path.to_string(), v.clone())));
            }
            e
        })
    }

    /// The spec of the vector field `path`, whose dimensions `set` gives it unless it has some.
    pub(crate) fn first_dims(
        &self,
        path: &str,
        set: impl Fn(&mut FieldDef) -> EsResult<()>,
    ) -> EsResult<Option<crate::vectors::VecSpec>> {
        let spec = |def: Option<&FieldDef>| match def.map(|d| &d.ty) {
            Some(FType::DenseVector(s)) => Some(s.clone()),
            _ => None,
        };
        let known = spec(self.mapping_brief().get(path));
        if known.as_ref().is_none_or(|s| s.dims != 0) {
            return Ok(known);
        }
        self.learn_of(path, |m| {
            if let Some(def) = m.fields.get_mut(path) {
                set(def)?;
            }
            m.sync_aliases();
            Ok(spec(m.get(path)))
        })
    }

    /// The value of the `constant_keyword` field `path` is `value`, unless it has one.
    fn first_constant(&self, path: &str, value: &str) -> EsResult<()> {
        // (what was accepted before stays as it is, and tells nothing: an older version took different values)
        if crate::memgov::is_acknowledged() {
            return Ok(());
        }
        let known = self
            .mapping_brief()
            .get(path)
            .map(|f| (f.col, f.constant.clone().map(|c| *c == *value)));
        match known {
            // (it came while this document was read)
            Some((_, Some(false))) => return Err(crate::mapping::not_agreed(path)),
            None | Some((_, Some(true))) => return Ok(()),
            Some((col, None)) => {
                let has = |s: &SegState| s.seg.reader.column_type(col).is_some();
                if self.shards.iter().any(|s| s.snapshot().segs.iter().any(has)) {
                    return Ok(());
                }
            }
        }
        if !self.learns && !crate::mapping::learns_constants() {
            return Ok(());
        }
        self.learn_of(path, |m| {
            m.set_constant(path, value);
            // (another document may have been the first)
            match m.get(path).and_then(|f| f.constant.as_deref()) {
                Some(c) if c != value => Err(crate::mapping::not_agreed(path)),
                _ => Ok(()),
            }
        })
    }

    /// Changes the mapping by what the first value of the field `path` tells of it.
    fn learn_of<T>(&self, path: &str, give: impl Fn(&mut Mapping) -> EsResult<T>) -> EsResult<T> {
        // (a replica takes what its primary took, and masters before 1.4 do not keep them: then each copy for itself)
        if !self.learns && !crate::mapping::is_fixed_but_quiet() {
            return Err(crate::mapping::not_agreed(path));
        }
        if self.learns {
            return self.change_own(give);
        }
        // (searches and other documents use the mapping meanwhile: it is replaced as a whole, unless it has changed)
        loop {
            let (generation, known) = self.mapping.stamped();
            let mut copy = Mapping::clone(&known);
            drop(known);
            let got = give(&mut copy)?;
            if crate::memgov::apart(|| self.adopt(generation, copy))? {
                return Ok(got);
            }
        }
    }

    /// Changes the mapping of a [`learner`](Index::learner), which nobody else has.
    fn change_own<T>(&self, f: impl FnOnce(&mut Mapping) -> T) -> T {
        assert!(self.learns, "the mapping of an index in use is replaced, not changed");
        self.mapping.change_own(f)
    }

    /// Whether this is a copy that only learns the fields of documents.
    pub(crate) fn learns(&self) -> bool {
        self.learns
    }

    pub(crate) fn has_scripts(&self) -> bool {
        !self.mapping_brief().scripted.is_empty()
    }

    /// Whether `path` is an object the mapping has to be told of.
    fn new_object(&self, path: &str) -> bool {
        self.mapping_brief().new_object(path)
    }

    /// Adds the field of a new value to the mapping, unless there would be more than
    /// `index.mapping.total_fields.limit`. `false`: such values are left out.
    fn add_dynamic(&self, path: &str, probe: &J) -> EsResult<bool> {
        if self.mapping_brief().adds_nothing(path, probe) {
            return Ok(false);
        }
        if !self.learns && crate::mapping::is_fixed_but_quiet() && self.mapping_brief().adds_quiet(path, probe) {
            return Ok(false);
        }
        if !self.learns {
            return Err(crate::mapping::not_agreed(path));
        }
        // (an object is a level of its own)
        let levels = self.settings.read().map_or(20, |s| crate::nested::depth_limit(&s));
        if probe.is_object() {
            crate::mapping::check_levels(&format!("{path}."), levels)?;
        } else {
            crate::mapping::check_levels(path, levels)?;
        }
        let limit = self.settings.read().map(|s| s.total_fields_limit).unwrap_or(1000);
        self.change_own(|m| {
            let count = |m: &Mapping| (m.fields.len(), m.objects.len(), m.disabled.len());
            let (before, nested) = (count(m), m.nested.len());
            let join = |f: &&FieldDef| f.declared.as_deref() == Some("join");
            let had = m.fields.values().find(join).map(|f| f.path.clone());
            let added = m.dynamic_field(path, probe)?;
            if let (true, Some(had)) = (m.fields.get(path).is_some_and(|f| join(&f)), had) {
                if added.is_some() && had != path {
                    return Err(EsError::illegal(format!(
                        "Only one [parent-join] field can be defined per index, got [{path}, {had}]"
                    )));
                }
            }
            // (an object of a template brings fields of its own)
            if added.is_some() {
                let settings = self.settings.read().map_err(|_| EsError::illegal("settings"))?;
                m.resolve_added(path, &settings, &self.analyzers).map_err(|e| {
                    let why = format!("failed to parse: {}", e.reason);
                    let mut outer = EsError::new(400, "document_parsing_exception", why);
                    outer.extra.push(("caused_by".into(), J::Object(e.cause())));
                    outer
                })?;
            }
            // (an index over the limit already, which was lowered, still takes documents without new fields)
            if count(m) != before && m.is_over(limit) {
                return Err(EsError::illegal(format!(
                    "Limit of total fields [{limit}] has been exceeded while adding new fields [1]"
                )));
            }
            if m.nested.len() > nested {
                let settings = self.settings.read().map_err(|_| EsError::illegal("settings"))?;
                crate::nested::check_nested_limits(m, &settings)?;
            }
            Ok(added.is_some())
        })
    }

    /// Completes a parsed document or nested object (`scope`): constants, the order of multiple values.
    pub(crate) fn finish_doc(&self, out: &mut ParsedDoc, scope: Option<&str>) -> EsResult<()> {
        let m = self.mapping_brief();
        self.finish_with(&m, out, scope)
    }

    /// `finish_doc` under a read of the mapping the caller holds.
    fn finish_with(&self, m: &Mapping, out: &mut ParsedDoc, scope: Option<&str>) -> EsResult<()> {
        // a constant_keyword is a value of every document, written or not
        {
            for (path, col, value) in &m.constants {
                // (every document has it, or every nested object of the level the field is at)
                if !(m.nested.is_empty() && scope.is_none()) && !m.get(path).is_some_and(|f| f.in_scope(scope)) {
                    continue;
                }
                // (each of several values has to be that one)
                let mut given = out.vals.iter().chain(&out.extra).filter(|(c, _)| c == col).peekable();
                let none = given.peek().is_none();
                match given.find(|(_, v)| !matches!(v, Val::S(s) if s == value)) {
                    None if none => out.vals.push((*col, Val::S(value.clone()))),
                    None => {}
                    Some(_) if crate::memgov::is_acknowledged() => {}
                    Some((_, got)) => {
                        let shown = match got {
                            Val::S(s) => s.clone(),
                            _ => String::new(),
                        };
                        return Err(EsError::doc_field(
                            path,
                            "constant_keyword",
                            &J::String(shown.clone()),
                            EsError::illegal(format!(
                                "[constant_keyword] field [{path}] only accepts values that are equal to the value defined in the mappings, but got [{shown}]"
                            )),
                        ));
                    }
                }
            }
        }
        if out.mixed || out.dotted && out.repeats() {
            out.regroup()?;
        }
        if out.ranges {
            crate::ranges::split_columns(out);
        }
        Ok(())
    }

    /// The value of a `nested` field: every object becomes a nested object of `out` — a row of the table of
    /// `path` — parsed on its own, so that its fields are matched together. `include_in_parent` and
    /// `include_in_root` parse the object a second time into the enclosing level, as an array of plain
    /// objects is.
    #[cold]
    #[inline(never)]
    fn index_nested<'s>(
        &self,
        path: &str,
        v: &'s J,
        out: &mut ParsedDoc,
        scope: Option<&str>,
        state: &mut NestState<'s>,
        stack: &mut Vec<Waiting<'s>>,
    ) -> EsResult<()> {
        let items: Vec<&'s J> = match v {
            J::Array(a) => a.iter().collect(),
            x => vec![x],
        };
        let name = one_name(&mut state.names, path);
        if out.copying {
            // the level above is taking the fields of this one: its objects are read as plain objects
            for item in items {
                if let J::Object(o) = item {
                    stack.push(Waiting::at(&name, o));
                }
            }
            return Ok(());
        }
        let def = self.mapping_brief().nested.get(path).cloned().unwrap_or_default();
        let limit = crate::nested::objects_limit(&self.settings);
        for item in items {
            let o = match item {
                J::Null => continue,
                J::Object(o) => o,
                _ => {
                    return Err(EsError::document_parsing(format!(
                        "[1:1] object mapping for [{path}] tried to parse field [{path}] as object, but found a concrete value"
                    )))
                }
            };
            state.count += 1;
            if state.count > limit && !crate::memgov::is_acknowledged() {
                return Err(EsError::document_parsing(format!(
                    "[1:1] The number of nested documents has exceeded the allowed limit of [{limit}]. This limit can be set by changing the [index.mapping.nested_objects.limit] index level setting."
                )));
            }
            let mut child = ParsedDoc::default();
            self.parse_into(name.clone(), o, &mut child, Some(path), state)?;
            self.finish_doc(&mut child, Some(path))?;
            out.hold_child(&mut child)?;
            // (`_ignored` is a field of the document)
            out.ignored.append(&mut child.ignored);
            for (target, values) in std::mem::take(&mut child.up_copies) {
                // a `copy_to` out of the object: into this level if the target is here, else further up
                let here = self
                    .mapping_brief()
                    .get(&target)
                    .is_some_and(|t| t.nested.as_deref() == scope);
                if here {
                    self.index_value_from(&target, &values, out, false)?;
                    out.mixed = true;
                } else {
                    out.up_copies.push((target, values));
                }
            }
            let source = serde_json::to_vec(item).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
            out.hold(source.len() + std::mem::size_of::<NestedDoc>())?;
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
            if def.include_in_parent {
                out.copying = true;
                let copied = self.parse_into(name.clone(), o, out, scope, state);
                out.copying = false;
                out.mixed = true;
                copied?;
            }
            if def.include_in_root && !(def.include_in_parent && scope.is_none()) {
                if scope.is_none() {
                    out.copying = true;
                    let copied = self.parse_into(name.clone(), o, out, None, state);
                    out.copying = false;
                    out.mixed = true;
                    copied?;
                } else {
                    state.root_copies.push((name.clone(), o));
                }
            }
        }
        Ok(())
    }

    /// Indexes the value a dynamic template has just made the field `path` for.
    fn index_new(&self, path: &str, v: &J, out: &mut ParsedDoc) -> EsResult<()> {
        if self.mapping_brief().flattened.contains(path) {
            return self.index_flattened(path, v, out);
        }
        self.index_value(path, v, out)
    }

    /// A `flattened` object: every leaf is a keyword value of the field itself and of the hidden field of
    /// its key (`field.key.subkey`), which is created when the key is first seen.
    fn index_flattened(&self, root: &str, v: &J, out: &mut ParsedDoc) -> EsResult<()> {
        let declared = self.mapping_brief().get(root).and_then(|f| f.declared.clone());
        match declared.as_deref() {
            Some("rank_features") => return self.index_rank_features(root, v, out),
            Some("flattened") if !crate::memgov::is_acknowledged() => flattened_objects(root, v)?,
            // (an object that is one value)
            Some("histogram") => {
                self.index_value(root, v, out)?;
                if out.ignored.contains(root) {
                    return Ok(());
                }
                // the pairs of non-zero counts, "value count", in a hidden keyword field
                let nums = |k: &str| -> Vec<f64> {
                    v.get(k)
                        .and_then(|a| a.as_array())
                        .map(|a| a.iter().filter_map(|x| x.as_f64()).collect())
                        .unwrap_or_default()
                };
                let mut sums: Vec<(f64, i64)> = Vec::new();
                for (v, c) in nums("values").into_iter().zip(nums("counts")).filter(|(_, c)| *c > 0.0) {
                    // (a value may be there twice in a row: equal pairs would be one of the keyword field)
                    match sums.last_mut() {
                        Some(last) if last.0 == v => last.1 = last.1.saturating_add(c as i64),
                        _ => sums.push((v, c as i64)),
                    }
                }
                let text = |(v, c): (f64, i64)| J::String(format!("{v:?} {c}"));
                let pairs: Vec<J> = sums.into_iter().map(text).collect();
                let key = format!("{root}#hist");
                if !pairs.is_empty() && self.mapping_brief().get(&key).is_some() {
                    self.index_value(&key, &J::Array(pairs), out)?;
                }
                return Ok(());
            }
            Some(crate::aggmetric::TYPE) => return self.index_aggmetric(root, v, out),
            Some(crate::sparse::TYPE) => {
                crate::sparse::check_value(root, v)?;
                self.has_vectors.store(true, std::sync::atomic::Ordering::Relaxed);
                return self.index_value(root, &J::String(String::new()), out);
            }
            Some(crate::semantic::TYPE) => {
                crate::semantic::check_value(root, v)?;
                return self.index_value(root, v, out);
            }
            Some("percolator") => {
                // the query is kept in `_source`; one value marks the document for `exists`
                crate::painless::from_client(v)?;
                let col = self.mapping_brief().get(root).map(|f| f.col);
                let all = v.as_array().map_or(std::slice::from_ref(v), |a| a);
                for v in all {
                    crate::percolate::check_query(self, root, v)?;
                    if out.vals.iter().any(|(c, _)| Some(*c) == col) {
                        // (one that is stored already stays)
                        if crate::memgov::is_acknowledged() {
                            continue;
                        }
                        return Err(crate::percolate::second_query(root, v));
                    }
                    self.index_value(root, &J::String(String::new()), out)?;
                }
                return Ok(());
            }
            Some("join") => {
                let def = self.mapping_brief().get(root).cloned();
                if let Some(def) = def {
                    let Some((name, parent)) = crate::join::values(&def, v)? else {
                        return Ok(());
                    };
                    self.index_value(root, &J::String(name), out)?;
                    if let Some((field, id)) = parent {
                        self.index_value(&field, &J::String(id), out)?;
                    }
                }
                return Ok(());
            }
            _ => {}
        }
        // values per key (each key kept once), and all of them together for the field itself
        type ByKey = crate::btree::BTreeMap<String, Vec<J>>;
        struct Leaves {
            /// the path of the object at hand, one buffer for all levels
            path: String,
            by_key: ByKey,
            all: Vec<J>,
            /// keys a document may have: as many as the index
            most: usize,
            depth: usize,
            deepest: usize,
            above: usize,
            null: Option<J>,
        }
        impl Leaves {
            fn take(&mut self, root: &str, v: &J, out: &mut ParsedDoc) -> EsResult<()> {
                match v {
                    J::Object(o) => {
                        if self.depth == self.deepest && !crate::memgov::is_acknowledged() {
                            return Err(EsError::illegal(format!(
                                "The provided [flattened] field [{root}] exceeds the maximum depth limit of [{}].",
                                self.deepest
                            )));
                        }
                        self.depth += 1;
                        let up = self.path.len();
                        for (k, x) in o {
                            if k.contains('\0') && !crate::memgov::is_acknowledged() {
                                return Err(EsError::illegal(format!("Keys in [flattened] fields cannot contain the reserved character \\0. Offending key: [{k}].")));
                            }
                            flattened_length(root, up + 1 + k.len() - root.len().min(up))?;
                            self.path.push('.');
                            self.path.push_str(k);
                            self.take(root, x, out)?;
                            self.path.truncate(up);
                        }
                        self.depth -= 1;
                    }
                    J::Array(a) => a.iter().try_for_each(|x| self.take(root, x, out))?,
                    J::Null => {
                        if let Some(n) = self.null.clone().filter(|_| self.depth > 0) {
                            self.take(root, &n, out)?;
                        }
                    }
                    J::String(s) if s.len() > self.above && s.encode_utf16().count() > self.above => {}
                    other => {
                        // (the key and its value are one term)
                        let n = other.as_str().map_or_else(|| other.to_string().len(), str::len);
                        flattened_length(root, self.path.len().saturating_sub(root.len()) + n)?;
                        const ONE: usize = std::mem::size_of::<J>();
                        out.hold(2 * (ONE + crate::util::json_heap(other)))?;
                        self.all.push(other.clone());
                        match self.by_key.get_mut(&self.path) {
                            Some(values) => values.push(other.clone()),
                            None => {
                                if self.by_key.len() > self.most && !crate::memgov::is_acknowledged() {
                                    return Err(too_many_flattened(&self.path));
                                }
                                out.hold(self.path.len() + 4 * ONE)?;
                                self.by_key.insert(self.path.clone(), vec![other.clone()]);
                            }
                        }
                    }
                }
                Ok(())
            }
        }
        let options = self.mapping_brief().get(root).cloned();
        let number = |k: &str| Some(options.as_ref()?.extra.get(k)?.as_u64()? as usize);
        let mut found = Leaves {
            path: root.to_string(),
            by_key: ByKey::new(),
            all: Vec::new(),
            most: self.most_flattened(),
            depth: 0,
            deepest: number("depth_limit").unwrap_or(20),
            above: options.as_ref().map_or(usize::MAX, |f| f.longest()),
            null: options.as_ref().and_then(|f| f.null_value.clone()),
        };
        found.take(root, v, out)?;
        let (by_key, all) = (found.by_key, found.all);
        if all.is_empty() {
            return Ok(());
        }
        self.flattened_room(by_key.keys().filter(|k| *k != root).map(|k| k.as_str()))?;
        for (key, values) in by_key {
            if key != root {
                if self.mapping_brief().get(&key).is_none() {
                    self.add_flattened_key(&key, root)?;
                }
                self.index_value(&key, &J::Array(values), out)?;
            }
        }
        out.mixed = true;
        self.index_value(root, &J::Array(all), out)
    }

    /// Whether the mapping has room for those of `keys` (paths of flattened keys) it does not know: they stay in it.
    fn flattened_room<'k>(&self, keys: impl Iterator<Item = &'k str>) -> EsResult<()> {
        let m = self.mapping_brief();
        let (mut new, mut last) = (0, "");
        for k in keys.filter(|k| m.get(k).is_none()) {
            new += k.len();
            last = k;
        }
        if new == 0 || crate::memgov::is_acknowledged() {
            return Ok(());
        }
        let known = m.hidden_bytes();
        let most = crate::mapping::most_path_bytes();
        if known + new > most {
            return Err(EsError::illegal(format!(
                "Limit of [{most}] bytes for the distinct keys of flattened and rank_features fields has been exceeded while adding [{}]",
                crate::util::shortened(last)
            )));
        }
        Ok(())
    }

    /// A `rank_features` object: each key is a feature, a hidden `rank_feature` field (`field.key`); the
    /// field itself holds nothing.
    fn index_rank_features(&self, root: &str, v: &J, out: &mut ParsedDoc) -> EsResult<()> {
        let fail_at = |why: String, path: &str, at: &J| {
            let mut e = EsError::document_parsing(format!("[{}] failed to parse: {why}", crate::error::DOC_POS));
            e.extra
                .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
            e.doc_at = Some(Box::new((path.to_string(), at.clone())));
            e
        };
        let fail = |why: String| fail_at(why, root, v);
        let o = match v {
            J::Object(o) => {
                if let Some(f) = self.mapping_brief().get(root).filter(|f| !f.copy_to.is_empty()) {
                    if !crate::memgov::is_acknowledged() {
                        return Err(no_copy(f, v));
                    }
                }
                o
            }
            J::Null if crate::memgov::is_acknowledged() => return Ok(()),
            // (the objects of an array are one: see `HeldOnce` for a feature that is in two of them)
            J::Array(l) if !crate::memgov::is_acknowledged() => {
                for x in l {
                    crate::util::paced(1);
                    self.index_rank_features(root, x, out)?;
                }
                return Ok(());
            }
            other => {
                return Err(fail(format!(
                    "[rank_features] fields must be json objects, expected a START_OBJECT but got: {}",
                    crate::vectors::token_name(other)
                )));
            }
        };
        let keys: Vec<String> = {
            out.hold(o.iter().map(|(k, _)| root.len() + k.len() + 32).sum())?;
            o.keys().map(|k| format!("{root}.{k}")).collect()
        };
        self.flattened_room(keys.iter().map(|k| k.as_str()))?;
        for ((k, x), key) in o.iter().zip(keys) {
            if k.contains('.') && !crate::memgov::is_acknowledged() {
                return Err(fail(format!(
                    "[rank_features] fields do not support dots in feature names but found [{k}]"
                )));
            }
            if x.is_null() {
                continue;
            }
            if !x.is_number() && !x.is_string() {
                return Err(fail(format!(
                    "[rank_features] fields take hashes that map a feature to a strictly positive float, but got unexpected token {}",
                    crate::vectors::token_name(x)
                )));
            }
            let value = x
                .as_f64()
                .or_else(|| x.as_str().and_then(|t| t.parse().ok()))
                .unwrap_or(f64::NAN);
            if let Some(why) = no_feature_value(value as f32, k, root) {
                return Err(fail_at(why, &format!("{root}.{k}"), x));
            }
            if self.mapping_brief().get(&key).is_none() {
                self.add_flattened_key(&key, root)?;
            }
            self.index_value(&key, x, out)?;
        }
        Ok(())
    }

    /// Fields an index may have with the keys of its flattened fields.
    fn most_flattened(&self) -> usize {
        let fields = self.settings.read().map(|s| s.total_fields_limit).unwrap_or(1000);
        fields.saturating_add(MAX_FLATTENED_KEYS)
    }

    /// Adds the hidden field of a `flattened` / `rank_features` key. These fields do not count against
    /// `index.mapping.total_fields.limit` (as in ES), but they live in the mapping here, so their number is capped
    /// to keep documents with random keys from growing it without bound.
    fn add_flattened_key(&self, key: &str, root: &str) -> EsResult<()> {
        let most = self.most_flattened();
        {
            let m = self.mapping_brief();
            if m.get(key).is_some() {
                return Ok(());
            }
            if m.fields.len() >= most {
                return Err(too_many_flattened(key));
            }
        }
        if self.learns {
            return self.change_own(|m| m.flattened_key(key, root));
        }
        if crate::mapping::is_fixed() {
            return Err(crate::mapping::not_agreed(key));
        }
        self.mapping().check_copy()?;
        // (who reads the mapping just now has it copied. For the test of what is asked for that is not left to chance)
        let _read = (crate::memgov::is_watched() && self.mapping_brief().fields.len().is_multiple_of(1000))
            .then(|| self.mapping());
        // (nobody misses such a key when the document is refused, so it needs no copy of the mapping: every document
        // may have new ones)
        let mut m = self
            .mapping
            .write()
            .map_err(|_| EsError::new(500, "exception", "mapping lock"))?;
        if m.get(key).is_some() {
            return Ok(());
        }
        if m.fields.len() >= most {
            return Err(too_many_flattened(key));
        }
        let before = self.mapping.generation();
        let done = m.flattened_key(key, root);
        self.mapping
            .2
            .fetch_add(self.mapping.generation() - before, Ordering::AcqRel);
        done
    }

    /// An `aggregate_metric_double`: a column for each of its metrics, and its own one.
    fn index_aggmetric(&self, root: &str, v: &J, out: &mut ParsedDoc) -> EsResult<()> {
        let m = self.mapping();
        let Some(def) = m.get(root) else { return Ok(()) };
        for v in each_of(v).into_iter().filter(|v| !v.is_null()) {
            if !def.copy_to.is_empty() && v.is_object() && !crate::memgov::is_acknowledged() {
                return Err(no_copy(def, v));
            }
            let value = match crate::aggmetric::read(def, v) {
                Err(_) if def.ignore_malformed || crate::memgov::is_acknowledged() => {
                    out.ignore(root)?;
                    continue;
                }
                value => value?,
            };
            if !out.held_once.insert(def.col) {
                if crate::memgov::is_acknowledged() {
                    continue;
                }
                return Err(second_value(def, v));
            }
            out.hold((1 + value.parts.len()) * std::mem::size_of::<(u32, Val)>())?;
            for (metric, n) in value.parts {
                let Some(part) = m.get(&crate::aggmetric::part(root, metric)) else {
                    continue;
                };
                let n = match n.as_i64().filter(|_| matches!(part.ty, FType::Long)) {
                    Some(n) => Val::I(n),
                    None => Val::F(n.as_f64().unwrap_or(0.0)),
                };
                out.vals.push((part.col, n));
            }
            out.vals.push((def.col, Val::F(value.own)));
        }
        Ok(())
    }

    /// How many documents this one stands for ([`crate::doccount`]).
    fn index_count(&self, v: &J, out: &mut ParsedDoc) -> EsResult<()> {
        let n = match crate::doccount::read(v) {
            Err(_) if crate::memgov::is_acknowledged() => return Ok(()),
            n => n?,
        };
        let name = crate::doccount::FIELD;
        if self.mapping_brief().get(name).is_none() {
            if !self.learns {
                return Err(crate::mapping::not_agreed(name));
            }
            self.change_own(|m| m.hidden_part(name, FType::Long, name))?;
        }
        if let Some(f) = self.mapping_brief().get(name).filter(|f| matches!(f.ty, FType::Long)) {
            out.vals.push((f.col, Val::I(n)));
        }
        Ok(())
    }

    /// A `binary` field has nothing in the index, the fields within it have its text.
    fn index_binary(&self, path: &str, v: &J, out: &mut ParsedDoc, scope: Option<&str>) -> EsResult<()> {
        let mapping = self.mapping();
        if !mapping.is_binary(path) {
            return Ok(());
        }
        let copying = out.copying;
        let subs = mapping.subs(path).filter(|s| !copying || s.in_scope(scope));
        self.index_defs(subs, &each_of(v), out)
    }

    fn index_value(&self, path: &str, v: &J, out: &mut ParsedDoc) -> EsResult<()> {
        self.index_value_from(path, v, out, true)
    }

    /// Indexes a value into a field. `follow` — whether the field's own `copy_to` applies (a value that
    /// arrived by `copy_to` is not copied further).
    fn index_value_from(&self, path: &str, v: &J, out: &mut ParsedDoc, follow: bool) -> EsResult<()> {
        let long = |v: &J| v.as_str().is_some_and(|t| t.len() > crate::analysis::unchecked());
        let analyzed = self.analyzers.grows() || long(v) || v.as_array().is_some_and(|a| a.iter().any(long));
        let mapping = if analyzed {
            MappingRead::Own(self.mapping())
        } else {
            MappingRead::Brief(self.mapping_brief())
        };
        let Some(f) = mapping.get(path) else { return Ok(()) };
        if follow && f.alias_of.is_some() {
            return Err(EsError::document_parsing(format!(
                "[1:1] Cannot write to a field alias [{path}]."
            )));
        }
        if crate::fieldscript::of(f).is_some() {
            return crate::fieldscript::no_value(f, v);
        }
        // the common case — no copy_to, a scalar type — reads the definitions in place, without copies
        if (!follow || f.copy_to.is_empty()) && !matches!(f.ty, FType::Range(_) | FType::DenseVector(_)) {
            let values = values_of(f, v);
            if values.is_empty() {
                return Ok(());
            }
            return self.index_defs(std::iter::once(f).chain(mapping.subs(path)), &values, out);
        }
        let subs: Vec<FieldDef> = mapping.subs(path).cloned().collect();
        let f = f.clone();
        drop(mapping);
        if let (J::Array(a), FType::Range(_)) = (v, &f.ty) {
            out.hold(a.len() * 4 * std::mem::size_of::<Val>())?;
        }
        match &f.ty {
            FType::Range(kind) => return crate::ranges::index_value(&f, kind, v, !subs.is_empty(), out),
            FType::DenseVector(spec) => return crate::vectors::index_value(self, &f, spec, v, out),
            _ => {}
        }
        let values = values_of(&f, v);
        if values.is_empty() {
            return Ok(());
        }
        if follow && !f.copy_to.is_empty() {
            let whole = matches!(f.ty, FType::GeoPoint) || f.declared.as_deref() == Some("completion");
            let object = whole && v.is_array() || values.iter().any(|x| x.is_object() || x.is_array());
            if object && !crate::memgov::is_acknowledged() {
                return Err(no_copy(&f, v));
            }
            out.hold(
                values
                    .iter()
                    .map(|x| std::mem::size_of::<J>() + crate::util::json_heap(x))
                    .sum(),
            )?;
            // (one copy for all targets)
            let copied = Arc::new(J::Array(values.iter().map(|x| (*x).clone()).collect()));
            for target in &f.copy_to {
                if self.mapping_brief().get(target).is_none() {
                    // an unmapped target is mapped by the first value it receives, like any new field
                    let Some(first) = values.iter().find(|v| !v.is_null()) else {
                        continue;
                    };
                    if self.add_dynamic(target, first)? {
                        self.change_own(|m| {
                            if let Some(t) = m.fields.get_mut(target) {
                                t.copy_from.push(f.source_path.clone());
                            }
                        });
                    }
                }
                if f.nested.is_some() && self.mapping_brief().get(target).is_some_and(|t| t.nested != f.nested) {
                    // the target is at an enclosing level: delivered there once, by the object's own pass
                    if !out.copying {
                        out.hold(target.len() + 64)?;
                        out.up_copies.push((target.clone(), copied.clone()));
                    }
                    continue;
                }
                self.index_value_from(target, &copied, out, false)?;
                out.mixed = true;
            }
        }
        self.index_defs(std::iter::once(&f).chain(subs.iter()), &values, out)
    }

    /// Refuses a text whose analyzer makes too much of it. Now, not when the segment is built: the document is
    /// acknowledged by then.
    fn check_analysis(&self, def: &FieldDef, values: &[&J]) -> EsResult<()> {
        // (nearly all texts are short, and nearly all analyzers do not grow)
        let long = || {
            values
                .iter()
                .filter_map(|v| v.as_str())
                .any(|t| t.len() > crate::analysis::unchecked().min(MAX_TERM))
        };
        if crate::memgov::is_acknowledged() || !(self.analyzers.grows() || long()) {
            return Ok(());
        }
        let (FType::Text { analyzer, .. } | FType::SearchAsYouType { analyzer }) = &def.ty else {
            return Ok(());
        };
        let Ok(an) = self.analyzers.get(analyzer) else {
            return Ok(());
        };
        if an.streams() && def.shingle == 0 {
            return Ok(());
        }
        for text in values.iter().filter_map(|v| v.as_str()) {
            if let Err(e) = an.check(text) {
                return Err(EsError::document_parsing(format!(
                    "failed to parse field [{}] of type [text]: {}",
                    def.path, e.reason
                )));
            }
            if an.may_exceed(text, MAX_TERM) {
                let toks = an.analyze(text);
                if let Some(t) = toks.iter().find(|t| t.term.len() > MAX_TERM) {
                    return Err(immense_term(&def.path, &t.term));
                }
            }
        }
        Ok(())
    }

    /// Converts the values of a field and of its multi-fields into column values of the document.
    pub(crate) fn index_defs<'d>(
        &self,
        defs: impl Iterator<Item = &'d FieldDef>,
        values: &[&'d J],
        out: &mut ParsedDoc,
    ) -> EsResult<()> {
        // (every field gets a copy of its own; strings only where strings are kept)
        let slots = values.len() * std::mem::size_of::<(u32, Val)>();
        let texts: usize = values
            .iter()
            .map(|v| match v {
                J::String(s) => s.len(),
                J::Object(_) | J::Array(_) => crate::util::json_heap(v),
                _ => 0,
            })
            .sum();
        // an explicit null is the `null_value` of a field, and every multi-field has its own or none
        let nulls = values.iter().any(|v| v.is_null());
        let mut hashes: Option<Vec<J>> = None;
        for def in defs {
            let own: Vec<&J>;
            let values = match def.given {
                Given::Nothing => continue,
                // (made once for all of them; a point that is none was refused or left out by the field itself)
                Given::Geohash { null } => {
                    const HASH: usize = 48;
                    if hashes.is_none() {
                        out.hold(values.len() * (HASH + std::mem::size_of::<J>()))?;
                    }
                    let made = hashes.get_or_insert_with(|| {
                        let all = values.iter().filter_map(|v| geohash_of(v, null));
                        all.map(J::String).collect()
                    });
                    out.hold(made.len() * HASH)?;
                    own = made.iter().collect();
                    &own[..]
                }
                Given::Value if nulls => {
                    let of = |v: &&'d J| if v.is_null() { def.null_value.as_ref() } else { Some(*v) };
                    own = values.iter().filter_map(of).collect();
                    &own[..]
                }
                Given::Value => values,
            };
            if values.is_empty() {
                continue;
            }
            if def.ty.is_text() {
                if let Some(o) = values.iter().find(|x| x.is_object()) {
                    let typ = def.declared.as_deref().unwrap_or_else(|| def.ty.name());
                    let found = EsError::illegal(format!(
                        "Expected text at {} but found START_OBJECT",
                        crate::error::DOC_START
                    ));
                    return Err(EsError::doc_field(&def.path, typ, o, found));
                }
                // text is indexed lazily from _source (see Seg::text_field)
                self.check_analysis(def, values)?;
                continue;
            }
            let scalar = def.ty.is_integer() || def.ty.is_float() || def.token_count.is_some();
            out.hold(slots + if scalar { 0 } else { texts })?;
            // doc-valued types take any number of values (see `MultiCol`; the further points of a `geo_point`
            // are in the multi-value structures of both its columns, in the same order: see `GeoPts`)
            // a histogram is kept in `_source` only; one value marks the document for `exists`
            let zero = J::from(0.0);
            let marker = [&zero];
            // (the fields that take one value: a second one may also come with another object of an array)
            let single = matches!(def.declared.as_deref(), Some("histogram" | "rank_feature"));
            if single && !crate::memgov::is_acknowledged() {
                if let Some(v) = values.iter().find(|v| !v.is_null()) {
                    if !out.held_once.insert(def.col) {
                        return Err(second_value(def, v));
                    }
                }
            }
            let values: &[&J] = if def.declared.as_deref() == Some("histogram") {
                match histogram_check(def, values) {
                    Err(_) if def.ignore_malformed => {
                        out.ignore(&def.path)?;
                        continue;
                    }
                    checked => checked?,
                }
                &marker
            } else {
                values
            };
            if def.declared.as_deref() == Some("rank_feature") {
                rank_feature_check(def, values)?;
            }
            if def.declared.as_deref() == Some("completion") {
                // the inputs, analyzed, are the terms of the field (see `suggest`)
                let mut keys: Vec<Val> = Vec::new();
                for v in values {
                    let longest = crate::suggest::longest(def);
                    for (input, _) in crate::suggest::inputs(v).map_err(|why| {
                        let mut e =
                            EsError::document_parsing(format!("[{}] failed to parse: {why}", crate::error::DOC_POS));
                        // (a bad weight is reported where it is)
                        let at = match v.get("weight") {
                            Some(w) if why.starts_with("weight") => (format!("{}.weight", def.path), w.clone()),
                            _ => (def.path.clone(), (*v).clone()),
                        };
                        e.extra
                            .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
                        e.doc_at = Some(Box::new(at));
                        e
                    })? {
                        keys.push(Val::S(crate::suggest::analyze(&crate::suggest::kept(input, longest))));
                    }
                }
                keys.sort_by(Val::cmp_scalar);
                keys.dedup_by(|a, b| Val::cmp_scalar(a, b).is_eq());
                let mut keys = keys.into_iter();
                if let Some(first) = keys.next() {
                    out.vals.push((def.col, first));
                    crate::memgov::check_growth(&out.extra, keys.len(), "<bulk>")?;
                    out.extra.extend(keys.map(|v| (def.col, v)));
                }
                continue;
            }
            let mut got: Vec<Val> = Vec::with_capacity(values.len());
            for &x in values {
                // an empty string is a null for a number (the coercion of Elasticsearch)
                let x = if matches!(x, J::String(s) if s.is_empty())
                    && !(def.strict && (def.ignore_malformed || !crate::memgov::is_acknowledged()))
                    && def.token_count.is_none()
                    && (def.ty.is_float() || def.ty.is_integer())
                    && !matches!(def.ty, FType::Date { .. } | FType::Boolean)
                {
                    match def.null_value.as_ref() {
                        Some(null_value) => null_value,
                        None => continue,
                    }
                } else {
                    x
                };
                // (for errors only: not allocated per value)
                let tname: &str = def.declared.as_deref().unwrap_or_else(|| def.ty.name());
                let fail = |cause: EsError| match (x, &def.ty) {
                    // a number is read as the field's float type first
                    (J::Number(n), FType::Float | FType::HalfFloat)
                        if def.scaling.is_none() && n.as_i64().is_none() =>
                    {
                        let f = n.as_f64().unwrap_or(0.0) as f32;
                        let shown = if f.is_infinite() {
                            "Infinity".to_string()
                        } else {
                            crate::esql::jd(f as f64)
                        };
                        EsError::doc_field_shown(&def.path, tname, x, &shown, cause)
                    }
                    _ => EsError::doc_field(&def.path, tname, x, cause),
                };
                // (the cause Elasticsearch gives for a value of the wrong kind)
                let bad = |_: &str| {
                    fail(match x {
                        J::Object(_) | J::Array(_) if def.ty.is_keyword_column() => EsError::illegal(format!(
                            "Expected text at {} but found START_OBJECT",
                            crate::error::DOC_START
                        )),
                        J::Object(_) | J::Array(_) if matches!(def.ty, FType::Date { .. }) => {
                            EsError::illegal("Cannot parse object or array as a date value")
                        }
                        J::Object(_) | J::Array(_)
                            if (def.ty.is_integer() || def.ty.is_float()) && !matches!(def.ty, FType::Boolean) =>
                        {
                            if def.scaling.is_some() {
                                EsError::jackson(
                                    "json_parse_exception",
                                    "Current token (START_OBJECT) not numeric, can not use numeric value accessors",
                                )
                            } else {
                                EsError::illegal("Cannot parse object as number")
                            }
                        }
                        J::Object(_) | J::Array(_) if matches!(def.ty, FType::Boolean) => EsError::jackson(
                            "json_parse_exception",
                            "Current token (START_OBJECT) not of boolean type",
                        ),
                        J::Number(_) | J::Bool(_) if matches!(def.ty, FType::Ip) => {
                            EsError::illegal(format!("'{x}' is not an IP string literal."))
                        }
                        J::Number(n) if matches!(def.ty, FType::Boolean) => EsError::jackson(
                            "json_parse_exception",
                            &format!(
                                "Current token (VALUE_NUMBER_{}) not of boolean type",
                                if n.is_f64() { "FLOAT" } else { "INT" }
                            ),
                        ),
                        J::Bool(b) => EsError::jackson(
                            "json_parse_exception",
                            &format!(
                                "Current token (VALUE_{}) not numeric, can not use numeric value accessors",
                                if *b { "TRUE" } else { "FALSE" }
                            ),
                        ),
                        J::String(t) if matches!(def.ty, FType::Ip) => {
                            EsError::illegal(format!("'{t}' is not an IP string literal."))
                        }
                        J::String(t) if matches!(def.ty, FType::Boolean) => EsError::illegal(format!(
                            "Failed to parse value [{t}] as only [true] or [false] are allowed."
                        )),
                        J::String(t) if matches!(def.ty, FType::Date { .. }) => {
                            let fmt = match &def.ty {
                                FType::Date { format } if !format.is_empty() => format.clone(),
                                _ => "strict_date_optional_time||epoch_millis".to_string(),
                            };
                            let mut e =
                                EsError::illegal(format!("failed to parse date field [{t}] with format [{fmt}]"));
                            e.extra.push((
                                "caused_by".into(),
                                serde_json::json!({"type": "date_time_parse_exception", "reason": "Failed to parse with all enclosed parsers"}),
                            ));
                            e
                        }
                        J::String(t) => {
                            // (as Java reads one: a whole number is not looked at in the way another is)
                            let typ = match def.ty {
                                FType::Long => "illegal_argument_exception",
                                _ => "number_format_exception",
                            };
                            match t.trim().is_empty() && !matches!(def.ty, FType::Long) {
                                true => EsError::new(400, typ, "empty String"),
                                false => EsError::new(400, typ, format!("For input string: \"{t}\"")),
                            }
                        }
                        _ => EsError::illegal(format!("cannot parse [{x}]")),
                    })
                };
                // (a document that was accepted is read as it was then)
                let firm = def.ignore_malformed || !crate::memgov::is_acknowledged();
                // a count of tokens instead of the value itself
                if let Some(analyzer) = &def.token_count {
                    if def.null_value.as_ref().is_some_and(|n| std::ptr::eq(n, x)) {
                        let n = crate::mapping::json_word(x).parse::<f64>().unwrap_or(0.0);
                        got.push(Val::I(n as i64));
                        continue;
                    }
                    if firm && x.is_object() {
                        let why = format!("Expected text at {} but found START_OBJECT", crate::error::DOC_START);
                        return Err(fail(EsError::illegal(why)));
                    }
                    let holes = !crate::ip::disabled(def, "enable_position_increments");
                    let written = (firm && (x.is_number() || x.is_boolean())).then(|| x.to_string());
                    if let Some(text) = x.as_str().or(written.as_deref()) {
                        let an = self.analyzers.get(analyzer)?;
                        use crate::memgov;
                        let n = if memgov::must() || rdb_common::sync::is_firm() {
                            // (the field may be younger than the document: see `text::each_term`. With a lock held it
                            // is one of a replica that has got a manifest)
                            an.analyze_stored(text, |t| t.map(|t| an.positions(text, &t, holes)))
                        } else if memgov::is_acknowledged() {
                            Some(an.positions(text, &an.analyze_accepted(text), holes))
                        } else {
                            Some(an.positions(text, &an.analyze(text), holes))
                        };
                        match n {
                            Some(n) => got.push(Val::I(n as i64)),
                            None => {
                                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "a text has no count of its tokens: its analyzer makes too much of it"; analyzer = analyzer.as_str(), text_bytes = text.len() as u64)
                            }
                        }
                    }
                    continue;
                }
                let mut ignored_above = false;
                let number = scalar && !matches!(def.ty, FType::Date { .. } | FType::Boolean);
                let strict = def.strict && firm;
                let converted = (|| -> EsResult<Option<Val>> {
                    Ok(Some(match &def.ty {
                        FType::Keyword { .. } => {
                            let s = match x {
                                J::String(s) => s.clone(),
                                J::Bool(b) => b.to_string(),
                                J::Number(n) => n.to_string(),
                                _ => return Err(bad("keyword")),
                            };
                            if crate::present::too_long(def, &s) {
                                ignored_above = true;
                                return Ok(None);
                            }
                            // (a wildcard field is there for texts of any length. The term is what the normalizer makes)
                            let long = (s.len() > MAX_TERM || !def.norm_ops.is_empty() && s.len() > MAX_TERM / 4)
                                && def.declared.as_deref() != Some("wildcard")
                                && def.normalize(&s).len() > MAX_TERM;
                            if long && !crate::memgov::is_acknowledged() {
                                if def.index || def.extra.get("doc_values") != Some(&J::Bool(false)) {
                                    return Err(fail(immense_term(&def.path, &s)));
                                }
                                // (it is in the source, and nothing asks for a column of it)
                                return Ok(None);
                            }
                            Val::S(s)
                        }
                        FType::Ip => match x {
                            J::String(s) => Val::S(crate::ip::key(&crate::ip::parse(s).ok_or_else(|| bad("ip"))?)),
                            _ => return Err(bad("ip")),
                        },
                        FType::Version => match x {
                            J::String(s) if s.len() >= MAX_TERM && !crate::memgov::is_acknowledged() => {
                                return Err(fail(immense_term(&def.path, s)))
                            }
                            J::String(s) => Val::S(crate::version::key(s)),
                            J::Bool(_) | J::Number(_) => Val::S(crate::version::key(&x.to_string())),
                            _ => return Err(bad("version")),
                        },
                        t if t.is_integer() && !matches!(t, FType::Date { .. } | FType::Boolean) => {
                            let (lo, hi, an, java) = match t {
                                FType::Integer => (
                                    i32::MIN as f64,
                                    i32::MAX as f64,
                                    "an integer",
                                    "int (-2147483648 - 2147483647)",
                                ),
                                FType::Short => (i16::MIN as f64, i16::MAX as f64, "a short", "Java short"),
                                FType::Byte => (i8::MIN as f64, i8::MAX as f64, "a byte", ""),
                                _ => (
                                    -9.223372036854776e18,
                                    9.223372036854776e18,
                                    "a long",
                                    "long (-9223372036854775808 - 9223372036854775807)",
                                ),
                            };
                            let unsigned = def.declared.as_deref() == Some("unsigned_long");
                            let n = match x {
                                J::Number(n) if unsigned => Some(unsigned_long(&n.to_string()).map_err(&fail)?),
                                J::Number(n) if strict && n.as_f64().is_some_and(|f| f.fract() != 0.0) => {
                                    return Err(fail(EsError::illegal(format!(
                                        "{n} cannot be converted to {} without data loss",
                                        java_number(t)
                                    ))))
                                }
                                J::String(_) if strict && !unsigned => return Err(fail(as_string(t))),
                                J::Number(n) => {
                                    let f = n.as_i64().map(|i| i as f64).or_else(|| n.as_f64()).unwrap_or(f64::NAN);
                                    let exact_long = n.as_i64().is_some();
                                    let out = if exact_long && !matches!(t, FType::Integer | FType::Short | FType::Byte)
                                    {
                                        false
                                    } else {
                                        !(f.trunc() >= lo && f.trunc() <= hi)
                                            || (!exact_long && f.trunc() >= hi && hi > 1e18)
                                    };
                                    if out {
                                        return Err(fail(if java.is_empty() {
                                            EsError::illegal(format!("Value [{n}] is out of range for {an}"))
                                        } else {
                                            EsError::jackson(
                                                "input_coercion_exception",
                                                &format!("Numeric value ({n}) out of range of {java}"),
                                            )
                                        }));
                                    }
                                    n.as_i64().or_else(|| n.as_f64().map(|f| f.trunc() as i64))
                                }
                                J::String(s) if firm && matches!(t, FType::Long) && s.trim() != s => {
                                    return Err(fail(EsError::illegal(format!("For input string: \"{s}\""))))
                                }
                                J::String(s) if !unsigned => {
                                    let v = s.trim();
                                    let f = v.parse::<i64>().ok().map(|i| i as f64).or_else(|| {
                                        v.parse::<f64>().ok().filter(|f| {
                                            f.is_finite()
                                                && !v.contains(|c: char| c.is_alphabetic() && c != 'e' && c != 'E')
                                        })
                                    });
                                    match f {
                                        None => None,
                                        Some(f)
                                            if !(f.trunc() >= lo && f.trunc() <= hi)
                                                // (the fraction counts where a double has one at the limit)
                                                || (firm && hi < 1e18 && !(f >= lo && f <= hi))
                                                // (a double rounds the last of them up)
                                                || (hi > 1e18
                                                    && f.abs() >= hi
                                                    && crate::util_fmt::long_part(v).is_none()) =>
                                        {
                                            return Err(fail(EsError::illegal(format!(
                                                "Value [{v}] is out of range for {an}"
                                            ))))
                                        }
                                        Some(_) => crate::util_fmt::long_part(v)
                                            .or_else(|| v.parse::<f64>().ok().map(|f| f.trunc() as i64)),
                                    }
                                }
                                J::String(s) => Some(unsigned_long(s.trim()).map_err(&fail)?),
                                _ => None,
                            };
                            Val::I(n.ok_or_else(|| bad(t.name()))?)
                        }
                        FType::Date { format } => Val::I(parse_date_as(x, format).ok_or_else(|| bad("date"))?),
                        FType::Boolean => Val::I(match x {
                            J::Bool(b) => *b as i64,
                            J::String(s) if s == "true" => 1,
                            J::String(s) if s == "false" || s.is_empty() => 0,
                            _ => return Err(bad("boolean")),
                        }),
                        t if t.is_float() => {
                            let f = match x {
                                J::String(_) if strict => {
                                    return Err(fail(as_string(match def.scaling {
                                        Some(_) => &FType::Double,
                                        None => t,
                                    })))
                                }
                                J::String(v) if matches!(v.trim(), "NaN" | "Infinity" | "-Infinity") => {
                                    return Err(fail(EsError::illegal(format!(
                                        "[{}] supports only finite values, but got [{}]",
                                        tname,
                                        v.trim()
                                    ))))
                                }
                                _ => json_f64(x).ok_or_else(|| bad(t.name()))?,
                            };
                            let narrowed = match t {
                                FType::Float => f as f32 as f64,
                                FType::HalfFloat => crate::query::half(f),
                                _ => f,
                            };
                            if !narrowed.is_finite() || !f.is_finite() {
                                let shown = if matches!(t, FType::HalfFloat) && f.is_finite() {
                                    crate::esql::jd(f as f32 as f64)
                                } else if f.is_nan() {
                                    "NaN".into()
                                } else {
                                    "Infinity".into()
                                };
                                return Err(fail(EsError::illegal(format!(
                                    "[{tname}] supports only finite values, but got [{shown}]"
                                ))));
                            }
                            Val::F(match t {
                                FType::Float => f as f32 as f64,
                                FType::HalfFloat => crate::query::half(f),
                                _ => f,
                            })
                        }
                        FType::GeoPoint => {
                            // (geo_point errors name neither the document nor the value)
                            let plain = |cause: EsError, root: bool| {
                                let mut e = EsError::document_parsing(format!(
                                    "[{}] failed to parse field [{}] of type [geo_point]",
                                    crate::error::DOC_POS,
                                    def.path
                                ));
                                e.extra.push(("caused_by".into(), J::Object(cause.cause())));
                                if root {
                                    e.inner = Some(Box::new(cause));
                                }
                                e.doc_at = Some(Box::new((def.path.clone(), x.clone())));
                                e
                            };
                            if crate::ip::disabled(def, "ignore_z_value") && firm {
                                if let Some(z) = crate::geo::altitude(x) {
                                    let why = format!("Exception parsing coordinates: {}", no_altitude(z));
                                    return Err(plain(EsError::new(400, "parse_exception", why), true));
                                }
                            }
                            let point = match firm {
                                true => crate::geo::read_point(x).map_err(|why| {
                                    let hash = why.starts_with("unsupported symbol");
                                    let mut p = EsError::new(400, "parse_exception", why.clone());
                                    if hash {
                                        let cause = EsError::illegal(why).cause();
                                        p.extra.push(("caused_by".into(), J::Object(cause)));
                                    }
                                    plain(p, hash)
                                })?,
                                false => crate::geo::parse_point(x).ok_or_else(|| bad("geo_point"))?,
                            };
                            let (lat, lon) = point;
                            // (a point outside of the map is put where it lies on it)
                            let (lat, lon) = match def.ignore_malformed {
                                true => crate::geo::normalize_point(lat, lon, true),
                                false => (lat, lon),
                            };
                            if !(-90.0..=90.0).contains(&lat) {
                                return Err(plain(
                                    EsError::illegal(format!(
                                        "illegal latitude value [{}] for {}",
                                        crate::esql::jd(lat),
                                        def.path
                                    )),
                                    false,
                                ));
                            }
                            if !(-180.0..=180.0).contains(&lon) {
                                return Err(plain(
                                    EsError::illegal(format!(
                                        "illegal longitude value [{}] for {}",
                                        crate::esql::jd(lon),
                                        def.path
                                    )),
                                    false,
                                ));
                            }
                            Val::Geo(lat, lon)
                        }
                        FType::GeoShape => {
                            if crate::ip::disabled(def, "ignore_z_value") && firm {
                                if let Some(z) = crate::geo::altitude(x) {
                                    return Err(fail(EsError::illegal(no_altitude(z))));
                                }
                            }
                            let (close, way) = shape_ways(def);
                            let polys = parse_shape(x, close, way).ok_or_else(|| bad("geo_shape"))?;
                            let mut polys = crate::geo::on_earth(polys);
                            // (an empty collection is no value)
                            if polys.is_empty() {
                                return Ok(None);
                            }
                            crate::geo::quantize_shape(&mut polys);
                            let (a, b, c, d) = crate::geo::bbox(&polys);
                            Val::Shape([a, b, c, d], Arc::new(polys))
                        }
                        _ => return Ok(None),
                    }))
                })();
                if ignored_above {
                    out.ignore(&def.path)?;
                }
                match converted {
                    Ok(Some(Val::S(text))) if !def.norm_ops.is_empty() => {
                        got.push(Val::S(def.normalize(&text).into_owned()))
                    }
                    Ok(Some(Val::F(x))) => got.push(Val::F(match def.scaling {
                        // a scaled_float keeps what its scaling factor can represent
                        // (as `Math.round`: within the range of a long)
                        Some(factor) => crate::present::java_round(x * factor) as i64 as f64 / factor,
                        None => x,
                    })),
                    Ok(Some(val)) => got.push(val),
                    Ok(None) => {}
                    // the malformed value is left out; the document is still indexed
                    // (an object is no malformed number: Elasticsearch passes over single values only)
                    Err(e)
                        if def.ignore_malformed
                            && x.is_object()
                            && (number || matches!(def.ty, FType::Boolean | FType::Ip))
                            && !crate::memgov::is_acknowledged() =>
                    {
                        return Err(e)
                    }
                    Err(_) if def.ignore_malformed => out.ignore(&def.path)?,
                    Err(e) => return Err(e),
                }
            }
            if got.len() > 1 && matches!(def.ty, FType::GeoShape) {
                // the shapes of a document are parts of one
                got = got.into_iter().reduce(Val::joined).into_iter().collect();
            }
            if got.len() > 1 {
                // doc-values order, as in Lucene: keywords are a sorted set, numbers a sorted list with repeats
                got.sort_by(Val::cmp_scalar);
                if def.ty.is_keyword_column() {
                    got.dedup_by(|a, b| Val::cmp_scalar(a, b).is_eq());
                }
            }
            // the first value of a `constant_keyword` without one is that of all documents from now on
            if def.constant.is_none() && def.declared.as_deref() == Some("constant_keyword") {
                if let Some(Val::S(s)) = got.first() {
                    self.first_constant(&def.path, s)?;
                }
            }
            let mut got = got.into_iter();
            // the smallest value is the row's value in the column; the rest go to the multi-value side structure
            if let Some(first) = got.next() {
                out.vals.push((def.col, first));
                crate::memgov::check_growth(&out.extra, got.len(), "<bulk>")?;
                out.extra.extend(got.map(|v| (def.col, v)));
            }
        }
        Ok(())
    }

    /// The shard of a document: by its routing (when it has one) or its `_id`.
    pub fn shard_of(&self, id: &str, routing: Option<&str>) -> u32 {
        let n = self.shard_count();
        match routing {
            Some(r) if self.settings.read().is_ok_and(|s| s.routed) => util::shard_for_id(r, n),
            _ => util::shard_for_id(id, n),
        }
    }

    /// Index (create or replace) a document. `create` — error 409 if the document already exists.
    pub fn index_doc(
        &self,
        id: String,
        source: Arc<[u8]>,
        doc: ParsedDoc,
        create: bool,
        if_seq: Option<(u64, u64)>,
    ) -> EsResult<OpOutcome> {
        crate::memgov::commit();
        let sh = self.shard_of(&id, doc.routing.as_deref());
        let shard = &self.shards[sh as usize];
        let w = shard
            .write
            .lock()
            .map_err(|_| EsError::new(500, "exception", "shard lock"))?;
        let (w, out) = self.index_locked(w, sh, id, source, doc, create, if_seq, false);
        let out = out?;
        self.after_insert(shard, w)?;
        self.keep_writes()?;
        Ok(out)
    }

    /// After operations, without the lock of a shard: they are in the journal on the disk when this returns, or, within
    /// a request, before its answer goes out.
    fn keep_writes(&self) -> EsResult<()> {
        let Some(j) = self.journal.get() else { return Ok(()) };
        if j.is_much() {
            j.commit(false, &|| self.keep_mapping_for(true))?;
        }
        if self
            .this
            .get()
            .and_then(|x| x.upgrade())
            .is_some_and(|me| crate::journal::wait(&me))
        {
            return Ok(());
        }
        self.sync_journal()
    }

    /// Writes down what was done so far: on the disk, or (`index.translog.durability: async`) in the hands of the system,
    /// which puts it there within `index.translog.sync_interval`.
    pub fn sync_journal(&self) -> EsResult<()> {
        let Some(j) = self.journal.get() else { return Ok(()) };
        let sync = self.settings.read().map_or(true, |s| s.synced_writes());
        j.commit(sync, &|| self.keep_mapping_for(true))
    }

    /// Syncs asynchronous writes, when `index.translog.sync_interval` has passed.
    pub fn sync_in_time(&self) -> EsResult<()> {
        // (one that has failed refuses that until it is begun anew: see `tend_journal`)
        let Some(j) = self.journal.get().filter(|j| !j.is_empty() && !j.has_failed()) else {
            return Ok(());
        };
        {
            let s = self.settings.read().unwrap_or_else(|p| p.into_inner());
            let mut seen = self.journal_seen.lock().unwrap_or_else(|p| p.into_inner());
            if s.synced_writes() || seen.0.elapsed() < s.sync_interval() {
                return Ok(());
            }
            seen.0 = std::time::Instant::now();
        }
        j.commit(true, &|| self.keep_mapping_for(true))
    }

    /// What the journal needs now and then: a sync of asynchronous writes, a refresh where it has grown too large or
    /// could not be written, and an end of the files nobody needs.
    pub fn tend_journal(&self) -> EsResult<()> {
        let Some(j) = self.journal.get().filter(|j| !j.is_empty()) else {
            return Ok(());
        };
        self.sync_in_time()?;
        let most = self.settings.read().unwrap_or_else(|p| p.into_inner()).journal_most();
        {
            let mut seen = self.journal_seen.lock().unwrap_or_else(|p| p.into_inner());
            if seen.1.elapsed().as_secs() < 1 {
                return Ok(());
            }
            seen.1 = std::time::Instant::now();
        }
        if j.has_failed() {
            // (everything acknowledged, and what was not, gets into segments: then the journal may begin anew)
            self.refresh()?;
            return j.restart();
        }
        if j.size().1 >= most {
            self.refresh()?;
        }
        j.trim(false)
    }

    /// Operations and bytes in the journal.
    pub fn journal_size(&self) -> (u64, u64) {
        self.journal.get().map_or((0, 0), |j| j.size())
    }

    /// From here on the writes of the index are in a journal; those a crash has left in one are done again.
    fn start_journal(&self) -> EsResult<()> {
        let from: Vec<u64> = self
            .shards
            .iter()
            .map(|s| s.write.lock().map_or(0, |w| w.settled))
            .collect();
        let mut again = 0u64;
        let j = crate::memgov::acknowledged(|| {
            crate::journal::Journal::open(self.storage.clone(), &self.uuid, self.shard_count(), &mut |op| {
                let Some(from) = from.get(op.shard as usize) else {
                    return Err(EsError::new(
                        500,
                        "translog_corrupted_exception",
                        format!("an operation of shard [{}], which there is not", op.shard),
                    ));
                };
                if op.seq_no < *from {
                    return Ok(());
                }
                again += 1;
                let (shard, id, seq_no, version) = (op.shard, String::from(op.id), op.seq_no, op.version);
                let r = match op.doc {
                    None => self.apply_replica_op(shard, &ReplicaOp::Delete { id, seq_no, version }),
                    Some((source, routing)) => {
                        self.redo(shard, &id, source, routing.map(String::from), seq_no, version)
                    }
                };
                match r {
                    // (as in Elasticsearch: a document that is refused now is left out, the others are not lost for it)
                    Err(e) if e.status == 400 => {
                        rdb_common::log!(rdb_common::log::Module::Ingest, rdb_common::log::Level::Error, "a write of the journal is refused and left out"; index = self.name.as_str(), seq_no = seq_no, error = e.reason.as_str());
                        Ok(())
                    }
                    r => r,
                }
            })
        })?;
        from.iter().enumerate().for_each(|(s, n)| j.settle(s as u32, *n));
        j.keep_files(self.opening.load(Ordering::SeqCst));
        let _ = self.journal.set(j);
        if again > 0 {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "writes of the journal were done again"; index = self.name.as_str(), operations = again);
            // (where that fails the files stay, and the next refresh tries again)
            if let Err(e) = crate::memgov::acknowledged(|| self.refresh()) {
                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "the writes of the journal are not in segments yet"; index = self.name.as_str(), error = e.reason.as_str());
            }
        }
        self.trim_journal(true);
        Ok(())
    }

    fn trim_journal(&self, end: bool) {
        if let Some(Err(e)) = self.journal.get().map(|j| j.trim(end)) {
            rdb_common::log!(rdb_common::log::Module::Ingest, rdb_common::log::Level::Warn, "an old file of the journal stays"; index = self.name.as_str(), error = e.reason.as_str());
        }
    }

    /// The index with its journal: a new one, or ([`Self::load_local`]) one that is on the disk.
    pub fn open_journaled(&self) -> EsResult<()> {
        let open = || {
            // (a version without a journal has written to the index since: what the files hold is older than that)
            if !crate::journal::files(&*self.storage, &self.uuid)?.is_empty() {
                for sh in 0..self.shard_count() {
                    let path = format!("{}/{sh}/manifest.json", self.uuid);
                    if self.storage.exists(&path)?
                        && StoredFile::json::<Manifest>(&*self.storage, &path)?.next.is_none()
                    {
                        rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "an older version has written to the index: its journal is set aside"; index = self.name.as_str());
                        crate::journal::set_aside(&*self.storage, &self.uuid)?;
                        break;
                    }
                }
            }
            self.load_local()?;
            self.start_journal()
        };
        open().inspect_err(|e: &EsError| {
            let _ = self.broken.set(e.reason.clone());
        })
    }

    /// Index documents in order, taking the lock of each shard once for all of its documents (a bulk request).
    /// The outcomes are in the order of `docs`.
    pub fn index_docs(&self, docs: Vec<NewDoc>) -> Vec<EsResult<OpOutcome>> {
        crate::memgov::commit();
        let n = self.shard_count();
        let mut by_shard: Vec<Vec<(usize, NewDoc)>> = (0..n).map(|_| Vec::new()).collect();
        for (i, d) in docs.into_iter().enumerate() {
            by_shard[self.shard_of(&d.id, d.doc.routing.as_deref()) as usize].push((i, d));
        }
        let total: usize = by_shard.iter().map(|v| v.len()).sum();
        let mut out: Vec<Option<EsResult<OpOutcome>>> = (0..total).map(|_| None).collect();
        // the shards whose lock is free first (requests that all took the shards in the same order queued up
        // behind each other), then waiting for the rest
        let mut left: std::collections::VecDeque<(usize, Vec<(usize, NewDoc)>)> = by_shard
            .into_iter()
            .enumerate()
            .filter(|(_, g)| !g.is_empty())
            .collect();
        let mut missed = 0usize;
        while let Some((sh, group)) = left.pop_front() {
            let shard = &self.shards[sh];
            let locked = if missed < left.len() + 1 {
                match shard.write.try_lock() {
                    Ok(w) => Ok(w),
                    Err(rdb_common::sync::TryLockError::WouldBlock) => {
                        missed += 1;
                        left.push_back((sh, group));
                        continue;
                    }
                    Err(rdb_common::sync::TryLockError::Poisoned(_)) => Err(()),
                }
            } else {
                shard.write.lock().map_err(|_| ())
            };
            missed = 0;
            let mut w = match locked {
                Ok(w) => w,
                Err(()) => {
                    for (i, _) in group {
                        out[i] = Some(Err(EsError::new(500, "exception", "shard lock")));
                    }
                    continue;
                }
            };
            for (i, d) in group {
                let (w2, r) = self.index_locked(w, sh as u32, d.id, d.source, d.doc, d.create, d.if_seq, d.auto_id);
                w = w2;
                out[i] = Some(r);
                if over_pending_budget(&w) {
                    if let Err(e) = self.after_insert(shard, w) {
                        out[i] = Some(Err(e));
                    }
                    w = match shard.write.lock() {
                        Ok(w) => w,
                        Err(_) => break,
                    };
                }
            }
        }
        if let Err(e) = self.keep_writes() {
            out.iter_mut()
                .filter(|r| matches!(r, Some(Ok(_))))
                .for_each(|r| *r = Some(Err(e.clone())));
        }
        out.into_iter()
            .map(|r| r.unwrap_or_else(|| Err(EsError::new(500, "exception", "shard lock"))))
            .collect()
    }

    /// Writes the buffer out when it is over its budget (see `flush_unlocked`); takes the lock.
    fn after_insert(&self, shard: &Shard, w: rdb_common::sync::MutexGuard<'_, ShardWrite>) -> EsResult<()> {
        if over_pending_budget(&w) {
            if inflight_room(&w) && w.base < u32::MAX / 2 {
                // the segment is built without the lock: the other writers of the shard go on meanwhile
                self.flush_soon(shard, w)?;
            } else if w.base >= u32::MAX / 2 {
                drop(w);
                let mut w = shard.lock_settled()?;
                if over_pending_budget(&w) {
                    self.flush_locked(&mut w, shard.id)?;
                }
            } else if w.pending_bytes >= 2 * w.flush_bytes || over_node_pending(&w) {
                // batches are still being written and the buffer filled again (or the buffers of the node are
                // over twice their budget): wait for one of them, then write this one out the same way (the other
                // writers of the shard go on filling the buffer meanwhile)
                drop(w);
                let w = shard.lock_room()?;
                if over_pending_budget(&w) && w.base < u32::MAX / 2 {
                    self.flush_soon(shard, w)?;
                }
            }
        }
        Ok(())
    }

    /// What an error of a shard says of where it was.
    pub(crate) fn of_shard(&self, sh: u32) -> Vec<(String, J)> {
        vec![
            ("index_uuid".into(), J::String(self.uuid.clone())),
            ("shard".into(), J::String(sh.to_string())),
            ("index".into(), J::String(self.name.clone())),
        ]
    }

    /// The part of `index_doc` done under the shard lock.
    #[allow(clippy::too_many_arguments)]
    fn index_locked<'g>(
        &self,
        mut w: rdb_common::sync::MutexGuard<'g, ShardWrite>,
        sh: u32,
        id: String,
        source: Arc<[u8]>,
        doc: ParsedDoc,
        create: bool,
        if_seq: Option<(u64, u64)>,
        auto_id: bool,
    ) -> (rdb_common::sync::MutexGuard<'g, ShardWrite>, EsResult<OpOutcome>) {
        let journal = self.journal.get();
        if let Err(e) = w.check_writable().and_then(|()| journal.map_or(Ok(()), |j| j.check())) {
            return (w, Err(e));
        }
        let longest = crate::memgov::longest_doc();
        if source.len() > longest && !crate::memgov::is_acknowledged() {
            let e = EsError::new(
                413,
                "content_too_long_exception",
                format!(
                    "document [{id}] has [{}] bytes, with the memory of this node it can have [{longest}]",
                    source.len()
                ),
            );
            return (w, Err(e));
        }
        let prev = if auto_id {
            None
        } else {
            self.shards[sh as usize].lookup(&w, id.as_str())
        };
        if let Err(mut e) = check_cas(&id, prev.as_ref(), if_seq) {
            e.extra = self.of_shard(sh);
            return (w, Err(e));
        }
        let exists = prev.is_some_and(|p| p.loc.is_some());
        if create && exists {
            let p = prev.map(|p| p.version).unwrap_or(0);
            let mut e = EsError::new(
                409,
                "version_conflict_engine_exception",
                format!("[{id}]: version conflict, document already exists (current version [{p}])"),
            );
            e.extra = self.of_shard(sh);
            return (w, Err(e));
        }
        if let Err(e) = w.may_grow() {
            return (w, Err(e));
        }
        let version = version_of(prev.as_ref(), if_seq);
        let seq_no = w.next_seq;
        w.next_seq += 1;
        self.shards[sh as usize].count_write();
        if let Some(IdEntry {
            loc: Some(Loc::Seg(s, r)),
            ..
        }) = prev
        {
            w.pending_deletes.push((s, r));
            w.replaced_by.insert((s, r), seq_no);
        }
        if let Some(j) = journal {
            j.add(crate::journal::Op {
                shard: sh,
                seq_no,
                version,
                id: id.as_str().into(),
                doc: Some((source.clone(), doc.routing.as_deref().map(Box::from))),
            });
        }
        // (a previous version still in the buffer is skipped when the buffer is written out: checked by ids)
        let pi = w.next_pending();
        w.pending_bytes += PendingDoc::held(&id, &source, &doc);
        w.pending.push(PendingDoc {
            id: id.clone(),
            source,
            doc,
            seq_no,
            version,
        });
        w.ids.insert(
            id.into_boxed_str(),
            IdEntry {
                version,
                seq_no,
                loc: Some(Loc::Pending(pi)),
            },
        );
        w.dirty = true;
        w.sync_pending();
        (
            w,
            Ok(OpOutcome {
                result: if exists { OpResult::Updated } else { OpResult::Created },
                version,
                seq_no,
            }),
        )
    }

    /// Delete a document; with `if_seq` — only if it is still the version with that sequence number.
    pub fn delete_doc_cas(&self, id: &str, routing: Option<&str>, if_seq: Option<(u64, u64)>) -> EsResult<OpOutcome> {
        self.check_routing(id, routing)?;
        crate::memgov::commit();
        let sh = self.shard_of(id, routing);
        let shard = &self.shards[sh as usize];
        let mut w = shard
            .write
            .lock()
            .map_err(|_| EsError::new(500, "exception", "shard lock"))?;
        let prev = shard.lookup(&w, id);
        check_cas(id, prev.as_ref(), if_seq).map_err(|mut e| {
            e.extra = self.of_shard(sh);
            e
        })?;
        w.may_grow()?;
        let journal = self.journal.get();
        journal.map_or(Ok(()), |j| j.check())?;
        let seq_no = w.next_seq;
        w.next_seq += 1;
        shard.count_write();
        match prev {
            Some(IdEntry { loc: Some(loc), .. }) => {
                if let Loc::Seg(s, r) = loc {
                    w.pending_deletes.push((s, r));
                }
                let version = version_of(prev.as_ref(), if_seq);
                w.bury(id, version, seq_no);
                w.dirty = true;
                if let Some(j) = journal {
                    j.add(crate::journal::Op {
                        shard: sh,
                        seq_no,
                        version,
                        id: id.into(),
                        doc: None,
                    });
                }
                drop(w);
                self.keep_writes()?;
                Ok(OpOutcome {
                    result: OpResult::Deleted,
                    version,
                    seq_no,
                })
            }
            _ => {
                let version = version_of(prev.as_ref(), if_seq);
                // (a write of the client with an older version may still be on its way, and the next write goes on
                // from this version)
                w.bury(id, version, seq_no);
                // (a version the client gave has to hold after a restart too)
                let kept = journal.filter(|_| version != 1);
                if let Some(j) = kept {
                    j.add(crate::journal::Op {
                        shard: sh,
                        seq_no,
                        version,
                        id: id.into(),
                        doc: None,
                    });
                }
                drop(w);
                if kept.is_some() {
                    self.keep_writes()?;
                }
                Ok(OpOutcome {
                    result: OpResult::NotFound,
                    version,
                    seq_no,
                })
            }
        }
    }

    /// Current (including not yet published) document version: (source, seq_no, version) — for update and GET.
    /// The `_routing` a document was written with.
    pub fn get_routing(&self, id: &str, routing: Option<&str>) -> Option<Arc<str>> {
        let shard = &self.shards[self.shard_of(id, routing) as usize];
        let w = shard.write.lock().ok()?;
        match shard.lookup(&w, id)? {
            IdEntry {
                loc: Some(Loc::Pending(i)),
                ..
            } => w.pending_doc(i)?.doc.routing.as_deref().map(Arc::from),
            IdEntry {
                loc: Some(Loc::Seg(s, r)),
                ..
            } => {
                if let Some(st) = w.flushed.iter().find(|x| x.seg.id == s) {
                    return st.seg.routing.get(&r).cloned();
                }
                // (before the lock goes: a merge may replace the segment after)
                let snap = shard.snapshot();
                drop(w);
                let st = snap.segs.iter().find(|x| x.seg.id == s)?;
                st.seg.routing.get(&r).cloned()
            }
            _ => None,
        }
    }

    /// An error if the mapping requires a routing and there is none.
    pub fn check_routing(&self, id: &str, routing: Option<&str>) -> EsResult<()> {
        match routing.is_none_or(str::is_empty) && self.mapping().routing_required {
            true => Err(crate::keptsource::no_routing(&self.name, id)),
            false => Ok(()),
        }
    }

    /// The document an update begins with ([`Index::get_doc`], as the mapping lets it be seen).
    pub fn doc_to_update(&self, id: &str, routing: Option<&str>) -> EsResult<Option<(Arc<[u8]>, u64, u64)>> {
        let Some((raw, seq, version)) = self.get_doc(id, routing, true)? else {
            return Ok(None);
        };
        let mapping = self.mapping();
        if !mapping.source.is_there() {
            let why = format!("[{id}]: document source missing");
            let mut e = EsError::new(400, "document_source_missing_exception", why);
            e.extra = self.of_shard(self.shard_of(id, routing));
            return Err(e);
        }
        let seen = match mapping.source.is_whole() {
            true => raw,
            false => Arc::from(&*mapping.source.of(&raw, None)?),
        };
        Ok(Some((seen, seq, version)))
    }

    /// The document as it was written, whatever the mapping leaves out of `_source`.
    pub fn get_doc(&self, id: &str, routing: Option<&str>, realtime: bool) -> EsResult<Option<(Arc<[u8]>, u64, u64)>> {
        self.check_whole()?;
        let sh = self.shard_of(id, routing);
        let shard = &self.shards[sh as usize];
        if realtime {
            let w = shard
                .write
                .lock()
                .map_err(|_| EsError::new(500, "exception", "shard lock"))?;
            match shard.lookup(&w, id) {
                None | Some(IdEntry { loc: None, .. }) => return Ok(None),
                Some(IdEntry {
                    loc: Some(Loc::Pending(i)),
                    seq_no,
                    version,
                }) => {
                    return Ok(w.pending_doc(i).map(|p| (p.source.clone(), seq_no, version)));
                }
                Some(IdEntry {
                    loc: Some(Loc::Seg(s, r)),
                    seq_no,
                    version,
                }) => {
                    // (nothing is read with the lock: the document may be a large one, and the reading is refused where
                    // there is no room for it, which is not done to a thread that holds a lock)
                    let flushed = w.flushed.iter().find(|x| x.seg.id == s).map(|st| st.seg.clone());
                    // (before the lock goes: a merge may replace the segment after)
                    let snap = shard.snapshot();
                    drop(w);
                    if let Some(seg) = flushed {
                        return Ok(Some((seg.source(r)?, seq_no, version)));
                    }
                    if let Some(st) = snap.segs.iter().find(|x| x.seg.id == s) {
                        st.seg
                            .usage
                            .read(crate::usage::ID, crate::usage::TERMS | crate::usage::POSTINGS);
                        return Ok(Some((st.seg.source(r)?, seq_no, version)));
                    }
                    return Ok(None);
                }
            }
        }
        let snap = shard.snapshot();
        for st in &snap.segs {
            if let Some(r) = st.seg.idt.row_of(id) {
                if st.live(r) {
                    st.seg
                        .usage
                        .read(crate::usage::ID, crate::usage::TERMS | crate::usage::POSTINGS);
                    let (version, seq_no) = st.seg.idt.ver(r);
                    return Ok(Some((st.seg.source(r)?, seq_no, version)));
                }
            }
        }
        Ok(None)
    }

    /// No search has read the index for [`SEARCH_IDLE_MS`] and its `refresh_interval` is the default: as in
    /// Elasticsearch (`index.search.idle.after`) the scheduled refreshes then stop writing the buffers out, and
    /// the next search refreshes first. (An index that is only written to, a bulk load, would otherwise write a
    /// small segment per shard every second.)
    fn search_idle(&self) -> bool {
        let last = self.last_search.load(Ordering::Relaxed);
        (crate::util::now_ms() as u64).saturating_sub(last) > SEARCH_IDLE_MS
            && self.settings.read().is_ok_and(|s| s.refresh_interval.is_none())
    }

    /// As if nobody had searched the index for long.
    #[cfg(test)]
    pub(crate) fn sleep(&self) {
        self.last_search.store(0, Ordering::Relaxed);
    }

    /// A search is about to read the index: an index that was search-idle is refreshed first.
    pub fn note_search(&self) {
        let seen = || self.last_search.store(crate::util::now_ms() as u64, Ordering::Relaxed);
        if self.search_idle() {
            // (every search that comes meanwhile waits for the same refresh)
            let _one = self.waking.wait();
            if self.search_idle() {
                // (the refresh is not of this search, which may be ended)
                if let Err(e) = crate::memgov::unstoppable(|| self.refresh()) {
                    rdb_common::log!(rdb_common::log::Module::Ingest, rdb_common::log::Level::Warn, "refresh of a search-idle index failed"; index = self.name.as_str(), error = e.reason.as_str());
                }
                seen();
            }
            return;
        }
        seen();
    }

    /// The refresh of the `refresh_interval` timer. A search-idle index only publishes the segments its shards
    /// have written out by themselves (they can be merged, and their buffers' memory is accounted for by the
    /// flushes); once in [`SEARCH_IDLE_MS`] it is refreshed in full all the same, for the readers that do not
    /// announce themselves through `note_search`.
    pub fn refresh_scheduled(&self) -> EsResult<()> {
        if !self.search_idle()
            || self
                .last_refresh
                .lock()
                .is_ok_and(|t| t.elapsed().as_millis() as u64 > SEARCH_IDLE_MS)
        {
            return self.refresh();
        }
        for shard in &self.shards {
            let w = shard.lock_unpublishing()?;
            if !w.flushed.is_empty() {
                self.publish(shard, w)?;
            }
        }
        Ok(())
    }

    /// The files of the published segments stay when the index is dropped: the server closes and the data is
    /// opened again later. (A dropped segment deletes its files otherwise: it was merged away, or its index was
    /// deleted.) Nothing may change the index any more.
    pub fn keep_files(&self) {
        self.files_stay(true);
    }

    fn files_stay(&self, keep: bool) {
        for s in &self.shards {
            for g in &s.snapshot().segs {
                g.seg.keep_files(keep);
            }
        }
        if let Some(j) = self.journal.get() {
            j.keep_files(keep);
        }
    }

    /// What was opened from the disk ([`Self::load_local`]) is in the catalog now: from here on a segment that is merged
    /// away, or a journal that is over, takes its files with it. Until this is said a start that fails half way (a full
    /// disk, a damaged file of this index or of another) leaves everything where it is.
    pub fn opened(&self) {
        if self.broken().is_none() {
            self.opening.store(false, Ordering::SeqCst);
            self.files_stay(false);
        }
    }

    /// The index is deleted, and the catalog without it is on the disk: its files go with its last user.
    pub fn give_up(&self) {
        self.given_up.store(true, Ordering::SeqCst);
        self.files_stay(false);
    }

    /// Publish buffered changes of all shards (refresh).
    pub fn refresh(&self) -> EsResult<()> {
        self.refresh_on(std::thread::available_parallelism().map_or(4, |n| n.get()))
    }

    /// [`Self::refresh`] on at most `threads` threads.
    pub fn refresh_on(&self, threads: usize) -> EsResult<()> {
        // (nobody misses what a search or a write has published on its way)
        crate::memgov::apart(|| {
            crate::memgov::commit();
            self.refresh_now(threads)
        })
    }

    fn refresh_now(&self, threads: usize) -> EsResult<()> {
        // (most shards of most refreshes have nothing to publish: no thread is made for them)
        let due: Vec<&Shard> = (self.shards.iter())
            .filter(|s| match s.write.try_lock() {
                Ok(mut w) if !w.dirty => {
                    w.forget_tombs();
                    false
                }
                _ => true,
            })
            .collect();
        // the shards side by side: a shard's build is partly sequential (the term maps of a text field)
        let results = match due[..] {
            [one] => vec![self.refresh_shard(one)],
            _ => rdb_common::thread::at_most(threads, due, |s| self.refresh_shard(s))
                .into_iter()
                .map(|r| r.unwrap_or_else(|_| Err(EsError::new(500, "exception", "refresh panicked"))))
                .collect(),
        };
        if let Ok(mut t) = self.last_refresh.lock() {
            *t = std::time::Instant::now();
        }
        self.trim_journal(false);
        results.into_iter().collect()
    }

    /// Flush the shard buffer into an unpublished segment (bounds memory when refresh_interval = -1).
    fn flush_locked(&self, w: &mut ShardWrite, shard_id: u32) -> EsResult<()> {
        // (callers hold the state settled: no batch is in flight, so every buffered number is in `pending`)
        let base = w.base;
        // live versions from the buffer (last write per _id)
        let keep: Vec<usize> = (0..w.pending.len())
            .filter(|&i| {
                matches!(w.ids.get(w.pending[i].id.as_str()), Some(IdEntry { loc: Some(Loc::Pending(j)), .. }) if *j as usize == base as usize + i)
            })
            .collect();
        // the segment is built before the buffer is cleared: on a storage error the buffer and its numbers stay
        let built = if keep.is_empty() {
            None
        } else {
            let seg_id = self.seg_ids.next();
            // (a panic would poison the lock of the shard: every request to it would fail until a restart)
            let build = || self.build_segment(shard_id, seg_id, keep.iter().map(|i| &w.pending[*i]).collect());
            let (seg, order) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(build))
                .unwrap_or_else(|_| Err(EsError::new(500, "exception", "the build of a segment panicked")))?;
            Some((seg_id, seg, order))
        };
        let pending = std::mem::take(&mut w.pending);
        w.base = 0;
        w.pending_bytes = 0;
        w.sync_pending();
        let Some((seg_id, seg, order)) = built else {
            return Ok(());
        };
        // the written documents are found in the segment from now on: their buffer records go (the map holds only
        // the buffer and deletes, not every document of the shard)
        let _ = seg_id;
        for pi in order.iter() {
            let p = &pending[keep[*pi]];
            w.ids.remove(p.id.as_str());
        }
        w.flushed.push(SegState {
            seg: Arc::new(seg),
            deletes: None,
        });
        Ok(())
    }

    /// Writes the buffer out as `flush_locked` does, building the segment without the shard lock: the batch stays
    /// readable by `_id` meanwhile, and a document of it that was overwritten or deleted before the install is
    /// deleted from the new segment.
    fn flush_unlocked(&self, shard: &Shard, w: rdb_common::sync::MutexGuard<'_, ShardWrite>) -> EsResult<()> {
        let batch = Self::take_batch(w);
        self.write_batch(shard, batch)
    }

    /// `flush_unlocked`, the batch written out in a thread of its own when the index is shared: the caller
    /// goes on at once. (A batch that cannot be written goes back into the buffer, as with `flush_unlocked`,
    /// and the error is logged.)
    fn flush_soon(&self, shard: &Shard, w: rdb_common::sync::MutexGuard<'_, ShardWrite>) -> EsResult<()> {
        let Some(me) = self.this.get().and_then(|x| x.upgrade()) else {
            return self.flush_unlocked(shard, w);
        };
        let batch = Self::take_batch(w);
        let sid = shard.id as usize;
        let job = rdb_common::sync::Mutex::new(Some((me, batch)));
        let run = move || {
            let Some((me, batch)) = job.lock().ok().and_then(|mut j| j.take()) else {
                return;
            };
            let sh = &me.shards[sid];
            if let Err(e) = me.write_batch(sh, batch).and_then(|()| me.keep_flushed(sh)) {
                rdb_common::log!(rdb_common::log::Module::Ingest, rdb_common::log::Level::Warn, "writing out a batch failed"; index = me.name.as_str(), error = e.reason.as_str());
            }
        };
        let run = Arc::new(run);
        let r2 = run.clone();
        if rdb_common::thread::Builder::new()
            .name("flush".into())
            .spawn(move || r2())
            .is_err()
        {
            // no thread: written here
            run();
        }
        Ok(())
    }

    /// Writes out the buffers of the shards (those worth a segment and with room to be written out now) when the
    /// memory of the process is short; a shard whose lock is taken is left alone.
    pub fn flush_for_memory(&self) {
        for shard in &self.shards {
            let Ok(w) = shard.write.try_lock() else { continue };
            if w.pending_bytes >= 256 << 10 && inflight_room(&w) && w.base < u32::MAX / 2 {
                if let Err(e) = self.flush_soon(shard, w) {
                    rdb_common::log!(rdb_common::log::Module::Ingest, rdb_common::log::Level::Warn, "writing out a batch failed"; index = self.name.as_str(), error = e.reason.as_str());
                }
            }
        }
    }

    /// Takes the buffer of the shard as a batch being written out (`inflight`), and releases the lock.
    fn take_batch(mut w: rdb_common::sync::MutexGuard<'_, ShardWrite>) -> Batch {
        let pending = Arc::new(std::mem::take(&mut w.pending));
        let start = w.base;
        w.base += pending.len() as u32;
        let bytes = w.pending_bytes;
        w.pending_bytes = 0;
        w.sync_pending();
        // the batch stays in the memory budget until it is installed
        PENDING_TOTAL.fetch_add(bytes, Ordering::Relaxed);
        // live versions (last write per _id) as of now
        let live: Vec<usize> = (0..pending.len())
            .filter(|&i| {
                matches!(w.ids.get(pending[i].id.as_str()), Some(IdEntry { loc: Some(Loc::Pending(j)), .. }) if *j as usize == start as usize + i)
            })
            .collect();
        w.batches_taken += 1;
        let serial = w.batches_taken;
        w.inflight.push((start, pending.clone(), bytes, serial));
        INFLIGHT_TOTAL.fetch_add(1, Ordering::Relaxed);
        INFLIGHT_BYTES.fetch_add(bytes, Ordering::Relaxed);
        drop(w);
        Batch {
            start,
            docs: pending,
            bytes,
            live,
            serial,
        }
    }

    /// Builds the segment of a batch taken by `take_batch` and installs it (unpublished, as `flush_locked`).
    fn write_batch(&self, shard: &Shard, batch: Batch) -> EsResult<()> {
        let Batch {
            start,
            docs: pending,
            bytes,
            live,
            serial: _,
        } = batch;
        let built = if live.is_empty() {
            Ok(None)
        } else {
            let seg_id = self.seg_ids.next();
            // (a panic must not leave the batch among those being written: every refresh would wait for it)
            let build = || self.build_segment(shard.id, seg_id, live.iter().map(|i| &pending[*i]).collect());
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(build))
                .unwrap_or_else(|_| Err(EsError::new(500, "exception", "the build of a segment panicked")))
                .map(|(seg, order)| Some((seg_id, seg, order)))
        };
        let mut w = shard
            .write
            .lock()
            .map_err(|_| EsError::new(500, "exception", "shard lock"))?;
        w.inflight.retain(|(s, _, _, _)| *s != start);
        INFLIGHT_TOTAL.fetch_sub(1, Ordering::Relaxed);
        INFLIGHT_BYTES.fetch_sub(bytes, Ordering::Relaxed);
        PENDING_TOTAL.fetch_sub(bytes, Ordering::Relaxed);
        match &built {
            Ok(Some(_)) => w.failing = None,
            Ok(None) => {}
            Err(e) => {
                let n = w.failing.as_ref().map_or(0, |f| f.0);
                w.failing = Some((n + 1, std::time::Instant::now(), e.reason.clone()));
            }
        }
        if built.is_err() {
            w.build_failures += 1;
            // the segment could not be written: the batch goes back in front of the buffer
            let mut back: Vec<PendingDoc> = pending.iter().cloned().collect();
            if start + pending.len() as u32 == w.base {
                // with its numbers
                w.base = start;
            } else {
                // a later batch was taken meanwhile: the batch and the buffer get numbers after every number
                // given out (their `_id` records follow)
                let wr = &mut *w;
                let nb = wr.base + wr.pending.len() as u32;
                let old = (0..back.len() as u32).map(|i| start + i).chain(wr.base..nb);
                for ((p, from), to) in back.iter().chain(wr.pending.iter()).zip(old).zip(nb..) {
                    if let Some(e) = wr.ids.get_mut(p.id.as_str()) {
                        if matches!(e.loc, Some(Loc::Pending(j)) if j == from) {
                            e.loc = Some(Loc::Pending(to));
                        }
                    }
                }
                wr.base = nb;
            }
            back.append(&mut w.pending);
            w.pending = back;
            w.pending_bytes += bytes;
            w.sync_pending();
        }
        let out = built.map(|b| {
            if let Some((seg_id, seg, order)) = b {
                // (a row is noted in some bytes; its document, which goes with the batch, took many times that)
                crate::memgov::granted(100 * live.len());
                for (row, k) in order.iter().enumerate() {
                    let i = live[*k];
                    let p = &pending[i];
                    let n = start + i as u32;
                    if matches!(w.ids.get(p.id.as_str()), Some(IdEntry { loc: Some(Loc::Pending(j)), .. }) if *j == n) {
                        w.ids.remove(p.id.as_str());
                    } else {
                        // overwritten or deleted while the segment was built
                        w.pending_deletes.push((seg_id, row as u32));
                        if let Some(IdEntry {
                            loc: Some(Loc::Pending(_)),
                            seq_no,
                            ..
                        }) = w.ids.get(p.id.as_str())
                        {
                            let by = *seq_no;
                            w.replaced_by.insert((seg_id, row as u32), by);
                        }
                    }
                }
                w.flushed.push(SegState {
                    seg: Arc::new(seg),
                    deletes: None,
                });
            }
        });
        if w.inflight.is_empty() && w.pending.is_empty() {
            w.base = 0;
        }
        drop(w);
        shard.settled.notify_all();
        out
    }

    /// Refresh of a single shard; returns the seq_no up to which operations went into segments, inclusive.
    pub fn refresh_shard_id(&self, id: u32) -> EsResult<u64> {
        let sh = &self.shards[id as usize];
        self.refresh_shard_settled(sh)?;
        Ok(sh.write.lock().map(|w| w.published_seq).unwrap_or(0))
    }

    /// The primary of a cluster is about to publish the shard: until [`Index::stored`] says more, only what it was installed
    /// with is in the store.
    pub fn storing(&self, id: u32) {
        let sh = &self.shards[id as usize];
        if let (u64::MAX, Ok(w)) = (sh.stored.load(Ordering::SeqCst), sh.write.lock()) {
            // (that one may be a delete that is not in it, or none at all: it counts as not stored)
            sh.stored.store(w.published_seq, Ordering::SeqCst);
        }
    }

    /// A manifest with the operations below `below` is in the store.
    pub fn stored(&self, id: u32, below: u64) {
        self.shards[id as usize].stored.store(below, Ordering::SeqCst);
    }

    /// Refresh of a shard that does not wait for the writers to pause: everything acknowledged before the call
    /// is published (the buffer is written out as a batch, and the batches being written out at the call are
    /// waited for), while batches taken later go on and are published by a later refresh. Under a steady bulk
    /// stream some batch is always in flight: waiting for none (`refresh_shard_settled`) never returned.
    fn refresh_shard(&self, shard: &Shard) -> EsResult<()> {
        let lock = || {
            shard
                .write
                .lock()
                .map_err(|_| EsError::new(500, "exception", "shard lock"))
        };
        for _ in 0..3 {
            // (what was done before this call may be in the manifest that is being written: it is waited for)
            let mut w = shard.lock_unpublishing()?;
            if !w.dirty {
                w.forget_tombs();
                return Ok(());
            }
            if w.base >= u32::MAX / 2 {
                drop(w);
                return self.refresh_shard_settled(shard);
            }
            while w.holds > 0 {
                // a repository snapshot waits for the batches in flight: no further one is started meanwhile
                w = shard
                    .settled
                    .wait_timeout(w, std::time::Duration::from_millis(10))
                    .map_err(|_| EsError::new(500, "exception", "shard lock"))?
                    .0;
            }
            let failures = w.build_failures;
            let mut upto = w.batches_taken;
            if !w.pending.is_empty() {
                let batch = Self::take_batch(w);
                upto = batch.serial;
                self.write_batch(shard, batch)?;
                w = lock()?;
            }
            while w.inflight.iter().any(|(_, _, _, serial)| *serial <= upto) {
                w = shard
                    .settled
                    .wait(w)
                    .map_err(|_| EsError::new(500, "exception", "shard lock"))?;
            }
            if w.build_failures != failures {
                // a batch taken before the call went back into the buffer: once more
                continue;
            }
            return self.publish(shard, w);
        }
        Err(EsError::new(
            500,
            "exception",
            "refresh: batches of the shard could not be written out",
        ))
    }

    /// Refresh of a shard once no batch is being written out: afterwards every operation up to the returned
    /// `published_seq` is in the published segments and nothing is buffered (what a cluster publication needs).
    fn refresh_shard_settled(&self, shard: &Shard) -> EsResult<()> {
        let w = shard.lock_settled()?;
        if !w.dirty {
            return Ok(());
        }
        // the buffer is built into a segment without the shard lock (bulk requests go on meanwhile); what arrives
        // during the build is written under the lock below, so everything acknowledged before the refresh is in
        // the published segments
        // what arrived during a build is built without the lock too: only a rest is written under the lock, which holds
        // up the writers of the shard, and those who read by `_id`
        let mut w = w;
        for _ in 0..2 {
            if w.pending.is_empty() || w.base >= u32::MAX / 2 {
                break;
            }
            self.flush_unlocked(shard, w)?;
            w = shard.lock_settled()?;
        }
        let mut w = w;
        self.flush_locked(&mut w, shard.id)?;
        self.publish(shard, w)
    }

    /// What a publication of the shard would make of it now: the segments of the snapshot and those written out so
    /// far (`flushed`) with the queued deletes applied, the highest seq_no given out, and the deletes kept back
    /// because the document that replaces the row is still buffered. Changes nothing.
    fn staged(&self, shard: &Shard, w: &ShardWrite) -> (Vec<SegState>, u64, Vec<(u64, u32)>) {
        self.staged_on(shard.snapshot().segs.clone(), w, |d| d)
    }

    /// [`Self::staged`] with these segments for the published ones; `now` says where a row is in them.
    fn staged_on(
        &self,
        mut segs: Vec<SegState>,
        w: &ShardWrite,
        now: impl Fn((u64, u32)) -> (u64, u32),
    ) -> (Vec<SegState>, u64, Vec<(u64, u32)>) {
        // (with documents left unpublished this is the highest seq_no given out, not a bound below which
        // everything is in segments: a restart must not give a seq_no out twice)
        let published = w.next_seq.saturating_sub(1);
        // (batches written out side by side are installed as they finish: in the order they were taken)
        let mut flushed = w.flushed.clone();
        flushed.sort_by_key(|st| st.seg.id);
        segs.extend(flushed);
        // Of a document whose last version is still buffered the last row stays until that is published: one, however many
        // versions there are, as the batches of a later one may have been written out before that of an earlier one.
        // (looked for by the rows that wait, which are asked for: the buffer may have many more documents)
        let mut buffered: HashMap<u64, &str> = w.replaced_by.values().map(|by| (*by, "")).collect();
        if !buffered.is_empty() {
            let taken = w.inflight.iter().flat_map(|(_, b, _, _)| b.iter());
            for p in taken.chain(w.pending.iter()) {
                if let Some(id) = buffered.get_mut(&p.seq_no) {
                    *id = p.id.as_str();
                }
            }
            buffered.retain(|_, id| !id.is_empty());
        }
        // (what grows takes its room twice: here and in `commit_merge` all has its size from the start, as it is asked for)
        let mut last: HashMap<&str, (u64, (u64, u32))> = HashMap::with_capacity(buffered.len());
        if !buffered.is_empty() {
            let at: HashMap<u64, &SegState> = segs.iter().map(|s| (s.seg.id, s)).collect();
            for d in &w.pending_deletes {
                let Some(id) = w.replaced_by.get(d).and_then(|by| buffered.get(by)) else {
                    continue;
                };
                let (seg, row) = now(*d);
                let waits = matches!(
                    w.ids.get(*id),
                    Some(IdEntry {
                        loc: Some(Loc::Pending(_)),
                        ..
                    })
                );
                if let Some(s) = at.get(&seg).filter(|s| waits && s.live(row)) {
                    let seq = s.seg.idt.ver(row).1;
                    let e = last.entry(id).or_insert((seq, *d));
                    if seq > e.0 {
                        *e = (seq, *d);
                    }
                }
            }
        }
        let stay: std::collections::HashSet<(u64, u32)> = last.into_values().map(|x| x.1).collect();
        let mut kept = Vec::with_capacity(stay.len());
        // deletes in published segments
        let mut by_seg: HashMap<u64, Vec<u32>> = HashMap::new();
        for d in &w.pending_deletes {
            if stay.contains(d) {
                kept.push(*d);
            } else {
                let (s, r) = now(*d);
                by_seg.entry(s).or_default().push(r);
            }
        }
        for st in &mut segs {
            if let Some(rows) = by_seg.get(&st.seg.id) {
                let mut bm = st.deletes.as_deref().cloned().unwrap_or_default();
                bm.extend(rows.iter().copied());
                st.deletes = Some(Arc::new(bm));
            }
        }
        segs.retain(|s| s.live_count() > 0);
        (segs, published, kept)
    }

    /// The contents of a shard at one moment, for a repository snapshot: every operation acknowledged before the
    /// call, and of the later ones those and only those that came before that moment. Nothing is published:
    /// searches see what they saw (as a snapshot in Elasticsearch, which commits and does not refresh). The
    /// returned segments keep their files on disk for as long as they are held, whatever merges and deletes do.
    ///
    /// The moment is one at which no batch is being written out. Under a steady bulk stream there is none, so
    /// the writers start no new batch meanwhile (`ShardWrite::holds`): they go on filling the buffer.
    pub fn capture_shard(&self, id: u32) -> EsResult<(Vec<SegState>, u64)> {
        // (as a refresh: what it writes out on its way is missed by nobody)
        crate::memgov::apart(|| {
            crate::memgov::commit();
            self.capture_shard_now(id)
        })
    }

    fn capture_shard_now(&self, id: u32) -> EsResult<(Vec<SegState>, u64)> {
        let shard = &self.shards[id as usize];
        let poisoned = || EsError::new(500, "exception", "shard lock");
        struct Hold<'a>(&'a Shard);
        impl Drop for Hold<'_> {
            fn drop(&mut self) {
                let mut w = self.0.write.lock().unwrap_or_else(|p| p.into_inner());
                w.holds -= 1;
                drop(w);
                self.0.settled.notify_all();
            }
        }
        shard.write.lock().map_err(|_| poisoned())?.holds += 1;
        let _hold = Hold(shard);
        let mut w = shard.lock_settled()?;
        // the buffer is written out without the lock, only what came meanwhile under it
        for _ in 0..2 {
            if w.pending.is_empty() || w.base >= u32::MAX / 2 {
                break;
            }
            self.flush_unlocked(shard, w)?;
            w = shard.lock_settled()?;
        }
        self.flush_locked(&mut w, shard.id)?;
        let (segs, seq, kept) = self.staged(shard, &w);
        debug_assert!(kept.is_empty());
        drop(w);
        Ok((segs, seq))
    }

    /// Once the journal has grown, the segments written out so far get into the manifest before a refresh publishes
    /// them (as a flush in Elasticsearch, which does not make documents visible either). Else, under a bulk load without
    /// refreshes, a crash left all of it to be done again: a server did not answer for a minute.
    fn keep_flushed(&self, shard: &Shard) -> EsResult<()> {
        let Some(j) = self.journal.get().filter(|j| j.size().1 >= KEEP_FROM) else {
            return Ok(());
        };
        let mut w = shard.lock_unpublishing()?;
        let next = w.first_waiting();
        if w.flushed.is_empty() || next <= w.settled {
            return Ok(());
        }
        crate::memgov::granted(w.staging());
        let (segs, seq, _) = self.staged(shard, &w);
        self.write_local_manifest(shard.id, &segs, seq, next)?;
        w.settled = next;
        j.settle(shard.id, next);
        Ok(())
    }

    /// Publishes the segments written out so far (`flushed`) and the queued deletes. Documents still buffered or
    /// in a batch being written out stay unpublished, and so do the deletes of the rows they replace.
    ///
    /// The manifest goes to the disk without the lock of the shard: whoever reads a document by its `_id`, or writes one,
    /// does not wait for the disk. What is published is what there was when the lock went, and so is the number up to
    /// which the journal is not needed; what came meanwhile is left to the next refresh.
    fn publish(&self, shard: &Shard, w: rdb_common::sync::MutexGuard<'_, ShardWrite>) -> EsResult<()> {
        /// However it ends, the others do not wait for ever.
        struct Publishing<'a>(&'a Shard);
        impl Drop for Publishing<'_> {
            fn drop(&mut self) {
                self.0.write.lock().unwrap_or_else(|p| p.into_inner()).publishing = false;
                self.0.settled.notify_all();
            }
        }
        let poisoned = |_| EsError::new(500, "exception", "shard lock");
        let mut w = shard.settled.wait_while(w, |w| w.publishing).map_err(poisoned)?;
        // (the rows that go are noted a few times until it is done, in a part of what the operations on them took)
        crate::memgov::granted(w.staging());
        // (the buffered state is cleared only once the manifest is written: a storage error keeps it)
        let (segs, published, kept) = self.staged(shard, &w);
        let version = shard.snapshot().version;
        let next = w.first_waiting();
        // (both lists only grow until this is done)
        let (queued, flushed) = (w.pending_deletes.len(), w.flushed.len());
        w.publishing = true;
        let publishing = Publishing(shard);
        drop(w);
        // manifest — before swapping the snapshot: deleting old files (segment Drop) does not get ahead of it
        self.write_local_manifest(shard.id, &segs, published, next)?;
        let snap = Arc::new(ShardSnapshot::new(segs, version + 1));
        let mut w = shard.write.lock().map_err(poisoned)?;
        w.published_seq = published;
        w.settled = next;
        if let Some(j) = self.journal.get() {
            j.settle(shard.id, next);
        }
        let later = w.pending_deletes.split_off(queued);
        w.pending_deletes = kept;
        w.pending_deletes.extend(later);
        if w.pending_deletes.is_empty() {
            w.replaced_by.clear();
        } else {
            let wr = &mut *w;
            let k: std::collections::HashSet<(u64, u32)> = wr.pending_deletes.iter().copied().collect();
            wr.replaced_by.retain(|d, _| k.contains(d));
        }
        w.flushed.drain(..flushed);
        w.forget_tombs();
        let waits = !(w.inflight.is_empty() && w.pending.is_empty() && w.flushed.is_empty());
        w.dirty = waits || !w.pending_deletes.is_empty() || w.next_seq > published + 1;
        *shard
            .snap
            .write()
            .map_err(|_| EsError::new(500, "exception", "snapshot lock"))? = snap;
        drop(w);
        drop(publishing);
        Ok(())
    }

    /// Segment row order: index sort (index.sort.*) or indexing order.
    fn sort_order(&self, docs: &[&PendingDoc]) -> Vec<usize> {
        let mut order: Vec<usize> = (0..docs.len()).collect();
        let sort = self.settings.read().map(|s| s.sort_keys()).unwrap_or_default();
        if sort.is_empty() {
            return order;
        }
        let mapping = self.mapping();
        let keys: Vec<(u32, IndexSort)> = sort
            .into_iter()
            .filter_map(|k| Some((mapping.get(&k.field)?.col, k)))
            .collect();
        drop(mapping);
        fn get(d: &PendingDoc, col: u32, largest: bool) -> Option<&Val> {
            // (the further values are ascending)
            let further = || d.doc.extra.iter().rfind(|(c, _)| *c == col);
            let last = if largest { further() } else { None };
            last.or_else(|| d.doc.vals.iter().find(|(c, _)| *c == col))
                .map(|(_, v)| v)
        }
        // (found once: a document may have thousands of values)
        let mut found: Vec<Vec<Option<&Val>>> = Vec::with_capacity(docs.len());
        for d in docs {
            crate::util::paced(1);
            found.push(keys.iter().map(|(col, key)| get(d, *col, key.largest)).collect());
        }
        order.sort_by(|&a, &b| {
            for (i, (_, key)) in keys.iter().enumerate() {
                let (x, y) = (found[a][i], found[b][i]);
                let o = match (x, y) {
                    (None, None) => std::cmp::Ordering::Equal,
                    (None, Some(_)) => key.of_missing(),
                    (Some(_), None) => key.of_missing().reverse(),
                    (Some(x), Some(y)) => {
                        let o = match (x, y) {
                            (Val::S(a), Val::S(b)) => a.as_bytes().cmp(b.as_bytes()),
                            (Val::I(a), Val::I(b)) => a.cmp(b),
                            (Val::F(a), Val::F(b)) => a.total_cmp(b),
                            _ => std::cmp::Ordering::Equal,
                        };
                        if key.desc {
                            o.reverse()
                        } else {
                            o
                        }
                    }
                };
                if o != std::cmp::Ordering::Equal {
                    return o;
                }
            }
            std::cmp::Ordering::Equal
        });
        order
    }

    /// Merge the live rows of segments into one: order — concatenation of segments, then a stable sort by
    /// index.sort (as when building from documents). Columns are carried over from doc values one at a time, `_source` — in blocks.
    fn merge_streaming(&self, shard: u32, seg_id: u64, segs: &[SegState]) -> EsResult<Option<Seg>> {
        let mut rows: Vec<(u32, u32)> = Vec::new();
        for (si, st) in segs.iter().enumerate() {
            for r in 0..st.seg.rows {
                if st.live(r) {
                    rows.push((si as u32, r));
                }
            }
        }
        if rows.is_empty() {
            return Ok(None);
        }
        let mapping = self.mapping().clone();
        let sort = self.settings.read().map(|s| s.sort_keys()).unwrap_or_default();
        if !sort.is_empty() {
            let keys: Vec<(FieldDef, IndexSort)> = sort
                .into_iter()
                .filter_map(|k| Some((mapping.get(&k.field)?.clone(), k)))
                .collect();
            // (with the further values of the rows, where the largest one counts)
            type Column = (Arc<Dv>, Option<Arc<MultiCol>>);
            let mut dvs: Vec<Vec<Column>> = Vec::new();
            for (d, key) in &keys {
                let of = |st: &SegState| {
                    let further = key.largest.then(|| st.seg.multi.get(&d.col).cloned()).flatten();
                    Ok((st.seg.dv(d.col)?, further))
                };
                dvs.push(segs.iter().map(of).collect::<EsResult<_>>()?);
            }
            fn last(mv: &Option<Arc<MultiCol>>, row: usize) -> Option<(MvVals<'_>, usize)> {
                let mv = mv.as_ref()?;
                Some((mv.vals(), mv.range(row as u32).last()?))
            }
            let text = |(dv, mv): &Column, row: usize| -> Option<Arc<str>> {
                match (last(mv, row), &**dv) {
                    (Some((MvVals::K(c), i)), Dv::K { dict, .. }) => dict.get(c.get(i) as usize).cloned(),
                    _ => dv.str_arc(row),
                }
            };
            let float = |(dv, mv): &Column, row: usize| match last(mv, row) {
                Some((MvVals::F(v), i)) => v.get(i),
                Some((MvVals::I(v), i)) => v.get(i) as f64,
                _ => dv.f64(row).unwrap_or(0.0),
            };
            let int = |(dv, mv): &Column, row: usize| match last(mv, row) {
                Some((MvVals::I(v), i)) => v.get(i),
                _ => dv.i64(row).unwrap_or(0),
            };
            rows.sort_by(|a, b| {
                for (k, (d, key)) in keys.iter().enumerate() {
                    let (ca, cb) = (&dvs[k][a.0 as usize], &dvs[k][b.0 as usize]);
                    let (da, db) = (&ca.0, &cb.0);
                    let (ra, rb) = (a.1 as usize, b.1 as usize);
                    let (ha, hb) = (da.has(ra), db.has(rb));
                    let o = match (ha, hb) {
                        (false, false) => std::cmp::Ordering::Equal,
                        (false, true) => key.of_missing(),
                        (true, false) => key.of_missing().reverse(),
                        (true, true) => {
                            let o = match &d.ty {
                                FType::Keyword { .. } | FType::Ip | FType::Version
                                    if ca.1.is_some() || cb.1.is_some() =>
                                {
                                    let (x, y) = (text(ca, ra), text(cb, rb));
                                    x.as_deref()
                                        .unwrap_or("")
                                        .as_bytes()
                                        .cmp(y.as_deref().unwrap_or("").as_bytes())
                                }
                                FType::Keyword { .. } | FType::Ip | FType::Version => da
                                    .str(ra)
                                    .unwrap_or("")
                                    .as_bytes()
                                    .cmp(db.str(rb).unwrap_or("").as_bytes()),
                                t if t.is_float() => float(ca, ra).total_cmp(&float(cb, rb)),
                                _ => int(ca, ra).cmp(&int(cb, rb)),
                            };
                            if key.desc {
                                o.reverse()
                            } else {
                                o
                            }
                        }
                    };
                    if o != std::cmp::Ordering::Equal {
                        return o;
                    }
                }
                std::cmp::Ordering::Equal
            });
        }
        let base = format!("{}/{shard}/seg-{seg_id:08}", self.uuid);
        let bare = self.bare_from(shard, &mapping, segs)?;
        // the nested objects of the kept rows follow them into tables of the merged segment
        let nested = if segs.iter().any(|st| !st.seg.nested.is_empty()) {
            crate::nested::merge_tables(self, &base, seg_id, segs, &rows, bare.as_ref())?
        } else {
            Vec::new()
        };
        self.merge_rows(&base, None, seg_id, segs, &rows, nested, bare.as_ref())
            .map(Some)
    }

    /// What a merge of these segments leaves out of the sources, if it may: every operation in them is one that no copy
    /// takes apart again, and the text indexes are merged, not made from the sources (with an index sort they are).
    fn bare_from(&self, shard: u32, mapping: &Mapping, segs: &[SegState]) -> EsResult<Option<crate::keptsource::Bare>> {
        let lossy = segs.iter().any(|st| st.seg.src.kept != Kept::Whole);
        let sorted = self.settings.read().map_or(true, |s| !s.sort_keys().is_empty());
        let stored = self.shards[shard as usize].stored.load(Ordering::SeqCst);
        let late = |st: &SegState| -> EsResult<bool> {
            Ok(stored != u64::MAX && st.seg.idt.all_vers()?.iter().any(|(_, seq)| *seq >= stored))
        };
        let mut may = !mapping.source.is_whole() && !sorted && segs.iter().all(|st| st.seg.src.current());
        for st in segs {
            may = may && !late(st)?;
        }
        if may || lossy {
            // (an index that is missing is made while its texts are there: a field that came after the segment)
            for st in segs {
                for seg in std::iter::once(&*st.seg).chain(st.seg.nested.iter().map(|t| &*t.seg)) {
                    let scope = seg.child.as_ref().map(|c| c.path.as_str());
                    let texts = mapping.fields.values().filter(|f| f.ty.is_text() && f.in_scope(scope));
                    seg.prebuild_text(&texts.cloned().collect::<Vec<_>>(), &self.analyzers)?;
                }
            }
        }
        Ok(may.then(|| crate::keptsource::Bare::of(mapping)))
    }

    /// Writes the given rows of segments, in this order, as one segment (`child` — as a table of nested
    /// objects, whose rows have no `_id` and no version).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn merge_rows(
        &self,
        base: &str,
        child: Option<ChildOf>,
        seg_id: u64,
        segs: &[SegState],
        rows: &[(u32, u32)],
        nested: Vec<NestedTable>,
        bare: Option<&crate::keptsource::Bare>,
    ) -> EsResult<Seg> {
        let mapping = self.mapping().clone();
        let n = rows.len();
        let file = |ext: &str| seg_file(base, child.as_ref(), ext);
        let mut w = SegmentWriter::create(
            &*self.storage,
            &file("seg"),
            WriteOpts {
                block_rows: block_rows(&self.storage),
                compression: Compression::Lz4,
            },
        )?;
        // (`_id` is not a column: the id table holds it; segments written before keep an unread column 0)
        if legacy_layout(base) && child.is_none() {
            let mut curs: Vec<_> = segs.iter().map(|st| st.seg.idt.cursor()).collect();
            let mut ids = StrVec::with_capacity(n, n * 16);
            for &(si, r) in rows {
                ids.push(curs[si as usize].get(r));
            }
            let opts = KeywordOpts {
                inverted: Some(false),
                bloom: false,
            };
            w.write_keyword(0, &ids, None, opts)?;
        }
        let mut multi = MultiCols::new();
        let mut shapes = HashMap::new();
        // (a range field is two columns of its bounds' type)
        let mut jobs: Vec<(u32, &FType)> = Vec::new();
        for d in mapping
            .fields
            .values()
            .filter(|f| !f.ty.is_text() && f.alias_of.is_none())
        {
            let (ncols, ty) = match &d.ty {
                FType::GeoPoint => (2, &d.ty),
                FType::GeoShape => (4, &d.ty),
                FType::Range(kind) => (2, kind.column_type()),
                ty => (1, ty),
            };
            jobs.extend((0..ncols).map(|k| (d.col + k, ty)));
        }
        // the columns are encoded a few at a time in parallel (each holds its inputs decoded) and written in
        // order: the file is the same as from one column after the other
        let opts = w.opts();
        let encode = |&(col, ty): &(u32, &FType)| -> EsResult<Option<(PreparedCol, Option<Arc<MultiCol>>)>> {
            if matches!(ty, FType::Keyword { .. } | FType::Ip | FType::Version) && !merge_by_strings(base) {
                if let Some(inputs) = keyword_inputs(segs, col)? {
                    return merge_keyword(&opts, segs, rows, col, &inputs);
                }
            }
            let dvs: Vec<Arc<Dv>> = segs.iter().map(|st| st.seg.dv_uncached(col)).collect::<EsResult<_>>()?;
            let valid = Bitmap::from_fn(n, |i| dvs[rows[i].0 as usize].has(rows[i].1 as usize));
            if valid.count_ones() == 0 {
                return Ok(None);
            }
            let vref = (!valid.all()).then_some(&valid);
            // the multi-value structures of the inputs for this column (none for most columns)
            let mvs: Vec<Option<&Arc<MultiCol>>> = segs.iter().map(|st| st.seg.multi.get(&col)).collect();
            let has_mv = mvs.iter().any(|m| m.is_some());
            Ok(Some(match ty {
                FType::Keyword { .. } | FType::Ip | FType::Version => {
                    let mut sv = StrVec::with_capacity(n, 0);
                    for &(si, r) in rows {
                        sv.push(dvs[si as usize].str(r as usize).unwrap_or("").as_bytes());
                    }
                    if !has_mv {
                        let p = SegmentWriter::prepare_keyword(&opts, &sv, vref, &[], KeywordOpts::default())?;
                        return Ok(Some((p, None)));
                    }
                    // further values travel as strings: every input has its own dictionary
                    let mut ex: Vec<(u32, &[u8])> = Vec::new();
                    for (row, &(si, r)) in rows.iter().enumerate() {
                        let (Some(m), Dv::K { dict, .. }) = (mvs[si as usize], &*dvs[si as usize]) else {
                            continue;
                        };
                        if let MvVals::K(codes) = m.vals() {
                            for c in codes.slice(m.range(r)) {
                                if let Some(s) = dict.get(c as usize) {
                                    ex.push((row as u32, s.as_bytes()));
                                }
                            }
                        }
                    }
                    let ex_vals: Vec<&[u8]> = ex.iter().map(|e| e.1).collect();
                    let p = SegmentWriter::prepare_keyword(&opts, &sv, vref, &ex_vals, KeywordOpts::default())?;
                    let mut mc = None;
                    if !ex.is_empty() {
                        let dict = sorted_dict(
                            (0..n)
                                .filter(|i| valid.get(*i))
                                .map(|i| sv.get(i))
                                .chain(ex_vals.iter().copied()),
                        );
                        let pairs: Vec<(u32, u32)> = ex
                            .iter()
                            .map(|(r, v)| (*r, dict.binary_search(v).unwrap_or(0) as u32))
                            .collect();
                        mc = Some(Arc::new(MultiCol::build(&pairs, MvData::K)));
                    }
                    (p, mc)
                }
                t if t.is_float() || matches!(t, FType::GeoPoint | FType::GeoShape) => {
                    let p = SegmentWriter::prepare_f64_with(&opts, n, vref, |i| {
                        let (si, r) = rows[i];
                        dvs[si as usize].f64(r as usize).unwrap_or(0.0)
                    });
                    let mut mc = None;
                    if has_mv {
                        let mut pairs: Vec<(u32, f64)> = Vec::new();
                        for (row, &(si, r)) in rows.iter().enumerate() {
                            if let Some(m) = mvs[si as usize] {
                                if let MvVals::F(v) = m.vals() {
                                    pairs.extend(v.slice(m.range(r)).map(|x| (row as u32, x)));
                                }
                            }
                        }
                        if !pairs.is_empty() {
                            mc = Some(Arc::new(MultiCol::build(&pairs, MvData::F)));
                        }
                    }
                    (p, mc)
                }
                _ => {
                    let p = SegmentWriter::prepare_i64_with(&opts, n, vref, |i| {
                        let (si, r) = rows[i];
                        dvs[si as usize].i64(r as usize).unwrap_or(0)
                    });
                    let mut mc = None;
                    if has_mv {
                        let mut pairs: Vec<(u32, i64)> = Vec::new();
                        for (row, &(si, r)) in rows.iter().enumerate() {
                            if let Some(m) = mvs[si as usize] {
                                if let MvVals::I(v) = m.vals() {
                                    pairs.extend(v.slice(m.range(r)).map(|x| (row as u32, x)));
                                }
                            }
                        }
                        if !pairs.is_empty() {
                            mc = Some(Arc::new(MultiCol::build(&pairs, MvData::I)));
                        }
                    }
                    (p, mc)
                }
            }))
        };
        // (fewer when the columns of this many rows would not fit into the memory of a merge)
        let sizes = crate::memgov::sizes();
        let fit = sizes.merge_bytes.saturating_sub(n * MERGE_ROW_BYTES) / (n * MERGE_COL_BYTES).max(1);
        for wave in jobs.chunks(fit.clamp(1, sizes.merge_cols)) {
            crate::memgov::settle();
            use rayon::prelude::*;
            let done: Vec<EsResult<Option<(PreparedCol, Option<Arc<MultiCol>>)>>> =
                wave.par_iter().map(encode).collect();
            for (&(col, _), r) in wave.iter().zip(done) {
                if let Some((p, mc)) = r? {
                    w.write_prepared(col, p)?;
                    if let Some(mc) = mc {
                        multi.insert(col, mc);
                    }
                }
            }
        }
        for d in mapping
            .fields
            .values()
            .filter(|f| matches!(f.ty, FType::GeoShape) && f.alias_of.is_none())
        {
            let rings: Vec<Option<Arc<Vec<Rings>>>> = rows
                .iter()
                .map(|&(si, r)| {
                    segs[si as usize]
                        .seg
                        .shapes
                        .get(&d.path)
                        .and_then(|v| v.get(r as usize).cloned().flatten())
                })
                .collect();
            if rings.iter().any(|x| x.is_some()) {
                shapes.insert(d.path.clone(), Arc::new(rings));
            }
        }
        let seg_sum = w.finish()?;
        // _source: a block of a source whose rows all come over, in order and together, is copied as it is;
        // the other documents are packed into new blocks
        let src_path = file("src");
        let legacy = legacy_layout(base);
        let mut sw = SrcWriter::create(&*self.storage, &src_path, legacy)?;
        let bare = bare.filter(|_| !legacy);
        sw.kept = match bare {
            Some(_) => Kept::Bare,
            None if segs.iter().any(|st| st.seg.src.kept != Kept::Whole) => Kept::Part,
            None => Kept::Whole,
        };
        let within = child.as_ref().map(|c| c.path.as_str());
        if sw.kept != Kept::Whole {
            let texts = mapping.fields.values().filter(|f| f.ty.is_text() && f.in_scope(within));
            sw.texts = texts.map(|f| f.col).collect();
            sw.texts.sort_unstable();
        }
        let mut memo: Vec<Option<(usize, Arc<SrcBlock>)>> = vec![None; segs.len()];
        // per source: where the bytes hinted to be read in end
        let mut hinted: Vec<usize> = vec![0; segs.len()];
        let mut i = 0usize;
        while i < n {
            let (si, r) = rows[i];
            let seg = &segs[si as usize].seg;
            let bare = bare.filter(|_| seg.src.kept != Kept::Bare);
            if seg.src.current() && !legacy && bare.is_none() {
                let b = seg.src.block_of(r);
                let h = &mut hinted[si as usize];
                let at = seg
                    .src
                    .stored(b)
                    .map_or(0, |s| s.as_ptr() as usize - seg.src.map.bytes().as_ptr() as usize);
                if at + SRC_READ_AHEAD / 2 >= *h {
                    seg.src.prefetch(at, SRC_READ_AHEAD);
                    *h = at + SRC_READ_AHEAD;
                }
                let br = seg.src.block_rows(b);
                let c = br.len();
                if br.start == r
                    && c > 0
                    && i + c <= n
                    && rows[i..i + c]
                        .iter()
                        .zip(br)
                        .all(|(&(s2, r2), want)| s2 == si && r2 == want)
                {
                    sw.copy(seg.src.whole(b)?, c as u32)?;
                    i += c;
                    continue;
                }
            }
            let raw = seg.source_in(r, &mut memo[si as usize])?;
            match bare {
                Some(b) => sw.push(&b.strip(raw, within)?)?,
                None => sw.push(raw)?,
            }
            i += 1;
        }
        let (src_blocks, src_sum) = sw.finish()?;
        drop(memo);
        let mut ignored = IgnoredRows::default();
        let mut routing = HashMap::new();
        for (row, &(si, r)) in rows.iter().enumerate() {
            if let Some(v) = segs[si as usize].seg.ignored.get(&r) {
                ignored.add(row as u32, v.iter().map(|n| &**n));
            }
            if let Some(v) = segs[si as usize].seg.routing.get(&r) {
                routing.insert(row as u32, v.clone());
            }
        }
        // the files of the segment parts (ids, vectors, multi-values, ...), before the meta file
        let defs = column_defs(&mapping);
        let reader = SegmentReader::open_one_zero(self.storage.clone(), &file("seg"), self.cache.clone())?;
        let out = crate::segparts::merge_all(&crate::segparts::MergeCx::new(
            self,
            &self.storage,
            base,
            child.as_ref(),
            &defs,
            segs,
            rows,
            &multi,
            &reader,
        ))?;
        drop(multi);
        let idt = out.idt.unwrap_or_else(crate::idtable::IdTable::empty);
        let vectors = out.vectors.unwrap_or_default();
        let multi = out.multi.unwrap_or_default();
        let (ignored, shapes) = (Arc::new(ignored.out), Arc::new(shapes));
        let meta = SegMeta {
            rows: n as u32,
            ids: Vec::new(),
            vers: Vec::new(),
            src_blocks: src_blocks.clone(),
            ignored: ignored.clone(),
            shapes: shapes.clone(),
        };
        let pack = match child {
            None => pack_parts(self.storage.as_ref(), base)?,
            Some(_) => None,
        };
        let meta_sum = write_meta(&*self.storage, &file("meta"), |w| {
            encode_meta_r(w, &meta, &multi_markers(&multi), &vectors, &nested, &routing)
        })?;
        let name = |ext: &str| child.as_ref().map_or(ext.to_string(), |c| format!("{}{ext}", c.tag));
        let own = [
            (name("seg"), (seg_sum.bytes, seg_sum.crc32)),
            (name("src"), src_sum),
            (name("meta"), meta_sum),
        ];
        let sums = sums_of(&nested, own, pack);
        let src = SrcFile::open(&*self.storage, &src_path, src_blocks, n as u32)?;
        let _firm = rdb_common::sync::Firm::new();
        seg_opened(base, child.as_ref());
        Ok(Seg {
            id: seg_id,
            base: base.to_string(),
            rows: n as u32,
            reader,
            idt,
            src,
            src_path,
            ignored,
            routing,
            shapes,
            multi,
            vectors,
            nested,
            child: child.map(Box::new),
            vix_cache: Default::default(),
            keep: Default::default(),
            store_bytes: Default::default(),
            added: Default::default(),
            newest: Default::default(),
            long_values: Default::default(),
            sums,
            storage: self.storage.clone(),
            cache: self.cache.clone(),
            mapping: self.mapping.shared(),
            usage: self.tracker(base),
        })
    }

    /// Where the files of a segment are, until all of them are written.
    fn unfinished(&self, shard: u32, seg_id: u64) -> Unfinished<'_> {
        Unfinished {
            storage: &*self.storage,
            dir: format!("{}/{shard}/", self.uuid),
            name: format!("seg-{seg_id:08}."),
            done: false,
        }
    }

    /// Build a segment from documents. Returns the segment and the row order (document number in the input).
    fn build_segment(&self, shard: u32, seg_id: u64, docs: Vec<&PendingDoc>) -> EsResult<(Seg, Vec<usize>)> {
        in_build_pool(|| self.build_segment_here(shard, seg_id, docs))
    }

    fn build_segment_here(&self, shard: u32, seg_id: u64, docs: Vec<&PendingDoc>) -> EsResult<(Seg, Vec<usize>)> {
        let mut files = self.unfinished(shard, seg_id);
        let order = self.sort_order(&docs);
        let base = format!("{}/{shard}/seg-{seg_id:08}", self.uuid);
        // the nested objects of the documents go to tables of their own, in the order of the rows
        let nested = if docs.iter().any(|d| !d.doc.nested.is_empty()) {
            crate::nested::build_tables(self, &base, seg_id, &docs, &order)?
        } else {
            Vec::new()
        };
        let seg = self.build_rows(&base, None, seg_id, &docs, &order, nested)?;
        files.done = true;
        Ok((seg, order))
    }

    /// Writes documents, in the given order, as a segment (`child` — nested objects as a table of them,
    /// whose rows have no `_id` and no version).
    pub(crate) fn build_rows(
        &self,
        base: &str,
        child: Option<ChildOf>,
        seg_id: u64,
        docs: &[&PendingDoc],
        order: &[usize],
        nested: Vec<NestedTable>,
    ) -> EsResult<Seg> {
        let n = docs.len();
        let file = |ext: &str| seg_file(base, child.as_ref(), ext);
        let opts = WriteOpts {
            block_rows: block_rows(&self.storage),
            compression: Compression::Lz4,
        };
        let mut w = SegmentWriter::create(&*self.storage, &file("seg"), opts)?;
        // (`_id` is not a column: the id table holds it)
        if legacy_layout(base) {
            let mut ids = StrVec::with_capacity(n, n * 16);
            for &i in order {
                ids.push(docs[i].id.as_bytes());
            }
            let opts = KeywordOpts {
                inverted: Some(false),
                bloom: false,
            };
            w.write_keyword(0, &ids, None, opts)?;
        }
        // columns by mapping fields
        let defs = column_defs(&self.mapping());
        let mut col_rows = ColRows {
            rows: n,
            vals: HashMap::new(),
        };
        for (row, &i) in order.iter().enumerate() {
            for (c, v) in &docs[i].doc.vals {
                col_rows.vals.entry(*c).or_default().push((row as u32, v));
            }
        }
        // further values of multi-valued rows by column: (row, value), in row order
        let mut extra_rows: HashMap<u32, Vec<(u32, &Val)>> = HashMap::new();
        for (row, &i) in order.iter().enumerate() {
            for (c, v) in &docs[i].doc.extra {
                extra_rows.entry(*c).or_default().push((row as u32, v));
            }
        }
        let mut multi = MultiCols::new();
        let mut shapes = HashMap::new();
        for d in &defs {
            let Some(vals) = col_rows.get(d.col) else { continue };
            let vals = &vals;
            let valid = Bitmap::from_fn(n, |i| vals[i].is_some());
            let vref = (!valid.all()).then_some(&valid);
            let extra = extra_rows.get(&d.col);
            match &d.ty {
                FType::Keyword { .. } | FType::Ip | FType::Version => {
                    let mut s = StrVec::with_capacity(n, 0);
                    for v in vals {
                        s.push(match v {
                            Some(Val::S(x)) => x.as_bytes(),
                            _ => b"",
                        });
                    }
                    let Some(extra) = extra else {
                        w.write_keyword(d.col, &s, vref, KeywordOpts::default())?;
                        continue;
                    };
                    let ex: Vec<(u32, &[u8])> = extra
                        .iter()
                        .filter_map(|(r, v)| {
                            if let Val::S(x) = v {
                                Some((*r, x.as_bytes()))
                            } else {
                                None
                            }
                        })
                        .collect();
                    let ex_vals: Vec<&[u8]> = ex.iter().map(|e| e.1).collect();
                    w.write_keyword_with_dict(d.col, &s, vref, &ex_vals, KeywordOpts::default())?;
                    let dict = sorted_dict(
                        (0..n)
                            .filter(|i| valid.get(*i))
                            .map(|i| s.get(i))
                            .chain(ex_vals.iter().copied()),
                    );
                    let pairs: Vec<(u32, u32)> = ex
                        .iter()
                        .map(|(r, v)| (*r, dict.binary_search(v).unwrap_or(0) as u32))
                        .collect();
                    multi.insert(d.col, Arc::new(MultiCol::build(&pairs, MvData::K)));
                }
                FType::GeoPoint => {
                    let lat: Vec<f64> = vals
                        .iter()
                        .map(|v| if let Some(Val::Geo(a, _)) = v { *a } else { 0.0 })
                        .collect();
                    let lon: Vec<f64> = vals
                        .iter()
                        .map(|v| if let Some(Val::Geo(_, b)) = v { *b } else { 0.0 })
                        .collect();
                    w.write_f64(d.col, &lat, vref)?;
                    w.write_f64(d.col + 1, &lon, vref)?;
                    if let Some(extra) = extra {
                        let pts: Vec<(u32, f64, f64)> = extra
                            .iter()
                            .filter_map(|(r, v)| {
                                if let Val::Geo(a, b) = v {
                                    Some((*r, *a, *b))
                                } else {
                                    None
                                }
                            })
                            .collect();
                        let lats: Vec<(u32, f64)> = pts.iter().map(|p| (p.0, p.1)).collect();
                        let lons: Vec<(u32, f64)> = pts.iter().map(|p| (p.0, p.2)).collect();
                        multi.insert(d.col, Arc::new(MultiCol::build(&lats, MvData::F)));
                        multi.insert(d.col + 1, Arc::new(MultiCol::build(&lons, MvData::F)));
                    }
                }
                FType::GeoShape => {
                    for k in 0..4 {
                        let x: Vec<f64> = vals
                            .iter()
                            .map(|v| if let Some(Val::Shape(b, _)) = v { b[k] } else { 0.0 })
                            .collect();
                        w.write_f64(d.col + k as u32, &x, vref)?;
                    }
                    let rings: Vec<Option<Arc<Vec<Rings>>>> = vals
                        .iter()
                        .map(|v| {
                            if let Some(Val::Shape(_, r)) = v {
                                Some(r.clone())
                            } else {
                                None
                            }
                        })
                        .collect();
                    shapes.insert(d.path.clone(), Arc::new(rings));
                }
                FType::DenseVector(_) => {
                    // the column marks the rows that have a vector; the vectors go to the vector file
                    w.write_i64(d.col, &vec![1i64; n], vref)?;
                }
                t if t.is_float() => {
                    let x: Vec<f64> = vals
                        .iter()
                        .map(|v| if let Some(Val::F(f)) = v { *f } else { 0.0 })
                        .collect();
                    w.write_f64(d.col, &x, vref)?;
                    if let Some(extra) = extra {
                        let pairs: Vec<(u32, f64)> = extra
                            .iter()
                            .filter_map(|(r, v)| if let Val::F(f) = v { Some((*r, *f)) } else { None })
                            .collect();
                        multi.insert(d.col, Arc::new(MultiCol::build(&pairs, MvData::F)));
                    }
                }
                _ => {
                    let x: Vec<i64> = vals
                        .iter()
                        .map(|v| if let Some(Val::I(f)) = v { *f } else { 0 })
                        .collect();
                    w.write_i64(d.col, &x, vref)?;
                    if let Some(extra) = extra {
                        let pairs: Vec<(u32, i64)> = extra
                            .iter()
                            .filter_map(|(r, v)| if let Val::I(f) = v { Some((*r, *f)) } else { None })
                            .collect();
                        multi.insert(d.col, Arc::new(MultiCol::build(&pairs, MvData::I)));
                    }
                }
            }
        }
        let seg_sum = w.finish()?;
        // _source in blocks, beside the parts' files
        let src_path = file("src");
        let write_src = || -> EsResult<(Vec<(u64, u32, u32)>, Sum)> {
            let mut sw = SrcWriter::create(&*self.storage, &src_path, legacy_layout(base))?;
            // (indexed vectors are kept in the vector file only, see `vectors::stored_sources`)
            let stripped = crate::vectors::stored_sources(self, docs, order, child.is_some());
            let in_order: Vec<&[u8]> = match &stripped {
                Some(s) => order
                    .iter()
                    .zip(s)
                    .map(|(&i, s)| s.as_deref().unwrap_or(&docs[i].source))
                    .collect(),
                None => order.iter().map(|&i| &*docs[i].source).collect(),
            };
            sw.push_all(&in_order)?;
            sw.finish()
        };
        let mut ignored = IgnoredRows::default();
        let mut routing = HashMap::new();
        for (row, &i) in order.iter().enumerate() {
            if let Some(r) = &docs[i].doc.routing {
                routing.insert(row as u32, Arc::from(r.as_str()));
            }
            ignored.add(row as u32, docs[i].doc.ignored.iter().map(String::as_str));
        }
        let reader = SegmentReader::open_one_zero(self.storage.clone(), &file("seg"), self.cache.clone())?;
        // the files of the segment parts (ids, vectors, multi-values, ...), before the meta file
        let build_parts = || {
            crate::segparts::build_all(&crate::segparts::BuildCx {
                index: self,
                storage: &self.storage,
                base,
                child: child.as_ref(),
                defs: &defs,
                rows: n as u32,
                docs,
                order,
                cols: &col_rows,
                extra: &extra_rows,
                multi: &multi,
                reader: &reader,
            })
        };
        let (src_blocks, out) = rayon::join(write_src, build_parts);
        let ((src_blocks, src_sum), out) = (src_blocks?, out?);
        drop(multi);
        let idt = out.idt.unwrap_or_else(crate::idtable::IdTable::empty);
        let vectors = out.vectors.unwrap_or_default();
        let multi = out.multi.unwrap_or_default();
        let (ignored, shapes) = (Arc::new(ignored.out), Arc::new(shapes));
        let meta = SegMeta {
            rows: n as u32,
            ids: Vec::new(),
            vers: Vec::new(),
            src_blocks: src_blocks.clone(),
            ignored: ignored.clone(),
            shapes: shapes.clone(),
        };
        let pack = match child {
            None => pack_parts(self.storage.as_ref(), base)?,
            Some(_) => None,
        };
        let meta_sum = write_meta(&*self.storage, &file("meta"), |w| {
            encode_meta_r(w, &meta, &multi_markers(&multi), &vectors, &nested, &routing)
        })?;
        let name = |ext: &str| child.as_ref().map_or(ext.to_string(), |c| format!("{}{ext}", c.tag));
        let own = [
            (name("seg"), (seg_sum.bytes, seg_sum.crc32)),
            (name("src"), src_sum),
            (name("meta"), meta_sum),
        ];
        let sums = sums_of(&nested, own, pack);
        let src = SrcFile::open(&*self.storage, &src_path, src_blocks, n as u32)?;
        let _firm = rdb_common::sync::Firm::new();
        seg_opened(base, child.as_ref());
        let seg = Seg {
            id: seg_id,
            base: base.to_string(),
            rows: n as u32,
            reader,
            idt,
            src,
            src_path,
            ignored,
            routing,
            shapes,
            multi,
            vectors,
            nested,
            child: child.map(Box::new),
            vix_cache: Default::default(),
            keep: Default::default(),
            store_bytes: Default::default(),
            added: Default::default(),
            newest: Default::default(),
            long_values: Default::default(),
            sums,
            storage: self.storage.clone(),
            cache: self.cache.clone(),
            mapping: self.mapping.shared(),
            usage: self.tracker(base),
        };
        Ok(seg)
    }

    /// Merge the segments of each shard into at most `max`, or more where the memory is short (the columns are merged,
    /// the blocks of `_source` are copied).
    pub fn force_merge(&self, max: usize) -> EsResult<()> {
        self.forcemerge(Forced::To(max))
    }

    /// `_forcemerge` of all shards.
    pub fn forcemerge(&self, how: Forced) -> EsResult<()> {
        crate::memgov::commit();
        match how {
            Forced::Needed => self.merge_as_needed(),
            how => self.force_merge_shards(how, &|_| true, &|| true),
        }
    }

    /// [`Index::forcemerge`] of one shard (in a cluster: of a primary copy of this node).
    /// `allowed`: whether the copy may still publish what was merged.
    pub fn forcemerge_shard(&self, shard_id: u32, how: Forced, allowed: &dyn Fn() -> bool) -> EsResult<()> {
        /// The places of the shards that are merged at once on this node, however many it is asked for: each merge takes
        /// memory of its own.
        struct Place;
        static TAKEN: (Mutex<usize>, rdb_common::sync::Condvar) = (Mutex::new(0), rdb_common::sync::Condvar::new());
        impl Drop for Place {
            fn drop(&mut self) {
                *TAKEN.0.lock().unwrap_or_else(|p| p.into_inner()) -= 1;
                TAKEN.1.notify_one();
            }
        }
        crate::memgov::commit();
        let most = crate::memgov::sizes().merge_shards.max(1);
        let taken = TAKEN.0.lock().unwrap_or_else(|p| p.into_inner());
        let mut taken = (TAKEN.1.wait_while(taken, |n| *n >= most)).unwrap_or_else(|p| p.into_inner());
        *taken += 1;
        drop(taken);
        let _place = Place;
        if how != Forced::Needed {
            return self.force_merge_shards(how, &|x| x == shard_id, allowed);
        }
        self.refresh_shard_id(shard_id)?;
        self.merge_shard_as_needed(shard_id, MAX_MERGES_AT_ONCE, allowed)
    }

    /// Merges a shard until the merge policy asks for nothing more. (A merge that lost its sources to one in the
    /// background returns false, too.)
    fn merge_shard_as_needed(&self, shard_id: u32, width: usize, allowed: &dyn Fn() -> bool) -> EsResult<()> {
        while allowed() && self.merge_some(shard_id, allowed, width, true)? || self.merge_wanted(shard_id, true) {}
        Ok(())
    }

    /// `_forcemerge` without `max_num_segments`: publishes the buffers, then merges what the merge policy asks for.
    fn merge_as_needed(&self) -> EsResult<()> {
        self.refresh()?;
        // shards side by side, a few at a time (each merge holds its inputs of a few columns decoded)
        let shards_at_once = crate::merge_policy::SHARDS_AT_ONCE.min(crate::memgov::sizes().merge_shards);
        let threads = shards_at_once.min(self.shards.len());
        // the merges of a shard side by side, more of them when fewer shards merge at once
        let width = (MERGES_AT_ONCE * shards_at_once / threads.max(1)).min(MAX_MERGES_AT_ONCE);
        let next = AtomicUsize::new(0);
        let work = || -> EsResult<()> {
            loop {
                let Some(shard) = self.shards.get(next.fetch_add(1, Ordering::SeqCst)) else {
                    return Ok(());
                };
                self.merge_shard_as_needed(shard.id, width, &|| true)?;
            }
        };
        rdb_common::thread::scope(|sc| {
            let hs: Vec<_> = (1..threads).map(|_| sc.spawn(work)).collect();
            let mut r = work();
            for h in hs {
                let x = h
                    .join()
                    .unwrap_or_else(|_| Err(EsError::new(500, "exception", "merge thread panicked")));
                if r.is_ok() {
                    r = x;
                }
            }
            r
        })
    }

    /// Whether the merge policy asks for a merge of the shard as it stands; `asked` as in [`Index::merge_some`].
    pub(crate) fn merge_wanted(&self, shard_id: u32, asked: bool) -> bool {
        self.shards.get(shard_id as usize).is_some_and(|shard| {
            let snap = shard.snapshot();
            let fewer = if asked { u64::MAX } else { shard.fewer_rows() };
            let max_rows = self.merge_rows_max(&snap.segs).min(fewer);
            let any = fewer == u64::MAX;
            crate::merge_policy::pick_within(&Self::merge_sizes(&snap.segs), max_rows, any).is_some()
        })
    }

    /// About how many bytes a merge of these segments holds per row: its gather list, row map and id table
    /// ([`MERGE_ROW_BYTES`]), one column ([`MERGE_COL_BYTES`]), and the vectors of a field with their graph, or the long
    /// values of one.
    fn merge_bytes_per_row(&self, segs: &[SegState]) -> f64 {
        let rows: u64 = segs.iter().map(|s| s.seg.rows as u64).sum();
        let nested: u64 = segs
            .iter()
            .flat_map(|s| s.seg.nested.iter())
            .map(|t| t.seg.rows as u64)
            .sum();
        let mapping = self.mapping();
        let mut links: HashMap<u32, u64> = HashMap::new();
        let mut vectors: HashMap<u32, u64> = HashMap::new();
        let tables = segs.iter().flat_map(|s| s.seg.nested.iter()).map(|t| &t.seg.vectors);
        for d in segs.iter().map(|s| &s.seg.vectors).chain(tables).flatten() {
            let elem = if d.elem == crate::vectors::Elem::Float { 9 } else { 2 };
            // (read from the sources, gathered, and for floats in their int8 form; the links of the graph)
            let links = *links
                .entry(d.col)
                .or_insert_with(|| crate::vectors::link_bytes(mapping.fields.values().find(|f| f.col == d.col)));
            *vectors.entry(d.col).or_default() += d.count as u64 * (d.width as u64 * elem + links);
        }
        let all = (rows + nested) * (MERGE_ROW_BYTES + MERGE_COL_BYTES) as u64;
        let mut long: HashMap<u32, LongValues> = HashMap::new();
        let tables = segs.iter().flat_map(|s| s.seg.nested.iter()).map(|t| &*t.seg);
        for (col, v) in segs
            .iter()
            .map(|s| &*s.seg)
            .chain(tables)
            .flat_map(|s| s.long_values(&mapping))
        {
            let of = long.entry(*col).or_default();
            of.widest += v.widest;
            of.stored += v.stored;
        }
        // (a chunk of each source, which a chunk of the new dictionary may be made of all, and that dictionary)
        let long = long.values().map(|v| 2 * v.widest + v.stored);
        let widest = vectors.values().copied().chain(long).max().unwrap_or(0);
        (all + widest) as f64 / rows.max(1) as f64
    }

    /// Rows one merge of these segments may have so that it fits into the memory of the node.
    fn merge_rows_max(&self, segs: &[SegState]) -> u64 {
        let bytes = crate::memgov::sizes().merge_bytes;
        if bytes == usize::MAX {
            return u64::MAX;
        }
        (bytes as f64 / self.merge_bytes_per_row(segs)) as u64
    }

    /// The segments a `_forcemerge` to `max` merges next; `None`: done. All of them, unless they are more than
    /// [`FORCED_SOURCES_MAX`](crate::merge_policy::FORCED_SOURCES_MAX) or more than the memory of the node can
    /// hold: then the smallest ones, as many as fit at a time; memory may leave more than `max` segments.
    fn forced_pick(&self, segs: &[SegState], how: Forced) -> Option<Vec<usize>> {
        let max = match how {
            Forced::To(max) => max,
            Forced::Needed => return None,
            Forced::Expunge => {
                return crate::merge_policy::pick_expunged(&Self::merge_sizes(segs), self.merge_rows_max(segs))
            }
        };
        let need = segs.len() > max.max(1) || segs.iter().any(|s| s.deletes.is_some()) && max == 1;
        if !need || segs.is_empty() {
            return None;
        }
        let sizes = Self::merge_sizes(segs);
        let max_rows = self.merge_rows_max(segs);
        if max <= 1
            && segs.len() <= crate::merge_policy::FORCED_SOURCES_MAX
            && sizes.iter().map(|s| s.live).sum::<u64>() <= max_rows
        {
            return Some((0..segs.len()).collect());
        }
        let next = crate::merge_policy::pick_forced(&sizes, max, max_rows, max == 1);
        if next.is_none() {
            rdb_common::log!(rdb_common::log::Module::Ingest, rdb_common::log::Level::Warn, "force merge stopped before the requested number of segments: merging more would not fit into the memory of the node"; index = self.name.as_str(), segments = segs.len() as u64, max_num_segments = max as u64);
        }
        next
    }

    fn merge_sizes(segs: &[SegState]) -> Vec<crate::merge_policy::SegSize> {
        segs.iter()
            .map(|s| crate::merge_policy::SegSize {
                rows: s.seg.rows as u64,
                live: s.live_count(),
            })
            .collect()
    }

    /// Merge of selected shards only (in a cluster — the primary copies of this node).
    fn force_merge_shards(&self, how: Forced, only: &dyn Fn(u32) -> bool, allowed: &dyn Fn() -> bool) -> EsResult<()> {
        for shard in &self.shards {
            if only(shard.id) {
                self.refresh_shard(shard)?;
            }
        }
        // merged segments to warm once all shards are merged: warmed at once, one shard's would sit in the cache
        // while the next shard merges
        let mut merged_segs: Vec<(&Shard, u64)> = Vec::new();
        for shard in &self.shards {
            if !only(shard.id) {
                continue;
            }
            // the merge runs without the shard lock (writes and realtime GETs go on); the lock is taken only to
            // publish it. A background merge that replaced a source meanwhile makes the commit fail: start over.
            // (a client that does not wait any more, or whose time is over, does not hold a place of a request)
            let _merging = shard.merging.wait_while(|| {
                crate::util::in_time();
                Ok::<(), EsError>(())
            })?;
            // the segments it is about: those there are now, and what is made of them. Those that writers add meanwhile
            // are not: there would be no end to them.
            let ids = || {
                shard
                    .snapshot()
                    .segs
                    .iter()
                    .map(|s| s.seg.id)
                    .collect::<std::collections::HashSet<u64>>()
            };
            let (mut mine, mut made) = (ids(), std::collections::HashSet::new());
            let mut again = 0;
            loop {
                let cur = shard.snapshot();
                let segs: Vec<SegState> = cur.segs.iter().filter(|s| mine.contains(&s.seg.id)).cloned().collect();
                drop(cur);
                let Some(picked) = self.forced_pick(&segs, how) else {
                    break;
                };
                // (what was made here is written again only with others, not for the rows deleted since)
                if let [one] = picked[..] {
                    let id = segs[one].seg.id;
                    if made.contains(&id) {
                        mine.remove(&id);
                        continue;
                    }
                }
                // (one merge of all is the last; a part of them leaves more to do)
                let last = picked.len() == segs.len();
                let sources: Vec<SegState> = picked.iter().map(|i| segs[*i].clone()).collect();
                drop(segs);
                let seg_id = self.seg_ids.next();
                let merged = self.merge_segments(shard.id, seg_id, &sources)?;
                // (asked before the lock is taken, as in `merge_some`)
                if !allowed() {
                    return Ok(());
                }
                let mut w = shard.lock_unpublishing()?;
                let done = self.commit_merge(shard, &mut w, &sources, merged, seg_id);
                drop(w);
                crate::segparts::shared_listing(|| drop(sources));
                if done? {
                    merged_segs.push((shard, seg_id));
                    if last {
                        break;
                    }
                    mine.insert(seg_id);
                    made.insert(seg_id);
                } else {
                    // (another merge took some of them)
                    again += 1;
                    if again > 16 {
                        break;
                    }
                    mine = ids();
                }
            }
        }
        for (shard, seg_id) in merged_segs {
            Self::warm_merged(shard, seg_id);
        }
        Ok(())
    }

    /// After a merge is published (its sources and their cached structures are gone): the vectors and graphs of
    /// the merged segment are read into the structure cache while the merge (or force-merge) is still under way.
    fn warm_merged(shard: &Shard, seg_id: u64) {
        let snap = shard.snapshot();
        if let Some(st) = snap.segs.iter().find(|s| s.seg.id == seg_id) {
            // (without the memory for it the first search reads them)
            let _ = crate::memgov::guarded(|| {
                crate::pools::merging(|| crate::vectors::warm(&st.seg));
                Ok(())
            });
        }
    }

    /// Merges segments into a new one that is ready to be searched; `None` — they have no live rows.
    fn merge_segments(&self, shard: u32, seg_id: u64, sources: &[SegState]) -> EsResult<Option<Seg>> {
        let mut files = self.unfinished(shard, seg_id);
        let unread = rdb_format::faults::count();
        let seg = self.write_merge(shard, seg_id, sources)?;
        // (what could not be read came as zeros: now, or when somebody read it before)
        let count = rdb_format::faults::count();
        let of = |f: &std::path::PathBuf| f.components().any(|c| c.as_os_str() == self.uuid.as_str());
        if count != unread || count > 0 && rdb_format::faults::files().iter().any(of) {
            return Err(unreadable());
        }
        files.done = seg.is_some();
        Ok(seg)
    }

    fn write_merge(&self, shard: u32, seg_id: u64, sources: &[SegState]) -> EsResult<Option<Seg>> {
        let merge = || {
            // streaming merge by columns: memory — one column, not the whole shard (ADR-0029)
            let merged = self.merge_streaming(shard, seg_id, sources)?;
            // derived structures of the merged segment (text indexes) are built immediately (ADR-0031): the first
            // query does not pay for the build
            if let Some(seg) = merged.as_ref() {
                crate::segparts::rebuild_all(self, seg, crate::segparts::Rebuild::Merged)?;
            }
            Ok(merged)
        };
        // (it may be refused when memory is short, and changes nothing before it is published: the sources stay)
        let merged = crate::memgov::guarded(|| crate::pools::merging(merge));
        if merged.is_err() {
            self.forget_files(shard, seg_id);
        }
        merged
    }

    /// Deletes what was written of a segment that was not finished.
    fn forget_files(&self, shard: u32, seg_id: u64) {
        let (dir, name) = (format!("{}/{shard}", self.uuid), format!("seg-{seg_id:08}."));
        for f in self.storage.list(&dir).unwrap_or_default() {
            if f.rsplit('/').next().is_some_and(|f| f.starts_with(&name)) {
                let path = if f.contains('/') { f } else { format!("{dir}/{f}") };
                let _ = self.storage.delete(&path);
            }
        }
    }

    /// Publishes a merge: `merged` (the live rows `sources` had when the merge started) replaces `sources` in
    /// the snapshot of the shard. Whatever happened to those rows since is carried over: deletes published in
    /// the meantime, deletes waiting for the next refresh, and the locations of the documents. Returns `false`
    /// and publishes nothing when a source is no longer in the snapshot (another merge replaced it).
    fn commit_merge(
        &self,
        shard: &Shard,
        w: &mut ShardWrite,
        sources: &[SegState],
        merged: Option<Seg>,
        seg_id: u64,
    ) -> EsResult<bool> {
        let cur = shard.snapshot();
        let current = |s: &SegState| cur.segs.iter().find(|c| Arc::ptr_eq(&c.seg, &s.seg));
        if !sources.iter().all(|s| current(s).is_some()) {
            return Ok(false);
        }
        // (asked for before anything changes: the rows that were deleted meanwhile, each noted a few times, and what the
        // manifest holds of the deleted rows of all segments)
        let deleted = |s: &SegState| s.deletes.as_deref().map_or(0, RoaringBitmap::len);
        let rows = |s: &SegState| current(s).map_or(0, |c| deleted(c).saturating_sub(deleted(s)));
        let rows = w.pending_deletes.len() + sources.iter().map(rows).sum::<u64>() as usize;
        let listed = cur.segs.iter().filter_map(|s| s.deletes.as_deref());
        let listed: usize = listed.map(RoaringBitmap::serialized_size).sum();
        let bytes = 250 * rows + 350 * w.replaced_by.len() + 3 * listed;
        crate::memgov::check_room(bytes, "<merge>")?;
        crate::memgov::granted(bytes);
        let source_ids: std::collections::HashSet<u64> = sources.iter().map(|s| s.seg.id).collect();
        let merged = merged.map(Arc::new);
        let mut deletes = RoaringBitmap::new();
        // (where rows went that are queued to be deleted)
        let mut moved: HashMap<(u64, u32), u32> = HashMap::with_capacity(w.pending_deletes.len());
        if let Some(seg) = &merged {
            // rows deleted in the sources after the merge read them, published or not, by (segment, row)
            let mut gone: Vec<(&SegState, u32, bool)> = Vec::with_capacity(rows);
            for s in sources {
                if let Some(now) = current(s).and_then(|c| c.deletes.as_deref()) {
                    let newly = match s.deletes.as_deref() {
                        Some(then) => now - then,
                        None => now.clone(),
                    };
                    gone.extend(newly.iter().map(|row| (s, row, true)));
                }
            }
            for (seg, row) in &w.pending_deletes {
                if let Some(s) = sources.iter().find(|s| s.seg.id == *seg) {
                    // (a row can be queued once only: it is deleted when its document changes location)
                    if s.live(*row) {
                        gone.push((s, *row, false));
                    }
                }
            }
            for (s, row, published) in gone {
                let new_row = seg.idt.row_of(&s.seg.idt.id(row)).ok_or_else(|| {
                    EsError::new(500, "exception", "merge: a deleted row is not in the merged segment")
                })?;
                if published {
                    deletes.insert(new_row);
                } else {
                    moved.insert((s.seg.id, row), new_row);
                }
            }
        }
        // the merged segment stands where the first of its sources stood
        let mut there = merged
            .clone()
            .filter(|seg| deletes.len() < seg.rows as u64)
            .map(|seg| SegState {
                seg,
                deletes: (!deletes.is_empty()).then(|| Arc::new(deletes)),
            });
        let mut segs = Vec::with_capacity(cur.segs.len());
        for s in &cur.segs {
            if source_ids.contains(&s.seg.id) {
                segs.extend(there.take());
            } else {
                segs.push(s.clone());
            }
        }
        // manifest — before swapping the snapshot: deleting old files (segment Drop) does not get ahead of it. And before
        // the buffer is changed: without the manifest there is no merge, and what is queued means the sources still
        let journal = self.journal.get().is_some();
        let next = if journal { w.first_waiting() } else { w.settled };
        let write = |segs: &Vec<SegState>, moved: &HashMap<(u64, u32), u32>| {
            if !journal {
                return self.write_local_manifest(shard.id, segs, w.published_seq, next);
            }
            // (with the unpublished segments that are in it: see `keep_flushed`)
            let (all, seq, _) = self.staged_on(segs.clone(), w, |d| moved.get(&d).map_or(d, |row| (seg_id, *row)));
            self.write_local_manifest(shard.id, &all, seq, next)
        };
        if let Err(e) = write(&segs, &moved) {
            // (it may be in its place all the same, and only not be known to stay there: the files it names go when the
            // one before it is back)
            if let Some(seg) = &merged {
                seg.keep_files(true);
                if write(&cur.segs, &HashMap::new()).is_ok() {
                    seg.keep_files(false);
                }
            }
            return Err(e);
        }
        w.settled = next;
        if let Some(seg) = &merged {
            let wr = &mut *w;
            for d in wr.pending_deletes.iter_mut() {
                if let Some(new_row) = moved.get(d) {
                    if let Some(by) = wr.replaced_by.remove(d) {
                        wr.replaced_by.insert((seg_id, *new_row), by);
                    }
                    *d = (seg_id, *new_row);
                }
            }
            // (the map holds no locations in segments any more, only buffered writes and deletes)
            for (id, e) in w.ids.iter_mut() {
                if matches!(e.loc, Some(Loc::Seg(s, _)) if source_ids.contains(&s)) {
                    e.loc = seg.idt.row_of(id).map(|r| Loc::Seg(seg_id, r));
                }
            }
        }
        *shard
            .snap
            .write()
            .map_err(|_| EsError::new(500, "exception", "snapshot lock"))? =
            Arc::new(ShardSnapshot::new(segs, cur.version + 1));
        Ok(true)
    }

    /// A merge of the given segments of a shard with `between` run after the segments were merged and before
    /// the merge is published: what a background merge meets when the shard is written to meanwhile.
    #[cfg(test)]
    pub(crate) fn merge_with_writes_between(
        &self,
        shard_id: u32,
        picked: &[usize],
        between: impl FnOnce(),
    ) -> EsResult<bool> {
        let shard = &self.shards[shard_id as usize];
        let snap = shard.snapshot();
        let sources: Vec<SegState> = picked.iter().map(|i| snap.segs[*i].clone()).collect();
        drop(snap);
        let seg_id = self.seg_ids.next();
        let merged = self.merge_segments(shard.id, seg_id, &sources)?;
        between();
        let mut w = shard.lock_unpublishing()?;
        self.commit_merge(shard, &mut w, &sources, merged, seg_id)
    }

    /// The background merges of a shard the merge policy asks for (see `merge_policy`), up to
    /// [`MERGES_AT_ONCE`] of them side by side on disjoint segments. A merge reads a snapshot and does not block
    /// writes; only its publication takes the write lock of the shard. `allowed` is asked before publishing (the
    /// index still exists; in a cluster: the copy is still the primary). Returns whether segments were merged.
    pub fn merge_once(&self, shard_id: u32, allowed: &dyn Fn() -> bool) -> EsResult<bool> {
        self.merge_some(shard_id, allowed, MERGES_AT_ONCE, false)
    }

    /// `merge_once` for the merge thread: `alone` — no other shard is merged at the same time, so this one
    /// gets the merges the others would have run ([`MAX_MERGES_AT_ONCE`] side by side).
    pub fn merge_background(&self, shard_id: u32, allowed: &(dyn Fn() -> bool + Sync), alone: bool) -> EsResult<bool> {
        self.merge_some(
            shard_id,
            allowed,
            if alone { MAX_MERGES_AT_ONCE } else { MERGES_AT_ONCE },
            false,
        )
    }

    /// `merge_once` with up to `width` merges side by side. `asked`: by a request, which gets the error itself when there
    /// is no memory; the pause after such an error is for the merges nobody waits for.
    fn merge_some(&self, shard_id: u32, allowed: &dyn Fn() -> bool, width: usize, asked: bool) -> EsResult<bool> {
        let width = width.min(crate::memgov::sizes().merges);
        let Some(shard) = self.shards.get(shard_id as usize) else {
            return Ok(false);
        };
        let _merging = shard.merging.wait();
        let pause = |until: Option<std::time::Instant>| {
            std::mem::replace(&mut *shard.merge_pause.lock().unwrap_or_else(|p| p.into_inner()), until)
        };
        if let Some(until) = pause(None).filter(|t| !asked && std::time::Instant::now() < *t) {
            pause(Some(until));
            return Ok(false);
        }
        let snap = shard.snapshot();
        let fewer = if asked { u64::MAX } else { shard.fewer_rows() };
        let max_rows = self.merge_rows_max(&snap.segs).min(fewer);
        let sizes = Self::merge_sizes(&snap.segs);
        let picks = crate::merge_policy::pick_many(&sizes, width, max_rows, fewer == u64::MAX);
        let always = MERGE_ALWAYS.min((MERGE_ALWAYS_BYTES / self.merge_bytes_per_row(&snap.segs).max(1.0)) as u64);
        let rows = |p: &Vec<usize>| p.iter().map(|i| sizes[*i].live).sum::<u64>();
        let most = picks.iter().map(rows).max().unwrap_or(0);
        if picks.is_empty() {
            return Ok(false);
        }
        let jobs: Vec<(Vec<SegState>, u64)> = picks
            .iter()
            .map(|picked| {
                let sources: Vec<SegState> = picked.iter().map(|i| snap.segs[*i].clone()).collect();
                (sources, self.seg_ids.next())
            })
            .collect();
        drop(snap);
        // (one that fills the disk ends nothing but the writes of all)
        let takes = |j: &(Vec<SegState>, u64)| j.0.iter().map(|s| s.seg.store_bytes(None)).sum::<u64>();
        let mut jobs: Vec<_> = jobs.into_iter().map(|j| (takes(&j), j)).collect();
        jobs.sort_by_key(|(bytes, _)| *bytes);
        let mut free = crate::obs::disk_space().map_or(u64::MAX, |(_, free)| free);
        let fit = jobs.iter().take_while(|(bytes, _)| {
            let fits = *bytes <= free;
            free = free.saturating_sub(*bytes);
            fits
        });
        let fit = fit.count();
        let no_room = fit < jobs.len();
        jobs.truncate(fit);
        let jobs: Vec<_> = jobs.into_iter().map(|(_, j)| j).collect();
        let merged: Vec<EsResult<Option<Seg>>> = if jobs.is_empty() {
            Vec::new()
        } else {
            rdb_common::thread::scope(|sc| {
                let hs: Vec<_> = jobs
                    .iter()
                    .skip(1)
                    .map(|(sources, seg_id)| sc.spawn(move || self.merge_segments(shard.id, *seg_id, sources)))
                    .collect();
                let mut out = vec![self.merge_segments(shard.id, jobs[0].1, &jobs[0].0)];
                out.extend(hs.into_iter().map(|h| {
                    h.join()
                        .unwrap_or_else(|_| Err(EsError::new(500, "exception", "merge thread panicked")))
                }));
                out
            })
        };
        let mut any = false;
        let mut first_err = None;
        for ((sources, seg_id), merged) in jobs.into_iter().zip(merged) {
            let merged = match merged {
                Ok(m) => m,
                Err(e) => {
                    first_err.get_or_insert(e);
                    continue;
                }
            };
            // (asked before the lock is taken: the answer may need locks of its own)
            if !allowed() {
                continue;
            }
            let mut w = shard.lock_unpublishing()?;
            let done = self.commit_merge(shard, &mut w, &sources, merged, seg_id);
            drop(w);
            // (the replaced sources are deleted here, with one listing of the shard directory for all of them)
            crate::segparts::shared_listing(|| drop(sources));
            match done {
                Ok(true) => {
                    Self::warm_merged(shard, seg_id);
                    any = true;
                }
                Ok(false) => {}
                Err(e) => {
                    first_err.get_or_insert(e);
                }
            }
        }
        if no_room {
            let e = || EsError::new(500, "exception", "there is no room on the disk for a merge");
            first_err.get_or_insert_with(e);
        }
        match first_err {
            Some(e) => {
                if e.status == 429 || no_room {
                    pause(Some(std::time::Instant::now() + MERGE_AGAIN));
                    // (the same one again would be refused again, and all it had read would be read for nothing)
                    // (memory may have been short for any other reason: small ones go on, or segments would pile up)
                    let less = ((most / 2).max(always), std::time::Instant::now() + MERGE_LESS);
                    *shard.fewer.lock().unwrap_or_else(|p| p.into_inner()) = Some(less);
                } else {
                    // (a full disk, a damaged block: at once it would fail again, after all that work)
                    // (the others that went well are not held up for long)
                    let n = shard.merge_fails.fetch_add(1, Ordering::Relaxed);
                    let n = n.min(if any { 2 } else { 6 });
                    pause(Some(std::time::Instant::now() + std::time::Duration::from_secs(5 << n)));
                }
                Err(e)
            }
            None => {
                shard.merge_fails.store(0, Ordering::Relaxed);
                // (one of half that size at least went well: the next may be larger)
                if any {
                    let mut fewer = shard.fewer.lock().unwrap_or_else(|p| p.into_inner());
                    if let Some(f) = fewer.as_mut().filter(|f| most >= f.0 / 2) {
                        f.0 = f.0.saturating_mul(2);
                    }
                }
                Ok(any)
            }
        }
    }
}

/// A keyword column of one source of a merge: the code of every row and which rows have one; the dictionary
/// stays on disk.
struct KeywordInput {
    meta: Arc<rdb_format::segment::ColumnMeta>,
    codes: KeywordCodes,
    /// rows with a value (`None`: all)
    valid: Option<Bitmap>,
}

enum KeywordCodes {
    Cached(Arc<Dv>),
    Read(Vec<u32>),
}

impl KeywordInput {
    fn codes(&self) -> &[u32] {
        match &self.codes {
            KeywordCodes::Cached(dv) => match &**dv {
                Dv::K { codes, .. } => codes,
                _ => &[],
            },
            KeywordCodes::Read(v) => v,
        }
    }

    #[inline]
    fn has(&self, row: usize) -> bool {
        self.valid.as_ref().is_none_or(|v| v.get(row))
    }
}

/// The codes of a keyword column in the sources of a merge (`None` for a source without the column); `None`
/// when a source stores the column as another type, which only the decoded values can convert.
fn keyword_inputs(segs: &[SegState], col: u32) -> EsResult<Option<Vec<Option<KeywordInput>>>> {
    let mut out = Vec::with_capacity(segs.len());
    for st in segs {
        let Some(meta) = st.seg.reader.column(col)? else {
            out.push(None);
            continue;
        };
        if meta.ty != ColType::Keyword {
            return Ok(None);
        }
        // a column decoded for searches is used as it is
        let cached = STRUCTS.get::<Dv>((st.seg.reader.file_id(), 10, col));
        out.push(Some(match cached {
            Some(dv) if matches!(&*dv, Dv::K { .. }) => KeywordInput {
                meta,
                valid: match &*dv {
                    Dv::K { valid, .. } => valid.clone(),
                    _ => None,
                },
                codes: KeywordCodes::Cached(dv),
            },
            _ => {
                let (codes, valid) = st.seg.decode_codes(&meta)?;
                KeywordInput {
                    meta,
                    codes: KeywordCodes::Read(codes),
                    valid,
                }
            }
        }));
    }
    Ok(Some(out))
}

/// Encodes a keyword column of a merged segment from the codes of its sources: their dictionaries are merged a
/// chunk at a time, so what is in memory is a few numbers per row and per value, not the strings (decoded
/// dictionaries were most of the memory of a large merge). The result is the same as from the strings.
fn merge_keyword(
    opts: &WriteOpts,
    segs: &[SegState],
    rows: &[(u32, u32)],
    col: u32,
    inputs: &[Option<KeywordInput>],
) -> EsResult<Option<(PreparedCol, Option<Arc<MultiCol>>)>> {
    let n = rows.len();
    let valid = Bitmap::from_fn(n, |i| {
        let (si, r) = rows[i];
        inputs[si as usize].as_ref().is_some_and(|x| x.has(r as usize))
    });
    if valid.count_ones() == 0 {
        return Ok(None);
    }
    let mut used: Vec<Bitmap> = inputs
        .iter()
        .map(|x| {
            let len = x
                .as_ref()
                .and_then(|x| x.meta.kw.as_ref())
                .map_or(0, |k| k.dict_count as usize);
            Bitmap::new(len, false)
        })
        .collect();
    for (i, &(si, r)) in rows.iter().enumerate() {
        if let (true, Some(x)) = (valid.get(i), &inputs[si as usize]) {
            let c = x.codes()[r as usize] as usize;
            if c >= used[si as usize].len() {
                return Err(EsError::new(
                    500,
                    "corrupt_index_exception",
                    format!("dictionary code {c} of column {col} out of range"),
                ));
            }
            used[si as usize].set(c);
        }
    }
    // the further values of multi-valued rows: (row, source, code in its dictionary)
    let mut extra: Vec<(u32, u32, u32)> = Vec::new();
    let mvs: Vec<Option<&Arc<MultiCol>>> = segs.iter().map(|st| st.seg.multi.get(&col)).collect();
    if mvs.iter().any(|m| m.is_some()) {
        for (row, &(si, r)) in rows.iter().enumerate() {
            if let Some(MvVals::K(codes)) = mvs[si as usize].map(|m| m.vals()) {
                let Some(m) = mvs[si as usize] else { continue };
                for c in codes.slice(m.range(r)) {
                    if (c as usize) < used[si as usize].len() {
                        used[si as usize].set(c as usize);
                        extra.push((row as u32, si, c));
                    }
                }
            }
        }
    }
    // (sources without the column take part as nothing: the numbers of the inputs follow the sources)
    let mut slot: Vec<usize> = Vec::with_capacity(inputs.len());
    let mut dicts = Vec::new();
    for (si, x) in inputs.iter().enumerate() {
        slot.push(dicts.len());
        if let Some(x) = x {
            dicts.push(rdb_format::segment::DictInput {
                reader: &segs[si].seg.reader,
                meta: &x.meta,
                used: &used[si],
            });
        }
    }
    let (dict, remaps) = rdb_format::segment::merge_dicts(opts, &dicts)?;
    drop(dicts);
    drop(used);
    let codes: Vec<&[u32]> = inputs
        .iter()
        .map(|x| x.as_ref().map_or(&[][..], |x| x.codes()))
        .collect();
    let code = |i: usize| {
        let (si, r) = rows[i];
        remaps[slot[si as usize]][codes[si as usize][r as usize] as usize]
    };
    let vref = (!valid.all()).then_some(&valid);
    let p = SegmentWriter::prepare_keyword_merged(opts, n, vref, dict, code, KeywordOpts::default())?;
    let mc = (!extra.is_empty()).then(|| {
        let pairs: Vec<(u32, u32)> = extra
            .iter()
            .map(|&(row, si, c)| (row, remaps[slot[si as usize]][c as usize]))
            .collect();
        Arc::new(MultiCol::build(&pairs, MvData::K))
    });
    Ok(Some((p, mc)))
}

/// Registry of indices and aliases. (A copy shares the indices and all documents.)
#[derive(Default, Clone)]
pub struct Catalog {
    pub indices: BTreeMap<String, Arc<Index>>,
    /// alias → indices (and the is_write_index flag)
    pub aliases: BTreeMap<String, BTreeMap<String, AliasMeta>>,
    /// index templates (single node; in a cluster they live in the cluster state)
    pub templates: crate::templates::Templates,
    /// named cluster-wide documents by section (cluster settings, stored scripts, ...); in a cluster they live
    /// in the cluster state
    pub meta: MetaDocs,
    /// how often it was changed, see [`CatalogWrite::put`]
    pub changes: u64,
}

/// Cluster-wide named documents: section → name → body. The bodies are shared: a copy of a section, made to be read
/// without the lock, is a copy of its names.
pub type MetaDocs = BTreeMap<String, Docs>;
pub type Docs = BTreeMap<String, Arc<J>>;

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default)]
pub struct AliasMeta {
    pub is_write: Option<bool>,
    /// (shared by all indices the alias was given to, and by the copies of the catalog)
    pub filter: Option<Arc<J>>,
    #[serde(default)]
    pub index_routing: Option<Arc<str>>,
    #[serde(default)]
    pub search_routing: Option<Arc<str>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_hidden: Option<bool>,
}

/// The indices of an alias that it says it writes to.
pub(crate) fn writers(members: &BTreeMap<String, AliasMeta>) -> Vec<&str> {
    let all = members.iter().filter(|(_, m)| m.is_write == Some(true));
    all.map(|(i, _)| i.as_str()).collect()
}

/// The refusal of a change that gives an alias more than one index to write to.
pub(crate) fn two_writers(alias: &str, indices: &[&str]) -> EsError {
    EsError::new(
        500,
        "illegal_state_exception",
        format!("alias [{alias}] has more than one write index [{}]", indices.join(",")),
    )
}

/// The longest term of Lucene, in bytes.
const MAX_TERM: usize = 32_766;

/// `KeywordFieldMapper.indexValue`: a value that cannot be a term.
fn immense_term(field: &str, s: &str) -> EsError {
    let start: Vec<String> = s.bytes().take(30).map(|b| (b as i8).to_string()).collect();
    EsError::illegal(format!(
        "Document contains at least one immense term in field=\"{field}\" (whose UTF8 encoding is longer than the \
         max length {MAX_TERM}), all of which were skipped. Please correct the analyzer to not produce such terms. \
         The prefix of the first immense term is: '[{}]...'",
        start.join(", ")
    ))
}

impl AliasMeta {
    /// Lets the indices of an alias share again what they shared before it was written.
    pub fn share(members: &mut BTreeMap<String, AliasMeta>) {
        let mut last = AliasMeta::default();
        for m in members.values_mut() {
            m.share_with(&last);
            last = m.clone();
        }
    }

    /// What is equal in `other` is there once from now on.
    pub fn share_with(&mut self, other: &AliasMeta) {
        fn same<T: PartialEq + ?Sized>(a: &mut Option<Arc<T>>, b: &Option<Arc<T>>) {
            if *a == *b {
                a.clone_from(b);
            }
        }
        same(&mut self.filter, &other.filter);
        same(&mut self.index_routing, &other.index_routing);
        same(&mut self.search_routing, &other.search_routing);
    }

    /// An alias as its definition gives it (`routing` sets both routings).
    pub fn from_def(d: &J) -> AliasMeta {
        let text = |k: &str| {
            d.get(k).filter(|v| !v.is_null()).map(|v| match v {
                J::String(s) => Arc::from(s.as_str()),
                other => Arc::from(other.to_string()),
            })
        };
        let both: Option<Arc<str>> = text("routing");
        AliasMeta {
            is_write: d.get("is_write_index").and_then(crate::sparse::boolean),
            filter: d.get("filter").filter(|f| !f.is_null()).cloned().map(Arc::new),
            index_routing: text("index_routing").or(both.clone()),
            search_routing: text("search_routing").or(both),
            is_hidden: d.get("is_hidden").and_then(crate::sparse::boolean),
        }
    }

    /// As a request that asks for the alias gets it.
    pub fn shown(&self) -> J {
        let mut o = serde_json::Map::new();
        if let Some(w) = self.is_write {
            o.insert("is_write_index".into(), J::Bool(w));
        }
        if let Some(f) = &self.filter {
            o.insert("filter".into(), (**f).clone());
        }
        if let Some(r) = &self.index_routing {
            o.insert("index_routing".into(), J::String(r.to_string()));
        }
        if let Some(r) = &self.search_routing {
            o.insert("search_routing".into(), J::String(r.to_string()));
        }
        if let Some(h) = self.is_hidden {
            o.insert("is_hidden".into(), J::Bool(h));
        }
        J::Object(o)
    }

    /// Whether wildcards leave out the alias, which is called `name`: one that begins with a dot is hidden unless it
    /// says otherwise.
    pub fn is_hidden(&self, name: &str) -> bool {
        self.is_hidden.unwrap_or_else(|| name.starts_with('.'))
    }
}

/// The first values of the rows of a new segment by column. Kept as pairs: a place for every row in every column would
/// be gigabytes for documents of a few fields each out of a thousand.
pub(crate) struct ColRows<'a> {
    rows: usize,
    vals: HashMap<u32, Vec<(u32, &'a Val)>>,
}

impl<'a> ColRows<'a> {
    /// The value of each row, or none when no row has one.
    pub fn get(&self, col: u32) -> Option<Vec<Option<&'a Val>>> {
        let pairs = self.vals.get(&col)?;
        let mut out = vec![None; self.rows];
        for (r, v) in pairs {
            out[*r as usize] = Some(*v);
        }
        Some(out)
    }
}

thread_local! {
    static MORE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Runs the first change of a request that changes the catalog `n` times more after it. Those changes cannot be refused
/// any more, and each makes a copy of the catalog: [`CatalogWrite::put`] asks for their memory before the first is done.
pub fn more_changes<T>(n: usize, f: impl FnOnce() -> T) -> T {
    struct Back(usize);
    impl Drop for Back {
        fn drop(&mut self) {
            MORE.set(self.0);
        }
    }
    let _back = Back(MORE.replace(n));
    f()
}

/// A copy of the catalog that is changed, one request at a time; [`CatalogWrite::put`] puts it in place. Until then
/// nothing has happened: the work on it may be ended, and an error on the way leaves the catalog as it was.
#[must_use]
pub struct CatalogWrite<'a> {
    new: Catalog,
    at: &'a RwLock<Arc<Catalog>>,
    _turn: rdb_common::sync::Taken<'a>,
}

impl<'a> CatalogWrite<'a> {
    pub fn new(at: &'a RwLock<Arc<Catalog>>, turn: &'a rdb_common::sync::Turn) -> CatalogWrite<'a> {
        let _turn = turn.wait();
        let now = at.read().unwrap_or_else(|p| p.into_inner()).clone();
        let new = Catalog::clone(&now);
        CatalogWrite { new, at, _turn }
    }

    /// Puts the changed catalog in place, and every index learns the names it goes by.
    pub fn put(mut self) {
        self.new.changes += 1;
        let names = self.new.new_names();
        if MORE.get() > 0 {
            crate::memgov::reserve(MORE.get() * self.new.change_size());
        }
        let new = Arc::new(self.new);
        crate::memgov::commit();
        let mut now = self.at.write().unwrap_or_else(|p| p.into_inner());
        let old = std::mem::replace(&mut *now, new);
        for (i, names) in names {
            *i.names.write().unwrap_or_else(|p| p.into_inner()) = names;
        }
        drop(now);
        // (an index that is gone deletes its files)
        drop(old);
    }
}

impl std::ops::Deref for CatalogWrite<'_> {
    type Target = Catalog;
    fn deref(&self) -> &Catalog {
        &self.new
    }
}

impl std::ops::DerefMut for CatalogWrite<'_> {
    fn deref_mut(&mut self) -> &mut Catalog {
        &mut self.new
    }
}

impl Index {
    /// The aliases and data streams this index is in.
    pub fn names(&self) -> Arc<Vec<String>> {
        self.names.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Whether `expr` (a name or a pattern) means this index: by its name, an alias or a data stream.
    pub fn goes_by(&self, expr: &str) -> bool {
        util::named(expr, &self.name) || self.names().iter().any(|n| util::named(expr, n))
    }
}

/// The indices of a data stream.
fn behind(ds: &J) -> usize {
    ds["indices"].as_array().map_or(0, Vec::len)
}

impl Catalog {
    /// About the bytes that a change takes: a copy of the catalog, another one of the aliases, which their new ones are
    /// made from, and the names of the indices.
    pub fn change_size(&self) -> usize {
        // (the nodes of a map have room for eleven entries, and about half of it is used)
        fn nodes<V>(n: usize) -> usize {
            n.div_ceil(6) * 11 * std::mem::size_of::<(String, V)>()
        }
        let of = |(a, m): (&String, &BTreeMap<String, AliasMeta>)| {
            a.len() + nodes::<AliasMeta>(m.len()) + m.keys().map(String::len).sum::<usize>()
        };
        let aliases =
            nodes::<BTreeMap<String, AliasMeta>>(self.aliases.len()) + self.aliases.iter().map(of).sum::<usize>();
        let docs = |d: &Docs| nodes::<Arc<J>>(d.len()) + d.keys().map(String::len).sum::<usize>();
        let t = &self.templates;
        let docs: usize = self
            .meta
            .values()
            .chain([&t.index, &t.component, &t.legacy])
            .map(docs)
            .sum();
        let indices = nodes::<Arc<Index>>(self.indices.len()) + self.indices.keys().map(String::len).sum::<usize>();
        3 * aliases + docs + 2 * indices
    }

    /// The indices that go by other names now, with these.
    fn new_names(&self) -> Vec<(Arc<Index>, Arc<Vec<String>>)> {
        let mut out = Vec::new();
        let mut of: HashMap<&str, Vec<String>> = HashMap::new();
        for (a, members) in &self.aliases {
            for m in members.keys() {
                of.entry(m).or_default().push(a.clone());
            }
        }
        for (n, ds) in self.meta.get("data_streams").into_iter().flatten() {
            for b in ds["indices"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|x| x.as_str())
            {
                of.entry(b).or_default().push(n.clone());
            }
        }
        for (name, i) in &self.indices {
            let now = of.remove(name.as_str()).unwrap_or_default();
            if *i.names() != now {
                out.push((i.clone(), Arc::new(now)));
            }
        }
        out
    }

    /// Whether the aliases may be `new`. They stay in memory, and are written, sent to the other nodes and read as a
    /// whole: there every index of an alias has a filter of its own, which this server may have only once.
    pub fn check_aliases(&self, new: &crate::api::Aliases) -> EsResult<()> {
        for (a, members) in new {
            let now = writers(members);
            // (one that was so before, as older versions let it be, does not stand in the way of other changes)
            if now.len() > 1 && self.aliases.get(a).map(writers).as_ref() != Some(&now) {
                return Err(two_writers(a, &now));
            }
        }
        let most = match crate::memgov::GOV.ceiling() {
            0 => 256 << 20,
            c => (c / 8).min(256 << 20),
        };
        let weight = |of: &crate::api::Aliases| -> usize {
            // (measured once each)
            let mut known: HashMap<*const J, usize> = HashMap::new();
            let mut filter = |f: &Arc<J>| *known.entry(Arc::as_ptr(f)).or_insert_with(|| crate::util::json_heap(f));
            let routing = |r: &Option<Arc<str>>| r.as_ref().map_or(0, |r| r.len());
            of.iter()
                .flat_map(|(a, members)| members.iter().map(move |(i, m)| (a, i, m)))
                .map(|(a, i, m)| {
                    let own = routing(&m.index_routing) + routing(&m.search_routing);
                    192 + a.len() + i.len() + own + m.filter.as_ref().map_or(0, &mut filter)
                })
                .sum()
        };
        let now = weight(new);
        if now > most && now > weight(&self.aliases) {
            return Err(EsError::illegal(format!(
                "Limit of [{most}] bytes for the aliases of all indices has been exceeded: [{now}]"
            )));
        }
        Ok(())
    }

    /// The filters of the aliases through which `expr` reaches each index, or `None` for an index reached
    /// directly or through an alias without a filter (Elasticsearch then applies no filter to it). An index
    /// reached through several filtered aliases matches any of their filters.
    pub fn alias_filters(&self, expr: &str) -> BTreeMap<String, Option<Vec<J>>> {
        self.through_aliases(expr, |a| a.filter.as_deref().cloned())
    }

    /// The same of the `search_routing` of the aliases: `None` for an index reached by a way without one.
    pub fn alias_routings(&self, expr: &str) -> BTreeMap<String, Option<Vec<String>>> {
        self.through_aliases(expr, |a| a.search_routing.as_deref().map(String::from))
    }

    fn through_aliases<T>(&self, expr: &str, of: impl Fn(&AliasMeta) -> Option<T>) -> BTreeMap<String, Option<Vec<T>>> {
        let expr = if expr.is_empty() || expr == "_all" { "*" } else { expr };
        let o = crate::ixopts::now();
        let streams = self.meta.get("data_streams");
        let stream = |n: &str| streams.and_then(|m| m.get(n));
        // The names of indices, streams and aliases the parts stand for, each once; a part that begins with `-` takes
        // away from those before it, as in `resolve_with`.
        let mut names: crate::btree::BTreeSet<&str> = Default::default();
        for part in expr.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            util::name_steps(4);
            match part.strip_prefix('-') {
                Some(ex) if ex.contains('*') => names.retain(|n| !util::named(ex, n)),
                Some(ex) => drop(names.remove(ex)),
                // (a name is looked up: a caller with rights on some indices sends all of their names)
                None if !part.contains('*') => {
                    let there = self.indices.contains_key(part) || self.aliases.contains_key(part);
                    if there || stream(part).is_some() {
                        names.insert(part);
                    }
                }
                None => {
                    names.extend(self.indices_like(part, &o).map(String::as_str));
                    names.extend(self.streams_like(part, &o).map(|(n, _)| n.as_str()));
                    names.extend(self.aliases_like(part, &o).map(|(n, _)| n.as_str()));
                }
            }
        }
        let mut out: BTreeMap<String, Option<Vec<T>>> = BTreeMap::new();
        let mut reach = |index: &str, one: Option<T>| {
            let e = out.entry(index.to_string()).or_insert_with(|| Some(Vec::new()));
            match (e.as_mut(), one) {
                (Some(list), Some(f)) => list.push(f),
                (Some(_), None) => *e = None,
                (None, _) => {}
            }
        };
        for n in names {
            if self.indices.contains_key(n) {
                reach(n, None);
            }
            // (a data stream reads from its backing indices)
            if let Some(ds) = stream(n) {
                util::name_steps(behind(ds));
                let of = ds["indices"].as_array().into_iter().flatten();
                of.filter_map(J::as_str).for_each(|b| reach(b, None));
            }
            if let Some(members) = self.aliases.get(n) {
                util::name_steps(members.len());
                for (m, meta) in members {
                    reach(m, of(meta));
                }
            }
        }
        out
    }

    /// The documents a search of `expr` may see, when it goes through aliases with filters.
    pub fn alias_filter(&self, expr: &str) -> Option<J> {
        let filters = self.alias_filters(expr);
        if filters.values().all(Option::is_none) {
            return None;
        }
        let mut open: Vec<J> = Vec::new();
        let mut per_index: Vec<J> = Vec::new();
        for (index, f) in filters {
            match f {
                None => open.push(J::String(index)),
                Some(list) => {
                    let any = if list.len() == 1 {
                        list.into_iter().next().unwrap_or(J::Null)
                    } else {
                        serde_json::json!({"bool": {"should": list}})
                    };
                    per_index.push(serde_json::json!({"bool": {"filter": [{"term": {"_index": index}}, any]}}));
                }
            }
        }
        if !open.is_empty() {
            per_index.push(serde_json::json!({"terms": {"_index": open}}));
        }
        Some(serde_json::json!({"bool": {"should": per_index}}))
    }

    /// Limits a search body to [`Catalog::alias_filter`] of `expr`, when any applies, and says whether one did.
    pub fn apply_alias_filters(&self, expr: &str, body: &mut J) -> bool {
        let f = self.alias_filter(expr);
        if let Some(f) = &f {
            filter_search(body, f);
        }
        f.is_some()
    }

    /// The indices that a pattern finds by their own names.
    pub fn indices_like<'a>(&'a self, pattern: &'a str, o: &'a IndicesOptions) -> impl Iterator<Item = &'a String> {
        self.indices
            .iter()
            .filter(move |(n, i)| {
                util::named(pattern, n) && !o.leaves_out(pattern, n, i.is_hidden()) && o.finds(i.is_closed())
            })
            .map(|(n, _)| n)
    }

    /// Whether one of the wildcards of a list finds an index, whatever its state.
    pub fn any_like(&self, expr: &str) -> bool {
        let mut wild = expr.split(',').filter(|p| p.contains('*') && !p.starts_with('-'));
        wild.any(|p| self.indices_like(p, &IndicesOptions::ALL).next().is_some())
    }

    /// The aliases that a pattern finds, with their indices.
    pub fn aliases_like<'a>(
        &'a self,
        pattern: &'a str,
        o: &'a IndicesOptions,
    ) -> impl Iterator<Item = (&'a String, &'a BTreeMap<String, AliasMeta>)> {
        let of = self.aliases.iter().filter(|_| o.expands());
        of.filter(move |(a, m)| {
            let hidden = || m.values().any(|m| m.is_hidden(a));
            util::named(pattern, a) && (o.hidden || !o.leaves_out(pattern, a, hidden()))
        })
    }

    /// The data streams that a pattern finds.
    pub fn streams_like<'a>(
        &'a self,
        pattern: &'a str,
        o: &'a IndicesOptions,
    ) -> impl Iterator<Item = (&'a String, &'a Arc<J>)> {
        let of = self
            .meta
            .get("data_streams")
            .into_iter()
            .flatten()
            .filter(|_| o.expands());
        of.filter(move |(n, ds)| {
            util::named(pattern, n) && !o.leaves_out(pattern, n, crate::datastream::is_hidden(n, ds))
        })
    }

    /// Resolve a name expression (`a,b`, wildcards, aliases) into a list of indices, with the options of the request.
    /// `allow_no_indices`: an expression without a wildcard may stand for nothing.
    pub fn resolve(&self, expr: &str, allow_no_indices: bool) -> EsResult<Vec<Arc<Index>>> {
        let out = self.resolve_with(expr, crate::ixopts::now())?;
        if out.is_empty() && !allow_no_indices && !expr.contains('*') && !crate::ixopts::now().ignore_unavailable {
            return Err(EsError::index_not_found(expr));
        }
        Ok(out)
    }

    /// The indices that `expr` stands for with the options `o`, by name.
    pub fn resolve_with(&self, expr: &str, o: IndicesOptions) -> EsResult<Vec<Arc<Index>>> {
        let expr = if expr.is_empty() || expr == "_all" { "*" } else { expr };
        let backing = |ds: &J| -> Vec<String> {
            util::name_steps(behind(ds));
            let of = ds["indices"].as_array().into_iter().flatten();
            of.filter_map(|x| x.as_str()).map(String::from).collect()
        };
        // the indices a pattern stands for, by their names, their aliases and their data streams
        let matching = |pattern: &str, o: &IndicesOptions, each: &mut dyn FnMut(&str)| {
            for n in self.indices_like(pattern, o) {
                each(n);
            }
            let found = |n: &str| self.indices.get(n).is_some_and(|i| o.finds(i.is_closed()));
            for (_, members) in self.aliases_like(pattern, o) {
                util::name_steps(4 * members.len());
                members.keys().filter(|m| found(m)).for_each(|m| each(m));
            }
            for (_, ds) in self.streams_like(pattern, o) {
                backing(ds).iter().filter(|b| found(b)).for_each(|b| each(b));
            }
        };
        // One part after another, as Elasticsearch does: a part that begins with `-` takes away what those before it
        // have named. A pattern stands for its indices; an alias or a stream that is named stays one name, which only
        // the same name takes away.
        let mut named: std::collections::HashSet<String> = Default::default();
        for part in expr.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            util::name_steps(4);
            match part.strip_prefix('-') {
                Some(ex) if ex.contains('*') => matching(ex, &IndicesOptions::ALL, &mut |n| {
                    named.remove(n);
                }),
                Some(ex) => {
                    named.remove(ex);
                }
                None if part.contains('*') && o.expands() => {
                    let mut any = false;
                    matching(part, &o, &mut |n| {
                        any = true;
                        if !named.contains(n) {
                            named.insert(n.to_string());
                        }
                    });
                    if !any && !o.allow_no_indices {
                        return Err(EsError::index_not_found(part));
                    }
                }
                None => {
                    let streams = self.meta.get("data_streams");
                    if !self.indices.contains_key(part)
                        && !self.aliases.contains_key(part)
                        && !streams.is_some_and(|d| d.contains_key(part))
                    {
                        if o.ignore_unavailable {
                            continue;
                        }
                        return Err(EsError::index_not_found(part));
                    }
                    named.insert(part.to_string());
                }
            }
        }
        let mut all: std::collections::HashSet<String> = Default::default();
        for n in named {
            if self.indices.contains_key(&n) {
                all.insert(n);
            } else if let Some(ds) = self.meta.get("data_streams").and_then(|d| d.get(&n)) {
                // a data stream reads from all its backing indices
                all.extend(backing(ds));
            } else if let Some(members) = self.aliases.get(&n) {
                util::name_steps(4 * members.len());
                all.extend(members.keys().cloned());
            }
        }
        let mut out: Vec<Arc<Index>> = all.iter().filter_map(|n| self.indices.get(n).cloned()).collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        if o.forbid_closed {
            match out.iter().find(|i| i.is_closed()) {
                Some(i) if !o.ignore_unavailable => return Err(EsError::index_closed(&i.name, &i.uuid)),
                Some(_) => out.retain(|i| !i.is_closed()),
                None => {}
            }
        }
        if out.is_empty() && !o.allow_no_indices {
            return Err(EsError::index_not_found(expr));
        }
        Ok(out)
    }

    /// The first name of `expr` that is neither an index nor an alias nor a data stream.
    pub fn missing_in<'a>(&self, expr: &'a str) -> Option<&'a str> {
        let streams = self.meta.get("data_streams");
        let mut names = expr
            .split(',')
            .filter(|p| !p.is_empty() && !p.contains('*') && !p.starts_with('-') && *p != "_all");
        names.find(|p| {
            util::name_steps(4);
            !self.indices.contains_key(*p)
                && !self.aliases.contains_key(*p)
                && !streams.is_some_and(|d| d.contains_key(*p))
        })
    }

    /// The indices `expr` names itself, for requests that remove them: an alias is refused by its name (as
    /// Elasticsearch does) and a wildcard matches names of indices only. The name of a data stream stands for its
    /// backing indices.
    pub fn resolve_own(&self, expr: &str, allow_no_indices: bool) -> EsResult<Vec<Arc<Index>>> {
        let expr = if expr.is_empty() || expr == "_all" { "*" } else { expr };
        let parts: Vec<&str> = expr.split(',').map(str::trim).filter(|p| !p.is_empty()).collect();
        let streams = self.meta.get("data_streams");
        for part in &parts {
            if part.starts_with('-') || part.contains('*') || self.indices.contains_key(*part) {
                continue;
            }
            if self.aliases.contains_key(*part) && !streams.is_some_and(|d| d.contains_key(*part)) {
                return Err(EsError::illegal(format!(
                    "The provided expression [{part}] matches an alias, specify the corresponding concrete indices instead."
                )));
            }
        }
        let mut list = self.resolve(expr, allow_no_indices)?;
        let wild: Vec<&str> = parts
            .iter()
            .copied()
            .filter(|p| !p.starts_with('-') && p.contains('*'))
            .collect();
        let names: std::collections::HashSet<&str> = parts.iter().copied().filter(|p| !p.contains('*')).collect();
        let o = crate::ixopts::now();
        // (which wildcards found an index by its own name or that of its stream)
        let mut found = vec![false; wild.len()];
        list.retain(|i| {
            let all = i.names();
            let streams: Vec<&str> = all
                .iter()
                .map(String::as_str)
                .filter(|n| streams.is_some_and(|d| d.contains_key(*n)))
                .collect();
            let mut any = names.contains(i.name.as_str()) || streams.iter().any(|n| names.contains(n));
            for (w, found) in wild.iter().zip(&mut found) {
                util::name_steps(1);
                // (a pattern that finds an alias of a hidden index does not stand for that index)
                let own = util::named(w, &i.name) && !o.leaves_out(w, &i.name, i.is_hidden());
                let fits = own || streams.iter().any(|n| util::named(w, n));
                *found |= fits;
                any |= fits;
            }
            any
        });
        // (a wildcard that finds aliases only has found nothing)
        if let Some((w, _)) = wild.iter().zip(&found).find(|(_, f)| !**f && !o.allow_no_indices) {
            return Err(EsError::index_not_found(w));
        }
        Ok(list)
    }

    /// Index for writing by name or alias.
    pub fn write_index(&self, name: &str) -> EsResult<Option<Arc<Index>>> {
        if let Some(i) = self.indices.get(name) {
            return Ok(Some(i.clone()));
        }
        if let Some(m) = self.aliases.get(name) {
            let w: Vec<&String> = m
                .iter()
                .filter(|(_, a)| a.is_write == Some(true))
                .map(|(k, _)| k)
                .collect();
            // (the alias of a stream: writes go where those of the stream go)
            let of_stream = |i: &String| -> Option<&str> {
                let streams = self.meta.get("data_streams")?;
                let all = streams.values().find_map(|ds| {
                    let all = ds["indices"].as_array()?;
                    all.iter().any(|x| x.as_str() == Some(i)).then_some(all)
                })?;
                let is_in = |x: &String| all.iter().any(|y| y.as_str() == Some(x));
                all.last()?.as_str().filter(|_| m.keys().all(is_in))
            };
            // (most are of none: the streams are looked through only for an index that goes by the name of one)
            let hidden = |i: &&String| {
                let streams = self.meta.get("data_streams").filter(|s| !s.is_empty());
                let names = streams.and_then(|_| Some(self.indices.get(*i)?.names()));
                names.is_some_and(|n| n.iter().any(|n| streams.is_some_and(|s| s.contains_key(n))))
            };
            let stream = (w.first().copied().or(m.keys().next()))
                .filter(hidden)
                .and_then(of_stream);
            let target = match (w.first(), m.len()) {
                _ if stream.is_some() && (!w.is_empty() || m.values().all(|a| a.is_write.is_none())) => {
                    stream.unwrap_or_default().to_string()
                }
                (Some(x), _) => (*x).clone(),
                (None, 1) if m.values().all(|a| a.is_write.is_none()) => m.keys().next().cloned().unwrap_or_default(),
                _ => {
                    return Err(EsError::illegal(format!(
                        "no write index is defined for alias [{name}]. The write index may be explicitly disabled using is_write_index=false or the alias points to multiple indices without one being designated as a write index"
                    )))
                }
            };
            return Ok(self.indices.get(&target).cloned());
        }
        Ok(None)
    }
}

/// Limits what a search body finds to the documents that match `f`: its query, its `knn` sections or its
/// retriever, and the `global` aggregations, which look past the query.
pub(crate) fn filter_search(body: &mut J, f: &J) {
    // (a search without a body is one too)
    if body.is_null() {
        *body = serde_json::json!({});
    }
    let Some(o) = body.as_object_mut() else { return };
    let own;
    let f = match ["runtime_mappings", "__runtime_cols", "__runtime_fields"]
        .iter()
        .any(|k| o.contains_key(*k))
    {
        true => {
            own = crate::painless::of_the_index(f);
            &own
        }
        false => f,
    };
    let narrow = |s: &mut serde_json::Map<String, J>| {
        let mut all = match s.remove("filter") {
            None | Some(J::Null) => vec![],
            Some(J::Array(l)) => l,
            Some(one) => vec![one],
        };
        all.push(f.clone());
        s.insert("filter".into(), J::Array(all));
    };
    // (sections that stand in for the query; a retriever of another kind is refused by the parser)
    // (only one that is there and was narrowed stands in for it: a list of none leaves the query)
    let mut instead = false;
    if let Some(k) = o.get_mut("knn").filter(|k| !k.is_null()) {
        let sections = match k {
            J::Array(l) => l.iter_mut().collect(),
            one => vec![one],
        };
        for s in sections.into_iter().filter_map(|s| s.as_object_mut()) {
            instead = true;
            narrow(s);
        }
    }
    if let Some(r) = o.get_mut("retriever") {
        let kinds = r.as_object_mut().into_iter().flat_map(|r| r.values_mut());
        for s in kinds.filter_map(|s| s.as_object_mut()) {
            instead = true;
            narrow(s);
        }
    }
    for key in ["aggs", "aggregations"] {
        for a in o
            .get_mut(key)
            .and_then(|a| a.as_object_mut())
            .into_iter()
            .flat_map(|a| a.values_mut())
        {
            // (over whatever a client may have put under this key)
            if let Some(g) = a.get_mut("global").and_then(|g| g.as_object_mut()) {
                g.insert(crate::aggs::SEEN_THROUGH.into(), f.clone());
            }
        }
    }
    let query = o.get("query").cloned();
    if query.is_some() || !instead {
        let mut query = query.unwrap_or_else(|| serde_json::json!({"match_all": {}}));
        within_knn(&mut query, f);
        o.insert(
            "query".into(),
            serde_json::json!({"bool": {"must": [query], "filter": [f]}}),
        );
    }
}

/// Gives the `knn` clauses of a query the filter `f`: they look for the nearest of the documents that are seen.
fn within_knn(q: &mut J, f: &J) {
    util::paced(1);
    let Some(o) = q.as_object_mut().filter(|o| o.len() == 1) else {
        return;
    };
    let Some((kind, body)) = o.iter_mut().next() else {
        return;
    };
    let each = |body: &mut J, keys: &[&str]| {
        for k in keys {
            match body.get_mut(*k) {
                Some(J::Array(l)) => l.iter_mut().for_each(|q| within_knn(q, f)),
                Some(q) => within_knn(q, f),
                None => {}
            }
        }
    };
    match kind.as_str() {
        "knn" => {
            if let Some(s) = body.as_object_mut() {
                let mut all = match s.remove("filter") {
                    None | Some(J::Null) => vec![],
                    Some(J::Array(l)) => l,
                    Some(one) => vec![one],
                };
                all.push(f.clone());
                s.insert("filter".into(), J::Array(all));
            }
        }
        "bool" => each(body, &["must", "should", "filter", "must_not"]),
        "dis_max" => each(body, &["queries"]),
        "boosting" => each(body, &["positive", "negative"]),
        "constant_score" => each(body, &["filter"]),
        "function_score" | "script_score" => each(body, &["query"]),
        _ => {}
    }
}

/// Values by dotted path; keys in the source can be either nested objects or "a.b".
/// The values a text field takes from a document whose `_source` is `v` (in the table of nested objects
/// `child`): what `Seg::text_values` reads for its own path and for every field that copies into it, as the
/// index build from `_source` (`Seg::build_text`) takes them.
pub(crate) fn text_values_in(child: Option<&ChildOf>, f: &FieldDef, v: &J) -> Option<Vec<Arc<str>>> {
    let get = |path: &str| -> Option<Vec<Arc<str>>> {
        let path = match child {
            None => path,
            Some(c) => path.strip_prefix(c.path.as_str()).and_then(|p| p.strip_prefix('.'))?,
        };
        let mut out = Vec::new();
        let parts: Vec<&str> = path.split('.').collect();
        collect_path(v, &parts, &mut out);
        (!out.is_empty()).then(|| out.into_iter().map(Arc::from).collect())
    };
    let mut values = match f.given {
        Given::Value => get(&f.source_path),
        Given::Nothing => None,
        Given::Geohash { null } => {
            let path = match child {
                None => Some(f.source_path.as_str()),
                Some(c) => f
                    .source_path
                    .strip_prefix(c.path.as_str())
                    .and_then(|p| p.strip_prefix('.')),
            };
            let mut found = Vec::new();
            if let Some(path) = path {
                crate::hitfields::source_holders_or(v, path, &NULL_POINT, &mut found);
            }
            let points = found.into_iter().flat_map(points_of);
            let hash = |v: &J| match std::ptr::eq(v, &NULL_POINT) {
                true => geohash_of(&J::Null, null),
                false => geohash_of(v, null),
            };
            let all: Vec<Arc<str>> = points.filter_map(hash).map(Arc::from).collect();
            (!all.is_empty()).then_some(all)
        }
    };
    for source in &f.copy_from {
        if let Some(more) = get(source) {
            values.get_or_insert_with(Vec::new).extend(more);
        }
    }
    values
}

/// Stands for a null while the points of a source are gathered.
static NULL_POINT: J = J::Bool(false);

/// The geohash of a point, which the fields within a `geo_point` get; `null`: the point a null stands for.
fn geohash_of(v: &J, null: Option<(f64, f64)>) -> Option<String> {
    let (lat, lon) = if v.is_null() {
        null?
    } else {
        crate::geo::parse_point(v)?
    };
    let (lat, lon) = crate::geo::normalize_point(lat, lon, true);
    let cell = crate::geo::geohash_cell(lat, lon, 12);
    Some(crate::geo::geohash_text(cell, 12))
}

fn collect_path(v: &J, parts: &[&str], out: &mut Vec<String>) {
    if parts.is_empty() {
        match v {
            J::Null => {}
            J::String(s) => out.push(s.clone()),
            J::Array(a) => {
                for x in a {
                    collect_path(x, parts, out);
                }
            }
            J::Object(_) => {}
            other => out.push(other.to_string()),
        }
        return;
    }
    match v {
        J::Object(o) => {
            for k in 1..=parts.len() {
                if let Some(x) = o.get(&parts[..k].join(".")) {
                    collect_path(x, &parts[k..], out);
                }
            }
        }
        J::Array(a) => {
            for x in a {
                collect_path(x, parts, out);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdb_format::storage::{LocalFs, StorageWrite};

    fn small_index(dir: &std::path::Path, uuid: &str) -> Index {
        let storage: Arc<dyn Storage> = Arc::new(LocalFs::new(dir).expect("fs"));
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = BlockCache::new(16 << 20, budget);
        let mapping =
            Mapping::from_json(&serde_json::json!({"properties": {"k": {"type": "keyword"}}})).expect("mapping");
        let settings = serde_json::json!({"index": {"number_of_shards": 1}});
        let settings = Settings::parse(&settings, uuid.into(), 0).expect("settings");
        Index::new("s", settings, mapping, storage, cache).expect("index")
    }

    /// A primary and its replica open the index at the same time, and the replica installs what the primary publishes:
    /// what each writes out after that has a name of its own.
    #[test]
    fn copies_of_a_shard_never_name_a_segment_alike() {
        let dirs = [0, 1].map(|_| std::env::temp_dir().join(format!("ryntar-segids-{}", crate::util::new_id())));
        let [primary, replica] = [0, 1].map(|i| small_index(&dirs[i], "same"));
        let mut seen = std::collections::HashSet::new();
        for _ in 0..500 {
            let id = primary.seg_ids.next();
            assert!(seen.insert(id));
            replica.seg_ids.after(id);
            let next = replica.seg_ids.next();
            assert!(next > id, "{next} after {id}");
            assert!(seen.insert(next));
            if seen.len() % 10 == 0 {
                primary.seg_ids.after(next);
            }
        }
        // (one of an earlier version)
        let old = (crate::util::now_ms() as u64) << 10;
        replica.seg_ids.after(old);
        assert!(replica.seg_ids.next() > old);
        drop((primary, replica));
        for d in dirs {
            let _ = std::fs::remove_dir_all(d);
        }
    }

    /// `source_in` with a kept block answers every row as a fresh lookup does, whatever order the rows come
    /// in (ascending, descending, random, repeated) and however the blocks are cut (by count and by bytes).
    #[test]
    fn source_in_with_a_kept_block_reads_every_row() {
        let dir = std::env::temp_dir().join(format!("ryntar-srcin-{}", crate::util::new_id()));
        let storage: Arc<dyn Storage> = Arc::new(LocalFs::new(&dir).expect("fs"));
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = BlockCache::new(16 << 20, budget);
        let mapping =
            Mapping::from_json(&serde_json::json!({"properties": {"k": {"type": "keyword"}}})).expect("mapping");
        let settings = Settings::parse(
            &serde_json::json!({"index": {"number_of_shards": 1}}),
            "srcin".into(),
            0,
        )
        .expect("settings");
        let index = Index::new("s", settings, mapping, storage, cache).expect("index");
        let mut x = 0x2545_f491_4f6c_dd1du64;
        let mut rnd = |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        for i in 0..1500 {
            // (some large documents close blocks by bytes before they reach their count)
            let pad = "p".repeat(if rnd(20) == 0 { 9000 } else { rnd(300) as usize });
            let doc = serde_json::json!({ "k": format!("v{i}"), "pad": pad });
            let parsed = index.parse_doc(&doc).expect("parse");
            index
                .index_doc(
                    format!("d{i}"),
                    Arc::from(doc.to_string().into_bytes()),
                    parsed,
                    false,
                    None,
                )
                .expect("index");
        }
        index.refresh().expect("refresh");
        let snap = index.shards[0].snapshot();
        let (mut checked, mut blocks) = (0, 0);
        for st in &snap.segs {
            let seg = &st.seg;
            let rows = seg.src.rows;
            blocks = blocks.max(seg.src.blocks());
            let want: Vec<Vec<u8>> = (0..rows)
                .map(|r| seg.source_in(r, &mut None).expect("source").to_vec())
                .collect();
            let mut orders: Vec<Vec<u32>> = vec![(0..rows).collect(), (0..rows).rev().collect()];
            orders.push((0..3 * rows).map(|_| rnd(rows as u64) as u32).collect());
            // runs of neighbouring rows from random places
            orders.push((0..rows).map(|i| ((i / 7) * 131 + i % 7) % rows).collect());
            for order in orders {
                let mut memo = None;
                for r in order {
                    assert_eq!(
                        seg.source_in(r, &mut memo).expect("source"),
                        &want[r as usize][..],
                        "row {r}"
                    );
                    checked += 1;
                }
            }
        }
        assert!(checked > 0 && blocks > 4, "{checked} rows, {blocks} blocks");
        drop(snap);
        drop(index);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Local files; the first segment file created while `fail` is set fails, after `hook` ran.
    struct Flaky {
        inner: LocalFs,
        fail: std::sync::atomic::AtomicBool,
        hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }

    impl Storage for Flaky {
        fn read_at(&self, path: &str, offset: u64, len: usize) -> rdb_common::Result<Vec<u8>> {
            self.inner.read_at(path, offset, len)
        }
        fn map(&self, path: &str) -> rdb_common::Result<Arc<dyn rdb_format::storage::Mapped>> {
            self.inner.map(path)
        }
        fn size(&self, path: &str) -> rdb_common::Result<u64> {
            self.inner.size(path)
        }
        fn exists(&self, path: &str) -> rdb_common::Result<bool> {
            self.inner.exists(path)
        }
        fn create(&self, path: &str) -> rdb_common::Result<Box<dyn StorageWrite>> {
            if path.ends_with(".seg") && self.fail.swap(false, Ordering::SeqCst) {
                let hook = self.hook.lock().unwrap().take();
                if let Some(h) = hook {
                    h();
                }
                return Err(rdb_common::Error::Corrupt("injected".into()));
            }
            self.inner.create(path)
        }
        fn rename(&self, from: &str, to: &str) -> rdb_common::Result<()> {
            self.inner.rename(from, to)
        }
        fn delete(&self, path: &str) -> rdb_common::Result<()> {
            self.inner.delete(path)
        }
        fn list(&self, dir: &str) -> rdb_common::Result<Vec<String>> {
            self.inner.list(dir)
        }
    }

    /// A batch whose segment cannot be written while a later batch of the shard is written out goes back into
    /// the buffer: every acknowledged document stays readable and is published by the next refresh, and the
    /// versions written later win.
    #[test]
    fn failed_batch_returns_to_the_buffer_behind_a_later_batch() {
        let dir = std::env::temp_dir().join(format!("ryntar-flaky-{}", std::process::id()));
        let flaky = Arc::new(Flaky {
            inner: LocalFs::new(&dir).expect("fs"),
            fail: Default::default(),
            hook: Mutex::new(None),
        });
        let storage: Arc<dyn Storage> = flaky.clone();
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = BlockCache::new(16 << 20, budget);
        let mapping =
            Mapping::from_json(&serde_json::json!({"properties": {"k": {"type": "keyword"}}})).expect("mapping");
        let settings = Settings::parse(
            &serde_json::json!({"index": {"number_of_shards": 1}}),
            "flaky".into(),
            0,
        )
        .expect("settings");
        let index = Arc::new(Index::new("f", settings, mapping, storage, cache).expect("index"));
        let put = |index: &Index, id: &str, k: &str| {
            let doc = serde_json::json!({ "k": k });
            let parsed = index.parse_doc(&doc).expect("parse");
            index
                .index_doc(
                    id.to_string(),
                    Arc::from(doc.to_string().into_bytes()),
                    parsed,
                    false,
                    None,
                )
                .expect("index");
        };
        let take = |index: &Index| -> EsResult<()> {
            let shard = &index.shards[0];
            let w = shard.write.lock().unwrap();
            index.flush_unlocked(shard, w)
        };
        for (id, k) in [("a", "a1"), ("b", "b1"), ("c", "c1")] {
            put(&index, id, k);
        }
        // while the first batch is built: `b` is written again, `d` is new, and that batch is written out
        let i2 = index.clone();
        *flaky.hook.lock().unwrap() = Some(Box::new(move || {
            put(&i2, "b", "b2");
            put(&i2, "d", "d1");
            take(&i2).expect("second batch");
            put(&i2, "e", "e1");
        }));
        flaky.fail.store(true, Ordering::SeqCst);
        assert!(take(&index).is_err());
        let get = |id: &str| -> Option<String> {
            let (src, _, _) = index.get_doc(id, None, true).expect("get")?;
            let v: J = crate::jsonin::from_slice(&src).expect("json");
            Some(v["k"].as_str().unwrap_or_default().to_string())
        };
        let want = [("a", "a1"), ("b", "b2"), ("c", "c1"), ("d", "d1"), ("e", "e1")];
        for (id, k) in want {
            assert_eq!(get(id).as_deref(), Some(k), "{id} before the refresh");
        }
        index.refresh().expect("refresh");
        assert_eq!(index.doc_count(), 5);
        for (id, k) in want {
            assert_eq!(get(id).as_deref(), Some(k), "{id} after the refresh");
            assert!(index.get_doc(id, None, false).expect("get").is_some(), "{id} published");
        }
        drop(index);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A vector of another width than the first of its segment has its place in the source, for the vector file has none.
    #[test]
    fn a_vector_of_another_width_stays_in_the_source() {
        let made = [2, 3].map(|dims| {
            let (index, dir) = plain_index(&format!("width{dims}"));
            let v = serde_json::json!({"type": "dense_vector", "dims": dims, "similarity": "l2_norm"});
            index
                .put_mapping(&serde_json::json!({"properties": {"v": v}}))
                .expect("mapping");
            (index, dir)
        });
        let docs = ["{\"v\":[1.0,2.0]}", "{\"v\":[1.0,2.0,3.0]}"];
        let index = &made[0].0;
        for (i, d) in docs.iter().enumerate() {
            // (read by a mapping that has other dimensions, as one did that was asked before they were known)
            let parsed = made[i]
                .0
                .parse_doc(&crate::jsonin::from_str(d).unwrap())
                .expect("parse");
            let source = Arc::from(d.as_bytes());
            index
                .index_doc(i.to_string(), source, parsed, false, None)
                .expect("index");
        }
        index.refresh().expect("refresh");
        for (i, d) in docs.iter().enumerate() {
            let (source, _, _) = index.get_doc(&i.to_string(), None, false).expect("get").expect("found");
            assert_eq!(std::str::from_utf8(&source).unwrap(), *d);
        }
        for (index, dir) in made {
            drop(index);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    fn plain_index(name: &str) -> (Arc<Index>, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("ryntar-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let storage: Arc<dyn Storage> = Arc::new(LocalFs::new(&dir).expect("fs"));
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = BlockCache::new(16 << 20, budget);
        let mapping =
            Mapping::from_json(&serde_json::json!({"properties": {"k": {"type": "keyword"}}})).expect("mapping");
        let settings =
            Settings::parse(&serde_json::json!({"index": {"number_of_shards": 1}}), name.into(), 0).expect("settings");
        (
            Index::new(name, settings, mapping, storage, cache)
                .expect("index")
                .into_shared(),
            dir,
        )
    }

    fn put_k(index: &Index, id: &str, k: &str) {
        let doc = serde_json::json!({ "k": k });
        let parsed = index.parse_doc(&doc).expect("parse");
        index
            .index_doc(
                id.to_string(),
                Arc::from(doc.to_string().into_bytes()),
                parsed,
                false,
                None,
            )
            .expect("index");
    }

    /// The published version of a document (what a search sees), by its `k`.
    fn published_k(index: &Index, id: &str) -> Option<String> {
        let (src, _, _) = index.get_doc(id, None, false).expect("get")?;
        let v: J = crate::jsonin::from_slice(&src).expect("json");
        Some(v["k"].as_str().unwrap_or_default().to_string())
    }

    /// An index of one shard over local files, for tests of merges.
    fn typed_index(name: &str, set: J, mapping: J) -> (Arc<Index>, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("ryntar-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let storage: Arc<dyn Storage> = Arc::new(LocalFs::new(&dir).expect("fs"));
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = BlockCache::new(16 << 20, budget);
        let mapping = Mapping::from_json(&mapping).expect("mapping");
        let settings = Settings::parse(&set, name.to_string(), 0).expect("settings");
        let index = Index::new(name, settings, mapping, storage, cache).expect("index");
        (index.into_shared(), dir)
    }

    fn put_doc(index: &Index, id: String, doc: &J) {
        let parsed = index.parse_doc(doc).expect("parse");
        let src = Arc::from(doc.to_string().into_bytes());
        index.index_doc(id, src, parsed, false, None).expect("index");
    }

    /// Text fields that came after a segment are indexed in one walk over its sources, however many they are, and find
    /// what they would if each had been built alone.
    #[test]
    fn late_text_fields_are_built_in_one_walk_over_the_sources() {
        const FIELDS: usize = 40;
        for sorted in [false, true] {
            let mut set = serde_json::json!({"index": {"number_of_shards": 1}});
            if sorted {
                set["index"]["sort.field"] = "n".into();
                set["index"]["sort.order"] = "desc".into();
            }
            let name = format!("latetexts{sorted}");
            let (index, dir) = typed_index(&name, set, serde_json::json!({"properties": {"n": {"type": "long"}}}));
            let put = |id: String, doc: J| put_doc(&index, id, &doc);
            for i in 0..600 {
                put(
                    format!("a{i}"),
                    serde_json::json!({"n": i, "old": format!("word{} shared", i % 7)}),
                );
            }
            index.refresh().expect("refresh");
            let mut doc = serde_json::json!({"n": -1});
            for f in 0..FIELDS {
                doc[format!("t{f}")] = format!("late{f} shared").into();
            }
            put("b".into(), doc);
            index.refresh().expect("refresh");
            let mine = |l: &(String, u64)| l.0 == index.uuid;
            TEST_SOURCES.lock().expect("lock").push((index.uuid.clone(), 0));
            index.force_merge(1).expect("merge");
            let read = {
                let mut l = TEST_SOURCES.lock().expect("lock");
                let read = l.iter().find(|x| mine(x)).expect("counted").1;
                l.retain(|x| !mine(x));
                read
            };
            assert!(read <= 2 * 601, "{read} sources read");
            let snap = index.shards[0].snapshot();
            assert_eq!(snap.segs.len(), 1);
            let (seg, mapping) = (&snap.segs[0].seg, index.mapping());
            let docs = |field: &str, term: &str| -> usize {
                let f = mapping.get(field).expect("field");
                assert!(seg.storage.size(&seg.text_path(f.col)).is_ok(), "{field}");
                let t = seg.text_field(f, &index.analyzers).expect("text index");
                t.find(term).expect("find").map_or(0, |i| t.posting(i).docs.len())
            };
            for f in 0..FIELDS {
                let of = format!("t{f}");
                assert_eq!((docs(&of, &format!("late{f}")), docs(&of, "shared")), (1, 1));
            }
            assert_eq!((docs("old", "shared"), docs("old", "word3")), (600, 86));
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// A merge is reckoned with the long values of its columns: a chunk of a dictionary holds as many of them as of
    /// short ones.
    #[test]
    fn long_values_count_in_the_size_of_a_merge() {
        let m = serde_json::json!({"properties": {"w": {"type": "wildcard"}, "k": {"type": "keyword"}}});
        let (index, dir) = typed_index("longvalues", serde_json::json!({"index": {"number_of_shards": 1}}), m);
        for seg in 0..2 {
            for i in 0..1024 {
                let doc = serde_json::json!({"w": format!("{seg}{i}{}", "x".repeat(2000)), "k": format!("k{i}")});
                put_doc(&index, format!("{seg}-{i}"), &doc);
            }
            index.refresh().expect("refresh");
        }
        let segs = index.shards[0].snapshot().segs.clone();
        let bytes = index.merge_bytes_per_row(&segs) * 2048.0;
        // (twice the 2000 bytes of each value: as they are read, and in the new dictionary)
        assert!(bytes > 2.0 * 2048.0 * 2000.0, "{bytes}");
        index.force_merge(1).expect("merge");
        let snap = index.shards[0].snapshot();
        let seg = &snap.segs[0].seg;
        let col = index.mapping().get("w").expect("w").col;
        let meta = seg.reader.column(col).expect("column").expect("there");
        let all = seg.reader.dict_all(&meta).expect("dictionary");
        assert_eq!((snap.segs.len(), all.len()), (1, 2048));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Keyword columns merged from the codes of the sources are, byte for byte, those encoded from the strings:
    /// single and multi-valued fields, rows without a value, a column some sources lack, deleted rows, with and
    /// without an index sort.
    #[test]
    fn merged_keyword_columns_equal_those_of_the_strings() {
        for sorted in [false, true] {
            let name = format!("kwmerge{sorted}");
            let dir = std::env::temp_dir().join(format!("ryntar-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let storage: Arc<dyn Storage> = Arc::new(LocalFs::new(&dir).expect("fs"));
            let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
            let cache = BlockCache::new(16 << 20, budget);
            let mapping = Mapping::from_json(&serde_json::json!({"properties": {
                "k": {"type": "keyword"}, "many": {"type": "keyword"}, "few": {"type": "keyword"},
                "late": {"type": "keyword"}, "a": {"type": "ip"}, "n": {"type": "long"}, "d": {"type": "double"}
            }}))
            .expect("mapping");
            let mut set = serde_json::json!({"index": {"number_of_shards": 1}});
            if sorted {
                set["index"]["sort.field"] = "k".into();
                set["index"]["sort.order"] = "desc".into();
            }
            let settings = Settings::parse(&set, name.clone(), 0).expect("settings");
            let index = Index::new(&name, settings, mapping, storage.clone(), cache)
                .expect("index")
                .into_shared();
            let mut x = 7u64;
            let mut below = |n: u64| {
                x = rdb_common::hash::hash_u64(x);
                (x >> 20) % n
            };
            for seg in 0..4 {
                for i in 0..700 {
                    let mut doc = serde_json::json!({"k": format!("k{}", below(90)), "n": below(1000), "d": below(99) as f64 / 7.0});
                    if below(3) > 0 {
                        let v: Vec<String> = (0..below(4)).map(|_| format!("m{}ü", below(5000))).collect();
                        doc["many"] = serde_json::json!(v);
                    }
                    if below(50) == 0 {
                        doc["few"] = format!("f{}", below(3)).into();
                    }
                    if seg > 1 {
                        doc["late"] = format!("l{}", below(100_000)).into();
                    }
                    doc["a"] = format!("10.0.{}.{}", below(4), below(250)).into();
                    let parsed = index.parse_doc(&doc).expect("parse");
                    let src = Arc::from(doc.to_string().into_bytes());
                    index
                        .index_doc(format!("{seg}-{i}"), src, parsed, false, None)
                        .expect("index");
                }
                index.refresh().expect("refresh");
            }
            for i in 0..300 {
                let _ = index.delete_doc_cas(&format!("{}-{}", i % 4, i * 2), None, None);
            }
            index.refresh().expect("refresh");
            let segs = index.shards[0].snapshot().segs.clone();
            assert!(segs.len() > 1 && segs.iter().any(|s| s.deletes.is_some()));
            MERGE_BY_STRINGS
                .lock()
                .unwrap()
                .push(format!("{}/0/seg-{:08}", index.uuid, 901));
            let a = index.merge_streaming(0, 900, &segs).expect("merge").expect("rows");
            let b = index.merge_streaming(0, 901, &segs).expect("merge").expect("rows");
            let names = a.file_suffixes().unwrap();
            assert_eq!(names, b.file_suffixes().unwrap());
            assert!(names.iter().any(|n| n.starts_with("mv")), "{names:?}");
            for n in names {
                let read = |s: &Seg| storage.read_all(&format!("{}.{n}", s.base)).expect("file");
                assert!(read(&a) == read(&b), "sorted {sorted}: the files [{n}] differ");
            }
            drop((a, b, segs, index));
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// The manifest of a merge, or of what a primary published, cannot be written: the shard is as it was, what is
    /// queued in it too.
    #[test]
    fn a_manifest_that_is_not_written_changes_nothing() {
        let (index, dir) = plain_index("nomanifest");
        for id in ["a", "b", "c"] {
            put_k(&index, id, "x");
            index.refresh().expect("refresh");
        }
        index.delete_doc_cas("a", None, None).expect("delete");
        put_k(&index, "d", "x");
        let path = format!("{}/0/manifest.json", index.uuid);
        let file = dir.join(&path);
        let kept = std::fs::read(&file).expect("manifest");
        std::fs::remove_file(&file).expect("remove");
        std::fs::create_dir_all(file.join("x")).expect("directory");
        assert!(index.merge_with_writes_between(0, &[0, 1, 2], || ()).is_err());
        assert!(index.install_shared_segments(0, Vec::new(), 1001, 1001).is_err());
        std::fs::remove_dir_all(&file).expect("remove");
        std::fs::write(&file, kept).expect("write");
        index.refresh().expect("refresh");
        assert_eq!(index.doc_count(), 3);
        index.force_merge(1).expect("merge");
        assert_eq!(index.doc_count(), 3);
        drop(index);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What this copy has in segments of its own and is newer than what the primary published goes back into the buffer,
    /// once each, also what is written meanwhile. (Its sources were taken apart under the lock of the shard, where nothing
    /// can be refused; tests end there.)
    #[test]
    fn a_manifest_leaves_what_is_newer() {
        let (index, dir) = plain_index("newer");
        for id in ["a", "b", "c", "b"] {
            put_k(&index, id, "x");
            index.refresh().expect("refresh");
        }
        index.delete_doc_cas("c", None, None).expect("delete");
        put_k(&index, "d", "x");
        rdb_common::thread::scope(|s| {
            let more = s.spawn(|| {
                for i in 0..200 {
                    put_k(&index, &format!("m{i}"), "x");
                    if i % 20 == 0 {
                        index.refresh().expect("refresh");
                    }
                }
            });
            // (the first document was published and removed since)
            index
                .install_shared_segments(0, Vec::new(), 1, 1)
                .expect("a manifest of nothing");
            more.join().expect("the writer");
        });
        index.refresh().expect("refresh");
        assert_eq!(index.doc_count(), 202);
        drop(index);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The manifest of a shard that had nothing yet has the number 0, as one with the first operation: that operation
    /// was lost, on the copy that got the manifest after it and where the journal was replayed.
    #[test]
    fn a_manifest_of_nothing_leaves_the_first_operation() {
        let seg = || SegFile {
            id: 1,
            base: "x".into(),
            files: vec![],
            deletes: None,
        };
        let of = |seq, next, segs| Manifest {
            seq,
            next,
            segs,
            ..Manifest::default()
        };
        assert_eq!(of(0, None, vec![]).below(), 0);
        assert_eq!(of(0, Some(1), vec![]).below(), 1);
        assert_eq!(of(0, None, vec![seg()]).below(), 1);
        assert_eq!(of(7, None, vec![]).below(), 8);
        for published in [false, true] {
            let (index, dir) = plain_index("first");
            put_k(&index, "a", "x");
            if published {
                index.refresh().expect("refresh");
            }
            let below = Manifest::default().below();
            index
                .install_shared_segments(0, Vec::new(), below, below)
                .expect("a manifest of nothing");
            put_k(&index, "b", "x");
            index.refresh().expect("refresh");
            assert_eq!(index.doc_count(), 2, "published {published}");
            drop(index);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// Batches written out in another order than taken: of the versions of a document one row stays, the newest there is,
    /// for as long as the last version is buffered; the older ones used to stay beside it.
    #[test]
    fn one_row_of_a_document_stays_whatever_order_its_batches_end_in() {
        let (index, dir) = plain_index("order");
        let shard = &index.shards[0];
        let take = |k: &str| {
            put_k(&index, "a", k);
            Index::take_batch(shard.write.lock().unwrap())
        };
        let rows = || {
            let w = shard.write.lock().unwrap();
            let (segs, _, _) = index.staged(shard, &w);
            let of = |s: &SegState| {
                (0..s.seg.rows)
                    .filter(|r| s.live(*r))
                    .map(|r| s.seg.idt.ver(r).0)
                    .collect()
            };
            segs.iter().flat_map(|s| -> Vec<u64> { of(s) }).collect::<Vec<_>>()
        };
        put_k(&index, "a", "1");
        index.refresh().expect("refresh");
        let (second, third) = (take("2"), take("3"));
        assert_eq!(rows(), [1]);
        index.write_batch(shard, third).expect("write");
        assert_eq!(rows(), [3]);
        put_k(&index, "a", "4");
        assert_eq!(rows(), [3], "the fourth is buffered");
        index.write_batch(shard, second).expect("write");
        assert_eq!(rows(), [3], "the second is older");
        index.refresh().expect("refresh");
        assert_eq!(rows(), [4]);
        assert_eq!(index.doc_count(), 1);
        drop(index);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An explicit refresh publishes what was acknowledged before it while other threads keep bulking (some
    /// batch of the shard is being written out all the time): it used to wait for the stream to pause.
    #[test]
    fn refresh_publishes_under_a_steady_bulk_stream() {
        let (index, dir) = plain_index("steady");
        index.set_flush_bytes(16 << 10);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writers: Vec<_> = (0..4)
            .map(|t| {
                let (index, stop) = (index.clone(), stop.clone());
                rdb_common::thread::spawn(move || {
                    let mut n = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        let docs: Vec<NewDoc> = (0..200)
                            .map(|_| {
                                n += 1;
                                let doc = serde_json::json!({ "k": format!("w{t}-{n}") });
                                NewDoc {
                                    id: format!("w{t}-{n}"),
                                    source: Arc::from(doc.to_string().into_bytes()),
                                    doc: index.parse_doc(&doc).expect("parse"),
                                    create: false,
                                    if_seq: None,
                                    auto_id: false,
                                }
                            })
                            .collect();
                        for r in index.index_docs(docs) {
                            r.expect("bulk");
                        }
                    }
                })
            })
            .collect();
        // the stream is under way: batches are being written out
        let t0 = std::time::Instant::now();
        while index.shards[0].write.lock().unwrap().batches_taken < 8 {
            assert!(
                t0.elapsed() < std::time::Duration::from_secs(60),
                "no batch was written out"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let mut seen = 0;
        for round in 0..5 {
            let id = format!("mine-{round}");
            put_k(&index, &id, "x");
            let (tx, rx) = rdb_common::sync::mpsc::channel();
            let i2 = index.clone();
            rdb_common::thread::spawn(move || {
                let _ = tx.send(i2.refresh());
            });
            // (waiting for a pause of this stream took 15 s a refresh on average)
            let r = rx.recv_timeout(std::time::Duration::from_secs(10));
            if r.is_err() {
                stop.store(true, Ordering::Relaxed);
            }
            r.expect("the refresh did not return while the bulk stream went on")
                .expect("refresh");
            assert_eq!(
                published_k(&index, &id).as_deref(),
                Some("x"),
                "{id} is published by the refresh"
            );
            let now = index.doc_count();
            assert!(now > seen, "each refresh publishes more of the stream");
            seen = now;
        }
        stop.store(true, Ordering::Relaxed);
        for h in writers {
            h.join().expect("writer");
        }
        index.refresh().expect("refresh");
        let total: u64 = index.shards[0].write.lock().unwrap().next_seq;
        assert_eq!(
            index.doc_count(),
            total,
            "every document is published once the stream stopped"
        );
        drop(index);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The timer's refresh of an index nobody searches publishes only what the shards wrote out themselves;
    /// the search that comes next refreshes first.
    #[test]
    fn scheduled_refresh_of_a_search_idle_index() {
        let (index, dir) = plain_index("idle");
        put_k(&index, "a", "a1");
        index.refresh_scheduled().expect("refresh");
        assert_eq!(index.doc_count(), 1, "searched (created) a moment ago: a full refresh");
        index.last_search.store(0, Ordering::Relaxed);
        put_k(&index, "b", "b1");
        index.refresh_scheduled().expect("refresh");
        assert_eq!(index.doc_count(), 1, "idle: the buffer stays");
        // a batch the shard wrote out by itself is published by the timer
        let shard = &index.shards[0];
        index.flush_unlocked(shard, shard.write.lock().unwrap()).expect("flush");
        put_k(&index, "c", "c1");
        index.refresh_scheduled().expect("refresh");
        assert_eq!(index.doc_count(), 2);
        index.note_search();
        assert_eq!(index.doc_count(), 3, "the search refreshed first");
        put_k(&index, "d", "d1");
        index.refresh_scheduled().expect("refresh");
        assert_eq!(index.doc_count(), 4, "searched a moment ago: a full refresh");
        drop(index);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn deleted_documents_are_forgotten_once_published() {
        let old = std::time::Instant::now() - GC_DELETES - std::time::Duration::from_secs(1);
        let (i, dir) = plain_index("tombs");
        put_k(&i, "a", "a1");
        put_k(&i, "b", "b1");
        i.refresh().expect("refresh");
        i.delete_doc_cas("a", None, None).expect("delete");
        let count = || {
            i.shards[0]
                .write
                .lock()
                .map(|w| (w.ids.len(), w.tombs.len()))
                .expect("lock")
        };
        if let Ok(mut w) = i.shards[0].write.lock() {
            w.tombs.iter_mut().for_each(|t| t.0 = old);
            // (not published yet: without it the document would be found in its segment again)
            w.forget_tombs();
        }
        assert_eq!(count(), (1, 1));
        i.refresh().expect("refresh");
        assert_eq!(count(), (0, 0));
        assert!(i.shards[0]
            .lookup(&i.shards[0].write.lock().expect("lock"), "a")
            .is_none());
        // a recent one stays, with its version
        i.delete_doc_cas("b", None, None).expect("delete");
        i.refresh().expect("refresh");
        assert_eq!(count(), (1, 1));
        // one that was not there leaves nothing to publish, and is forgotten all the same
        let _ = i.delete_doc_cas("nobody", None, None);
        assert_eq!(count(), (2, 2));
        if let Ok(mut w) = i.shards[0].write.lock() {
            w.tombs.iter_mut().for_each(|t| t.0 = old);
        }
        i.refresh().expect("refresh");
        assert_eq!(count(), (0, 0));
        drop(i);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Local files that take long: each `.seg` and each manifest waits at its beginning until the test lets it go on.
    struct Waiting {
        inner: LocalFs,
        /// how many may go on, and how many wait
        gate: Mutex<(usize, usize)>,
        moved: rdb_common::sync::Condvar,
    }

    impl Waiting {
        /// Waits until a file has come to its beginning.
        fn reached(&self) {
            let g = self.gate.lock().unwrap();
            let long = std::time::Duration::from_secs(20);
            let (g, _) = self.moved.wait_timeout_while(g, long, |g| g.1 == 0).unwrap();
            assert_eq!(g.1, 1, "no file is being written");
        }
        fn go_on(&self, files: usize) {
            let mut g = self.gate.lock().unwrap();
            g.0 += files;
            self.moved.notify_all();
            drop(self.moved.wait_while(g, |g| g.1 > 0).unwrap());
        }
    }

    impl Storage for Waiting {
        fn read_at(&self, path: &str, offset: u64, len: usize) -> rdb_common::Result<Vec<u8>> {
            self.inner.read_at(path, offset, len)
        }
        fn map(&self, path: &str) -> rdb_common::Result<Arc<dyn rdb_format::storage::Mapped>> {
            self.inner.map(path)
        }
        fn size(&self, path: &str) -> rdb_common::Result<u64> {
            self.inner.size(path)
        }
        fn exists(&self, path: &str) -> rdb_common::Result<bool> {
            self.inner.exists(path)
        }
        fn create(&self, path: &str) -> rdb_common::Result<Box<dyn StorageWrite>> {
            if path.ends_with(".seg") || path.contains("manifest.json") {
                let mut g = self.gate.lock().unwrap();
                g.1 += 1;
                self.moved.notify_all();
                g = self.moved.wait_while(g, |g| g.0 == 0).unwrap();
                *g = (g.0 - 1, g.1 - 1);
                self.moved.notify_all();
            }
            self.inner.create(path)
        }
        fn rename(&self, from: &str, to: &str) -> rdb_common::Result<()> {
            self.inner.rename(from, to)
        }
        fn delete(&self, path: &str) -> rdb_common::Result<()> {
            self.inner.delete(path)
        }
        fn list(&self, dir: &str) -> rdb_common::Result<Vec<String>> {
            self.inner.list(dir)
        }
    }

    /// While a refresh writes its files, documents are read and written; what came meanwhile is published by the next one,
    /// and a start from the files of any moment has what the manifest says.
    #[test]
    fn a_refresh_holds_up_neither_reads_nor_writes() {
        let dir = std::env::temp_dir().join(format!("ryntar-waiting-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let files = Arc::new(Waiting {
            inner: LocalFs::new(&dir).expect("fs"),
            gate: Mutex::new((0, 0)),
            moved: Default::default(),
        });
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let open = |storage: Arc<dyn Storage>| {
            let mapping =
                Mapping::from_json(&serde_json::json!({"properties": {"k": {"type": "keyword"}}})).expect("mapping");
            let settings = Settings::parse(&serde_json::json!({"index": {"number_of_shards": 1}}), "w".into(), 0)
                .expect("settings");
            let mut i = Index::new(
                "w",
                settings,
                mapping,
                storage,
                BlockCache::new(16 << 20, budget.clone()),
            )
            .expect("index");
            i.uuid = "waiting".into();
            i.into_shared()
        };
        let index = open(files.clone());
        let k = |id: &str| -> Option<String> {
            let (src, _, _) = index.get_doc(id, None, true).expect("get")?;
            let v: J = crate::jsonin::from_slice(&src).expect("json");
            v["k"].as_str().map(String::from)
        };
        for id in ["a", "b", "c"] {
            put_k(&index, id, "1");
        }
        let i2 = index.clone();
        let refresh = rdb_common::thread::spawn(move || i2.refresh());
        // the segment, then the manifest
        for step in ["2", "3"] {
            files.reached();
            assert_eq!(k("a").as_deref(), Some(if step == "2" { "1" } else { "2" }));
            put_k(&index, "a", step);
            assert_eq!(k("a").as_deref(), Some(step));
            if step == "3" {
                index.delete_doc_cas("b", None, None).expect("delete");
                put_k(&index, "d", "1");
                assert_eq!(
                    (k("b"), k("c").as_deref(), k("d").as_deref()),
                    (None, Some("1"), Some("1"))
                );
                assert_eq!(index.doc_count(), 0);
            }
            files.go_on(1);
        }
        refresh.join().expect("join").expect("refresh");
        // (as of the moment the manifest was made)
        assert_eq!(published_k(&index, "b").as_deref(), Some("1"));
        assert_eq!(published_k(&index, "d"), None);
        assert_eq!(
            (k("a").as_deref(), k("b"), k("d").as_deref()),
            (Some("3"), None, Some("1"))
        );
        assert!(index.shards[0].write.lock().unwrap().dirty);
        // (a second start from the files as they are now, which deletes none of them)
        let copy = dir.with_extension("copy");
        let _ = std::fs::remove_dir_all(&copy);
        let copied = std::process::Command::new("cp").arg("-R").args([&dir, &copy]).status();
        assert!(copied.is_ok_and(|s| s.success()));
        let again = open(Arc::new(LocalFs::new(&copy).expect("fs")));
        again.load_local().expect("load");
        assert_eq!(again.doc_count(), 3);
        drop(again);
        files.go_on(usize::MAX / 2);
        index.refresh().expect("refresh");
        let now = ["a", "b", "c", "d"].map(|id| published_k(&index, id));
        assert_eq!(
            now.each_ref().map(Option::as_deref),
            [Some("3"), None, Some("1"), Some("1")]
        );
        assert_eq!(index.doc_count(), 3);
        assert!(!index.shards[0].write.lock().unwrap().dirty);
        drop(index);
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&copy);
    }

    /// A publication while a batch is still being written out keeps back the delete of a row whose new version
    /// is in that batch: the document is found in its old version meanwhile, not missing and not twice.
    #[test]
    fn publication_keeps_the_old_version_until_the_new_one_is_written_out() {
        let (index, dir) = plain_index("heldback");
        let shard = &index.shards[0];
        put_k(&index, "a", "a1");
        put_k(&index, "b", "b1");
        index.refresh().expect("refresh");
        put_k(&index, "a", "a2");
        index.delete_doc_cas("b", None, None).expect("delete");
        let batch = Index::take_batch(shard.write.lock().unwrap());
        put_k(&index, "c", "c1");
        index.publish(shard, shard.write.lock().unwrap()).expect("publish");
        assert!(shard.write.lock().unwrap().dirty);
        assert_eq!(published_k(&index, "a").as_deref(), Some("a1"));
        assert_eq!(published_k(&index, "b"), None, "a delete is published at once");
        assert_eq!(index.doc_count(), 1);
        index.write_batch(shard, batch).expect("write");
        // written again while its batch was written out: the row of `a2` goes when `a3` is published
        put_k(&index, "a", "a3");
        let batch = Index::take_batch(shard.write.lock().unwrap());
        index.publish(shard, shard.write.lock().unwrap()).expect("publish");
        assert_eq!(published_k(&index, "a").as_deref(), Some("a2"));
        assert_eq!(index.doc_count(), 1);
        index.write_batch(shard, batch).expect("write");
        index.refresh().expect("refresh");
        assert_eq!(published_k(&index, "a").as_deref(), Some("a3"));
        assert_eq!(published_k(&index, "c").as_deref(), Some("c1"));
        assert_eq!(index.doc_count(), 2);
        assert!(!shard.write.lock().unwrap().dirty);
        drop(index);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn dates() {
        assert_eq!(parse_date_str("1970-01-01"), Some(0));
        assert_eq!(parse_date_str("2024-03-15"), Some(1710460800000));
        assert_eq!(parse_date_str("2024-03-15T10:20:30.5Z"), Some(1710498030500));
        assert_eq!(parse_date_str("2024-03-15T10:20:30+02:00"), Some(1710490830000));
        assert_eq!(parse_date_str("1710460800000"), Some(1710460800000));
    }
}

/// Cache of built segment structures (decoded columns, text indices): own memory quota,
/// LRU eviction, one build per key — other threads wait for the finished result (ADR-0030).
///
/// A hit takes the map's lock shared and stamps the entry with a tick of its own atomic counter, so the
/// lookups of the parallel shard tasks of one request (several per segment and field) do not queue on one
/// mutex; inserting, growing, evicting and purging take it exclusively.
///
/// The bytes of the entries are also charged to the cache pool of the node's memory budget once one is set
/// ([`StructCache::set_budget`]), so the tracked memory and the limit of the budget see them next to the
/// block cache. An entry the budget has no room for even after the other entries were evicted stays cached
/// uncharged (it is in memory already; its user holds it).
pub struct StructCache {
    map: RwLock<StructMap>,
    tick: AtomicU64,
    /// one builder of a structure at a time (no lock of `rdb_common`: a builder may be refused memory)
    building: Mutex<HashMap<StructKey, Arc<std::sync::Mutex<()>>>>,
    pub cap: std::sync::atomic::AtomicUsize,
    pub hits: AtomicU64,
    pub misses: AtomicU64,
    pub evictions: AtomicU64,
    budget: RwLock<Option<Arc<rdb_common::mem::MemoryBudget>>>,
}

type StructKey = (u64, u8, u32);

/// A cached structure, its size in bytes, the bytes of it charged to the budget and the tick of its last use.
struct StructEntry {
    v: Arc<dyn std::any::Any + Send + Sync>,
    w: usize,
    charged: usize,
    used: AtomicU64,
}

/// The entries, their bytes, and the keys of the entries of each file.
type StructMap = (HashMap<StructKey, StructEntry>, usize, HashMap<u64, Vec<(u8, u32)>>);

pub static STRUCTS: rdb_common::sync::LazyLock<StructCache> = rdb_common::sync::LazyLock::new(StructCache::new);

impl StructCache {
    /// The bytes of what is in it.
    pub fn held(&self) -> usize {
        self.map.read().unwrap_or_else(|p| p.into_inner()).1
    }

    fn new() -> StructCache {
        StructCache {
            map: Default::default(),
            tick: AtomicU64::new(0),
            building: Mutex::new(HashMap::new()),
            cap: std::sync::atomic::AtomicUsize::new(1 << 30),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            budget: RwLock::new(None),
        }
    }

    /// Charges the entries, those cached already and those to come, to the cache pool of `budget` (once).
    pub fn set_budget(&self, budget: Arc<rdb_common::mem::MemoryBudget>) {
        let mut g = self.map.write().unwrap_or_else(|p| p.into_inner());
        {
            let mut b = self.budget.write().unwrap_or_else(|p| p.into_inner());
            if b.is_some() {
                return;
            }
            *b = Some(budget);
        }
        let keys: Vec<StructKey> = g.0.keys().copied().collect();
        for k in keys {
            let w = g.0.get(&k).map_or(0, |e| e.w);
            self.charge(&mut g, k, w);
        }
    }

    /// Drops all entries and the budget: the server they belong to is closed.
    pub fn reset(&self) {
        let mut g = self.map.write().unwrap_or_else(|p| p.into_inner());
        let charged = g.0.drain().map(|(_, e)| e.charged).sum();
        g.1 = 0;
        g.2.clear();
        self.release(charged);
        *self.budget.write().unwrap_or_else(|p| p.into_inner()) = None;
    }

    fn budget(&self) -> Option<Arc<rdb_common::mem::MemoryBudget>> {
        self.budget.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    #[inline]
    fn next_tick(&self) -> u64 {
        self.tick.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub fn get<T: std::any::Any + Send + Sync>(&self, k: StructKey) -> Option<Arc<T>> {
        let g = self.map.read().unwrap_or_else(|p| p.into_inner());
        let e = g.0.get(&k)?;
        e.used.store(self.next_tick(), Ordering::Relaxed);
        e.v.clone().downcast::<T>().ok()
    }

    pub fn get_or_build<T: std::any::Any + Send + Sync>(
        &self,
        k: StructKey,
        f: impl FnOnce() -> EsResult<(T, usize)>,
    ) -> EsResult<Arc<T>> {
        if let Some(v) = self.get::<T>(k) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(v);
        }
        /// Who builds a structure, or waits for who does. The last of them takes the lock out again, however it ends.
        struct Building<'a>(&'a StructCache, StructKey, Arc<std::sync::Mutex<()>>);
        impl Drop for Building<'_> {
            fn drop(&mut self) {
                let mut all = self.0.building.lock().unwrap_or_else(|p| p.into_inner());
                // (one is in the map, and one is here)
                if Arc::strong_count(&self.2) == 2 {
                    all.remove(&self.1);
                }
            }
        }
        let building = {
            let mut all = self.building.lock().unwrap_or_else(|p| p.into_inner());
            Building(self, k, all.entry(k).or_default().clone())
        };
        let _g = building.2.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(v) = self.get::<T>(k) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(v);
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        let (v, w) = f()?;
        let v = Arc::new(v);
        {
            let mut g = self.map.write().unwrap_or_else(|p| p.into_inner());
            let used = AtomicU64::new(self.next_tick());
            g.1 += w;
            let entry = StructEntry {
                v: v.clone(),
                w,
                charged: 0,
                used,
            };
            match g.0.insert(k, entry) {
                Some(old) => {
                    g.1 -= old.w;
                    self.release(old.charged);
                }
                None => g.2.entry(k.0).or_default().push((k.1, k.2)),
            }
            let cap = self.cap.load(Ordering::Relaxed);
            self.evict(&mut g, cap, k);
            self.charge(&mut g, k, w);
        }
        Ok(v)
    }

    /// Removes the least recently used entries but `keep` until `enough` holds; whether it does. (The entries are
    /// put in order once: looking for the oldest one anew for each victim takes their number squared, under
    /// the lock every search needs.)
    fn evict_until(&self, g: &mut StructMap, keep: StructKey, mut enough: impl FnMut(&StructMap) -> bool) -> bool {
        if enough(g) {
            return true;
        }
        let order: Vec<_> =
            g.0.iter()
                .filter(|e| *e.0 != keep)
                .map(|e| std::cmp::Reverse((e.1.used.load(Ordering::Relaxed), *e.0)))
                .collect();
        let mut order = std::collections::BinaryHeap::from(order);
        while let Some(std::cmp::Reverse((_, victim))) = order.pop() {
            if self.take_out(g, &victim) {
                self.evictions.fetch_add(1, Ordering::Relaxed);
            }
            if enough(g) {
                return true;
            }
        }
        false
    }

    /// Evicts the least recently used entries but `keep` while the cache holds more than `cap` bytes.
    fn evict(&self, g: &mut StructMap, cap: usize, keep: StructKey) {
        // (looking for the oldest goes over all of them: not for each new one. Nor for one that alone is more than that:
        // it would be the only one left)
        if g.1 > cap && g.0.get(&keep).is_none_or(|e| e.w <= cap - cap / 8) {
            self.evict_until(g, keep, |g| g.1 <= cap - cap / 8);
        }
    }

    /// Charges `bytes` more of entry `k` to the budget, evicting other entries while the budget has no room.
    fn charge(&self, g: &mut StructMap, k: StructKey, bytes: usize) {
        let Some(b) = self.budget() else { return };
        if bytes == 0 {
            return;
        }
        let reserve = || b.try_reserve(rdb_common::mem::Pool::Cache, bytes).is_ok();
        let least = g.1 - g.1 / 8;
        if reserve() {
            if let Some(e) = g.0.get_mut(&k) {
                e.charged += bytes;
            } else {
                b.release(rdb_common::mem::Pool::Cache, bytes);
            }
            return;
        }
        // (the others are not evicted for what has no room without them either)
        let others: usize = g.0.iter().filter(|e| *e.0 != k).map(|e| e.1.charged).sum();
        let rest = bytes.saturating_sub(others);
        if rest > 0 {
            if b.try_reserve(rdb_common::mem::Pool::Cache, rest).is_err() {
                return;
            }
            b.release(rdb_common::mem::Pool::Cache, rest);
        }
        if self.evict_until(g, k, |g| g.1 <= least && reserve()) || reserve() {
            if let Some(e) = g.0.get_mut(&k) {
                e.charged += bytes;
            } else {
                b.release(rdb_common::mem::Pool::Cache, bytes);
            }
        }
    }

    fn release(&self, charged: usize) {
        if charged > 0 {
            if let Some(b) = self.budget() {
                b.release(rdb_common::mem::Pool::Cache, charged);
            }
        }
    }

    /// An entry has grown by `n` bytes since it was built (a lazy index loaded more of itself).
    pub fn grow(&self, k: StructKey, n: usize) {
        let mut g = self.map.write().unwrap_or_else(|p| p.into_inner());
        let Some(e) = g.0.get_mut(&k) else { return };
        e.w += n;
        g.1 += n;
        let cap = self.cap.load(Ordering::Relaxed);
        self.evict(&mut g, cap, k);
        self.charge(&mut g, k, n);
    }

    /// The bytes an entry is counted with.
    pub fn size_of(&self, k: StructKey) -> Option<usize> {
        let g = self.map.read().unwrap_or_else(|p| p.into_inner());
        g.0.get(&k).map(|e| e.w)
    }

    /// Drops one entry (a structure replaced by another).
    pub fn remove(&self, k: (u64, u8, u32)) {
        let mut g = self.map.write().unwrap_or_else(|p| p.into_inner());
        self.take_out(&mut g, &k);
    }

    /// Whether there was one.
    fn take_out(&self, g: &mut StructMap, k: &StructKey) -> bool {
        let Some(old) = g.0.remove(k) else { return false };
        g.1 -= old.w;
        self.release(old.charged);
        if let Some(of) = g.2.get_mut(&k.0) {
            if let Some(i) = of.iter().position(|x| *x == (k.1, k.2)) {
                of.swap_remove(i);
            }
            if of.is_empty() {
                g.2.remove(&k.0);
            }
        }
        true
    }

    /// Drops the entries of a file.
    pub fn purge(&self, file: u64) {
        let mut g = self.map.write().unwrap_or_else(|p| p.into_inner());
        for (kind, col) in g.2.remove(&file).unwrap_or_default() {
            self.take_out(&mut g, &(file, kind, col));
        }
    }

    /// Evicts the least recently used entries until `bytes` are free or nothing is left; returns the bytes
    /// evicted.
    pub fn shrink(&self, bytes: usize) -> usize {
        let mut g = self.map.write().unwrap_or_else(|p| p.into_inner());
        let before = g.1;
        let keep = before.saturating_sub(bytes);
        self.evict(&mut g, keep, (u64::MAX, u8::MAX, u32::MAX));
        before - g.1
    }

    pub fn stats(&self) -> (usize, usize, u64, u64, u64) {
        let g = self.map.read().unwrap_or_else(|p| p.into_inner());
        (
            g.0.len(),
            g.1,
            self.hits.load(Ordering::Relaxed),
            self.misses.load(Ordering::Relaxed),
            self.evictions.load(Ordering::Relaxed),
        )
    }
}

/// Segment information not present in the columnar file: `_source` block index, `_id`, versions, `_ignored`, shapes.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct SegMeta {
    pub rows: u32,
    pub ids: Vec<Box<str>>,
    /// (version, seq_no) per row
    pub vers: Vec<(u64, u64)>,
    /// (offset, length, first row) of the `_source` blocks; empty in segments whose `.src` file carries its
    /// block directory in its tail
    pub src_blocks: Vec<(u64, u32, u32)>,
    pub ignored: Arc<Ignored>,
    pub shapes: Arc<Shapes>,
}

/// Segments of older versions have the vertices as the documents gave them.
fn on_lattice(mut shapes: Arc<Shapes>) -> Arc<Shapes> {
    let fields = Arc::get_mut(&mut shapes).into_iter().flat_map(|s| s.values_mut());
    for shape in fields.filter_map(Arc::get_mut).flatten().flatten() {
        if let Some(s) = Arc::get_mut(shape) {
            crate::geo::quantize_shape(s);
        }
    }
    shapes
}

/// Segment description in the shard manifest.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct SegFile {
    pub id: u64,
    pub base: String,
    /// (file suffix, size, crc32)
    pub files: Vec<(String, u64, u32)>,
    /// deleted rows (serialized RoaringBitmap)
    #[serde(serialize_with = "bytes_as_text", deserialize_with = "bytes_or_text")]
    pub deletes: Option<Vec<u8>>,
}

/// Bytes as base64: a list of their numbers takes three times as much.
fn bytes_as_text<S: serde::Serializer>(b: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
    use base64::Engine;
    let text = |b| base64::engine::general_purpose::STANDARD.encode(b);
    serde::Serialize::serialize(&b.as_ref().map(text), s)
}

/// Bytes as base64, or as a list of numbers, as versions up to 1.6 wrote them.
fn bytes_or_text<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Vec<u8>>, D::Error> {
    struct Bytes;
    impl<'de> serde::de::Visitor<'de> for Bytes {
        type Value = Option<Vec<u8>>;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("bytes")
        }
        fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_str<E: serde::de::Error>(self, s: &str) -> Result<Self::Value, E> {
            use base64::Engine;
            base64::engine::general_purpose::STANDARD
                .decode(s)
                .map(Some)
                .map_err(E::custom)
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut s: A) -> Result<Self::Value, A::Error> {
            let mut out = Vec::new();
            while let Some(b) = s.next_element::<u8>()? {
                out.push(b);
            }
            Ok(Some(out))
        }
    }
    d.deserialize_any(Bytes)
}

/// The segments of a shard and the operations in them, as files and messages have it.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default)]
pub struct Manifest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub term: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gen: Option<u64>,
    #[serde(default)]
    pub seq: u64,
    /// the operations below this number are in the segments; of those from it on some may be missing, and are in the
    /// journal. `None`: written by a version without a journal
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<u64>,
    pub segs: Vec<SegFile>,
    /// of the pin of a snapshot
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat_ms: Option<u64>,
}

impl Manifest {
    /// The operations below this number were given out before it was written, and are in it. (One of a shard that had
    /// none yet has the number 0 too, as one with the operation 0 alone: that is not in it then.)
    pub fn below(&self) -> u64 {
        match self.seq == 0 && self.segs.is_empty() {
            true => self.next.unwrap_or(0).min(1),
            false => self.seq.saturating_add(1),
        }
    }
}

impl Index {
    pub fn storage(&self) -> &Arc<dyn Storage> {
        &self.storage
    }

    /// Open a segment from files in local storage (after download).
    #[cfg(test)]
    pub fn open_segment(&self, id: u64, base: &str) -> EsResult<Seg> {
        self.open_rows(id, base, None, Sums::new())
    }

    /// The segment a manifest names, with the sums it has of the files.
    pub(crate) fn open_listed(&self, f: &SegFile) -> EsResult<Seg> {
        let sums = f.files.iter().filter(|x| is_final(&x.0)).cloned().collect();
        self.open_rows(f.id, &f.base, None, sums)
    }

    /// What counts the reads of the shard the segment `{uuid}/{shard}/seg-…` is in.
    fn tracker(&self, base: &str) -> Arc<crate::usage::Tracker> {
        let shard = base.rsplit('/').nth(1).and_then(|s| s.parse::<usize>().ok());
        let of = shard.and_then(|s| self.shards.get(s));
        of.map(|s| s.usage.clone()).unwrap_or_default()
    }

    /// Opens a segment, or (`child`) a table of nested objects of one, with the tables of its own.
    fn open_rows(&self, id: u64, base: &str, child: Option<ChildOf>, sums: Sums) -> EsResult<Seg> {
        let _held = child.is_none().then(|| hold_files(base));
        let file = |ext: &str| seg_file(base, child.as_ref(), ext);
        let (m, multi, vectors, dirs, routing) = read_meta(&*self.storage, file("meta"), base)?;
        let multi = open_multi(&*self.storage, &file, multi)?;
        if !vectors.is_empty() {
            self.has_vectors.store(true, Ordering::Relaxed);
        }
        let mut nested = Vec::with_capacity(dirs.len());
        // (all of them are named in the file of the segment itself. In that of one they would lead to each other for ever)
        let mut tags = std::collections::HashSet::new();
        if child.is_some() && !dirs.is_empty() || !dirs.iter().all(|d| tags.insert(d.tag.as_str())) {
            return Err(EsError::new(
                500,
                "corrupt_index_exception",
                format!("the tables of nested objects of [{base}] are not those of a segment"),
            ));
        }
        drop(tags);
        for dir in dirs {
            let of = ChildOf {
                path: dir.path.clone(),
                tag: dir.tag.clone(),
            };
            let seg = Arc::new(self.open_rows(id, base, Some(of), Sums::new())?);
            if !dir.belongs(seg.rows, m.rows, &nested) {
                return Err(EsError::new(
                    500,
                    "corrupt_index_exception",
                    format!("the objects of [{}] in [{base}] are not in its documents", dir.path),
                ));
            }
            nested.push(NestedTable { dir, seg });
        }
        let reader = SegmentReader::open_one_zero(self.storage.clone(), &file("seg"), self.cache.clone())?;
        let multi = (multi.into_iter())
            .map(|(c, m)| (c, if reader.one_zero(c) { m.with_one_zero() } else { m }))
            .collect();
        // segments written before the id file keep the ids in the meta file
        let idt = if child.is_some() {
            crate::idtable::IdTable::empty()
        } else if !m.ids.is_empty() || !self.storage.exists(&file("ids"))? {
            crate::idtable::IdTable::mem(m.ids, m.vers)
        } else {
            crate::idtable::IdTable::open(self.storage.clone(), &file("ids"))?
        };
        let src = SrcFile::open(&*self.storage, &file("src"), m.src_blocks, m.rows)?;
        let src_path = file("src");
        let firm = rdb_common::sync::Firm::new();
        seg_opened(base, child.as_ref());
        let seg = Seg {
            id,
            base: base.to_string(),
            rows: m.rows,
            reader,
            idt,
            src,
            src_path,
            ignored: m.ignored,
            routing,
            shapes: on_lattice(m.shapes),
            multi,
            vectors,
            nested,
            child: child.map(Box::new),
            vix_cache: Default::default(),
            keep: self.opening.load(Ordering::SeqCst).into(),
            store_bytes: Default::default(),
            added: Default::default(),
            newest: Default::default(),
            long_values: Default::default(),
            sums,
            storage: self.storage.clone(),
            cache: self.cache.clone(),
            mapping: self.mapping.shared(),
            usage: self.tracker(base),
        };
        drop(firm);
        crate::vectors::queue_missing(&seg, &self.mapping());
        crate::segparts::rebuild_one(self, &seg, crate::segparts::Rebuild::Opened)?;
        Ok(seg)
    }

    /// Published segments of a shard (for upload to storage and the manifest).
    pub fn shard_segments(&self, shard: u32) -> Vec<(Arc<Seg>, Option<Arc<RoaringBitmap>>)> {
        self.shards[shard as usize]
            .snapshot()
            .segs
            .iter()
            .map(|s| (s.seg.clone(), s.deletes.clone()))
            .collect()
    }

    /// Documents in the shard buffer (not yet in segments).
    pub fn pending_docs(&self, shard: u32) -> usize {
        self.shards[shard as usize]
            .write
            .lock()
            .map(|w| w.pending.len() + w.inflight.iter().map(|(_, b, _, _)| b.len()).sum::<usize>())
            .unwrap_or(0)
    }

    /// The number the next operation of a shard would get.
    pub fn next_seq(&self, shard: u32) -> EsResult<u64> {
        Ok(self.shards[shard as usize].lock_settled()?.next_seq)
    }

    /// Forget everything about a shard (the node no longer holds this copy): segments, buffer, ids, sequence numbers.
    /// Unlike installing an empty manifest, the sequence counters restart from zero, so a copy assigned to this node
    /// again starts from what it installs (installing with `upto = u64::MAX` used to leave `next_seq` at u64::MAX).
    pub fn reset_shard(&self, shard: u32) -> EsResult<()> {
        let sh = &self.shards[shard as usize];
        let mut w = sh.lock_settled()?;
        // (first the manifest: if it cannot be written, the shard stays as it is)
        self.write_local_manifest(shard, &[], 0, 0)?;
        sh.usage.reset();
        w.pending = Vec::new();
        w.base = 0;
        w.pending_bytes = 0;
        w.sync_pending();
        w.flushed.clear();
        w.pending_deletes.clear();
        w.replaced_by.clear();
        w.ids = HashMap::new();
        w.tombs.clear();
        w.next_seq = 0;
        w.published_seq = 0;
        if sh.stored.load(Ordering::SeqCst) != u64::MAX {
            sh.stored.store(0, Ordering::SeqCst);
        }
        w.dirty = false;
        let ver = sh.snapshot().version + 1;
        w.settled = 0;
        *sh.snap
            .write()
            .map_err(|_| EsError::new(500, "exception", "snapshot lock"))? = Arc::new(ShardSnapshot::new(vec![], ver));
        Ok(())
    }

    /// The rows of the shard that are not in the manifest being installed (of the segments `incoming`) and are newer
    /// than it.
    fn newer_rows(
        &self,
        sh: &Shard,
        w: &ShardWrite,
        incoming: &std::collections::HashSet<u64>,
        below: u64,
    ) -> EsResult<Vec<NewerRow>> {
        let mut local: Vec<Arc<Seg>> = w.flushed.iter().map(|s| s.seg.clone()).collect();
        local.extend(
            sh.snapshot()
                .segs
                .iter()
                .filter(|s| !incoming.contains(&s.seg.id))
                .map(|s| s.seg.clone()),
        );
        let in_keep: std::collections::HashSet<&str> = w
            .pending
            .iter()
            .filter(|p| p.seq_no >= below)
            .map(|p| p.id.as_str())
            .collect();
        let mut rows = Vec::new();
        for seg in local {
            // (of a segment that was merged away on the primary there is none)
            if seg.newest()? < below {
                continue;
            }
            for r in 0..seg.rows {
                let (version, seq_no) = seg.idt.ver(r);
                if seq_no < below {
                    continue;
                }
                let id = seg.idt.id(r);
                let live = matches!(sh.lookup(w, &id), Some(IdEntry { loc: Some(Loc::Seg(s, rr)), .. }) if s == seg.id && rr == r);
                if live && !in_keep.contains(id.as_ref()) {
                    rows.push((seg.clone(), r, version, seq_no));
                }
            }
        }
        Ok(rows)
    }

    /// A row of a segment as a document of the buffer. (A copy with no room for it says so, and is made anew.)
    fn stored_row(&self, (seg, r, version, seq_no): NewerRow) -> EsResult<PendingDoc> {
        let (source, mut doc) = crate::api::guarded_reading(|| {
            let source = seg.source(r)?;
            let v: J = crate::jsonin::from_slice(&source).map_err(|e| EsError::document_parsing(e.to_string()))?;
            Ok((source, self.parse_stored(&v)?))
        })?;
        doc.routing = seg.routing.get(&r).map(|x| x.to_string());
        let id = seg.idt.id(r).to_string();
        let bytes = PendingDoc::held(&id, &source, &doc);
        crate::memgov::check_room(bytes, "<bulk>")?;
        crate::memgov::granted(bytes);
        Ok(PendingDoc {
            id,
            source,
            doc,
            seq_no,
            version,
        })
    }

    /// Replace the shard contents with a published set of open segments (replica, recovery).
    /// The buffer keeps operations from the number `below` on (they have not yet gone into segments); `next` is the
    /// number of the next operation as the manifest has it.
    pub fn install_shared_segments(
        &self,
        shard: u32,
        segs: Vec<(Arc<Seg>, Option<RoaringBitmap>)>,
        below: u64,
        next: u64,
    ) -> EsResult<()> {
        self.install(shard, segs, below, next, true)
    }

    /// `write`: the manifest on the disk is not the one of `segs`.
    fn install(
        &self,
        shard: u32,
        segs: Vec<(Arc<Seg>, Option<RoaringBitmap>)>,
        below: u64,
        next: u64,
        write: bool,
    ) -> EsResult<()> {
        let sh = &self.shards[shard as usize];
        let mut states = Vec::new();
        // the documents of the installed segments are found there: the map starts empty
        let ids: HashMap<Box<str>, IdEntry> = HashMap::new();
        let mut max_id = 0u64;
        for (seg, del) in segs {
            max_id = max_id.max(seg.id);
            states.push(SegState {
                seg,
                deletes: del.map(Arc::new),
            });
        }
        // same for operations already flushed into local segments (a replica flushes the buffer by size) and for
        // local snapshot segments that are not in the manifest: live rows newer than the manifest are returned to the buffer,
        // otherwise acknowledged writes would be lost on promotion of this copy (ADR-0032)
        let incoming: std::collections::HashSet<u64> = states.iter().map(|s| s.seg.id).collect();
        // (their sources are of any size and are taken apart: that may be refused, so it is not done under the lock, which
        // is taken again until all that are to be returned have been made)
        let mut made: HashMap<(u64, u32), PendingDoc> = HashMap::new();
        let (mut w, mut revived) = loop {
            let w = sh.lock_settled()?;
            let rows = self.newer_rows(sh, &w, &incoming, below)?;
            if rows.iter().all(|(seg, r, ..)| made.contains_key(&(seg.id, *r))) {
                let back = |(seg, r, ..): NewerRow| made.remove(&(seg.id, r));
                break (w, rows.into_iter().filter_map(back).collect::<Vec<_>>());
            }
            drop(w);
            for row in rows {
                if let std::collections::hash_map::Entry::Vacant(e) = made.entry((row.0.id, row.1)) {
                    e.insert(self.stored_row(row)?);
                }
            }
        };
        // deletes newer than the manifest (a document deleted after it) are kept too
        let tomb: Vec<(Box<str>, IdEntry)> = w
            .ids
            .iter()
            .filter(|(_, e)| e.loc.is_none() && e.seq_no >= below)
            .map(|(k, e)| (k.clone(), *e))
            .collect();
        // (first the manifest: if it cannot be written, this copy stays as it is, with its buffer and its segments)
        if write {
            self.write_local_manifest(shard, &states, below.saturating_sub(1), next)?;
        }
        w.settled = next;
        // (nothing fails from here on)
        // buffer operations newer than the manifest remain (the promoted copy will replay them)
        // (the last of a document alone: what was written over, or deleted since, must not come back)
        let base = w.base as usize;
        let keep: Vec<PendingDoc> = std::mem::take(&mut w.pending)
            .into_iter()
            .enumerate()
            .filter(|(i, p)| {
                let last = matches!(w.ids.get(p.id.as_str()), Some(IdEntry { loc: Some(Loc::Pending(j)), .. }) if *j as usize == base + i);
                last && p.seq_no >= below
            })
            .map(|(_, p)| p)
            .collect();
        revived.sort_by_key(|p| p.seq_no);
        revived.extend(keep);
        let keep = revived;
        w.pending = Vec::new();
        w.base = 0;
        w.pending_bytes = 0;
        w.sync_pending();
        w.flushed.clear();
        w.pending_deletes.clear();
        w.replaced_by.clear();
        w.ids = ids;
        w.next_seq = w.next_seq.max(below);
        // (a replica publishes nothing itself: the deletes that the manifest has are forgotten here)
        w.published_seq = w.published_seq.max(below.saturating_sub(1));
        if sh.stored.load(Ordering::SeqCst) != u64::MAX {
            sh.stored.store(below, Ordering::SeqCst);
        }
        w.tombs.retain(|(_, seq, _)| *seq >= below);
        w.tombs.shrink_to_fit();
        for (k, e) in tomb {
            if let Some(IdEntry {
                loc: Some(Loc::Seg(s, r)),
                ..
            }) = lookup_in(&w.ids, states.iter(), &k)
            {
                w.pending_deletes.push((s, r));
            }
            w.ids.insert(k, e);
        }
        for p in keep {
            if let Some(IdEntry {
                loc: Some(Loc::Seg(s, r)),
                ..
            }) = lookup_in(&w.ids, states.iter(), p.id.as_str())
            {
                w.pending_deletes.push((s, r));
                w.replaced_by.insert((s, r), p.seq_no);
            }
            let i = w.next_pending();
            w.ids.insert(
                p.id.clone().into_boxed_str(),
                IdEntry {
                    version: p.version,
                    seq_no: p.seq_no,
                    loc: Some(Loc::Pending(i)),
                },
            );
            w.pending_bytes += PendingDoc::held(&p.id, &p.source, &p.doc);
            w.pending.push(p);
        }
        w.sync_pending();
        w.dirty = !(w.pending.is_empty() && w.pending_deletes.is_empty());
        self.seg_ids.after(max_id);
        let ver = sh.snapshot().version + 1;
        *sh.snap
            .write()
            .map_err(|_| EsError::new(500, "exception", "snapshot lock"))? = Arc::new(ShardSnapshot::new(states, ver));
        Ok(())
    }

    /// Puts a document in with the numbers it had, unless a later version of it is there.
    fn redo(
        &self,
        shard: u32,
        id: &str,
        source: impl AsRef<[u8]> + Into<Arc<[u8]>>,
        routing: Option<String>,
        seq_no: u64,
        version: u64,
    ) -> EsResult<()> {
        let sh = &self.shards[shard as usize];
        let mut doc = crate::api::guarded_reading(|| {
            let v: J =
                crate::jsonin::from_slice(source.as_ref()).map_err(|e| EsError::document_parsing(e.to_string()))?;
            self.parse_stored(&v)
        })?;
        doc.routing = routing;
        // (a copy with no room for it says so, and is made anew once there is some)
        let bytes = PendingDoc::held(id, source.as_ref(), &doc);
        crate::memgov::check_room(bytes, "<bulk>")?;
        crate::memgov::granted(bytes);
        // (what came from another node is copied only now)
        let source = source.into();
        let mut w = sh.lock_settled()?;
        let prev = sh.lookup(&w, id);
        if prev.is_some_and(|e| e.seq_no >= seq_no) {
            return Ok(()); // a stale (retried or reordered) operation: the newer one stays, as in ES
        }
        if let Some(IdEntry {
            loc: Some(Loc::Seg(s, r)),
            ..
        }) = prev
        {
            w.pending_deletes.push((s, r));
            w.replaced_by.insert((s, r), seq_no);
        }
        let pi = w.next_pending();
        w.pending_bytes += bytes;
        w.pending.push(PendingDoc {
            id: id.to_string(),
            source,
            doc,
            seq_no,
            version,
        });
        w.ids.insert(
            id.into(),
            IdEntry {
                version,
                seq_no,
                loc: Some(Loc::Pending(pi)),
            },
        );
        w.next_seq = w.next_seq.max(seq_no + 1);
        w.dirty = true;
        w.sync_pending();
        if over_pending_budget(&w) {
            self.flush_locked(&mut w, shard)?;
        }
        Ok(())
    }

    /// Apply an operation with the given seq_no/version (replica and journal replay after promotion).
    pub fn apply_replica_op(&self, shard: u32, op: &ReplicaOp) -> EsResult<()> {
        let sh = &self.shards[shard as usize];
        let routed = match op {
            ReplicaOp::IndexRouted { routing, .. } => Some(routing),
            _ => None,
        };
        match op {
            ReplicaOp::Index {
                id,
                source,
                seq_no,
                version,
            }
            | ReplicaOp::IndexRouted {
                id,
                source,
                seq_no,
                version,
                ..
            } => {
                self.redo(shard, id, &source[..], routed.cloned(), *seq_no, *version)?;
            }
            ReplicaOp::Delete { id, seq_no, version } => {
                let mut w = sh.lock_settled()?;
                let prev = sh.lookup(&w, id.as_str());
                if prev.is_some_and(|e| e.seq_no >= *seq_no) {
                    return Ok(()); // a stale (retried or reordered) operation: the newer one stays, as in ES
                }
                if let Some(IdEntry {
                    loc: Some(Loc::Seg(s, r)),
                    ..
                }) = prev
                {
                    w.pending_deletes.push((s, r));
                }
                w.bury(id, *version, *seq_no);
                w.next_seq = w.next_seq.max(seq_no + 1);
                w.dirty = true;
            }
        }
        Ok(())
    }
}

impl Index {
    /// Bytes on disk of the store of a shard (ES `store.size_in_bytes`): all files of the segments of the
    /// snapshot plus the shard manifest (which holds the deletes). Segment sizes are cached in the segments, so
    /// this lists the shard directory only when a segment is new or a file was added to one.
    pub fn shard_store_bytes(&self, shard: u32, snap: &ShardSnapshot) -> u64 {
        let manifest = format!("{}/{shard}/manifest.json", self.uuid);
        self.storage.size(&manifest).unwrap_or(0) + snap.store_bytes().iter().sum::<u64>()
    }

    /// Local shard manifest (`{uuid}/{shard}/manifest.json`): the node uses it to open segments after a restart.
    pub fn write_local_manifest(&self, shard: u32, segs: &[SegState], seq: u64, next: u64) -> EsResult<()> {
        self.keep_mapping()?;
        let mut list = Vec::new();
        for s in segs {
            let deletes = match &s.deletes {
                Some(d) => {
                    let mut b = Vec::with_capacity(d.serialized_size());
                    d.serialize_into(&mut b)
                        .map_err(|e| EsError::new(500, "exception", e.to_string()))?;
                    Some(b)
                }
                None => None,
            };
            list.push(SegFile {
                id: s.seg.id,
                base: s.seg.base.clone(),
                files: s.seg.sums.clone(),
                deletes,
            });
        }
        let manifest = Manifest {
            seq,
            next: Some(next),
            segs: list,
            ..Manifest::default()
        };
        write_json(
            &*self.storage,
            &format!("{}/{shard}/manifest.json", self.uuid),
            &manifest,
        )
    }

    /// Removes the files of segments that never got into the manifest of a shard: they were written, or merged, just
    /// before the process ended.
    fn sweep(&self, shard: u32, segs: &[(Arc<Seg>, Option<RoaringBitmap>)]) {
        let dir = format!("{}/{shard}", self.uuid);
        let known: std::collections::HashSet<&str> = segs.iter().map(|(s, _)| s.base.as_str()).collect();
        for f in self.storage.list(&dir).unwrap_or_default() {
            let Some(name) = f.strip_prefix(&dir).and_then(|n| n.strip_prefix('/')) else {
                continue;
            };
            let of_segment = name.strip_prefix("seg-").is_some_and(|n| n.contains('.')) && !name.contains('/');
            let base = &f[..f.len() - name.len() + name.find('.').unwrap_or(name.len())];
            if of_segment && !known.contains(base) {
                if let Err(e) = self.storage.delete(&f) {
                    rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "a file of an unfinished segment stays"; file = f.as_str(), error = e.to_string().as_str());
                }
            }
        }
    }

    /// Open shards from local manifests (single-node mode after a restart).
    ///
    /// A shard that cannot be opened makes the index unavailable, and nothing is written over what is there of it: the
    /// others open.
    pub fn load_local(&self) -> EsResult<()> {
        self.opening.store(true, Ordering::SeqCst);
        for sh in 0..self.shard_count() {
            self.load_shard(sh).inspect_err(|e| {
                let _ = self.broken.set(format!("shard [{sh}]: {}", e.reason));
            })?;
        }
        Ok(())
    }

    /// A file of the index cannot be read any more: nothing is read from it or written to it until it is opened anew.
    pub fn damaged(&self, file: &str) {
        if self
            .broken
            .set(format!("[{file}] cannot be read from the disk"))
            .is_ok()
        {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Error, "a file cannot be read from the disk: the index is closed until the node starts again"; index = self.name.as_str(), file = file);
        }
    }

    /// Why the index cannot be used, if so: see [`Self::load_local`].
    pub fn broken(&self) -> Option<&str> {
        self.broken.get().map(String::as_str)
    }

    /// Whether its journal takes nothing, and the index therefore no writes.
    pub(crate) fn journal_failed(&self) -> bool {
        self.journal.get().is_some_and(|j| j.has_failed())
    }

    /// Whether wildcards leave the index out: `index.hidden` says so, or its name begins with a dot and the setting does
    /// not say otherwise. (Elasticsearch hides the names of its system indices, all of which begin with a dot.)
    pub fn is_hidden(&self) -> bool {
        let set = self.settings.read().ok().and_then(|s| match &s.raw["index.hidden"] {
            J::Bool(b) => Some(*b),
            J::String(s) => s.parse().ok(),
            _ => None,
        });
        set.unwrap_or_else(|| self.name.starts_with('.'))
    }

    /// The health of the index on a single node: replicas have nowhere to go, so one that asks for them is yellow.
    pub fn health(&self) -> &'static str {
        if self.broken().is_some() {
            "red"
        } else if self.settings.read().is_ok_and(|s| s.replicas > 0) {
            "yellow"
        } else {
            "green"
        }
    }

    /// The health of all of them: that of the worst.
    pub fn health_of_all<'a>(all: impl IntoIterator<Item = &'a Arc<Index>>) -> &'static str {
        let rank = |s: &&str| ["green", "yellow", "red"].iter().position(|x| x == s);
        all.into_iter().map(|i| i.health()).max_by_key(rank).unwrap_or("green")
    }

    /// Before anything reads or writes the index.
    pub fn check_whole(&self) -> EsResult<()> {
        match self.broken() {
            None => Ok(()),
            Some(why) => Err(EsError::new(
                503,
                "no_shard_available_action_exception",
                format!("index [{}] cannot be opened: {why}", self.name),
            )),
        }
    }

    fn load_shard(&self, sh: u32) -> EsResult<()> {
        {
            let path = format!("{}/{sh}/manifest.json", self.uuid);
            // (only a manifest that is not there means an empty shard)
            let there = match self.storage.size(&path) {
                Ok(_) => true,
                Err(rdb_common::Error::NotFound(_)) => false,
                Err(e) => return Err(e.into()),
            };
            if !there {
                return Ok(());
            }
            let m: Manifest = StoredFile::json(&*self.storage, &path)?;
            let mut segs = Vec::new();
            let below = m.below();
            for f in &m.segs {
                let del = match &f.deletes {
                    Some(b) => Some(
                        RoaringBitmap::deserialize_from(&b[..])
                            .map_err(|e| EsError::new(500, "exception", e.to_string()))?,
                    ),
                    None => None,
                };
                segs.push((Arc::new(self.open_listed(f)?), del));
            }
            self.sweep(sh, &segs);
            // (the manifest is there already: a start needs no room on the disk for it. One of an older version does not
            // say what the journal is about)
            self.install(sh, segs, below, m.next.unwrap_or(below), m.next.is_none())?;
        }
        Ok(())
    }
}

impl Drop for Index {
    fn drop(&mut self) {
        if !*self.given_up.get_mut() {
            return;
        }
        let _firm = rdb_common::sync::Firm::new();
        let (shards, broken) = (self.shard_count(), self.broken.get().is_some());
        // (the segments, which a pinned search may still hold, and the journal take their own files with them)
        drop(std::mem::take(&mut self.shards));
        drop(self.journal.take());
        if broken {
            for f in self.storage.list(&self.uuid).unwrap_or_default() {
                let _ = self.storage.delete(&f);
            }
        }
        for sh in 0..shards {
            let _ = self.storage.delete(&format!("{}/{sh}/manifest.json", self.uuid));
        }
        let _ = self.storage.delete(&format!("{}/mapping.json", self.uuid));
        self.storage.remove_empty(&self.uuid);
    }
}

/// Journal operation for replicas.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub enum ReplicaOp {
    Index {
        id: String,
        source: Vec<u8>,
        seq_no: u64,
        version: u64,
    },
    Delete {
        id: String,
        seq_no: u64,
        version: u64,
    },
    /// `Index` of a document with a `_routing` (a variant of its own: journals of the older variants stay
    /// readable)
    IndexRouted {
        id: String,
        source: Vec<u8>,
        seq_no: u64,
        version: u64,
        routing: String,
    },
}

impl ReplicaOp {
    /// About what it takes.
    pub(crate) fn bytes(&self) -> usize {
        let texts = match self {
            ReplicaOp::Index { id, source, .. } => id.len() + source.len(),
            ReplicaOp::Delete { id, .. } => id.len(),
            ReplicaOp::IndexRouted {
                id, source, routing, ..
            } => id.len() + source.len() + routing.len(),
        };
        std::mem::size_of::<ReplicaOp>() + texts
    }

    pub fn seq_no(&self) -> u64 {
        match self {
            ReplicaOp::Index { seq_no, .. }
            | ReplicaOp::Delete { seq_no, .. }
            | ReplicaOp::IndexRouted { seq_no, .. } => *seq_no,
        }
    }
}

#[cfg(test)]
mod multi_tests {
    use super::*;

    fn meta() -> SegMeta {
        SegMeta {
            rows: 3,
            ids: vec!["a".into(), "b".into(), "c".into()],
            vers: vec![(1, 0), (1, 1), (2, 2)],
            src_blocks: vec![(0, 10, 0)],
            ignored: Default::default(),
            shapes: Default::default(),
        }
    }

    fn mem() -> Arc<dyn Storage> {
        Arc::new(rdb_format::storage::MemStorage::new())
    }

    fn file(ext: &str) -> String {
        format!("seg.{ext}")
    }

    #[test]
    fn meta_without_multi_values_is_the_old_format() {
        // a segment without arrays is written byte for byte as before multi-valued fields existed
        let old = bincode::serialize(&meta()).unwrap();
        assert_eq!(encode_meta(&meta(), &[], &[], &[]).unwrap(), old);
        let (m, multi, vectors, _) = decode_meta(&old, "seg").unwrap();
        assert!(vectors.is_empty());
        assert_eq!((m.rows, m.ids.len(), multi.len()), (3, 3, 0));
    }

    #[test]
    fn old_multi_values_in_meta_are_converted_and_validated() {
        // the meta file of a segment written before the `.mv` files: the data itself, as the old structure
        let old = LegacyMultiCol {
            rows: vec![0, 2],
            offs: vec![0, 2, 3],
            vals: MvData::I(vec![5, 9, 7]),
        };
        let raw = encode_meta(&meta(), &[(4, old.clone())], &[], &[]).unwrap();
        let (_, back, _, _) = decode_meta(&raw, "seg").unwrap();
        assert_eq!(back, vec![(4, old.clone())]);
        let st = mem();
        let multi = open_multi(&*st, &file, back).unwrap();
        let col = &multi[&4];
        assert!(!col.in_file());
        assert_eq!(
            (col.range(0), col.range(1), col.range(2), col.range(9)),
            (0..2, 0..0, 2..3, 0..0)
        );
        assert_eq!(col.to_legacy(), old);
        assert_eq!(**col, MultiCol::build(&[(0u32, 5i64), (0, 9), (2, 7)], MvData::I));
        // no file is written for it: the data stays in the meta file
        assert!(st.list("").unwrap().is_empty());
        // a truncated tail is an error, never a silently single-valued segment
        assert!(decode_meta(&raw[..raw.len() - 3], "seg").is_err());
        let broken = LegacyMultiCol {
            rows: vec![0, 2],
            offs: vec![0, 2],
            vals: MvData::I(vec![5, 9, 7]),
        };
        assert!(decode_meta(&encode_meta(&meta(), &[(4, broken)], &[], &[]).unwrap(), "seg").is_err());
        // offsets that do not cover the values
        let short = LegacyMultiCol {
            rows: vec![0, 2],
            offs: vec![0, 2, 2],
            vals: MvData::I(vec![5, 9, 7]),
        };
        let (_, back, _, _) = decode_meta(&encode_meta(&meta(), &[(4, short)], &[], &[]).unwrap(), "seg").unwrap();
        assert!(open_multi(&*st, &file, back).is_err());
    }

    #[test]
    fn markers_open_the_mv_files() {
        let st = mem();
        let mut multi = MultiCols::new();
        multi.insert(4, Arc::new(MultiCol::build(&[(0u32, 5i64), (0, 9), (2, 7)], MvData::I)));
        multi.insert(1, Arc::new(MultiCol::build(&[(1u32, 2u32)], MvData::K)));
        let multi = write_multi(&*st, &file, &multi).unwrap();
        assert!(multi.values().all(|m| m.in_file()));
        let mut files = st.list("").unwrap();
        files.sort();
        assert_eq!(files, vec!["seg.mv1", "seg.mv4"]);
        let markers = multi_markers(&multi);
        assert_eq!(markers.iter().map(|m| m.0).collect::<Vec<_>>(), vec![1, 4]);
        assert!(markers.iter().all(|m| m.1.is_marker()));
        let raw = encode_meta(&meta(), &markers, &[], &[]).unwrap();
        let (_, back, _, _) = decode_meta(&raw, "seg").unwrap();
        let opened = open_multi(&*st, &file, back.clone()).unwrap();
        assert_eq!(opened.len(), 2);
        for (c, m) in &opened {
            assert!(m.in_file());
            assert_eq!(**m, *multi[c]);
        }
        // a missing file and a file of another value type are errors
        st.delete("seg.mv1").unwrap();
        assert!(open_multi(&*st, &file, back.clone()).is_err());
        st.put("seg.mv1", multi[&4].bytes()).unwrap();
        assert!(open_multi(&*st, &file, back).is_err());
    }

    #[test]
    fn nested_directory_follows_the_vector_directory() {
        let seg_meta = SegMeta {
            rows: 0,
            ids: vec![],
            vers: vec![],
            src_blocks: vec![],
            ignored: Default::default(),
            shapes: Default::default(),
        };
        let dirs = vec![
            NestedDir {
                path: "a".into(),
                tag: "n0".into(),
                root: vec![0, 0, 2],
                parent: None,
            },
            NestedDir {
                path: "a.c".into(),
                tag: "n1".into(),
                root: vec![0, 2],
                parent: Some((0, vec![1, 2])),
            },
        ];
        // written as the meta file writes it: the (empty) lists of multi-values and vectors keep their place
        let e = |e: bincode::Error| e.to_string();
        let mut raw = bincode::serialize(&meta()).map_err(e).unwrap();
        raw.extend(bincode::serialize(&Vec::<(u32, LegacyMultiCol)>::new()).unwrap());
        raw.extend(bincode::serialize(&Vec::<VecDir>::new()).unwrap());
        raw.extend(bincode::serialize(&dirs).unwrap());
        let (m, multi, vectors, nested) = decode_meta(&raw, "seg").unwrap();
        assert_eq!((m.rows, multi.len(), vectors.len()), (3, 0, 0));
        assert_eq!(nested, dirs);
        assert!(decode_meta(&raw[..raw.len() - 1], "seg").is_err());
        // a segment without nested objects is written as before they existed
        assert_eq!(
            encode_meta(&seg_meta, &[], &[], &[]).unwrap(),
            bincode::serialize(&seg_meta).unwrap()
        );
    }

    #[test]
    fn vector_directory_follows_the_multi_values() {
        let dir = VecDir {
            col: 7,
            elem: crate::vectors::Elem::Float,
            width: 3,
            count: 2,
            dense: false,
            mags: true,
            off: 0,
            len: 40,
        };
        // without multi-valued rows the directory still has its place after an (empty) list of them
        let raw = encode_meta(&meta(), &[], std::slice::from_ref(&dir), &[]).unwrap();
        let (m, multi, vectors, _) = decode_meta(&raw, "seg").unwrap();
        assert_eq!(
            (m.rows, multi.len(), vectors.as_slice()),
            (3, 0, std::slice::from_ref(&dir))
        );
        let marker = (4, LegacyMultiCol::marker(MvKind::I));
        let raw = encode_meta(&meta(), &[marker], std::slice::from_ref(&dir), &[]).unwrap();
        let (_, back, vectors, _) = decode_meta(&raw, "seg").unwrap();
        assert_eq!((back.len(), vectors), (1, vec![dir]));
        assert!(decode_meta(&raw[..raw.len() - 2], "seg").is_err());
    }
}

/// Rewrites the meta file of a segment (and of its nested tables) in the form segments had before the `.mv`
/// files existed — the multi-value data inline — and deletes its `.mv` files. Test helper for the backward
/// compatibility of old segments.
#[cfg(test)]
pub(crate) fn make_meta_legacy(seg: &Seg) -> EsResult<()> {
    let file = |ext: &str| seg_file(&seg.base, seg.child.as_deref(), ext);
    let (meta, list, vectors, dirs, routing) = read_meta(&*seg.storage, file("meta"), &seg.base)?;
    let mut legacy = Vec::new();
    for (c, m) in list {
        let path = file(&format!("mv{c}"));
        if m.is_marker() {
            legacy.push((c, seg.multi[&c].to_legacy()));
            seg.storage.delete(&path)?;
        } else {
            legacy.push((c, m));
        }
    }
    let e = |e: bincode::Error| EsError::new(500, "exception", e.to_string());
    let mut out = bincode::serialize(&meta).map_err(e)?;
    out.extend(bincode::serialize(&legacy).map_err(e)?);
    out.extend(bincode::serialize(&vectors).map_err(e)?);
    out.extend(bincode::serialize(&dirs).map_err(e)?);
    let mut rs: Vec<(u32, &str)> = routing.iter().map(|(r, v)| (*r, &**v)).collect();
    rs.sort_unstable();
    out.extend(bincode::serialize(&rs).map_err(e)?);
    seg.storage.put(&file("meta"), &out)?;
    for t in &seg.nested {
        make_meta_legacy(&t.seg)?;
    }
    Ok(())
}

/// The refusal of a second value of a field that takes one in a document.
fn second_value(def: &FieldDef, v: &J) -> EsError {
    let shown = match crate::aggmetric::is(def) {
        true => "null".to_string(),
        false => crate::docpos::preview(v),
    };
    let path = &def.path;
    let typ = def.declared.as_deref().unwrap_or_default();
    let of_all = path.rsplit_once('.').filter(|_| def.hidden);
    let why = match typ {
        "histogram" => format!(
            "Field [{path}] of type [histogram] doesn't support indexing multiple values for the same field in the same document"
        ),
        crate::aggmetric::TYPE => format!(
            "Field [{path}] of type [{typ}] does not support indexing multiple values for the same field in the same document"
        ),
        _ if of_all.is_some() => format!(
            "[rank_features] fields do not support indexing multiple values for the same rank feature [{path}] in the same document"
        ),
        _ => format!(
            "[rank_feature] fields do not support indexing multiple values for the same field [{path}] in the same document"
        ),
    };
    EsError::doc_field_shown(path, typ, v, &shown, EsError::illegal(why))
}

/// Why Lucene takes no such value for a feature.
fn no_feature_value(x: f32, feature: &str, field: &str) -> Option<String> {
    if x >= f32::MIN_POSITIVE && x.is_finite() {
        return None;
    }
    let shown = crate::util_fmt::java_float_string(x);
    Some(match x.is_finite() {
        false => format!("featureValue must be finite, got: {shown} for feature {feature} on field {field}"),
        true => format!(
            "featureValue must be a positive normal float, got: {shown} for feature {feature} on field {field} which is \
             less than the minimum positive normal float: 1.1754944E-38"
        ),
    })
}

/// A `rank_feature` value: one per document, a positive normal float (Lucene's `FeatureField`).
fn rank_feature_check(def: &FieldDef, values: &[&J]) -> EsResult<()> {
    let fail_on = |v: &J, cause: EsError| EsError::doc_field(&def.path, "rank_feature", v, cause);
    if values.len() > 1 {
        return Err(fail_on(values[1], EsError::illegal(format!(
            "[rank_feature] fields do not support indexing multiple values for the same field [{}] in the same document",
            def.path
        ))));
    }
    for v in values {
        let fail = |cause: EsError| fail_on(v, cause);
        let x = match v {
            J::Number(n) => n.as_f64().unwrap_or(0.0),
            J::String(s) => s.trim().parse::<f64>().map_err(|_| {
                fail(EsError::new(
                    400,
                    "number_format_exception",
                    format!("For input string: \"{s}\""),
                ))
            })?,
            _ => continue,
        } as f32;
        if let Some(why) = no_feature_value(x, &def.path, "_feature") {
            return Err(fail(EsError::illegal(why)));
        }
    }
    Ok(())
}

/// A `histogram` value: `{"values": [increasing numbers], "counts": [non-negative integers]}` of one length.
fn histogram_check(def: &FieldDef, values: &[&J]) -> EsResult<()> {
    let field = &def.path;
    let pos = crate::error::DOC_POS;
    let fail_at = |cause: EsError, path: &str, at: &J| {
        let mut e = EsError::document_parsing(format!("[{pos}] failed to parse field [{field}] of type [histogram]"));
        e.extra.push(("caused_by".into(), J::Object(cause.cause())));
        e.inner = Some(Box::new(cause));
        e.doc_at = Some(Box::new((path.to_string(), at.clone())));
        e
    };
    let parse = |why: String| EsError::document_parsing(format!("[{pos}] error parsing field [{field}], {why}"));
    if values.len() > 1 {
        return Err(fail_at(
            EsError::illegal(format!(
                "Field [{field}] of type [histogram] doesn't support indexing multiple values for the same field in the same document"
            )),
            field,
            values[1],
        ));
    }
    for v in values {
        let fail = |cause: EsError| fail_at(cause, field, v);
        let Some(o) = v.as_object() else {
            let token = match v {
                J::Number(_) => "VALUE_NUMBER",
                J::String(_) => "VALUE_STRING",
                J::Bool(_) => "VALUE_BOOLEAN",
                _ => "START_ARRAY",
            };
            let mut e = EsError::parsing(format!(
                "Failed to parse object: expecting token of type [START_OBJECT] but found [{token}]"
            ));
            e.extra.push(("line".into(), J::String(crate::error::DOC_LINE.into())));
            e.extra.push(("col".into(), J::String(crate::error::DOC_COL.into())));
            return Err(fail(e));
        };
        if let Some(k) = o.keys().find(|k| *k != "values" && *k != "counts") {
            return Err(fail(parse(format!("with unknown parameter [{k}]"))));
        }
        let nums = |k: &str| -> EsResult<Vec<f64>> {
            let a = o
                .get(k)
                .and_then(|x| x.as_array())
                .ok_or_else(|| fail(parse(format!("expected field called [{k}]"))))?;
            a.iter()
                .map(|x| {
                    x.as_f64()
                        .ok_or_else(|| fail(parse(format!("[{k}] must be an array of numbers"))))
                })
                .collect()
        };
        let vals = nums("values")?;
        let counts = nums("counts")?;
        for (i, w) in vals.windows(2).enumerate() {
            if w[1] < w[0] {
                let at = o["values"].get(i + 1).cloned().unwrap_or(J::Null);
                return Err(fail_at(
                    parse(format!(
                        "[values] values must be in increasing order, got [{}] but previous value was [{}]",
                        crate::util_fmt::java_double_string(w[1]),
                        crate::util_fmt::java_double_string(w[0])
                    )),
                    &format!("{field}.values"),
                    &at,
                ));
            }
        }
        if let Some(c) = counts.iter().find(|c| **c < 0.0) {
            return Err(fail(parse(format!("[counts] elements must be >= 0 but got {c}"))));
        }
        if vals.len() != counts.len() {
            return Err(fail(parse(format!(
                "expected same length from [values] and [counts] but got [{} != {}]",
                vals.len(),
                counts.len()
            ))));
        }
    }
    Ok(())
}

#[cfg(test)]
mod audit_value_tests {
    use super::*;

    #[test]
    fn unsigned_long_range() {
        assert_eq!(unsigned_long("5").unwrap(), 5);
        assert_eq!(unsigned_long("5.0").unwrap(), 5);
        assert!(unsigned_long("5.9").is_err());
        assert_eq!(crate::memgov::acknowledged(|| unsigned_long("5.9")).unwrap(), 5);
        assert!(unsigned_long("-5").is_err());
        assert!(unsigned_long("18446744073709551615").is_err());
        assert!(unsigned_long("18446744073709551616").is_err());
        assert!(unsigned_long("abc").is_err());
    }

    #[test]
    fn date_fields_in_range() {
        assert!(parse_date_str("2024-02-29T23:59:59Z").is_some());
        assert_eq!(parse_date_str("2024-13-45T99:99"), None);
        assert_eq!(parse_date_str("2023-02-29"), None);
        assert_eq!(parse_date_str("2024-01-01\u{e9}"), None);
        assert_eq!(parse_date_as(&serde_json::json!(i64::MAX / 10), "epoch_second"), None);
    }
}

#[cfg(test)]
mod layout_size_tests {
    use super::*;

    /// `_source` blocks are written at `SRC_ZSTD_LEVEL`; a file holding blocks of the earlier level 3 next to
    /// them (a merge copies old blocks as they are) reads back the same documents.
    #[test]
    fn source_blocks_of_any_zstd_level_read_alike() {
        let docs: Vec<Vec<u8>> = (0..1000u32)
            .map(|i| {
                format!(
                    r#"{{"name":"Place {}","country_code":"C{}","population":{}}}"#,
                    i % 97,
                    i % 13,
                    i * 31
                )
                .into_bytes()
            })
            .collect();
        let refs: Vec<&[u8]> = docs.iter().map(|d| d.as_slice()).collect();
        let new = src_block(refs[..128].iter().map(|d| d.len() as u32), &refs[..128], false);
        let mut lvl3 = Vec::new();
        let mut raw = Vec::new();
        raw.extend_from_slice(&128u32.to_le_bytes());
        let mut off = 0u32;
        raw.extend_from_slice(&off.to_le_bytes());
        for d in &refs[128..256] {
            off += d.len() as u32;
            raw.extend_from_slice(&off.to_le_bytes());
        }
        raw.extend_from_slice(&refs[128..256].concat());
        compress::wrap(Compression::Zstd, &raw, &mut lvl3);
        let mut again = Vec::new();
        compress::wrap_level(Compression::Zstd, SRC_ZSTD_LEVEL, &raw, &mut again);
        assert!(
            again.len() <= lvl3.len(),
            "level {SRC_ZSTD_LEVEL} {} > level 3 {}",
            again.len(),
            lvl3.len()
        );
        let mem = rdb_format::storage::MemStorage::new();
        let mut w = SrcWriter::create(&mem, "s.src", false).expect("create");
        w.copy(&new, 128).expect("copy");
        w.copy(&lvl3, 128).expect("copy");
        w.push_all(&refs[256..]).expect("push");
        w.finish().expect("finish");
        let src = SrcFile::open(&mem, "s.src", Vec::new(), 1000).expect("open");
        let mut got = Vec::new();
        for b in 0..src.blocks() {
            let data = compress::unwrap(src.stored(b).expect("block")).expect("decode");
            let mut r = rdb_codec::Rd::new(&data);
            let cnt = r.u32().expect("count") as usize;
            let offs: Vec<u32> = (0..=cnt).map(|_| r.u32().expect("offset")).collect();
            let rest = r.rest();
            got.extend((0..cnt).map(|i| rest[offs[i] as usize..offs[i + 1] as usize].to_vec()));
        }
        assert_eq!(got, docs);
        // a damaged block is an error, whether it is read or copied, and the others are what they were
        let whole = mem.read_all("s.src").expect("read");
        let at = src.off(1) as usize + 9;
        let mut bad = whole.clone();
        bad[at] ^= 4;
        mem.put("bad.src", &bad).expect("put");
        let f = SrcFile::open(&mem, "bad.src", Vec::new(), 1000).expect("open");
        assert!(f.whole(0).is_ok() && f.whole(2).is_ok());
        assert!(f.whole(1).expect_err("damaged").reason.contains("checksum"));
        // a file of an older version has no checksums
        let sums = SRC_SUMS.len() + 4 * src.blocks();
        let end = src.off(src.blocks()) as usize;
        let old = [&whole[..end], &whole[end + sums..]].concat();
        mem.put("old.src", &old).expect("put");
        let f = SrcFile::open(&mem, "old.src", Vec::new(), 1000).expect("open");
        assert!(
            f.sums_at.is_none() && (0..src.blocks()).all(|b| f.whole(b).expect("old") == src.whole(b).expect("new"))
        );
    }

    /// Sizes of the id file, the `_id` column and `_source` of existing segments in the old layout against the
    /// layout written now, without changing them (the new files go to memory). `RYNTAR_SIZE_BASES`: absolute
    /// segment paths without extension, comma-separated. `cargo test -p rdb-server layout_sizes -- --ignored
    /// --nocapture`
    #[test]
    #[ignore]
    fn layout_sizes() {
        let Ok(list) = std::env::var("RYNTAR_SIZE_BASES") else {
            return;
        };
        let mem: Arc<dyn Storage> = Arc::new(rdb_format::storage::MemStorage::new());
        let mut tot = [0u64; 7];
        for full in list.split(',').filter(|s| !s.is_empty()) {
            let (dir, name) = full.rsplit_once('/').expect("path");
            let st: Arc<dyn Storage> = Arc::new(rdb_format::storage::LocalFs::new(dir).expect("dir"));
            let f = |ext: &str| format!("{name}.{ext}");
            let raw = st.read_all(&f("meta")).expect("meta");
            let (m, ..) = decode_meta_r(&raw[..], raw.len() as u64, name).expect("meta");
            let rows = m.rows;
            // ids
            let idt = crate::idtable::IdTable::open(st.clone(), &f("ids")).expect("ids");
            let (ids, vers) = (idt.all_ids().expect("ids"), idt.all_vers().expect("vers"));
            crate::idtable::write(&*mem, "x.ids", &ids, &vers).expect("write");
            let (old_ids, new_ids) = (st.size(&f("ids")).expect("size"), mem.size("x.ids").expect("size"));
            // the `_id` column: written first, it ends where the first block of another column starts
            let cache = BlockCache::unbounded(64 << 20);
            let reader = SegmentReader::open(st.clone(), &f("seg"), cache.clone()).expect("seg");
            let next = reader
                .column_ids()
                .filter(|&c| c != 0)
                .filter_map(|c| reader.column(c).ok().flatten())
                .filter_map(|c| c.blocks.iter().map(|b| b.off).min())
                .min()
                .unwrap_or(0);
            let col0 = reader
                .column(0)
                .ok()
                .flatten()
                .map_or(0, |c| next.saturating_sub(c.blocks[0].off));
            // `_source`: every document packed again
            let src = SrcFile::open(&*st, &f("src"), m.src_blocks, rows).expect("src");
            let mut w = SrcWriter::create(&*mem, "x.src", false).expect("create");
            let mut raw_bytes = 0u64;
            for b in 0..src.blocks() {
                let data = compress::unwrap(src.stored(b).expect("block")).expect("lz4");
                let mut r = rdb_codec::Rd::new(&data);
                let cnt = r.u32().expect("count") as usize;
                let offs: Vec<u32> = (0..=cnt).map(|_| r.u32().expect("offset")).collect();
                let docs = r.rest();
                for i in 0..cnt {
                    let d = &docs[offs[i] as usize..offs[i + 1] as usize];
                    raw_bytes += d.len() as u64;
                    w.push(d).expect("push");
                }
            }
            w.finish().expect("finish");
            let (old_src, new_src) = (st.size(&f("src")).expect("size"), mem.size("x.src").expect("size"));
            let seg = st.size(&f("seg")).expect("size");
            eprintln!(
                "{name}: {rows} rows; ids {old_ids} -> {new_ids} ({:.1} -> {:.1} B/row); _id column {col0} ({:.1} B/row) \
                 of .seg {seg}; source raw {raw_bytes}, {old_src} -> {new_src} ({:.3} -> {:.3} of raw)",
                old_ids as f64 / rows as f64,
                new_ids as f64 / rows as f64,
                col0 as f64 / rows as f64,
                old_src as f64 / raw_bytes as f64,
                new_src as f64 / raw_bytes as f64,
            );
            for (t, v) in tot
                .iter_mut()
                .zip([rows as u64, old_ids, new_ids, col0, seg, old_src, new_src])
            {
                *t += v;
            }
        }
        eprintln!("total rows, ids old/new, _id column, .seg, src old/new: {tot:?}");
    }
}

#[cfg(test)]
mod struct_cache_budget_tests {
    use super::*;
    use rdb_common::mem::{MemoryBudget, Pool};

    fn put(c: &StructCache, k: StructKey, w: usize) -> Arc<Vec<u8>> {
        c.get_or_build(k, || Ok((vec![0u8; 1], w))).expect("build")
    }

    #[test]
    fn entries_are_charged_to_the_cache_pool_and_given_back() {
        let b = MemoryBudget::new(10_000, 5_000, 5_000, 5_000);
        let c = StructCache::new();
        // entries cached before the budget is set are charged when it is
        put(&c, (1, 10, 0), 300);
        c.set_budget(b.clone());
        assert_eq!(b.pool_used(Pool::Cache), 300);
        put(&c, (1, 10, 1), 200);
        put(&c, (2, 10, 0), 100);
        assert_eq!((b.pool_used(Pool::Cache), c.stats().1), (600, 600));
        c.grow((1, 10, 1), 50);
        assert_eq!(b.pool_used(Pool::Cache), 650);
        c.remove((2, 10, 0));
        assert_eq!(b.pool_used(Pool::Cache), 550);
        c.purge(1);
        assert_eq!((b.pool_used(Pool::Cache), b.used(), c.stats().1), (0, 0, 0));
    }

    #[test]
    fn a_full_budget_evicts_the_least_recently_used_entries() {
        let b = MemoryBudget::new(10_000, 1_000, 5_000, 5_000);
        let c = StructCache::new();
        c.set_budget(b.clone());
        put(&c, (1, 10, 0), 400);
        put(&c, (1, 10, 1), 400);
        c.get::<Vec<u8>>((1, 10, 0)).expect("cached");
        // (1, 10, 1) is the least recently used: it makes room
        put(&c, (1, 10, 2), 400);
        assert!(c.get::<Vec<u8>>((1, 10, 1)).is_none());
        assert!(c.get::<Vec<u8>>((1, 10, 0)).is_some());
        assert_eq!(b.pool_used(Pool::Cache), 800);
        // the block cache's part of the pool is not evicted by the structure cache: an entry that cannot be
        // charged if every other one were gone stays cached, uncharged
        b.try_reserve(Pool::Cache, 200).expect("other user");
        put(&c, (1, 10, 3), 900);
        assert_eq!((c.stats().0, c.stats().4), (3, 1), "nor do the others go for it");
        assert_eq!(b.pool_used(Pool::Cache), 1_000);
        c.purge(1);
        assert_eq!(b.pool_used(Pool::Cache), 200);
    }

    #[test]
    fn the_byte_cap_still_applies() {
        let b = MemoryBudget::new(10_000, 10_000, 5_000, 5_000);
        let c = StructCache::new();
        c.set_budget(b.clone());
        c.cap.store(500, Ordering::Relaxed);
        put(&c, (1, 10, 0), 300);
        put(&c, (1, 10, 1), 300);
        assert_eq!((c.stats().0, c.stats().1), (1, 300));
        assert_eq!(b.pool_used(Pool::Cache), 300);
    }
}

#[cfg(test)]
mod pending_bound_tests {
    use super::*;

    #[test]
    fn batches_written_out_at_once_stay_within_half_the_budget() {
        let budget = 150 << 20;
        assert!(inflight_bytes_room(0, budget));
        assert!(inflight_bytes_room(0, 0));
        assert!(inflight_bytes_room(48 << 20, budget));
        assert!(!inflight_bytes_room(75 << 20, budget));
        assert!(!inflight_bytes_room(200 << 20, budget));
        // no budget set (tests, tools): no bound
        assert!(inflight_bytes_room(1 << 40, usize::MAX));
    }

    #[test]
    fn a_writer_waits_once_the_node_holds_twice_its_budget() {
        let (budget, flush) = (150 << 20, 48 << 20);
        // within twice the budget: no wait
        assert!(!node_pending_over(10 << 20, flush, 300 << 20, budget));
        // over it: a shard with a buffer of its own waits and writes it out
        assert!(node_pending_over(10 << 20, flush, 301 << 20, budget));
        // a shard with almost nothing buffered goes on (writing out tiny segments frees nothing)
        assert!(!node_pending_over(1 << 20, flush, 600 << 20, budget));
        // a small flush size (tests) is the threshold then
        assert!(node_pending_over(2000, 1000, 600 << 20, budget));
        assert!(!node_pending_over(10 << 20, flush, usize::MAX, usize::MAX));
    }
}

/// Packs the part files of a new segment (its tables' included) into `{base}.pack`, before its meta file is
/// written: the segment is not published yet, so readers see either the files or the pack. Core files
/// (`.seg`, `.src`, `.meta`) stay files of their own.
fn pack_parts(st: &dyn Storage, base: &str) -> EsResult<Option<Sum>> {
    if !st.packs() {
        return Ok(None);
    }
    let dir = base.rsplit_once('/').map_or("", |x| x.0);
    let prefix = format!("{base}.");
    let mut suffixes: Vec<String> = st
        .list(dir)?
        .into_iter()
        .filter_map(|f| f.strip_prefix(&prefix).map(String::from))
        .filter(|s| {
            !s.ends_with(".tmp")
                && !s.ends_with("seg")
                && !s.ends_with("src")
                && !s.ends_with("meta")
                && s != rdb_format::pack::EXT
                && !s.contains('/')
        })
        .collect();
    suffixes.sort();
    Ok(rdb_format::pack::write_pack(st, base, &suffixes)?)
}
