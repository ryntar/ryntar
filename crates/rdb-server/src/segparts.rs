//! Segment parts: the per-segment structures that live in files of their own next to the core files of a
//! segment (`.seg` columns, `.src` documents, `.meta`), registered once so that flush, merge, drop and cluster
//! publication handle every one of them without being edited for each new structure (plan task 1.4).
//!
//! A part writes its files for a new segment at flush ([`SegPart::build`]) and for a merged segment
//! ([`SegPart::merge`]), names the files a segment has ([`SegPart::suffixes`]), derives missing files of an
//! existing segment ([`SegPart::rebuild`]) and deletes them with the segment ([`SegPart::remove`]).
//!
//! Order and crash safety. `Index::build_rows` and `Index::merge_rows` write the `.seg` and `.src` files, then
//! run the parts in registry order, then write `.meta` last: a part's files always exist before the meta file
//! of their segment, and nothing is published before the shard manifest names the segment. A part writes its
//! files through a temporary path and a rename where a torn file could otherwise be read (the existing pieces
//! keep their own write paths unchanged).
//!
//! Files. A part's files are `{base}.{suffix}`, `base` being the segment's base path (`Seg::base`). For a
//! table of nested objects the suffix carries the table's tag (`n0mv3`): suffixes are always relative to the
//! base of the segment the table belongs to, which is what cluster publication and `Seg::file_suffixes` list.
//!
//! Packs. Before the meta file of a new segment is written, its part files (all but `.seg`, `.src`, `.meta`) are
//! packed into one file `{base}.pack` (`index::pack_parts`, `rdb_format::pack`): the server's storage reads a
//! member as the file it was, so parts open their files by the same names. Segments written before packs, and
//! files a part adds later (a text index built on first use), stay files of their own; a pack goes with its
//! segment. On geonames this is 356 files instead of 2852, for 0.06% more bytes (members are page-aligned).
//!
//! Registered parts (in this order):
//! - [`IdsPart`]: the id table `{base}.ids` (`idtable.rs`); documents only, nested tables have none.
//! - [`VectorsPart`]: the vector file `{base}.vec` (`vectors.rs`).
//! - [`MultiPart`]: the multi-valued column files `{base}.{tag}mv{col}` (`multival.rs`).
//! - [`VixPart`](crate::vixpart::VixPart): the value indexes `{base}.{tag}vx{col}` (`vix.rs`, `vixpart.rs`).
//! - [`GixPart`](crate::gix::GixPart): the geo indexes `{base}.{tag}gx{col}` of `geo_point` fields (`gix.rs`).
//! - [`TextPart`]: the text indexes `{base}.{tag}tx{col}c` (`text.rs`, `textfmt.rs`), built at flush and merged.
//!
//! `_source` (`.src`) and the columns (`.seg`) stay in `index.rs`: the multi-value structures are computed while
//! the columns are written (they share the keyword dictionaries), and the parts receive them ready-made.

// The row map and the context fields not read by the built-in parts are the interface of the parts later
// stages add (value index, text index v3, geo, vectors).
#![allow(dead_code)]

use crate::error::EsResult;
use crate::idtable::IdTable;
use crate::index::{ChildOf, Index, MultiCols, PendingDoc, Seg, SegState, Val};
use crate::mapping::{FType, FieldDef};
use crate::vectors::VecDir;
use rdb_common::sync::{Arc, LazyLock, OnceLock};
use rdb_format::storage::Storage;
use rdb_format::SegmentReader;
use std::collections::HashMap;

// ---------------------------------------------------------------------------------------------------------------
// Row map

/// Where the rows of the sources of a merge went: per source segment, per old row, the row in the merged
/// segment or [`RowMap::DROPPED`] (deleted, or not taken).
///
/// `monotone`: new rows grow with (source, old row), i.e. the merged segment is the concatenation of the
/// sources' kept rows in order (no index sort). Parts can then append per source.
///
/// The map is the only per-input-row structure a merge needs (one `u32` per input row). It is built from the
/// sources one after another ([`RowMap::push_source`]), so a streaming merge can produce it incrementally.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RowMap {
    maps: Vec<Vec<u32>>,
    rows: u32,
    monotone: bool,
    /// the largest new row seen so far (for `monotone` while sources are pushed)
    last: Option<u32>,
}

impl RowMap {
    /// Marks an old row that has no row in the merged segment.
    pub const DROPPED: u32 = u32::MAX;

    /// An empty map; sources are added with [`RowMap::push_source`].
    pub fn new() -> RowMap {
        RowMap {
            monotone: true,
            ..RowMap::default()
        }
    }

    /// Adds the next source: `map[old row]` = new row or [`RowMap::DROPPED`].
    pub fn push_source(&mut self, map: Vec<u32>) {
        for &n in map.iter().filter(|n| **n != Self::DROPPED) {
            if self.last.is_some_and(|l| n <= l) {
                self.monotone = false;
            }
            self.last = Some(self.last.map_or(n, |l| l.max(n)));
            self.rows += 1;
        }
        self.maps.push(map);
    }

    /// The map of a merge given as its gather list: `gather[new row]` = (source, old row); `src_rows` — rows
    /// per source.
    pub fn from_gather(src_rows: &[u32], gather: &[(u32, u32)]) -> RowMap {
        let mut maps: Vec<Vec<u32>> = src_rows.iter().map(|n| vec![Self::DROPPED; *n as usize]).collect();
        let mut monotone = true;
        let mut prev: Option<(u32, u32)> = None;
        for (new, &(s, r)) in gather.iter().enumerate() {
            if let Some(slot) = maps.get_mut(s as usize).and_then(|m| m.get_mut(r as usize)) {
                *slot = new as u32;
            }
            if prev.is_some_and(|p| p >= (s, r)) {
                monotone = false;
            }
            prev = Some((s, r));
        }
        RowMap {
            maps,
            rows: gather.len() as u32,
            monotone,
            last: gather.len().checked_sub(1).map(|l| l as u32),
        }
    }

    /// Number of source segments.
    pub fn sources(&self) -> usize {
        self.maps.len()
    }

    /// Rows of the merged segment.
    pub fn rows(&self) -> u32 {
        self.rows
    }

    /// Whether new rows follow (source, old row) order.
    pub fn monotone(&self) -> bool {
        self.monotone
    }

    /// The new row of `row` of source `src` (`None`: dropped).
    pub fn get(&self, src: usize, row: u32) -> Option<u32> {
        self.maps
            .get(src)
            .and_then(|m| m.get(row as usize))
            .copied()
            .filter(|n| *n != Self::DROPPED)
    }

    /// The map of one source: old row → new row or [`RowMap::DROPPED`].
    pub fn source(&self, src: usize) -> &[u32] {
        self.maps.get(src).map_or(&[], |m| m.as_slice())
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Contexts

/// A new segment being written at flush (`Index::build_rows`), as the parts see it. Columns and `_source` are
/// written; the meta file is not.
pub struct BuildCx<'a> {
    pub index: &'a Index,
    pub storage: &'a Arc<dyn Storage>,
    /// base path of the segment the files belong to (`{uuid}/{shard}/seg-{id}`)
    pub base: &'a str,
    /// set for a table of nested objects: its files carry `child.tag` after the dot
    pub child: Option<&'a ChildOf>,
    /// the fields that hold columns, in mapping order (no text, no aliases; a range field as its two bound
    /// columns)
    pub defs: &'a [FieldDef],
    /// rows of the new segment
    pub rows: u32,
    /// the documents of the batch; row `r` is `docs[order[r]]`
    pub docs: &'a [&'a PendingDoc],
    pub order: &'a [usize],
    /// per column: the first value of every row (`None`: the row has none)
    pub cols: &'a crate::index::ColRows<'a>,
    /// per column: the further values of multi-valued rows, (row, value) in row order
    pub extra: &'a HashMap<u32, Vec<(u32, &'a Val)>>,
    /// the multi-value structures computed while the columns were written (in memory, not yet in files)
    pub multi: &'a MultiCols,
    /// the column file of the new segment, written and open
    pub reader: &'a Arc<SegmentReader>,
}

/// A merged segment being written (`Index::merge_rows`). Columns and `_source` are written; the meta file is
/// not.
pub struct MergeCx<'a> {
    pub index: &'a Index,
    pub storage: &'a Arc<dyn Storage>,
    pub base: &'a str,
    pub child: Option<&'a ChildOf>,
    pub defs: &'a [FieldDef],
    /// the source segments (for a nested table: the sources' tables of that path, without deletes)
    pub sources: &'a [SegState],
    /// the gather list: `gather[new row]` = (source, old row)
    pub gather: &'a [(u32, u32)],
    /// the multi-value structures of the merged segment, computed while the columns were written
    pub multi: &'a MultiCols,
    /// the column file of the merged segment, written and open
    pub reader: &'a Arc<SegmentReader>,
    row_map: OnceLock<RowMap>,
}

impl<'a> MergeCx<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        index: &'a Index,
        storage: &'a Arc<dyn Storage>,
        base: &'a str,
        child: Option<&'a ChildOf>,
        defs: &'a [FieldDef],
        sources: &'a [SegState],
        gather: &'a [(u32, u32)],
        multi: &'a MultiCols,
        reader: &'a Arc<SegmentReader>,
    ) -> MergeCx<'a> {
        MergeCx {
            index,
            storage,
            base,
            child,
            defs,
            sources,
            gather,
            multi,
            reader,
            row_map: OnceLock::new(),
        }
    }

    /// The row map of the merge, built from the gather list on first use (parts that only gather never pay
    /// for it).
    pub fn row_map(&self) -> &RowMap {
        self.row_map.get_or_init(|| {
            let src_rows: Vec<u32> = self.sources.iter().map(|s| s.seg.rows).collect();
            RowMap::from_gather(&src_rows, self.gather)
        })
    }

    /// Path of a file of the merged segment by suffix (`ext` without the tag of a nested table).
    pub fn file(&self, ext: &str) -> String {
        file_of(self.base, self.child, ext)
    }
}

impl BuildCx<'_> {
    /// Path of a file of the new segment by suffix (`ext` without the tag of a nested table).
    pub fn file(&self, ext: &str) -> String {
        file_of(self.base, self.child, ext)
    }
}

fn file_of(base: &str, child: Option<&ChildOf>, ext: &str) -> String {
    match child {
        None => format!("{base}.{ext}"),
        Some(c) => format!("{base}.{}{ext}", c.tag),
    }
}

/// Why [`SegPart::rebuild`] is called.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rebuild {
    /// the segment (or nested table) was opened from disk (`Index::open_segment`: restart, replica install)
    Opened,
    /// the segment is the result of a merge, opened and not yet published (derived structures that are not
    /// merged are built here, before the first query; ADR-0031)
    Merged,
}

/// An existing segment whose missing derived files a part may write.
pub struct RebuildCx<'a> {
    pub index: &'a Index,
    pub seg: &'a Seg,
    pub why: Rebuild,
}

/// What a part hands back to the segment it wrote files for. The pieces that predate the registry keep state
/// in `Seg` and in the meta file; a new part returns `PartOut::default()` (its files describe themselves and are
/// opened by their readers).
#[derive(Default)]
pub struct PartOut {
    pub idt: Option<IdTable>,
    pub vectors: Option<Vec<VecDir>>,
    pub multi: Option<MultiCols>,
}

impl PartOut {
    fn absorb(&mut self, o: PartOut) {
        if o.idt.is_some() {
            self.idt = o.idt;
        }
        if o.vectors.is_some() {
            self.vectors = o.vectors;
        }
        if o.multi.is_some() {
            self.multi = o.multi;
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------
// The trait and the registry

/// A per-segment structure in files of its own.
pub trait SegPart: Send + Sync {
    /// Short name (diagnostics).
    fn name(&self) -> &'static str;

    /// Suffixes (relative to `seg.base`, see the module documentation) of the files of this part the segment
    /// has. They depend on the segment, not only on the mapping: a column without multi-valued rows has no
    /// `.mv` file, a text index exists once built, old segments keep ids in their meta file. Used by
    /// `Seg::file_suffixes` (cluster publication) and by the default [`SegPart::remove`]. An error when it cannot be told:
    /// a copy made without a file would stay without it.
    fn suffixes(&self, seg: &Seg) -> EsResult<Vec<String>>;

    /// At flush: the files of a new segment from the batch.
    fn build(&self, cx: &BuildCx<'_>) -> EsResult<PartOut>;

    /// At merge: the files of the merged segment from the sources and the row map.
    fn merge(&self, cx: &MergeCx<'_>) -> EsResult<PartOut>;

    /// Writes the part's files an existing segment lacks, derived from its columns or `_source`. Called with
    /// [`Rebuild::Opened`] for every segment and nested table opened from disk and with [`Rebuild::Merged`] for
    /// a merged segment and its tables before publication. Must cost nothing when the files exist; a part may
    /// defer the work to first use.
    fn rebuild(&self, cx: &RebuildCx<'_>) -> EsResult<()>;

    /// Deletes the part's files of a segment whose last handle is closed (`Seg::drop`). Errors are ignored.
    /// `dir` lists the segment's directory once for all parts that look for left-over files.
    fn remove(&self, seg: &Seg, _dir: &DirFiles<'_>) {
        for s in self.suffixes(seg).unwrap_or_default() {
            let _ = seg.storage().delete(&format!("{}.{s}", seg.base));
        }
    }
}

static BUILTIN: LazyLock<Vec<Arc<dyn SegPart>>> = LazyLock::new(|| {
    vec![
        Arc::new(IdsPart) as Arc<dyn SegPart>,
        Arc::new(VectorsPart),
        Arc::new(MultiPart),
        Arc::new(crate::vixpart::VixPart),
        Arc::new(crate::gix::GixPart),
        Arc::new(TextPart),
    ]
});

/// Parts registered by tests (after the built-in ones).
#[cfg(test)]
static EXTRA: rdb_common::sync::Mutex<Vec<Arc<dyn SegPart>>> = rdb_common::sync::Mutex::new(Vec::new());

#[cfg(test)]
pub(crate) fn register_test_part(p: Arc<dyn SegPart>) {
    EXTRA.lock().unwrap_or_else(|e| e.into_inner()).push(p);
}

#[cfg(test)]
pub(crate) fn unregister_test_part(p: &Arc<dyn SegPart>) {
    EXTRA
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .retain(|x| !Arc::ptr_eq(x, p));
}

/// The registered parts, in the order they run.
pub fn parts() -> Vec<Arc<dyn SegPart>> {
    #[allow(unused_mut)]
    let mut v = BUILTIN.clone();
    #[cfg(test)]
    v.extend(EXTRA.lock().unwrap_or_else(|e| e.into_inner()).iter().cloned());
    v
}

/// Runs every part for a new segment: side by side (each writes files of its own from the written columns),
/// their outputs taken in the order the parts are registered.
pub(crate) fn build_all(cx: &BuildCx<'_>) -> EsResult<PartOut> {
    use rayon::prelude::*;
    let built: Vec<EsResult<PartOut>> = parts().par_iter().map(|p| p.build(cx)).collect();
    let mut out = PartOut::default();
    for o in built {
        out.absorb(o?);
    }
    Ok(out)
}

/// Runs every part for a merged segment.
pub(crate) fn merge_all(cx: &MergeCx<'_>) -> EsResult<PartOut> {
    let mut out = PartOut::default();
    for p in parts() {
        out.absorb(p.merge(cx)?);
    }
    Ok(out)
}

/// Runs every part's rebuild for one segment or table.
pub(crate) fn rebuild_one(index: &Index, seg: &Seg, why: Rebuild) -> EsResult<()> {
    let cx = RebuildCx { index, seg, why };
    for p in parts() {
        p.rebuild(&cx)?;
    }
    Ok(())
}

/// Runs every part's rebuild for a segment's nested tables, then for the segment.
pub(crate) fn rebuild_all(index: &Index, seg: &Seg, why: Rebuild) -> EsResult<()> {
    for t in &seg.nested {
        rebuild_one(index, &t.seg, why)?;
    }
    rebuild_one(index, seg, why)
}

/// The suffixes of every part's files of one segment or table (not of its tables).
pub(crate) fn suffixes(seg: &Seg) -> EsResult<Vec<String>> {
    let mut out = Vec::new();
    for p in parts() {
        out.append(&mut p.suffixes(seg)?);
    }
    Ok(out)
}

/// The suffixes of a part with a file for each of some columns, those in the directory: `ext`, the column and `tail`.
pub(crate) fn numbered(seg: &Seg, ext: &str, tail: &str) -> EsResult<Vec<String>> {
    let Some((dir, name)) = seg.base.rsplit_once('/') else {
        return Ok(Vec::new());
    };
    let lead = format!("{name}.");
    let own = seg.suffix(ext);
    let column = |s: &&str| {
        let of = s.strip_prefix(&own).and_then(|rest| rest.strip_suffix(tail));
        of.is_some_and(|c| !c.is_empty() && c.bytes().all(|b| b.is_ascii_digit()))
    };
    // (most of them are in the pack: whoever is not told of them would make them again from the documents)
    let packed = seg.storage().packed(&seg.base)?;
    let mut out: Vec<String> = seg
        .storage()
        .list(dir)?
        .iter()
        .filter_map(|f| f.rsplit('/').next())
        .filter_map(|f| f.strip_prefix(&lead))
        .chain(packed.iter().map(String::as_str))
        .filter(column)
        .map(str::to_string)
        .collect();
    out.sort_by_key(|s| (s.len(), s.clone()));
    out.dedup();
    Ok(out)
}

/// Deletes every part's files of one segment or table.
pub(crate) fn remove_all(seg: &Seg) {
    let dir = DirFiles::new(seg);
    for p in parts() {
        p.remove(seg, &dir);
    }
}

/// The files in the directory of a segment, listed on first use and shared by the parts' `remove`: a shard
/// directory holds some files per segment for every part, and a merge drops several segments at once.
pub struct DirFiles<'a> {
    seg: &'a Seg,
    list: rdb_common::sync::OnceLock<Option<Arc<Vec<String>>>>,
}

thread_local! {
    /// Directory listings shared by the segments dropped inside [`shared_listing`] (directory → files).
    static LISTINGS: std::cell::RefCell<Option<HashMap<String, Option<Arc<Vec<String>>>>>> =
        const { std::cell::RefCell::new(None) };
}

/// Runs `f` (which drops segments, e.g. the sources of a merge) with one listing per directory for all the
/// segments it drops: each part's `remove` looks for its own files of its own segment in it, so files deleted
/// meanwhile and files created after the listing (of other segments) do not matter.
pub(crate) fn shared_listing<R>(f: impl FnOnce() -> R) -> R {
    let _back = crate::util::lend(&LISTINGS, Some(HashMap::new()));
    f()
}

impl<'a> DirFiles<'a> {
    fn new(seg: &'a Seg) -> Self {
        DirFiles {
            seg,
            list: rdb_common::sync::OnceLock::new(),
        }
    }

    /// The directory of the segment and its file name, with the directory's files (as `Storage::list` gives
    /// them); `None` when the segment has no directory or the listing failed.
    pub fn get(&self) -> Option<(&'a str, &'a str, &[String])> {
        let (dir, name) = self.seg.base.rsplit_once('/')?;
        let list = self
            .list
            .get_or_init(|| {
                let fresh = || self.seg.storage().list(dir).ok().map(Arc::new);
                LISTINGS.with(|l| match l.borrow_mut().as_mut() {
                    Some(m) => m.entry(dir.to_string()).or_insert_with(fresh).clone(),
                    None => fresh(),
                })
            })
            .as_deref()?;
        Some((dir, name, list))
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Built-in parts

/// `_id`, version and seq_no per row: `{base}.ids` (`idtable.rs`). Nested tables have none; segments written
/// before the id file keep the ids in their meta file (opened by `Index::open_segment`, nothing to rebuild).
pub struct IdsPart;

impl SegPart for IdsPart {
    fn name(&self) -> &'static str {
        "ids"
    }

    fn suffixes(&self, seg: &Seg) -> EsResult<Vec<String>> {
        Ok(if seg.idt.is_file() {
            vec![seg.suffix("ids")]
        } else {
            Vec::new()
        })
    }

    fn build(&self, cx: &BuildCx<'_>) -> EsResult<PartOut> {
        if cx.child.is_some() {
            return Ok(PartOut::default());
        }
        let path = cx.file("ids");
        #[cfg(test)]
        if crate::index::legacy_layout(cx.base) {
            let ids: Vec<Box<str>> = cx.order.iter().map(|&i| cx.docs[i].id.clone().into()).collect();
            let vers: Vec<(u64, u64)> = cx
                .order
                .iter()
                .map(|&i| (cx.docs[i].version, cx.docs[i].seq_no))
                .collect();
            crate::idtable::write_v1(&**cx.storage, &path, &ids, &vers)?;
            return Ok(PartOut {
                idt: Some(IdTable::open(cx.storage.clone(), &path)?),
                ..PartOut::default()
            });
        }
        let mut w = crate::idtable::IdWriter::create(&**cx.storage, &path, cx.order.len())?;
        for &i in cx.order {
            let d = cx.docs[i];
            w.push(d.id.as_bytes(), d.version, d.seq_no)?;
        }
        w.finish()?;
        Ok(PartOut {
            idt: Some(IdTable::open(cx.storage.clone(), &path)?),
            ..PartOut::default()
        })
    }

    /// Streams the ids and versions of the gathered rows from the sources (either id file version, or ids
    /// kept in an old meta file) into a version 2 file.
    fn merge(&self, cx: &MergeCx<'_>) -> EsResult<PartOut> {
        if cx.child.is_some() {
            return Ok(PartOut::default());
        }
        let path = cx.file("ids");
        #[cfg(test)]
        if crate::index::legacy_layout(cx.base) {
            let mut curs: Vec<_> = cx.sources.iter().map(|s| s.seg.idt.cursor()).collect();
            let mut ids: Vec<Box<str>> = Vec::with_capacity(cx.gather.len());
            let mut vers = Vec::with_capacity(cx.gather.len());
            for &(si, r) in cx.gather {
                ids.push(String::from_utf8_lossy(curs[si as usize].get(r)).into());
                vers.push(cx.sources[si as usize].seg.idt.ver(r));
            }
            crate::idtable::write_v1(&**cx.storage, &path, &ids, &vers)?;
            return Ok(PartOut {
                idt: Some(IdTable::open(cx.storage.clone(), &path)?),
                ..PartOut::default()
            });
        }
        let mut w = crate::idtable::IdWriter::create(&**cx.storage, &path, cx.gather.len())?;
        // a version 1 file is read whole once (a read per row would cost a syscall each)
        let mut old: Vec<Option<(Vec<Box<str>>, Vec<(u64, u64)>)>> = Vec::with_capacity(cx.sources.len());
        for s in cx.sources {
            old.push(match &s.seg.idt {
                IdTable::File(_) => Some((s.seg.idt.all_ids()?, s.seg.idt.all_vers()?)),
                _ => None,
            });
        }
        let mut curs: Vec<_> = cx.sources.iter().map(|s| s.seg.idt.cursor()).collect();
        for &(si, r) in cx.gather {
            let si = si as usize;
            match &old[si] {
                Some((ids, vers)) => {
                    let id = ids.get(r as usize).map_or(&b""[..], |s| s.as_bytes());
                    let (v, q) = vers.get(r as usize).copied().unwrap_or((1, 0));
                    w.push(id, v, q)?;
                }
                None => {
                    // (the sources are deleted after the merge: an id that cannot be read ends it)
                    let (id, v, q) = curs[si].read(r)?;
                    w.push(id, v, q)?;
                }
            }
        }
        w.finish()?;
        Ok(PartOut {
            idt: Some(IdTable::open(cx.storage.clone(), &path)?),
            ..PartOut::default()
        })
    }

    fn rebuild(&self, _cx: &RebuildCx<'_>) -> EsResult<()> {
        Ok(())
    }
}

/// `dense_vector` values: `{base}.vec` with its directory in the meta file (`vectors.rs`).
pub struct VectorsPart;

impl SegPart for VectorsPart {
    fn name(&self) -> &'static str {
        "vectors"
    }

    fn suffixes(&self, seg: &Seg) -> EsResult<Vec<String>> {
        Ok(if seg.vectors.is_empty() {
            Vec::new()
        } else if seg.storage().exists(&format!("{}vgr", seg.vec_base()))? {
            // the graphs (segments written before them, and segments of few vectors, have none)
            vec![seg.suffix("vec"), seg.suffix("vgr")]
        } else {
            vec![seg.suffix("vec")]
        })
    }

    fn build(&self, cx: &BuildCx<'_>) -> EsResult<PartOut> {
        let built: Vec<(&FieldDef, Vec<Option<&Val>>)> = cx
            .defs
            .iter()
            .filter(|d| matches!(d.ty, FType::DenseVector(_)))
            .filter_map(|d| cx.cols.get(d.col).map(|v| (d, v)))
            .collect();
        let fields: Vec<(&FieldDef, &Vec<Option<&Val>>)> = built.iter().map(|(d, v)| (*d, v)).collect();
        let vectors = if fields.is_empty() {
            Vec::new()
        } else {
            crate::vectors::write_built(cx.storage, &cx.file(""), cx.rows as usize, &fields)?
        };
        Ok(PartOut {
            vectors: Some(vectors),
            ..PartOut::default()
        })
    }

    fn merge(&self, cx: &MergeCx<'_>) -> EsResult<PartOut> {
        let defs: Vec<&FieldDef> = cx
            .defs
            .iter()
            .filter(|d| matches!(d.ty, FType::DenseVector(_)))
            .collect();
        let vectors = if defs.is_empty() {
            Vec::new()
        } else {
            crate::vectors::write_merged(&**cx.storage, &cx.file(""), cx.sources, cx.gather, &defs)?
        };
        Ok(PartOut {
            vectors: Some(vectors),
            ..PartOut::default()
        })
    }

    fn rebuild(&self, _cx: &RebuildCx<'_>) -> EsResult<()> {
        Ok(())
    }
}

/// Further values of multi-valued columns: `{base}.{tag}mv{col}` per column that has multi-valued rows
/// (`multival.rs`), with a marker per column in the meta file. Segments from before these files keep the data
/// in their meta file.
pub struct MultiPart;

impl SegPart for MultiPart {
    fn name(&self) -> &'static str {
        "multi"
    }

    fn suffixes(&self, seg: &Seg) -> EsResult<Vec<String>> {
        Ok(seg.multi_suffixes())
    }

    fn build(&self, cx: &BuildCx<'_>) -> EsResult<PartOut> {
        let file = |ext: &str| cx.file(ext);
        Ok(PartOut {
            multi: Some(crate::index::write_multi(&**cx.storage, &file, cx.multi)?),
            ..PartOut::default()
        })
    }

    fn merge(&self, cx: &MergeCx<'_>) -> EsResult<PartOut> {
        let file = |ext: &str| cx.file(ext);
        Ok(PartOut {
            multi: Some(crate::index::write_multi(&**cx.storage, &file, cx.multi)?),
            ..PartOut::default()
        })
    }

    fn rebuild(&self, _cx: &RebuildCx<'_>) -> EsResult<()> {
        Ok(())
    }
}

/// Text indexes: `{base}.{tag}tx{col}c` per `text` field (`text.rs`, format v3 in `textfmt.rs`). Written at
/// flush from the batch's documents (plan 6.2) and at a merge from the sources' indexes (6.3: postings mapped
/// through the row map). What neither wrote (a merge with an index sort, a source whose index is missing or of
/// the older format v2) is built from `_source`: for a merged segment right after the merge
/// ([`Rebuild::Merged`], ADR-0031), otherwise on the first query that needs it (`Seg::text_field`; a v2 file
/// is rebuilt in place then). The build writes temporary files next to the index (`….tx{col}c.*.tmp`);
/// dropping the segment removes those too.
pub struct TextPart;

impl SegPart for TextPart {
    fn name(&self) -> &'static str {
        "text"
    }

    fn suffixes(&self, seg: &Seg) -> EsResult<Vec<String>> {
        numbered(seg, "tx", "c")
    }

    fn build(&self, cx: &BuildCx<'_>) -> EsResult<PartOut> {
        crate::text::build_at_flush(cx)?;
        Ok(PartOut::default())
    }

    fn merge(&self, cx: &MergeCx<'_>) -> EsResult<PartOut> {
        // (fields left out are derived from `_source` of the merged segment by `rebuild`)
        crate::text::merge_indexes(cx)?;
        Ok(PartOut::default())
    }

    fn rebuild(&self, cx: &RebuildCx<'_>) -> EsResult<()> {
        if cx.why != Rebuild::Merged {
            return Ok(());
        }
        let scope = cx.seg.child.as_ref().map(|c| c.path.as_str());
        let fields: Vec<FieldDef> = cx
            .index
            .mapping()
            .fields
            .values()
            .filter(|f| f.ty.is_text() && f.in_scope(scope))
            .cloned()
            .collect();
        // one field at a time: each build is parallel inside and holds a bounded amount of postings
        cx.seg.prebuild_text(&fields, &cx.index.analyzers)
    }

    fn remove(&self, seg: &Seg, files: &DirFiles<'_>) {
        // the index files and whatever an interrupted build left behind
        let Some((dir, name, list)) = files.get() else {
            return;
        };
        let texts = format!("{name}.{}", seg.suffix("tx"));
        for f in list.iter().filter(|x| x.starts_with(&texts) || x.contains(&texts)) {
            let p = if f.contains('/') {
                f.clone()
            } else {
                format!("{dir}/{f}")
            };
            let _ = seg.storage().delete(&p);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{Server, ServerConf};
    use crate::btree::BTreeSet;
    use crate::oracle::http;
    use rdb_common::sync::Mutex;
    use rdb_format::storage::MemStorage;
    use serde_json::{json, Value as J};

    fn server(storage: Arc<dyn Storage>) -> Server {
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = rdb_format::BlockCache::new(64 << 20, budget.clone());
        let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().expect("pool"));
        let conf = ServerConf {
            version: "9.5.7".into(),
            cluster_name: "t".into(),
            node_name: "n".into(),
        };
        Server::new(conf, storage, cache, pool, budget)
    }

    fn ok(s: &Server, method: &str, path: &str, body: &J) -> J {
        let raw = if body.is_null() {
            String::new()
        } else {
            body.to_string()
        };
        let (st, r) = http(s, method, path, raw.as_bytes());
        assert!(st == 200 || st == 201, "{method} {path} {body}: {st} {r}");
        r
    }

    fn index_of(s: &Server, name: &str) -> Arc<Index> {
        s.cat().write_index(name).expect("index").expect("index")
    }

    /// Suffixes of the files in storage that belong to the segment with base `base` (any table included).
    fn files_of(storage: &dyn Storage, base: &str) -> BTreeSet<String> {
        let (dir, name) = base.rsplit_once('/').expect("base");
        let lead = format!("{name}.");
        storage
            .list(dir)
            .expect("list")
            .iter()
            .filter_map(|f| f.rsplit('/').next())
            .filter_map(|f| f.strip_prefix(&lead))
            .map(str::to_string)
            .collect()
    }

    /// Every segment file in the shard directory, as `seg-…` names.
    fn all_seg_files(storage: &dyn Storage, dir: &str) -> BTreeSet<String> {
        storage
            .list(dir)
            .expect("list")
            .iter()
            .filter_map(|f| f.rsplit('/').next())
            .filter(|f| f.starts_with("seg-"))
            .map(str::to_string)
            .collect()
    }

    fn doc(i: u64) -> J {
        json!({
            "t": format!("alpha beta w{}", i % 4),
            "k": [format!("k{}", i % 3), format!("z{}", i % 5)],
            "n": i,
            "v": [1.0, i as f64, 2.0],
            "ne": [{"x": [format!("x{i}"), "y"], "tt": format!("gamma o{}", i % 2)}, {"x": "q", "tt": "delta"}]
        })
    }

    fn mapping() -> J {
        json!({"properties": {
            "t": {"type": "text"}, "k": {"type": "keyword"}, "n": {"type": "long"},
            "v": {"type": "dense_vector", "dims": 3, "similarity": "cosine"},
            "ne": {"type": "nested", "properties": {"x": {"type": "keyword"}, "tt": {"type": "text"}}}
        }})
    }

    /// With every wrapped part present (ids, vectors, multi-valued columns, text indexes, nested tables), the
    /// A directory that cannot be read is an error: a copy without the files of it would look whole.
    #[test]
    fn an_unreadable_directory_has_no_suffixes() {
        let dir = std::env::temp_dir().join(format!("ryntar-unread-{}", std::process::id()));
        let s = server(Arc::new(rdb_format::storage::LocalFs::new(&dir).unwrap()));
        ok(&s, "PUT", "/fs/_doc/1?refresh=true", &json!({"k": "a"}));
        let index = index_of(&s, "fs");
        let (seg, _) = index.shard_segments(0).remove(0);
        assert!(seg.file_suffixes().is_ok());
        let shard = dir.join(&index.uuid).join("0");
        std::fs::rename(&shard, dir.join("away")).unwrap();
        std::fs::write(&shard, "").unwrap();
        assert!(seg.file_suffixes().is_err());
        drop((seg, index, s));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// files in storage are exactly the files `file_suffixes` lists, after flush, after the text indexes are
    /// built, and after a merge; the merged-away segments leave nothing behind (not even text build leftovers).
    #[test]
    fn files_in_storage_are_the_listed_suffixes() {
        let storage: Arc<dyn Storage> = Arc::new(MemStorage::new());
        let s = server(storage.clone());
        ok(
            &s,
            "PUT",
            "/fs",
            &json!({"settings": {"number_of_shards": 1}, "mappings": mapping()}),
        );
        for i in 0..30u64 {
            ok(&s, "PUT", &format!("/fs/_doc/{i}"), &doc(i));
            if i == 14 {
                ok(&s, "POST", "/fs/_refresh", &J::Null);
            }
        }
        ok(&s, "DELETE", "/fs/_doc/3", &J::Null);
        ok(&s, "POST", "/fs/_refresh", &J::Null);
        let index = index_of(&s, "fs");
        let dir = format!("{}/0", index.uuid);
        let check = |label: &str| -> Vec<String> {
            let segs = index.shard_segments(0);
            let mut bases = Vec::new();
            for (seg, _) in &segs {
                let listed: Vec<String> = seg.file_suffixes().unwrap();
                let set: BTreeSet<String> = listed.iter().cloned().collect();
                assert_eq!(set.len(), listed.len(), "{label}: duplicates in {listed:?}");
                assert_eq!(files_of(&*storage, &seg.base), set, "{label}: {}", seg.base);
                for want in ["ids", "vec", "n0seg", "n0src", "n0meta"] {
                    assert!(set.contains(want), "{label}: {want} missing from {set:?}");
                }
                assert!(set.iter().any(|x| x.starts_with("mv")), "{label}: {set:?}");
                assert!(set.iter().any(|x| x.starts_with("n0mv")), "{label}: {set:?}");
                // value indexes of the keyword and long columns, of the document and of the nested table
                assert!(
                    set.iter().filter(|x| x.starts_with("vx")).count() >= 2,
                    "{label}: {set:?}"
                );
                assert!(set.iter().any(|x| x.starts_with("n0vx")), "{label}: {set:?}");
                bases.push(seg.base.clone());
            }
            bases
        };
        let flushed = check("flushed");
        assert_eq!(flushed.len(), 2);
        // text indexes are built by the first query that needs them: then they are files of the segment
        ok(
            &s,
            "POST",
            "/fs/_search",
            &json!({"query": {"bool": {"should": [{"match": {"t": "w1"}},
                {"nested": {"path": "ne", "query": {"match": {"ne.tt": "o1"}}}}]}}}),
        );
        check("queried");
        for base in &flushed {
            let set = files_of(&*storage, base);
            assert!(
                set.contains("tx1c") || set.iter().any(|x| x.starts_with("tx")),
                "{set:?}"
            );
            assert!(set.iter().any(|x| x.starts_with("n0tx")), "{set:?}");
        }
        // what an interrupted text build leaves: removed with the segment, never listed as a segment file
        let leftover = format!("{}.tx1c.r0.tmp", flushed[0]);
        storage.create(&leftover).expect("create").finish().expect("finish");
        let first = index.shard_segments(0).remove(0).0;
        assert_eq!(first.base, flushed[0]);
        assert!(!first.file_suffixes().unwrap().iter().any(|x| x.contains("tmp")));
        drop(first);

        ok(&s, "POST", "/fs/_forcemerge?max_num_segments=1", &J::Null);
        let merged = check("merged");
        assert_eq!(merged.len(), 1);
        let set = files_of(&*storage, &merged[0]);
        assert!(set.iter().any(|x| x.starts_with("tx")), "merged text index: {set:?}");
        assert!(
            set.iter().any(|x| x.starts_with("n0tx")),
            "merged nested text index: {set:?}"
        );
        // nothing of the merged-away segments is left
        let name = merged[0].rsplit_once('/').expect("base").1;
        let want: BTreeSet<String> = set.iter().map(|x| format!("{name}.{x}")).collect();
        assert_eq!(all_seg_files(&*storage, &dir), want);
        assert!(!storage.exists(&leftover).expect("exists"));
    }

    /// A test part: per row, the FNV hash of the row's `_source`, in `{base}.{tag}dmy`. It acts only on the
    /// segments of the indexes whose uuids it is given and logs every call.
    struct Dummy {
        prefixes: Mutex<Vec<String>>,
        log: Mutex<Vec<String>>,
    }

    fn fnv(b: &[u8]) -> u64 {
        let mut h = 0xcbf2_9ce4_8422_2325u64;
        for x in b {
            h ^= *x as u64;
            h = h.wrapping_mul(0x100_0000_01b3);
        }
        h
    }

    fn encode(tokens: &[u64]) -> Vec<u8> {
        tokens.iter().flat_map(|t| t.to_le_bytes()).collect()
    }

    fn read_tokens(seg: &Seg) -> Vec<u64> {
        let path = format!("{}.{}", seg.base, seg.suffix("dmy"));
        let n = seg.storage().size(&path).expect("dmy file");
        let raw = seg.storage().read_at(&path, 0, n as usize).expect("read");
        raw.chunks_exact(8)
            .map(|c| u64::from_le_bytes(c.try_into().expect("8 bytes")))
            .collect()
    }

    fn write_file(storage: &dyn Storage, path: &str, tokens: &[u64]) -> EsResult<()> {
        let tmp = format!("{path}.tmp");
        let mut w = storage.create(&tmp)?;
        w.write_all(&encode(tokens))?;
        w.finish()?;
        storage.rename(&tmp, path)?;
        Ok(())
    }

    fn label(base: &str, child: Option<&ChildOf>) -> String {
        let id = base.rsplit_once("seg-").map_or(base, |x| x.1);
        format!("{id}{}", child.map_or(String::new(), |c| format!("/{}", c.tag)))
    }

    impl Dummy {
        fn mine(&self, base: &str) -> bool {
            self.prefixes
                .lock()
                .expect("lock")
                .iter()
                .any(|p| base.starts_with(p.as_str()))
        }
        fn note(&self, s: String) {
            self.log.lock().expect("lock").push(s);
        }
    }

    impl SegPart for Dummy {
        fn name(&self) -> &'static str {
            "dummy"
        }

        fn suffixes(&self, seg: &Seg) -> EsResult<Vec<String>> {
            let s = seg.suffix("dmy");
            let there = self.mine(&seg.base) && seg.storage().exists(&format!("{}.{s}", seg.base))?;
            Ok(there.then_some(s).into_iter().collect())
        }

        fn build(&self, cx: &BuildCx<'_>) -> EsResult<PartOut> {
            if !self.mine(cx.base) {
                return Ok(PartOut::default());
            }
            // the meta file comes after the parts
            assert!(!cx.storage.exists(&cx.file("meta"))?, "meta before parts");
            // (`_source` is written beside the parts at a flush: its file may not be there yet)
            assert!(cx.storage.exists(&cx.file("seg"))?);
            let tokens: Vec<u64> = cx.order.iter().map(|&i| fnv(&cx.docs[i].source)).collect();
            assert_eq!(tokens.len(), cx.rows as usize);
            write_file(&**cx.storage, &cx.file("dmy"), &tokens)?;
            self.note(format!("build {}", label(cx.base, cx.child)));
            Ok(PartOut::default())
        }

        fn merge(&self, cx: &MergeCx<'_>) -> EsResult<PartOut> {
            if !self.mine(cx.base) {
                return Ok(PartOut::default());
            }
            assert!(!cx.storage.exists(&cx.file("meta"))?, "meta before parts");
            let map = cx.row_map();
            assert_eq!(map.sources(), cx.sources.len());
            assert_eq!(map.rows() as usize, cx.gather.len());
            for (new, &(s, r)) in cx.gather.iter().enumerate() {
                assert_eq!(map.get(s as usize, r), Some(new as u32));
            }
            let mut out = vec![u64::MAX; map.rows() as usize];
            let mut dropped = 0;
            for (s, src) in cx.sources.iter().enumerate() {
                let tokens = read_tokens(&src.seg);
                assert_eq!(map.source(s).len(), src.seg.rows as usize);
                for (old, &new) in map.source(s).iter().enumerate() {
                    if new == RowMap::DROPPED {
                        dropped += 1;
                    } else {
                        out[new as usize] = tokens[old];
                    }
                }
            }
            assert!(
                out.iter().all(|t| *t != u64::MAX),
                "every merged row comes from a source row"
            );
            write_file(&**cx.storage, &cx.file("dmy"), &out)?;
            self.note(format!(
                "merge {} sources={} dropped={dropped} monotone={}",
                label(cx.base, cx.child),
                cx.sources.len(),
                map.monotone()
            ));
            Ok(PartOut::default())
        }

        fn rebuild(&self, cx: &RebuildCx<'_>) -> EsResult<()> {
            let seg = cx.seg;
            if !self.mine(&seg.base) {
                return Ok(());
            }
            let path = format!("{}.{}", seg.base, seg.suffix("dmy"));
            let missing = !seg.storage().exists(&path)?;
            if missing {
                let tokens: Vec<u64> = (0..seg.rows)
                    .map(|r| seg.source(r).map(|s| fnv(&s)))
                    .collect::<EsResult<_>>()?;
                write_file(&**seg.storage(), &path, &tokens)?;
            }
            self.note(format!(
                "rebuild {:?} {} missing={missing}",
                cx.why,
                label(&seg.base, seg.child.as_deref())
            ));
            Ok(())
        }
    }

    /// The tokens of a segment and its tables match their rows.
    fn verify(seg: &Seg) {
        for s in std::iter::once(seg).chain(seg.nested.iter().map(|t| &*t.seg)) {
            let tokens = read_tokens(s);
            let want: Vec<u64> = (0..s.rows).map(|r| fnv(&s.source(r).expect("source"))).collect();
            assert_eq!(tokens, want, "{}", label(&s.base, s.child.as_deref()));
        }
    }

    fn take_log(d: &Dummy) -> Vec<String> {
        std::mem::take(&mut *d.log.lock().expect("lock"))
    }

    /// A registered part is built at flush (segment and nested tables), merged with a correct row map
    /// (deletes dropped, nested rows renumbered, `monotone` false under an index sort), rebuilt after a merge
    /// and when its file is missing at open, listed in `file_suffixes` and removed with its segment.
    #[test]
    fn registered_part_runs_at_flush_merge_open_and_drop() {
        let storage: Arc<dyn Storage> = Arc::new(MemStorage::new());
        let s = server(storage.clone());
        let dummy = Arc::new(Dummy {
            prefixes: Mutex::new(Vec::new()),
            log: Mutex::new(Vec::new()),
        });
        let part: Arc<dyn SegPart> = dummy.clone();
        register_test_part(part.clone());
        for (name, sorted) in [("dm", false), ("ds", true)] {
            let mut settings = json!({"number_of_shards": 1});
            if sorted {
                settings["index.sort.field"] = json!("n");
                settings["index.sort.order"] = json!("desc");
            }
            ok(
                &s,
                "PUT",
                &format!("/{name}"),
                &json!({"settings": settings, "mappings": mapping()}),
            );
            let index = index_of(&s, name);
            dummy.prefixes.lock().expect("lock").push(index.uuid.clone());
            let dir = format!("{}/0", index.uuid);
            for i in 0..12u64 {
                ok(&s, "PUT", &format!("/{name}/_doc/{i}"), &doc(i));
                if i == 5 {
                    ok(&s, "POST", &format!("/{name}/_refresh"), &J::Null);
                }
            }
            ok(&s, "POST", &format!("/{name}/_refresh"), &J::Null);
            // flush: one build per segment and per nested table
            let log = take_log(&dummy);
            assert_eq!(log.iter().filter(|l| l.starts_with("build ")).count(), 4, "{log:?}");
            assert_eq!(log.iter().filter(|l| l.ends_with("/n0")).count(), 2, "{log:?}");
            assert_eq!(log.len(), 4, "{log:?}");
            let old: Vec<String> = index.shard_segments(0).iter().map(|(s, _)| s.base.clone()).collect();
            for (seg, _) in index.shard_segments(0) {
                verify(&seg);
                let suffixes = seg.file_suffixes().unwrap();
                assert!(suffixes.contains(&"dmy".to_string()), "{suffixes:?}");
                assert!(suffixes.contains(&"n0dmy".to_string()), "{suffixes:?}");
            }
            // deletes in both segments, then one segment
            for id in [1, 4, 7, 11] {
                ok(&s, "DELETE", &format!("/{name}/_doc/{id}"), &J::Null);
            }
            ok(&s, "POST", &format!("/{name}/_refresh"), &J::Null);
            ok(&s, "POST", &format!("/{name}/_forcemerge?max_num_segments=1"), &J::Null);
            let log = take_log(&dummy);
            let segs = index.shard_segments(0);
            assert_eq!(segs.len(), 1);
            let seg = segs[0].0.clone();
            drop(segs);
            assert_eq!(seg.rows, 8);
            let id = label(&seg.base, None);
            let mono = !sorted;
            assert_eq!(
                log,
                vec![
                    // the nested table is merged first (its documents' rows decide its rows), with the objects
                    // of the 4 deleted documents dropped (2 per document)
                    format!("merge {id}/n0 sources=2 dropped=8 monotone={mono}"),
                    format!("merge {id} sources=2 dropped=4 monotone={mono}"),
                    // derived after the merge, tables first; the files exist
                    format!("rebuild Merged {id}/n0 missing=false"),
                    format!("rebuild Merged {id} missing=false"),
                ]
            );
            verify(&seg);
            // the merged-away segments took their part files with them
            for b in &old {
                assert!(files_of(&*storage, b).is_empty(), "{b}: {:?}", files_of(&*storage, b));
            }
            // a segment opened without its part file gets it rebuilt
            storage.delete(&format!("{}.dmy", seg.base)).expect("delete");
            assert!(!seg.file_suffixes().unwrap().contains(&"dmy".to_string()));
            let again = index.open_segment(seg.id, &seg.base).expect("open");
            assert_eq!(
                take_log(&dummy),
                vec![
                    format!("rebuild Opened {id}/n0 missing=false"),
                    format!("rebuild Opened {id} missing=true"),
                ]
            );
            verify(&again);
            assert!(again.file_suffixes().unwrap().contains(&"dmy".to_string()));
            drop(again);
            // (the files stay while the published segment is open)
            assert!(storage.exists(&format!("{}.dmy", seg.base)).expect("exists"));
            drop(seg);
            ok(&s, "DELETE", &format!("/{name}"), &J::Null);
            drop(index);
            assert!(
                all_seg_files(&*storage, &dir).is_empty(),
                "{:?}",
                all_seg_files(&*storage, &dir)
            );
        }
        unregister_test_part(&part);
    }

    #[test]
    fn row_map_from_gather_and_by_source() {
        // sources of 3 and 4 rows; rows 1 of source 0 and 0, 3 of source 1 dropped
        let gather = [(0, 0), (0, 2), (1, 1), (1, 2)];
        let m = RowMap::from_gather(&[3, 4], &gather);
        assert!(m.monotone());
        assert_eq!(m.rows(), 4);
        assert_eq!(m.sources(), 2);
        assert_eq!(m.source(0), &[0, RowMap::DROPPED, 1]);
        assert_eq!(m.source(1), &[RowMap::DROPPED, 2, 3, RowMap::DROPPED]);
        assert_eq!(m.get(1, 2), Some(3));
        assert_eq!(m.get(1, 3), None);
        assert_eq!(m.get(5, 0), None);
        let mut inc = RowMap::new();
        inc.push_source(vec![0, RowMap::DROPPED, 1]);
        inc.push_source(vec![RowMap::DROPPED, 2, 3, RowMap::DROPPED]);
        assert_eq!(inc, m);
        // an index sort interleaves the sources
        let sorted = RowMap::from_gather(&[2, 2], &[(1, 0), (0, 1), (0, 0), (1, 1)]);
        assert!(!sorted.monotone());
        assert_eq!(sorted.source(0), &[2, 1]);
        let mut inc = RowMap::new();
        inc.push_source(vec![2, 1]);
        inc.push_source(vec![0, 3]);
        assert!(!inc.monotone());
        assert_eq!(inc.source(1), sorted.source(1));
        assert!(RowMap::new().monotone());
    }
}
