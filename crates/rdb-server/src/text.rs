//! Segment full-text index: term dictionary, postings with frequencies and positions, length norms (as in Lucene)
//! and BM25 with the same float arithmetic as Lucene (`BM25Similarity`, k1 = 1.2, b = 0.75).
use crate::analysis::Registry;
use crate::error::{EsError, EsResult};
use crate::mapping::{FType, FieldDef};
use crate::textfmt::{encode_positions, PostingsCursor, TermInfo, TextFile, TextWriter};
use crate::usage::{FREQS, POSTINGS, TERMS};
use rdb_common::sync::Arc;
use std::collections::HashMap;

/// Term → postings while an index is built (FxHash: the terms are not chosen by an adversary that could
/// flood one bucket, and SipHash was a tenth of the build).
type TermMap<V> = HashMap<String, V, rustc_hash::FxBuildHasher>;

#[derive(serde::Serialize, serde::Deserialize, Default)]
pub struct Postings {
    pub docs: Vec<u32>,
    pub freqs: Vec<u32>,
    /// positions of document i: positions[pos_start[i]..pos_start[i+1]]
    pub pos_start: Vec<u32>,
    pub positions: Vec<u32>,
    /// per block of BLOCK documents: (maximum frequency, minimum length norm) — upper bound of the score
    pub bmax: Vec<(u32, u8)>,
}

/// Postings block size for upper-bound score pruning.
pub const BLOCK: usize = 128;

impl Postings {
    /// Memory the postings take.
    pub fn bytes(&self) -> usize {
        (self.docs.len() + self.freqs.len() + self.pos_start.len() + self.positions.len()) * 4
            + self.bmax.len() * 8
            + std::mem::size_of::<Postings>()
    }

    pub fn positions_of(&self, i: usize) -> &[u32] {
        &self.positions[self.pos_start[i] as usize..self.pos_start[i + 1] as usize]
    }
}

/// Length norms of a field by row, in the mapped index file.
pub struct Norms {
    map: rdb_common::sync::Arc<dyn rdb_format::storage::Mapped>,
    off: usize,
    len: usize,
}

impl std::ops::Deref for Norms {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        &self.map.bytes()[self.off..self.off + self.len]
    }
}

/// The text index of a field of a segment: the mapped file (`textfmt.rs`) and, for the callers that work on
/// whole postings lists (spans, highlighting, suggesters, ...), the lists they asked for, decoded once.
pub struct TextField {
    file: TextFile,
    /// postings decoded so far, by term number. Entries are only added, never replaced or removed, so a
    /// reference to a boxed `Postings` stays valid while the index lives.
    postings: rdb_common::sync::Mutex<HashMap<u32, Box<Postings>>>,
    /// the key of the index in [`crate::index::STRUCTS`], which is told of the postings decoded later
    pub cache_key: rdb_common::sync::OnceLock<(u64, u8, u32)>,
    /// what counts its reads, and its column (none while it is merged)
    pub usage: rdb_common::sync::OnceLock<(rdb_common::sync::Arc<crate::usage::Tracker>, u32)>,
    /// encoded length norm per row (0 — no field)
    pub norms: Norms,
    pub doc_count: u64,
    pub sum_ttf: u64,
    sum_df: rdb_common::sync::OnceLock<u64>,
    /// rows where the field has a value (for exists)
    pub present: roaring::RoaringBitmap,
}

/// The postings of one term while an index is built.
struct Acc {
    docs: Vec<u32>,
    freqs: Vec<u32>,
    pos_start: Vec<u32>,
    positions: Vec<u32>,
}

impl Acc {
    /// (a placeholder: no `pos_start`)
    fn empty() -> Acc {
        Acc {
            docs: Vec::new(),
            freqs: Vec::new(),
            pos_start: Vec::new(),
            positions: Vec::new(),
        }
    }
    fn new() -> Acc {
        // (room for the end of the first row: most terms of a range are in one row)
        let mut pos_start = Vec::with_capacity(2);
        pos_start.push(0);
        Acc {
            docs: Vec::new(),
            freqs: Vec::new(),
            pos_start,
            positions: Vec::new(),
        }
    }
    /// Appends the postings of later rows; the first of them may be the rest of the last row here.
    fn append(&mut self, o: Acc) {
        let base = self.positions.len() as u32;
        self.positions.extend(o.positions);
        let same = o.docs.first().is_some_and(|d| self.docs.last() == Some(d)) as usize;
        if same == 1 {
            if let (Some(n), Some(f)) = (self.freqs.last_mut(), o.freqs.first()) {
                *n += f;
            }
            self.pos_start.pop();
            self.pos_start.push(base + o.pos_start[1]);
            self.sort_last();
        }
        self.docs.extend_from_slice(&o.docs[same..]);
        self.freqs.extend_from_slice(&o.freqs[same..]);
        self.pos_start.extend(o.pos_start[1 + same..].iter().map(|p| p + base));
    }
    /// Takes the last row away from the others.
    fn split_last(&mut self) -> Acc {
        let mut last = Acc::new();
        let (Some(d), Some(f), Some(_)) = (self.docs.pop(), self.freqs.pop(), self.pos_start.pop()) else {
            return last;
        };
        last.positions = self
            .positions
            .split_off(self.pos_start.last().map_or(0, |p| *p as usize));
        last.docs.push(d);
        last.freqs.push(f);
        last.pos_start.push(last.positions.len() as u32);
        last
    }
    /// Puts the positions of the last complete row in order.
    fn sort_last(&mut self) {
        if let [.., from, to] = self.pos_start[..] {
            let row = &mut self.positions[from as usize..to as usize];
            if !row.is_sorted() {
                row.sort_unstable();
            }
        }
    }
}

/// The term maps of a build are split by term into this many partitions (a power of two), which are joined
/// side by side.
const PARTS: usize = 16;

/// The partition of a term.
#[inline]
fn part_of(t: &str) -> usize {
    use std::hash::BuildHasher;
    (rustc_hash::FxBuildHasher.hash_one(t) >> (64 - PARTS.trailing_zeros())) as usize
}

fn new_maps() -> Vec<TermMap<Acc>> {
    (0..PARTS).map(|_| TermMap::default()).collect()
}

/// The postings of all partitions, sorted by term.
fn sorted_terms(maps: &mut [TermMap<Acc>]) -> Vec<(String, Acc)> {
    use rayon::prelude::*;
    let mut list: Vec<(String, Acc)> = Vec::with_capacity(maps.iter().map(|m| m.len()).sum());
    for m in maps.iter_mut() {
        list.extend(m.drain());
    }
    list.par_sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    list
}

/// What one range of rows contributes to an index being built.
struct Part {
    /// the postings of its first rows, written out as runs because they were many (paths, in row order)
    runs: Vec<String>,
    /// the terms of the other rows with their postings, by partition ([`part_of`]); each term once
    maps: Vec<Vec<(String, Acc)>>,
    norms: Vec<(u32, u8)>,
    present: Vec<u32>,
    doc_count: u64,
    sum_ttf: u64,
}

pub(crate) fn analyzer_of(f: &FieldDef, reg: &Registry) -> EsResult<rdb_common::sync::Arc<crate::analysis::Analyzer>> {
    match &f.ty {
        FType::Text { analyzer, .. } | FType::SearchAsYouType { analyzer } => reg.get(analyzer),
        _ => reg.get("keyword"),
    }
}

impl Acc {
    /// Memory the postings take while they are collected.
    fn bytes(&self) -> usize {
        (self.docs.capacity() + self.freqs.capacity() + self.pos_start.capacity() + self.positions.capacity()) * 4 + 48
    }
}

fn join(map: &mut TermMap<Acc>, t: String, acc: Acc) -> usize {
    match map.entry(t) {
        std::collections::hash_map::Entry::Vacant(e) => {
            let b = acc.bytes() + e.key().len();
            e.insert(acc);
            b
        }
        std::collections::hash_map::Entry::Occupied(mut e) => {
            let b = acc.bytes();
            e.get_mut().append(acc);
            b
        }
    }
}

/// Per-row statistics of an index being built.
struct Stats {
    norms: Vec<u8>,
    doc_count: u64,
    sum_ttf: u64,
    present: roaring::RoaringBitmap,
}

impl Stats {
    fn new(rows: usize) -> Stats {
        Stats {
            norms: vec![0u8; rows],
            doc_count: 0,
            sum_ttf: 0,
            present: roaring::RoaringBitmap::new(),
        }
    }
    fn add(&mut self, part: &Part) {
        self.doc_count += part.doc_count;
        self.sum_ttf += part.sum_ttf;
        self.present.extend(part.present.iter().copied());
        for &(r, v) in &part.norms {
            self.norms[r as usize] = v;
        }
    }
}

impl Part {
    fn new() -> Part {
        Part {
            runs: Vec::new(),
            maps: (0..PARTS).map(|_| Vec::new()).collect(),
            norms: Vec::new(),
            present: Vec::new(),
            doc_count: 0,
            sum_ttf: 0,
        }
    }
}

/// The terms and positions of `shingle_for(shingle, an.analyze(text))`. The standard tokenizer with at most a
/// lowercase filter (the default analyzer) does not build the tokens: the terms go to `f` from one buffer.
/// Gives how far the text moves the next value of the field ([`crate::analysis::Analyzer::moves_on`]).
fn for_each_term(an: &crate::analysis::Analyzer, shingle: u8, text: &str, f: &mut dyn FnMut(&str, u32)) -> u32 {
    if let (0, true, crate::analysis::Tokenizer::Standard { max_len }) = (shingle, an.streams(), &an.tokenizer) {
        let lower = !an.filters.is_empty();
        let mut buf = String::new();
        let mut moves_on = u32::from(an.old);
        crate::uax29::scan(text, *max_len, |start, end, pos| {
            moves_on = pos + 1;
            let t = &text[start..end];
            if !lower {
                return f(t, pos);
            }
            buf.clear();
            if t.is_ascii() {
                buf.push_str(t);
                buf.make_ascii_lowercase();
            } else {
                buf.push_str(&crate::analysis::lower(t));
            }
            // (the lowercase filter drops empty terms)
            if !buf.is_empty() {
                f(&buf, pos);
            }
        });
        return moves_on;
    }
    an.analyze_stored(text, |toks| match toks {
        Some(toks) => {
            shingles(shingle, &toks, |term, first, _| f(term, first.pos));
            an.moves_on(text, &toks)
        }
        // (a text that was there before the field, which Elasticsearch does not index at all, or that came with more
        // memory than there is now)
        None => {
            rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "a text is left out of the index: its analyzer makes too much of it"; analyzer = an.name.as_str(), text_bytes = text.len() as u64);
            u32::from(an.old)
        }
    })
}

/// The postings of the rows of a range as they come.
struct Collected {
    slots: TermMap<u32>,
    accs: Vec<Acc>,
    /// the slots of the row's terms
    touched: Vec<u32>,
    /// bytes, about
    made: usize,
}

impl Collected {
    fn new() -> Collected {
        Collected {
            slots: TermMap::default(),
            accs: Vec::new(),
            touched: Vec::new(),
            made: 0,
        }
    }

    #[inline]
    /// Whether the term is new in the row.
    fn add(&mut self, row: u32, term: &str, pos: u32) -> bool {
        let slot = match self.slots.get(term) {
            Some(&s) => s,
            None => {
                let s = self.accs.len() as u32;
                self.made += term.len() + 160;
                self.slots.insert(term.to_string(), s);
                self.accs.push(Acc::new());
                s
            }
        };
        let acc = &mut self.accs[slot as usize];
        let new = acc.docs.last() != Some(&row);
        if new {
            acc.docs.push(row);
            acc.freqs.push(0);
            self.made += 12;
            self.touched.push(slot);
        }
        acc.positions.push(pos);
        self.made += 4;
        if let Some(f) = acc.freqs.last_mut() {
            *f += 1;
        }
        new
    }

    /// The row at hand is complete, or goes on in another run.
    fn end_row(&mut self) {
        for &s in &self.touched {
            let acc = &mut self.accs[s as usize];
            acc.pos_start.push(acc.positions.len() as u32);
            acc.sort_last();
        }
        self.touched.clear();
    }

    /// All terms with their postings.
    fn take(&mut self) -> impl Iterator<Item = (String, Acc)> + '_ {
        self.made = 0;
        let mut accs = std::mem::take(&mut self.accs);
        self.slots
            .drain()
            .map(move |(t, s)| (t, std::mem::replace(&mut accs[s as usize], Acc::empty())))
    }
}

/// Analyses rows `a..b` (their values come from `get`, which is asked for each once). Each distinct term of the range
/// gets a slot once; a row adds its positions to the slots of its terms.
///
/// An analyzer may make far more than the text, and one row may be a book: whenever the postings take more than `room`
/// bytes, also in the middle of a row, they go to `spill`, which writes them as a run.
#[allow(clippy::too_many_arguments)]
fn analyze_range(
    an: &crate::analysis::Analyzer,
    shingle: u8,
    freqs: bool,
    gap: u32,
    a: u32,
    b: u32,
    room: usize,
    get: &(dyn Fn(u32) -> EsResult<Option<Vec<Arc<str>>>> + Sync),
    spill: &(dyn Fn(usize, Vec<(String, Acc)>) -> EsResult<String> + Sync),
) -> EsResult<Part> {
    let mut part = Part::new();
    let mut held = Collected::new();
    let mut failed: Option<EsError> = None;
    // the terms of the row at hand that are in runs already, where their number is the length
    let mut had: std::collections::HashSet<String> = Default::default();
    for row in a..b {
        let Some(values) = get(row)? else { continue };
        had.clear();
        part.present.push(row);
        let mut base = 0u32;
        let mut len = 0u32;
        let mut ttf = 0u64;
        for v in &values {
            let mut prev_pos: Option<u32> = None;
            let moves_on = for_each_term(an, shingle, v, &mut |term: &str, pos: u32| {
                if failed.is_some() {
                    return;
                }
                // overlapping tokens (same position) do not count towards length (discountOverlaps)
                let longer = prev_pos != Some(pos);
                prev_pos = Some(pos);
                let new = held.add(row, term, base.saturating_add(pos));
                // (without frequencies a document is as long as it has distinct terms)
                len += u32::from(if freqs { longer } else { new && !had.contains(term) });
                ttf += 1;
                if held.made > room && failed.is_none() {
                    held.end_row();
                    let list: Vec<(String, Acc)> = held.take().collect();
                    if !freqs {
                        let of_row = list.iter().filter(|(_, a)| a.docs.last() == Some(&row));
                        had.extend(of_row.map(|(t, _)| t.clone()));
                    }
                    match spill(part.runs.len(), list) {
                        Ok(run) => part.runs.push(run),
                        Err(e) => failed = Some(e),
                    }
                }
            });
            if let Some(e) = failed.take() {
                return Err(e);
            }
            base = base.saturating_add(moves_on).saturating_add(gap);
        }
        if ttf == 0 {
            continue;
        }
        part.doc_count += 1;
        part.sum_ttf += ttf;
        part.norms.push((row, int_to_byte4(len)));
        held.end_row();
    }
    for (t, acc) in held.take() {
        part.maps[part_of(&t)].push((t, acc));
    }
    Ok(part)
}

/// Rows analysed at a time (their text is in memory together).
const WINDOW_ROWS: u32 = 2048;

fn wr_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

/// Writes postings, sorted by term, as the run file `p`.
fn write_run(storage: &dyn rdb_format::storage::Storage, p: String, list: Vec<(String, Acc)>) -> EsResult<String> {
    // (a run is read back by the same build and deleted)
    let mut w = storage.create_scratch(&p)?;
    let mut buf = Vec::with_capacity(1 << 20);
    for (t, acc) in list {
        wr_u32(&mut buf, t.len() as u32);
        buf.extend_from_slice(t.as_bytes());
        wr_u32(&mut buf, acc.docs.len() as u32);
        for d in &acc.docs {
            wr_u32(&mut buf, *d);
        }
        for f in &acc.freqs {
            wr_u32(&mut buf, *f);
        }
        wr_u32(&mut buf, acc.positions.len() as u32);
        for x in &acc.positions {
            wr_u32(&mut buf, *x);
        }
        if buf.len() >= 1 << 20 {
            w.write_all(&buf)?;
            buf.clear();
        }
    }
    w.write_all(&buf)?;
    w.finish()?;
    Ok(p)
}

/// Sequential reader of a run file.
struct Run<'a> {
    storage: &'a dyn rdb_format::storage::Storage,
    path: String,
    size: u64,
    off: u64,
    buf: Vec<u8>,
    at: usize,
    /// bytes read at a time
    piece: usize,
}

impl<'a> Run<'a> {
    fn open(storage: &'a dyn rdb_format::storage::Storage, path: String, piece: usize) -> EsResult<Run<'a>> {
        let size = storage.size(&path)?;
        Ok(Run {
            storage,
            path,
            size,
            off: 0,
            buf: Vec::new(),
            at: 0,
            piece,
        })
    }
    fn take(&mut self, n: usize) -> EsResult<&[u8]> {
        if self.buf.len() - self.at < n {
            let mut rest = self.buf.split_off(self.at);
            let want = (n - rest.len()).max(self.piece).min((self.size - self.off) as usize);
            if rest.len() + want < n {
                return Err(crate::error::EsError::new(
                    500,
                    "exception",
                    format!("{}: truncated run", self.path),
                ));
            }
            rest.extend_from_slice(&self.storage.read_at(&self.path, self.off, want)?);
            self.off += want as u64;
            self.buf = rest;
            self.at = 0;
        }
        let s = &self.buf[self.at..self.at + n];
        self.at += n;
        Ok(s)
    }
    fn u32s(&mut self, n: usize) -> EsResult<Vec<u32>> {
        let b = self.take(n * 4)?;
        Ok(b.chunks_exact(4)
            .map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]]))
            .collect())
    }
    /// The next term; its postings are read by [`Run::postings`].
    fn term(&mut self) -> EsResult<Option<Vec<u8>>> {
        if self.off >= self.size && self.at >= self.buf.len() {
            return Ok(None);
        }
        let tl = self.u32s(1)?[0] as usize;
        Ok(Some(self.take(tl)?.to_vec()))
    }
    fn postings(&mut self) -> EsResult<Acc> {
        let n = self.u32s(1)?[0] as usize;
        let docs = self.u32s(n)?;
        let freqs = self.u32s(n)?;
        let np = self.u32s(1)?[0] as usize;
        let positions = self.u32s(np)?;
        let mut pos_start = Vec::with_capacity(n + 1);
        pos_start.push(0u32);
        let mut c = 0u32;
        for f in &freqs {
            c += f;
            pos_start.push(c);
        }
        Ok(Acc {
            docs,
            freqs,
            pos_start,
            positions,
        })
    }
}

impl TextField {
    /// Builds the index of a field of `rows` rows straight into the index file at `path`, with bounded
    /// memory: rows are analysed a window at a time (in parallel), the postings are written out as sorted runs
    /// whenever they grow past `memgov::Sizes::text_run` (128 MB, less with little memory), and the runs are
    /// merged term by term into the file. Only the term
    /// dictionary and the per-row norms stay in memory. (Building a whole shard's index in memory took many
    /// gigabytes on large text corpora.)
    pub fn build_to(
        f: &FieldDef,
        reg: &Registry,
        rows: u32,
        get: &(dyn Fn(u32) -> EsResult<Option<Vec<Arc<str>>>> + Sync),
        storage: &rdb_common::sync::Arc<dyn rdb_format::storage::Storage>,
        path: &str,
    ) -> EsResult<()> {
        Self::build_to_with(
            f,
            reg,
            rows,
            get,
            storage,
            path,
            crate::memgov::sizes().text_run,
            WINDOW_ROWS,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build_to_with(
        f: &FieldDef,
        reg: &Registry,
        rows: u32,
        get: &(dyn Fn(u32) -> EsResult<Option<Vec<Arc<str>>>> + Sync),
        storage: &rdb_common::sync::Arc<dyn rdb_format::storage::Storage>,
        path: &str,
        run_bytes: usize,
        window: u32,
    ) -> EsResult<()> {
        let mut b = Build::new(f, reg, rows, storage, path.to_string(), run_bytes)?;
        let mut a = 0u32;
        while a < rows {
            let to = rows.min(a + window);
            b.add(a, to, get)?;
            // (after the last window a run would not lower the peak, which is already held: the postings in
            // memory go to the file as they are, unless earlier runs have to be merged with them)
            if b.held > run_bytes && to < rows {
                b.spill()?;
            }
            a = to;
        }
        b.finish()
    }
}

/// The index of a field being built from its rows in order ([`TextField::build_to`]).
struct Build<'a> {
    f: &'a FieldDef,
    an: rdb_common::sync::Arc<crate::analysis::Analyzer>,
    gap: u32,
    storage: &'a rdb_common::sync::Arc<dyn rdb_format::storage::Storage>,
    path: String,
    /// bytes of postings one thread collects before it writes them out
    room: usize,
    st: Stats,
    maps: Vec<TermMap<Acc>>,
    /// bytes of the postings in `maps`
    held: usize,
    /// the runs in row order
    runs: Vec<String>,
    /// every run file of the build, also of one that fails
    written: rdb_common::sync::Mutex<Vec<String>>,
}

impl Drop for Build<'_> {
    fn drop(&mut self) {
        for r in self.written.get_mut().unwrap_or_else(|p| p.into_inner()).drain(..) {
            let _ = self.storage.delete(&r);
        }
    }
}

impl<'a> Build<'a> {
    fn new(
        f: &'a FieldDef,
        reg: &Registry,
        rows: u32,
        storage: &'a rdb_common::sync::Arc<dyn rdb_format::storage::Storage>,
        path: String,
        run_bytes: usize,
    ) -> EsResult<Build<'a>> {
        Ok(Build {
            f,
            an: analyzer_of(f, reg)?,
            gap: reg.gap(f),
            storage,
            path,
            room: run_bytes.saturating_mul(2) / rayon::current_num_threads().max(1),
            st: Stats::new(rows as usize),
            maps: new_maps(),
            held: 0,
            runs: Vec::new(),
            written: Default::default(),
        })
    }

    fn write(&self, name: String, list: Vec<(String, Acc)>) -> EsResult<String> {
        let p = format!("{}.{name}.tmp", self.path);
        self.written.lock().unwrap_or_else(|p| p.into_inner()).push(p.clone());
        write_run(&**self.storage, p, list)
    }

    /// The postings in memory become a run.
    fn spill(&mut self) -> EsResult<()> {
        let list = sorted_terms(&mut self.maps);
        let run = self.write(format!("r{}", self.runs.len()), list)?;
        self.runs.push(run);
        self.held = 0;
        Ok(())
    }

    /// The rows `a..b`, which follow those before.
    fn add(&mut self, a: u32, b: u32, get: &(dyn Fn(u32) -> EsResult<Option<Vec<Arc<str>>>> + Sync)) -> EsResult<()> {
        use rayon::prelude::*;
        let threads = rayon::current_num_threads().max(1) as u32;
        let step = (b - a).div_ceil(threads).max(1);
        let ranges: Vec<(u32, u32)> = (a..b).step_by(step as usize).map(|x| (x, (x + step).min(b))).collect();
        let freqs = Rule::of(self.f).freqs;
        let this = &*self;
        let parts: Vec<Part> = ranges
            .par_iter()
            .map(|&(x, y)| {
                // (sorted on this thread: a wait for others here would start more ranges on top of this one)
                let spill = |k: usize, mut list: Vec<(String, Acc)>| {
                    list.sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
                    this.write(format!("r{x}-{k}"), list)
                };
                analyze_range(&this.an, this.f.shingle, freqs, this.gap, x, y, this.room, get, &spill)
            })
            .collect::<EsResult<_>>()?;
        let mut parts = parts.into_iter().peekable();
        while parts.peek().is_some() {
            // the partitions side by side, each taking the parts in row order; the runs of a part come before
            // its other rows and after all earlier ones
            let mut by_part: Vec<Vec<Vec<(String, Acc)>>> = (0..PARTS).map(|_| Vec::new()).collect();
            if let Some(p) = parts.peek_mut().filter(|p| !p.runs.is_empty()) {
                if self.maps.iter().any(|m| !m.is_empty()) {
                    self.spill()?;
                }
                self.runs.append(&mut p.runs);
            }
            while let Some(mut part) = parts.next_if(|p| p.runs.is_empty()) {
                self.st.add(&part);
                for (p, m) in part.maps.drain(..).enumerate() {
                    by_part[p].push(m);
                }
            }
            self.held += self
                .maps
                .par_iter_mut()
                .zip(by_part)
                .map(|(map, srcs)| {
                    let mut h = 0;
                    for src in srcs {
                        for (t, acc) in src {
                            h += join(map, t, acc);
                        }
                    }
                    h
                })
                .sum::<usize>();
        }
        Ok(())
    }

    /// Writes the index file.
    fn finish(mut self) -> EsResult<()> {
        if !self.runs.is_empty() && self.maps.iter().any(|m| !m.is_empty()) {
            self.spill()?;
        }
        let st = std::mem::replace(&mut self.st, Stats::new(0));
        let maps = std::mem::take(&mut self.maps);
        write_index(self.storage, &self.path, self.an.approximate, st, maps, &self.runs)
    }
}

/// The values of a row in some fields: the number of the field, and its values.
type RowVals = Vec<(u32, Vec<Arc<str>>)>;

/// The values of several text fields in documents, each read once for all of them.
struct RowPicker<'a> {
    child: Option<&'a crate::index::ChildOf>,
    fields: &'a [FieldDef],
    picker: Option<TextPicker>,
}

impl<'a> RowPicker<'a> {
    fn new(child: Option<&'a crate::index::ChildOf>, fields: &'a [FieldDef]) -> RowPicker<'a> {
        RowPicker {
            child,
            fields,
            picker: TextPicker::new(child, fields),
        }
    }

    fn of(&self, src: &[u8]) -> EsResult<RowVals> {
        let there = |vals: Vec<Option<Vec<Arc<str>>>>| -> RowVals {
            let n = vals.iter().flatten().count();
            let mut out = Vec::with_capacity(n);
            out.extend(vals.into_iter().zip(0u32..).filter_map(|(v, k)| Some((k, v?))));
            out
        };
        if let Some(vals) = self.picker.as_ref().and_then(|p| p.pick(src)) {
            return Ok(there(vals));
        }
        let v: serde_json::Value =
            crate::jsonin::from_slice(src).map_err(|e| crate::error::EsError::new(500, "exception", e.to_string()))?;
        let mut one: HashMap<Arc<str>, ()> = HashMap::new();
        let vals = self
            .fields
            .iter()
            .map(|f| {
                let mut values = crate::index::text_values_in(self.child, f, &v);
                for t in values.iter_mut().flatten() {
                    match one.get_key_value(t) {
                        Some((had, _)) => *t = had.clone(),
                        None => {
                            one.insert(t.clone(), ());
                        }
                    }
                }
                values
            })
            .collect();
        Ok(there(vals))
    }
}

/// Builds the indexes of several fields of a segment from its sources into files of these names, many fields in one
/// walk over the rows: a document is read and parsed once for them, not once for each.
pub(crate) fn build_fields(
    child: Option<&crate::index::ChildOf>,
    fields: &[FieldDef],
    reg: &Registry,
    rows: u32,
    source: &(dyn Fn(u32) -> EsResult<Arc<[u8]>> + Sync),
    storage: &rdb_common::sync::Arc<dyn rdb_format::storage::Storage>,
    path: &(dyn Fn(&FieldDef) -> String + Sync),
) -> EsResult<()> {
    use rayon::prelude::*;
    /// Rows whose values are taken before it is looked how many bytes they are.
    const STEP: u32 = 256;
    let run_bytes = crate::memgov::sizes().text_run;
    // (each field has a byte per row all the time, and its postings share the memory of one)
    let most = (run_bytes / 2 / (rows as usize).max(1)).clamp(1, 256);
    for fields in fields.chunks(most) {
        let picker = RowPicker::new(child, fields);
        let mut builds = Vec::with_capacity(fields.len());
        for f in fields {
            builds.push(Build::new(f, reg, rows, storage, path(f), run_bytes)?);
        }
        let mut a = 0u32;
        while a < rows {
            // the values of the next rows by field
            let mut of: Vec<Vec<(u32, rdb_common::sync::Mutex<Vec<Arc<str>>>)>> = vec_of(fields.len());
            let (mut to, mut bytes) = (a, 0usize);
            while to < rows && to - a < WINDOW_ROWS && bytes < run_bytes / 4 {
                let end = rows.min(to + STEP);
                let picked: Vec<RowVals> = (to..end)
                    .into_par_iter()
                    .map(|r| picker.of(&source(r)?))
                    .collect::<EsResult<_>>()?;
                for (r, vals) in (to..end).zip(picked) {
                    for (k, v) in vals {
                        bytes += v.iter().map(|t| t.len()).sum::<usize>();
                        of[k as usize].push((r, v.into()));
                    }
                }
                to = end;
            }
            for (b, vals) in builds.iter_mut().zip(of) {
                if vals.is_empty() {
                    continue;
                }
                // (each row is asked for once)
                let get = |r: u32| -> EsResult<Option<Vec<Arc<str>>>> {
                    let Ok(i) = vals.binary_search_by_key(&r, |v| v.0) else {
                        return Ok(None);
                    };
                    Ok(Some(std::mem::take(
                        &mut *vals[i].1.lock().unwrap_or_else(|p| p.into_inner()),
                    )))
                };
                b.add(a, to, &get)?;
            }
            a = to;
            // the largest become runs until the rest fits
            while a < rows && builds.iter().map(|b| b.held).sum::<usize>() > run_bytes {
                let Some(b) = builds.iter_mut().max_by_key(|b| b.held) else {
                    break;
                };
                b.spill()?;
            }
        }
        for b in builds {
            b.finish()?;
        }
    }
    Ok(())
}

fn vec_of<T>(n: usize) -> Vec<Vec<T>> {
    (0..n).map(|_| Vec::new()).collect()
}

/// Writes the index file from the postings in memory (`map`) or, when there are runs, by merging the runs.
fn write_index(
    storage: &rdb_common::sync::Arc<dyn rdb_format::storage::Storage>,
    path: &str,
    approximate: bool,
    st: Stats,
    mut maps: Vec<TermMap<Acc>>,
    runs: &[String],
) -> EsResult<()> {
    let mut w = TextWriter::create(&**storage, path, &st.norms, &st.present, approximate)?;
    let mut pb: Vec<u8> = Vec::new();
    let mut add = |w: &mut TextWriter<'_>, acc: &Acc| -> EsResult<()> {
        for (i, &d) in acc.docs.iter().enumerate() {
            pb.clear();
            encode_positions(
                &acc.positions[acc.pos_start[i] as usize..acc.pos_start[i + 1] as usize],
                &mut pb,
            );
            w.add_doc(d, acc.freqs[i], &pb)?;
        }
        Ok(())
    };
    if runs.is_empty() {
        let list = sorted_terms(&mut maps);
        drop(maps);
        // (each term's postings are freed once written)
        for (t, acc) in list {
            w.start_term(t.as_bytes());
            add(&mut w, &acc)?;
            w.finish_term()?;
        }
    } else {
        use std::cmp::Reverse;
        let mut readers: Vec<Run> = runs
            .iter()
            // (all of them are read side by side)
            .map(|p| {
                Run::open(
                    &**storage,
                    p.clone(),
                    ((64 << 20) / runs.len()).clamp(64 << 10, 1 << 20),
                )
            })
            .collect::<EsResult<_>>()?;
        // the next term of every run; the heap orders them by (term bytes, run), so the postings of a term are written
        // in run (= row) order. They are read one run at a time: a word of every row is more than a run holds
        let mut heap: std::collections::BinaryHeap<Reverse<(Vec<u8>, usize)>> = Default::default();
        for (i, r) in readers.iter_mut().enumerate() {
            heap.extend(r.term()?.map(|t| Reverse((t, i))));
        }
        while let Some(Reverse((t, i))) = heap.pop() {
            w.start_term(&t);
            // (the last row may go on in the next run)
            let mut last = Acc::new();
            let mut run = Some(i);
            while let Some(i) = run {
                let mut acc = readers[i].postings()?;
                heap.extend(readers[i].term()?.map(|t| Reverse((t, i))));
                if !last.docs.is_empty() {
                    last.append(acc);
                    acc = last;
                }
                last = acc.split_last();
                add(&mut w, &acc)?;
                let same = heap.peek().is_some_and(|Reverse((x, _))| *x == t);
                run = if same {
                    heap.pop().map(|Reverse((_, j))| j)
                } else {
                    None
                };
            }
            add(&mut w, &last)?;
            w.finish_term()?;
        }
    }
    w.finish(st.doc_count, st.sum_ttf)
}

/// The text fields whose rows a segment or table of nested objects (`scope`: its path) holds.
fn fields_in_scope(index: &crate::index::Index, scope: Option<&str>) -> Vec<FieldDef> {
    let mut v: Vec<FieldDef> = index
        .mapping()
        .fields
        .values()
        .filter(|f| f.ty.is_text() && f.in_scope(scope))
        .cloned()
        .collect();
    v.sort_by_key(|f| f.col);
    v
}

/// (A text that goes to several fields is one string for all of them: `copy_to` and sub-fields may be hundreds.)
///
/// The values of the text fields of a build taken from `_source` without parsing all of it into a
/// `serde_json::Value`: the keys on the way to a field's path are followed, everything else is skipped unparsed,
/// and the value at a path is parsed and taken as `text_values_in` takes it. Equal to `text_values_in` for every
/// document `pick` answers; a document with a key that holds a dot, or with a key on the way to a field twice in
/// one object (`text_values_in` sees the last one, as `serde_json::Value` keeps it), is left to `text_values_in`
/// (`pick` returns `None`), as is a set of fields where one path lies inside another.
pub(crate) struct TextPicker {
    /// the keys on the way to a path, and the paths: full dotted path -> (slot, the end of a wanted path)
    nodes: HashMap<String, (usize, Option<usize>)>,
    /// distinct wanted paths
    paths: usize,
    /// per field: the wanted paths it takes its values from, in the order `text_values_in` takes them (its own
    /// path, then its `copy_to` sources); `None` for a path outside the scope of a nested table
    fields: Vec<Vec<Option<usize>>>,
}

impl TextPicker {
    pub(crate) fn new(child: Option<&crate::index::ChildOf>, fields: &[FieldDef]) -> Option<TextPicker> {
        // (what is not the value itself is made by `text_values_in`)
        if fields.iter().any(|f| f.given != crate::mapping::Given::Value) {
            return None;
        }
        let mut wanted: Vec<String> = Vec::new();
        let mut slots: HashMap<&str, usize> = HashMap::new();
        let mut per_field = Vec::with_capacity(fields.len());
        for f in fields {
            let mut v = Vec::new();
            for p in std::iter::once(&f.source_path).chain(&f.copy_from) {
                let p = match child {
                    None => Some(p.as_str()),
                    Some(c) => p.strip_prefix(c.path.as_str()).and_then(|p| p.strip_prefix('.')),
                };
                v.push(p.map(|p| {
                    *slots.entry(p).or_insert_with(|| {
                        wanted.push(p.to_string());
                        wanted.len() - 1
                    })
                }));
            }
            per_field.push(v);
        }
        let mut nodes: HashMap<String, (usize, Option<usize>)> = HashMap::new();
        for p in &wanted {
            // (an empty key or path part: left to `text_values_in`)
            if p.is_empty() || p.split('.').any(|s| s.is_empty()) {
                return None;
            }
            let mut at = 0;
            while let Some(d) = p[at..].find('.') {
                let pre = &p[..at + d];
                let next = nodes.len();
                nodes.entry(pre.to_string()).or_insert((next, None));
                at += d + 1;
            }
        }
        for (i, p) in wanted.iter().enumerate() {
            if nodes.contains_key(p.as_str()) {
                // a path on the way to another one
                return None;
            }
            let next = nodes.len();
            nodes.insert(p.clone(), (next, Some(i)));
        }
        Some(TextPicker {
            nodes,
            paths: wanted.len(),
            fields: per_field,
        })
    }

    /// The values of the fields in `src`, as `text_values_in` gives them for each; `None`: not answered here.
    pub(crate) fn pick(&self, src: &[u8]) -> Option<Vec<Option<Vec<Arc<str>>>>> {
        use serde::de::DeserializeSeed;
        let mut vals: Vec<Vec<Arc<str>>> = (0..self.paths).map(|_| Vec::new()).collect();
        let src = crate::jsonin::whole_zeros(src);
        let mut de = crate::jsonin::reader(&src);
        let mut path = String::new();
        let seed = PickSeed {
            p: self,
            path: &mut path,
            vals: &mut vals,
            object_only: true,
        };
        seed.deserialize(&mut de).ok()?;
        de.end().ok()?;
        let mut taken: Vec<Option<Vec<Arc<str>>>> = vals.into_iter().map(|v| (!v.is_empty()).then_some(v)).collect();
        // a path several fields take from goes to the last of them as it is, cloned for the others
        let mut uses = vec![0usize; self.paths];
        for f in &self.fields {
            for i in f.iter().flatten() {
                uses[*i] += 1;
            }
        }
        let mut out = Vec::with_capacity(self.fields.len());
        for f in &self.fields {
            let mut values: Option<Vec<Arc<str>>> = None;
            for (k, i) in f.iter().enumerate() {
                let Some(i) = *i else { continue };
                uses[i] -= 1;
                let more = if uses[i] == 0 {
                    taken[i].take()
                } else {
                    taken[i].clone()
                };
                let Some(more) = more else { continue };
                if k == 0 {
                    values = Some(more);
                } else {
                    values.get_or_insert_with(Vec::new).extend(more);
                }
            }
            out.push(values);
        }
        Some(out)
    }
}

/// The value at a path, taken as `collect_path` takes the value it reaches (strings and other scalars, arrays
/// flattened; objects and nulls give nothing).
fn take_values(v: serde_json::Value, out: &mut Vec<Arc<str>>) {
    use serde_json::Value as J;
    match v {
        J::Null | J::Object(_) => {}
        J::String(s) => out.push(s.into()),
        J::Array(a) => {
            for x in a {
                take_values(x, out);
            }
        }
        other => out.push(other.to_string().into()),
    }
}

/// The value under `path` (empty: the document): an object's keys on the way to a wanted path are followed,
/// arrays on the way are walked, anything else is skipped.
struct PickSeed<'a> {
    p: &'a TextPicker,
    path: &'a mut String,
    vals: &'a mut Vec<Vec<Arc<str>>>,
    /// the document itself: only an object is answered here
    object_only: bool,
}

/// Why a document is left to `text_values_in`.
const NOT_HERE: &str = "left to text_values_in";

impl<'de> serde::de::DeserializeSeed<'de> for PickSeed<'_> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> serde::de::Visitor<'de> for PickSeed<'_> {
    type Value = ();
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut m: A) -> Result<(), A::Error> {
        use serde::de::Error;
        let base = self.path.len();
        // slots of the keys met in this object (a key twice: left to `text_values_in`)
        let mut seen: rustc_hash::FxHashSet<usize> = Default::default();
        while let Some(key) = m.next_key_seed(KeySeed)? {
            let key: &str = &key;
            if key.contains('.') || key.is_empty() {
                return Err(A::Error::custom(NOT_HERE));
            }
            if base > 0 {
                self.path.push('.');
            }
            self.path.push_str(key);
            let node = self.p.nodes.get(self.path.as_str()).copied();
            match node {
                None => {
                    m.next_value::<serde::de::IgnoredAny>()?;
                }
                Some((slot, end)) => {
                    if !seen.insert(slot) {
                        return Err(A::Error::custom(NOT_HERE));
                    }
                    match end {
                        Some(i) => {
                            let v: serde_json::Value = m.next_value()?;
                            take_values(v, &mut self.vals[i]);
                        }
                        None => m.next_value_seed(PickSeed {
                            p: self.p,
                            path: &mut *self.path,
                            vals: &mut *self.vals,
                            object_only: false,
                        })?,
                    }
                }
            }
            self.path.truncate(base);
        }
        Ok(())
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut s: A) -> Result<(), A::Error> {
        use serde::de::Error;
        if self.object_only {
            return Err(A::Error::custom(NOT_HERE));
        }
        while s
            .next_element_seed(PickSeed {
                p: self.p,
                path: &mut *self.path,
                vals: &mut *self.vals,
                object_only: false,
            })?
            .is_some()
        {}
        Ok(())
    }

    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<(), E> {
        self.scalar()
    }
    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<(), E> {
        self.scalar()
    }
    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<(), E> {
        self.scalar()
    }
    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<(), E> {
        self.scalar()
    }
    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<(), E> {
        self.scalar()
    }
    fn visit_unit<E: serde::de::Error>(self) -> Result<(), E> {
        self.scalar()
    }
}

impl PickSeed<'_> {
    /// A scalar on the way to a path: nothing (the document itself must be an object).
    fn scalar<E: serde::de::Error>(self) -> Result<(), E> {
        if self.object_only {
            return Err(E::custom(NOT_HERE));
        }
        Ok(())
    }
}

/// An object key, borrowed from the input when it has no escapes.
struct KeySeed;

impl<'de> serde::de::DeserializeSeed<'de> for KeySeed {
    type Value = std::borrow::Cow<'de, str>;
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_str(self)
    }
}

impl<'de> serde::de::Visitor<'de> for KeySeed {
    type Value = std::borrow::Cow<'de, str>;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a key")
    }
    fn visit_borrowed_str<E: serde::de::Error>(self, v: &'de str) -> Result<Self::Value, E> {
        Ok(std::borrow::Cow::Borrowed(v))
    }
    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
        Ok(std::borrow::Cow::Owned(v.to_string()))
    }
    fn visit_string<E: serde::de::Error>(self, v: String) -> Result<Self::Value, E> {
        Ok(std::borrow::Cow::Owned(v))
    }
}

/// Plan task 6.2: the text indexes of a new segment, built at flush from the documents of the batch (each
/// `_source` parsed once for all fields; values taken as the build from `_source` takes them, so the files
/// equal what a later build from the stored `_source` would write).
pub(crate) fn build_at_flush(cx: &crate::segparts::BuildCx<'_>) -> EsResult<()> {
    use rayon::prelude::*;
    let scope = cx.child.map(|c| c.path.as_str());
    let fields = fields_in_scope(cx.index, scope);
    if fields.is_empty() {
        return Ok(());
    }
    let n = cx.rows as usize;
    // the values of a field with their rows, only of the rows that have some (small documents may be many, and so may
    // the fields), in chunks of `CHUNK` behind a lock each; the build takes each value once (no copy of the text), so it
    // is released as the rows are analysed
    const CHUNK: usize = 64;
    type Vals = Vec<Arc<str>>;
    type Chunk = (u32, rdb_common::sync::Mutex<Vec<(u32, Vals)>>);
    let picker = RowPicker::new(cx.child, &fields);
    let rows: Vec<RowVals> = (0..n)
        .into_par_iter()
        .with_min_len(256)
        .map(|r| picker.of(&cx.docs[cx.order[r]].source))
        .collect::<EsResult<_>>()?;
    let mut values: Vec<Vec<Chunk>> = fields.iter().map(|_| Vec::new()).collect();
    for (row, r) in rows.into_iter().zip(0u32..) {
        for (k, v) in row {
            let of = &mut values[k as usize];
            let full = |c: &mut Chunk| c.1.get_mut().unwrap_or_else(|p| p.into_inner()).len() == CHUNK;
            if of.last_mut().is_none_or(full) {
                of.push((r, Default::default()));
            }
            if let Some((_, c)) = of.last_mut() {
                c.get_mut().unwrap_or_else(|p| p.into_inner()).push((r, v));
            }
        }
    }
    // the fields side by side: the merge of a window's parts into one term map is sequential per field
    fields
        .par_iter()
        .enumerate()
        .map(|(k, f)| -> EsResult<()> {
            let path = cx.file(&format!("tx{}c", f.col));
            // (`build_to` asks for every row once)
            let get = |r: u32| -> EsResult<Option<Vec<Arc<str>>>> {
                let at = values[k].partition_point(|c| c.0 <= r);
                let Some((_, chunk)) = at.checked_sub(1).map(|i| &values[k][i]) else {
                    return Ok(None);
                };
                let mut c = chunk.lock().unwrap_or_else(|p| p.into_inner());
                let i = c.binary_search_by_key(&r, |v| v.0).ok();
                Ok(i.map(|i| std::mem::take(&mut c[i].1)))
            };
            TextField::build_to(f, &cx.index.analyzers, cx.rows, &get, cx.storage, &path)
        })
        .collect::<EsResult<Vec<()>>>()?;
    Ok(())
}

/// Plan task 6.3: the text indexes of a merged segment from the sources' indexes, when the merge keeps row
/// order (no index sort) and every source has its index in the current format; a field left out is built
/// from `_source` by the rebuild after the merge (`TextPart::rebuild`).
pub(crate) fn merge_indexes(cx: &crate::segparts::MergeCx<'_>) -> EsResult<()> {
    use rayon::prelude::*;
    let rm = cx.row_map();
    if !rm.monotone() || cx.sources.is_empty() {
        return Ok(());
    }
    let scope = cx.child.map(|c| c.path.as_str());
    let fields = fields_in_scope(cx.index, scope);
    let merge_one = |f: &FieldDef| -> EsResult<()> {
        let mut srcs = Vec::with_capacity(cx.sources.len());
        for st in cx.sources {
            let p = st.seg.text_path(f.col);
            if cx.storage.size(&p).is_err() {
                return Ok(());
            }
            match TextFile::open(&**cx.storage, &p) {
                Ok(Some(t)) if t.rows == st.seg.rows => srcs.push(t),
                _ => return Ok(()),
            }
        }
        let approximate = analyzer_of(f, &cx.index.analyzers)?.approximate;
        merge_field(
            &**cx.storage,
            &cx.file(&format!("tx{}c", f.col)),
            &srcs,
            rm,
            approximate,
        )
    };
    // the fields side by side; with little memory a few at a time
    let at_once = crate::memgov::cols_at_once(fields.len(), rm.rows() as usize);
    for wave in fields.chunks(at_once.max(1)) {
        wave.par_iter().map(merge_one).collect::<EsResult<Vec<()>>>()?;
    }
    Ok(())
}

/// Merges the indexes of the sources of a monotone merge into `path`: per term (k-way over the
/// dictionaries) the sources' postings in source order with rows mapped, dropped rows left out, positions
/// copied as they are encoded; norms and `present` mapped; statistics recomputed.
fn merge_field(
    storage: &dyn rdb_format::storage::Storage,
    path: &str,
    srcs: &[TextFile],
    rm: &crate::segparts::RowMap,
    approximate: bool,
) -> EsResult<()> {
    let rows = rm.rows() as usize;
    let mut norms = vec![0u8; rows];
    let mut present = roaring::RoaringBitmap::new();
    let mut doc_count = 0u64;
    for (s, f) in srcs.iter().enumerate() {
        let map = rm.source(s);
        for (old, &nr) in map.iter().enumerate() {
            if nr != crate::segparts::RowMap::DROPPED {
                let v = f.norms()[old];
                norms[nr as usize] = v;
                doc_count += (v != 0) as u64;
            }
        }
        let kept = f.present()?.into_iter().filter_map(|old| {
            map.get(old as usize)
                .copied()
                .filter(|n| *n != crate::segparts::RowMap::DROPPED)
        });
        present.append(kept).map_err(|e| {
            crate::error::EsError::new(500, "exception", format!("{path}: merged rows out of order: {e}"))
        })?;
    }
    let mut w = TextWriter::create(storage, path, &norms, &present, approximate)?;
    let mut iters: Vec<crate::textfmt::TermIter<'_>> = srcs.iter().map(|f| f.all_terms()).collect();
    // the sources that still have terms; each step takes the smallest term and the sources that have it, in
    // source order (a merge has a few sources: a scan over them, no copy of every term into a heap)
    let mut live: Vec<usize> = Vec::with_capacity(iters.len());
    for (i, it) in iters.iter_mut().enumerate() {
        if it.next()? {
            live.push(i);
        }
    }
    let mut with: Vec<usize> = Vec::with_capacity(iters.len());
    while !live.is_empty() {
        with.clear();
        for &s in &live {
            match with.first() {
                None => with.push(s),
                Some(&m) => match iters[s].term().cmp(iters[m].term()) {
                    std::cmp::Ordering::Less => {
                        with.clear();
                        with.push(s);
                    }
                    std::cmp::Ordering::Equal => with.push(s),
                    std::cmp::Ordering::Greater => {}
                },
            }
        }
        w.start_term(iters[with[0]].term());
        for &s in &with {
            let map = rm.source(s);
            let mut c = srcs[s].postings(&iters[s].info())?;
            while c.doc() != crate::textfmt::NO_MORE {
                let nr = map
                    .get(c.doc() as usize)
                    .copied()
                    .unwrap_or(crate::segparts::RowMap::DROPPED);
                if nr != crate::segparts::RowMap::DROPPED {
                    let freq = c.freq();
                    let pos = c.raw_positions()?;
                    w.add_doc(nr, freq, pos)?;
                }
                c.next();
            }
            c.status()?;
        }
        w.finish_term()?;
        let mut ended = false;
        for &s in &with {
            if !iters[s].next()? {
                ended = true;
                // (a source at its end is marked by an index past the sources)
                if let Some(x) = live.iter_mut().find(|x| **x == s) {
                    *x = usize::MAX;
                }
            }
        }
        if ended {
            live.retain(|&s| s != usize::MAX);
        }
    }
    let sum_ttf = w.sum_ttf();
    w.finish(doc_count, sum_ttf)
}

/// Positions between the values of an array, where neither the field nor its analyzer says otherwise
/// (`position_increment_gap`).
pub(crate) const POSITION_GAP: u32 = 100;

/// The terms of a text index in dictionary order, packed into chunks of bytes and offsets (the layout of the
/// keyword dictionaries): a few bytes per term instead of a string each, and the bytes of a chunk lie together
/// for a search over many terms at once ([`crate::multiterm::TermMatcher::codes`]).
#[derive(Default)]
pub struct PackedTerms {
    chunks: Vec<rdb_common::sync::Arc<rdb_format::StrVec>>,
    /// the chunk being filled
    open: rdb_format::StrVec,
    n: usize,
}

impl PackedTerms {
    /// Terms per chunk.
    pub const CHUNK: usize = 1024;

    /// The given sorted terms, packed.
    #[cfg(test)]
    pub fn of(terms: &[String]) -> PackedTerms {
        let mut p = PackedTerms::default();
        terms.iter().for_each(|t| p.push(t));
        p.finish();
        p
    }

    /// Adds the next term in dictionary order.
    fn push(&mut self, t: &str) {
        self.open.push(t.as_bytes());
        self.n += 1;
        if self.open.len() == Self::CHUNK {
            self.seal();
        }
    }

    fn seal(&mut self) {
        let c = std::mem::take(&mut self.open);
        let (offsets, bytes) = c.arrow_buffers();
        self.chunks
            .push(rdb_common::sync::Arc::new(rdb_format::StrVec::from_parts(
                offsets.to_vec(),
                bytes.to_vec(),
            )));
    }

    fn finish(&mut self) {
        if !self.open.is_empty() {
            self.seal();
        }
        self.open = rdb_format::StrVec::default();
        self.chunks.shrink_to_fit();
    }

    /// The `i`-th term.
    #[inline]
    pub fn get(&self, i: usize) -> &str {
        let b = self.chunks[i / Self::CHUNK].get(i % Self::CHUNK);
        // SAFETY: every chunk holds terms pushed as `&str`
        unsafe { std::str::from_utf8_unchecked(b) }
    }

    pub fn iter(&self) -> impl Iterator<Item = &str> + '_ {
        (0..self.n).map(|i| self.get(i))
    }

    /// The numbers of the terms between two bounds (`true`: the bound is one of them).
    pub fn between(&self, lo: Option<&(String, bool)>, hi: Option<&(String, bool)>) -> std::ops::Range<usize> {
        let below = |bound: &str, or_it: bool| {
            crate::multiterm::run_by(self.n, |i| match self.get(i).cmp(bound) {
                std::cmp::Ordering::Equal => or_it,
                o => o.is_lt(),
            })
        };
        let from = lo.map_or(0, |(w, with)| below(w, !with));
        let to = hi.map_or(self.n, |(w, with)| below(w, *with));
        from..to.max(from)
    }

    /// The numbers of the terms a pattern matches, in order.
    pub fn matching(&self, m: &crate::multiterm::TermMatcher) -> Vec<u32> {
        let p = m.literal_prefix().as_bytes();
        let lo = crate::multiterm::run_by(self.n, |i| self.get(i).as_bytes() < p);
        let hi = lo + crate::multiterm::run_by(self.n - lo, |i| self.get(lo + i).as_bytes().starts_with(p));
        let mut out = Vec::new();
        let r = m.codes(
            lo as u32..hi as u32,
            Self::CHUNK,
            |c| Ok::<_, std::convert::Infallible>(self.chunks[c].clone()),
            |i| out.push(i),
        );
        match r {
            Ok(()) => out,
            Err(e) => match e {},
        }
    }

    fn heap_bytes(&self) -> usize {
        self.chunks.iter().map(|c| c.heap_bytes() + 64).sum::<usize>() + 64
    }
}

impl crate::multiterm::SortedTerms for PackedTerms {
    fn len(&self) -> usize {
        self.n
    }
    #[inline]
    fn get(&self, i: usize) -> &str {
        PackedTerms::get(self, i)
    }
}

impl TextField {
    /// Index memory estimate (cache weight): the presence bitmap and the postings decoded for legacy callers
    /// (the file itself is mapped). Postings decoded later are added to the weight as they come (see
    /// [`TextField::try_posting`]).
    pub fn bytes(&self) -> usize {
        let p: usize = self
            .postings
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .map(|p| p.bytes())
            .sum();
        p + self.present.serialized_size() + 256
    }

    /// Opens an index file (an error for a file of an older format, which the caller rebuilds).
    pub fn open(storage: rdb_common::sync::Arc<dyn rdb_format::storage::Storage>, path: &str) -> EsResult<TextField> {
        let file = TextFile::open(&*storage, path)?.ok_or_else(|| {
            crate::error::EsError::new(
                500,
                "corrupt_index_exception",
                format!("{path}: not a text index of this version"),
            )
        })?;
        let (map, off, len) = file.norms_view();
        Ok(TextField {
            sum_df: Default::default(),
            norms: Norms { map, off, len },
            doc_count: file.doc_count,
            sum_ttf: file.sum_ttf,
            present: file.present()?,
            file,
            postings: rdb_common::sync::Mutex::new(HashMap::new()),
            cache_key: rdb_common::sync::OnceLock::new(),
            usage: Default::default(),
        })
    }

    /// Notes that a search reads `kinds` of the field ([`crate::usage`]).
    #[inline]
    pub(crate) fn reads(&self, kinds: crate::usage::Kinds) {
        if let Some((u, col)) = self.usage.get() {
            u.read(*col, kinds);
        }
    }

    /// The dictionary entry of a term.
    pub fn term_info(&self, t: &str) -> EsResult<Option<TermInfo>> {
        self.reads(TERMS);
        self.file.find(t.as_bytes())
    }

    /// The dictionary entry of the term number `ord`.
    pub fn entry(&self, ord: u32) -> EsResult<crate::textfmt::TermInfo> {
        Ok(self.file.by_ord(ord)?.0)
    }

    /// A cursor over the postings of a term.
    pub fn postings(&self, ti: &TermInfo) -> EsResult<PostingsCursor<'_>> {
        self.reads(TERMS | POSTINGS | FREQS);
        self.file.postings(ti)
    }

    /// The sum of the document frequencies of all terms, from the dictionary (no postings are read).
    pub fn sum_df(&self) -> EsResult<u64> {
        if let Some(sum) = self.sum_df.get() {
            return Ok(*sum);
        }
        let mut sum = 0;
        let mut it = self.file.all_terms();
        while it.next()? {
            crate::util::paced(1);
            sum += u64::from(it.info().df);
        }
        Ok(*self.sum_df.get_or_init(|| sum))
    }

    /// The number of a term, if the dictionary has it.
    pub fn find(&self, t: &str) -> EsResult<Option<usize>> {
        Ok(self.term_info(t)?.map(|ti| ti.ord as usize))
    }

    /// All terms in dictionary order, for queries that look at the whole dictionary (fuzzy, wildcard, regexp,
    /// statistics). Read on first use and kept in the cache next to the index, under its own key, so the
    /// cache can drop it alone.
    pub fn terms(&self) -> EsResult<rdb_common::sync::Arc<PackedTerms>> {
        self.reads(TERMS);
        let read = || -> EsResult<(PackedTerms, usize)> {
            let mut out = PackedTerms::default();
            let mut it = self.file.all_terms();
            while it.next()? {
                crate::util::paced(1);
                crate::memgov::try_made(it.term().len() + 8, "<terms>")?;
                out.push(&String::from_utf8_lossy(it.term()));
            }
            out.finish();
            let w = out.heap_bytes();
            Ok((out, w))
        };
        match self.cache_key.get() {
            Some(k) => crate::index::STRUCTS.get_or_build((k.0, 12, k.2), read),
            None => read().map(|x| rdb_common::sync::Arc::new(x.0)),
        }
    }

    /// The characters of every one of `terms` ([`TextField::terms`]) as sets ([`crate::multiterm::letters`]), for fuzzy
    /// searches; built on first use and kept like the terms.
    pub fn letters(&self, terms: &PackedTerms) -> EsResult<rdb_common::sync::Arc<crate::multiterm::LetterSets>> {
        let build = || -> EsResult<(crate::multiterm::LetterSets, usize)> {
            crate::memgov::check_room(terms.n * 8, "<terms>")?;
            let sets = crate::multiterm::LetterSets::of(terms.iter(), terms.n);
            let w = sets.heap_bytes();
            Ok((sets, w))
        };
        match self.cache_key.get() {
            Some(k) => crate::index::STRUCTS.get_or_build((k.0, 18, k.2), build),
            None => build().map(|x| rdb_common::sync::Arc::new(x.0)),
        }
    }

    /// The whole postings list of a term, decoded (with the per-block score bounds).
    pub fn materialize(&self, ti: &TermInfo) -> EsResult<Postings> {
        let mut c = self.postings(ti)?;
        let n = ti.df as usize;
        let mut p = Postings {
            docs: Vec::with_capacity(n),
            freqs: Vec::with_capacity(n),
            pos_start: Vec::with_capacity(n + 1),
            positions: Vec::with_capacity(ti.ttf as usize),
            bmax: Vec::with_capacity(n.div_ceil(BLOCK)),
        };
        p.pos_start.push(0);
        let mut pos = Vec::new();
        while c.doc() != crate::textfmt::NO_MORE {
            crate::util::paced(1);
            p.docs.push(c.doc());
            p.freqs.push(c.freq());
            c.positions(&mut pos)?;
            p.positions.extend_from_slice(&pos);
            p.pos_start.push(p.positions.len() as u32);
            c.next();
        }
        c.status()?;
        if p.docs.len() != n {
            return Err(crate::error::EsError::new(
                500,
                "corrupt_index_exception",
                format!(
                    "{}: postings of term {} hold {} documents, not {n}",
                    self.file.path(),
                    ti.ord,
                    p.docs.len()
                ),
            ));
        }
        let norms: &[u8] = &self.norms;
        for (b, chunk) in p.docs.chunks(BLOCK).enumerate() {
            let mf = p.freqs[b * BLOCK..b * BLOCK + chunk.len()]
                .iter()
                .copied()
                .max()
                .unwrap_or(0);
            let mn = chunk
                .iter()
                .map(|d| norms.get(*d as usize).copied().unwrap_or(0))
                .min()
                .unwrap_or(0);
            p.bmax.push((mf, mn));
        }
        Ok(p)
    }

    /// Postings of a term by number (decoded on first access and kept). A read or decode error is returned,
    /// not cached: a later call reads again.
    /// The documents with any of these terms, of `rows` in the segment. (Nothing is kept: a pattern may find all terms.)
    pub fn docs_of(&self, terms: impl Iterator<Item = usize>, rows: u32) -> EsResult<roaring::RoaringBitmap> {
        self.reads(TERMS | POSTINGS);
        let mut few: Vec<u32> = Vec::new();
        let mut words: Vec<u64> = Vec::new();
        for i in terms {
            let (ti, _) = self.file.by_ord(i as u32)?;
            crate::util::paced(1 + ti.df as usize / 64);
            let mut c = self.file.postings(&ti)?;
            // (few of them are put in order once, many are bits)
            if words.is_empty() && (few.len() as u64 + u64::from(ti.df)) * 64 < u64::from(rows) {
                c.add_all(&mut few);
            } else {
                if words.is_empty() {
                    words = vec![0; (rows as usize).div_ceil(64)];
                    for d in few.drain(..) {
                        words[d as usize / 64] |= 1 << (d % 64);
                    }
                }
                c.set_bits(0, rows, &mut words);
            }
            c.status()?;
        }
        if words.is_empty() {
            few.sort_unstable();
            few.dedup();
            return Ok(roaring::RoaringBitmap::from_sorted_iter(few).unwrap_or_default());
        }
        let bytes: Vec<u8> = words.iter().flat_map(|w| w.to_le_bytes()).collect();
        Ok(roaring::RoaringBitmap::from_lsb0_bytes(0, &bytes))
    }

    pub fn try_posting(&self, i: usize) -> EsResult<&Postings> {
        self.reads(TERMS | POSTINGS | FREQS);
        let stable = |p: &Postings| -> &Postings {
            // SAFETY: the box is never replaced nor removed while `self` lives (see `postings`), so its heap
            // address — not moved by the map growing — outlives the lock guard
            unsafe { &*(p as *const Postings) }
        };
        if let Some(p) = self.postings.lock().unwrap_or_else(|p| p.into_inner()).get(&(i as u32)) {
            return Ok(stable(p));
        }
        let (ti, _) = self.file.by_ord(i as u32)?;
        // (three numbers for each document and one for each occurrence, for as long as the field is open)
        let numbers = (ti.df as usize).saturating_mul(3).saturating_add(ti.ttf as usize);
        crate::memgov::check_room(numbers.saturating_mul(4), "<postings>")?;
        let p = self.materialize(&ti)?;
        let mut g = self.postings.lock().unwrap_or_else(|p| p.into_inner());
        let e = g.entry(i as u32).or_insert_with(|| {
            if let Some(k) = self.cache_key.get() {
                crate::index::STRUCTS.grow(*k, p.bytes());
            }
            Box::new(p)
        });
        Ok(stable(e))
    }

    /// [`Self::try_posting`] for callers that cannot return an error: a storage error panics (the request
    /// fails with a 500) rather than reading as a term without documents.
    pub fn posting(&self, i: usize) -> &Postings {
        match self.try_posting(i) {
            Ok(p) => p,
            Err(e) if crate::memgov::may_raise() => crate::memgov::raise(e),
            Err(e) => panic!("postings of term {i} cannot be read: {}", e.reason),
        }
    }

    pub fn term(&self, t: &str) -> Option<&Postings> {
        match self.find(t) {
            Ok(i) => Some(self.posting(i?)),
            Err(e) => panic!("text index cannot be read: {}", e.reason),
        }
    }

    /// Gives `f` the terms with a prefix (in dictionary order) with their numbers, none of them copied: for a search of
    /// the whole dictionary.
    pub fn each_prefixed(&self, p: &str, mut f: impl FnMut(usize, &str) -> EsResult<()>) -> EsResult<()> {
        self.reads(TERMS);
        let mut it = self.file.terms_from(p.as_bytes())?;
        while it.next()? && it.term().starts_with(p.as_bytes()) {
            crate::util::paced(1);
            f(it.info().ord as usize, &String::from_utf8_lossy(it.term()))?;
        }
        Ok(())
    }

    /// Terms with a prefix (in dictionary order), with their numbers.
    pub fn prefix<'a>(&'a self, p: &'a str) -> Box<dyn Iterator<Item = (usize, String)> + 'a> {
        self.reads(TERMS);
        let mut it = match self.file.terms_from(p.as_bytes()) {
            Ok(it) => it,
            Err(e) => panic!("text index cannot be read: {}", e.reason),
        };
        Box::new(std::iter::from_fn(move || match it.next() {
            Ok(true) if it.term().starts_with(p.as_bytes()) => {
                Some((it.info().ord as usize, String::from_utf8_lossy(it.term()).into_owned()))
            }
            Ok(_) => None,
            Err(e) => panic!("text index cannot be read: {}", e.reason),
        }))
    }
}

/// Shingles for search_as_you_type subfields (._2gram, ._3gram) and the prefix field.
pub fn shingle_for(shingle: u8, toks: Vec<crate::analysis::Token>) -> Vec<crate::analysis::Token> {
    if shingle == 0 {
        return toks;
    }
    let mut out = Vec::new();
    shingles(shingle, &toks, |term, first, end| {
        let mut t = crate::analysis::Token::word(term.to_string(), first.pos, first.start as usize, end as usize);
        t.kind = crate::analysis::Kind::Shingle;
        out.push(t);
    });
    out
}

/// The terms [`shingle_for`] makes, each with its first token and where its last one ends, one after another: there
/// are up to 20 for a word in an `_index_prefix`.
///
/// As Lucene's `FixedShingleFilter` does it: a shingle starts at a word, and a position a filter emptied (a stop word)
/// is an empty word in it, also after the last word of the text.
fn shingles(shingle: u8, toks: &[crate::analysis::Token], mut f: impl FnMut(&str, &crate::analysis::Token, u32)) {
    if shingle == 0 {
        return toks.iter().for_each(|t| f(&t.term, t, t.end));
    }
    // (the prefix field has the prefixes of the shingles of three words, and there are always two empty ones after the
    // text for them)
    let (size, more) = if shingle == 255 { (3, 2) } else { (shingle as u32, 0) };
    if toks.windows(2).any(|w| w[0].pos == w[1].pos) {
        return stacked_shingles((shingle, size, more), toks, f);
    }
    let mut term = String::new();
    for (i, first) in toks.iter().enumerate() {
        term.clear();
        term.push_str(&first.term);
        let (mut last, mut words) = (first, 1);
        for next in &toks[i + 1..] {
            let empty = next.pos.saturating_sub(last.pos).saturating_sub(1).min(size - words);
            (0..empty).for_each(|_| term.push(' '));
            words += empty;
            if words == size {
                break;
            }
            term.push(' ');
            term.push_str(&next.term);
            (last, words) = (next, words + 1);
            if words == size {
                break;
            }
        }
        if words < size {
            if last.after as u32 + more < size - words {
                continue;
            }
            (words..size).for_each(|_| term.push(' '));
        }
        whole_or_prefixes(shingle, &term, |t| f(t, first, last.end));
    }
}

fn whole_or_prefixes(shingle: u8, term: &str, mut f: impl FnMut(&str)) {
    match shingle {
        255 => term
            .char_indices()
            .take(20)
            .for_each(|(at, c)| f(&term[..at + c.len_utf8()])),
        _ => f(term),
    }
}

/// [`shingles`] where several words stand at one position: each of them begins and goes on shingles of its own.
fn stacked_shingles(
    (shingle, size, more): (u8, u32, u32),
    toks: &[crate::analysis::Token],
    mut f: impl FnMut(&str, &crate::analysis::Token, u32),
) {
    // (positions emptied after the last word)
    let after = toks.last().map_or(0, |t| t.after as u32);
    for (i, first) in toks.iter().enumerate() {
        // (the last word of a shingle that is not whole yet, how many it has, and its text)
        let mut open = vec![(i, 1, first.term.clone())];
        let mut made = 0;
        while let Some((at, mut words, mut term)) = open.pop() {
            crate::util::paced(1);
            let last = &toks[at];
            if words < size {
                let end = last.pos + (last.len as u32).max(1);
                let Some(next) = (at + 1..toks.len()).find(|n| toks[*n].pos >= end) else {
                    if after + more >= size - words {
                        (words..size).for_each(|_| term.push(' '));
                        whole_or_prefixes(shingle, &term, |t| f(t, first, last.end));
                    }
                    continue;
                };
                let empty = (toks[next].pos - end).min(size - words);
                (0..empty).for_each(|_| term.push(' '));
                words += empty;
                if words < size {
                    let same = toks[next..].iter().take_while(|t| t.pos == toks[next].pos).count();
                    for n in (next..next + same).rev() {
                        // (Lucene has no more than a thousand of them at a position either)
                        if made < 1000 {
                            made += 1;
                            open.push((n, words + 1, format!("{term} {}", toks[n].term)));
                        }
                    }
                    continue;
                }
            }
            whole_or_prefixes(shingle, &term, |t| f(t, first, last.end));
        }
    }
}

// ------------------------------------------------------------------ norms and BM25 (Lucene SmallFloat / BM25Similarity)

fn long_to_int4(i: u64) -> u32 {
    let bits = 64 - i.leading_zeros();
    if bits < 4 {
        return i as u32;
    }
    let shift = bits - 4;
    let mut enc = ((i >> shift) & 0x07) as u32;
    enc |= (shift + 1) << 3;
    enc
}
fn int4_to_long(i: u32) -> u64 {
    let bits = (i & 0x07) as u64;
    let shift = (i >> 3) as i32 - 1;
    if shift == -1 {
        bits
    } else {
        (bits | 0x08) << shift
    }
}
const NUM_FREE: u32 = 24;

pub fn int_to_byte4(i: u32) -> u8 {
    if i < NUM_FREE {
        i as u8
    } else {
        (NUM_FREE + long_to_int4((i - NUM_FREE) as u64)) as u8
    }
}
pub fn byte4_to_int(b: u8) -> u32 {
    let i = b as u32;
    if i < NUM_FREE {
        i
    } else {
        NUM_FREE + int4_to_long(i - NUM_FREE) as u32
    }
}

pub const K1: f32 = 1.2;
pub const B: f32 = 0.75;

pub fn idf(doc_freq: u64, doc_count: u64) -> f32 {
    (1.0 + (doc_count as f64 - doc_freq as f64 + 0.5) / (doc_freq as f64 + 0.5)).ln() as f32
}

/// What the mapping of a field leaves of the score of a term.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct Rule {
    /// `similarity: boolean`, and the texts that are only matched: the boost is the score
    pub flat: bool,
    /// the length of the document counts
    pub norms: bool,
    /// how often the term is in the document counts
    pub freqs: bool,
    /// only matched: also how near a term is to the one asked for does not count
    pub constant: bool,
}

impl Rule {
    pub const FULL: Rule = Rule {
        flat: false,
        norms: true,
        freqs: true,
        constant: false,
    };

    pub fn of(f: &crate::mapping::FieldDef) -> Rule {
        if f.extra.is_empty() && f.declared.is_none() {
            return Self::FULL;
        }
        let word = |k: &str| f.extra.get(k).and_then(|v| v.as_str());
        let constant = matches!(f.type_name(), "match_only_text" | "wildcard")
            || !f.ty.is_text() && crate::ip::disabled(f, "index");
        // (a flattened object keeps the option and scores as without it)
        let boolean = word("similarity") == Some("boolean") && f.type_name() != "flattened";
        Rule {
            constant,
            flat: boolean || constant,
            norms: !crate::ip::disabled(f, "norms"),
            freqs: !(f.ty.is_text() && word("index_options") == Some("docs")),
        }
    }
}

/// BM25 scorer for a single term (or phrase): weight and the table of inverse norms.
pub struct Bm25 {
    weight: f32,
    avgdl: f32,
    cache: [f32; 256],
    /// the frequency that counts at most
    most: f32,
    /// not of [`Rule::FULL`]: what blocks of postings tell of their best scores is of no use
    loose: bool,
}

impl Bm25 {
    pub fn new(boost: f32, idf: f32, doc_count: u64, sum_ttf: u64) -> Bm25 {
        let mut s = Self::plain(boost, idf, doc_count, sum_ttf);
        s.weight = Self::weight(boost, idf);
        s
    }

    /// As in ES 9: Lucene's BM25Similarity given the boost multiplied by k1 + 1.
    #[inline]
    fn weight(boost: f32, idf: f32) -> f32 {
        boost * (K1 + 1.0) * idf
    }

    /// Lucene's own BM25 (no `k1 + 1` multiplier), as its memory index scores.
    pub fn plain(boost: f32, idf: f32, doc_count: u64, sum_ttf: u64) -> Bm25 {
        let avgdl = Self::avgdl(doc_count, sum_ttf);
        let mut cache = [0f32; 256];
        for (i, c) in cache.iter_mut().enumerate() {
            *c = Self::inv_norm(avgdl, i as u8);
        }
        Bm25 {
            weight: boost * idf,
            avgdl,
            cache,
            most: f32::INFINITY,
            loose: false,
        }
    }

    /// The scorer of a field whose mapping leaves something out.
    pub fn ruled(mut self, rule: Rule, boost: f32) -> Bm25 {
        if rule == Rule::FULL {
            return self;
        }
        self.loose = true;
        if rule.flat {
            // (`score` then gives the weight itself)
            self.weight = boost;
            self.cache = [f32::INFINITY; 256];
            return self;
        }
        if !rule.norms {
            self.cache = [Self::inv_norm(self.avgdl, 1); 256];
        }
        if !rule.freqs {
            self.most = 1.0;
        }
        self
    }

    #[inline]
    fn avgdl(doc_count: u64, sum_ttf: u64) -> f32 {
        if doc_count == 0 {
            1.0
        } else {
            (sum_ttf as f64 / doc_count as f64) as f32
        }
    }

    #[inline]
    pub(crate) fn inv_norm(avgdl: f32, norm: u8) -> f32 {
        1.0 / (K1 * ((1.0 - B) + B * byte4_to_int(norm) as f32 / avgdl))
    }

    /// `new(..).score(freq, norm)` (`plain(..)` with `plain`), bit for bit, without building the norm table:
    /// for a caller that scores one (frequency, norm) pair, such as a term over a keyword.
    pub fn score_once(boost: f32, idf: f32, doc_count: u64, sum_ttf: u64, plain: bool, freq: f32, norm: u8) -> f32 {
        let weight = if plain { boost * idf } else { Self::weight(boost, idf) };
        let ni = Self::inv_norm(Self::avgdl(doc_count, sum_ttf), norm);
        weight - weight / (1.0 + freq * ni)
    }

    /// An upper bound of the scores of documents none of which would score better than one with `freq` and `norm` if
    /// their mean length were `mean`. What the length takes off changes by no more than the mean does.
    #[inline]
    pub fn bound(&self, freq: f32, norm: u8, mean: f32) -> f32 {
        if self.loose {
            return self.max();
        }
        if mean == self.avgdl {
            return self.score(freq, norm);
        }
        // (a little more than it comes to, for the rounding)
        let tf = freq * Self::inv_norm(mean, norm) * (self.avgdl / mean).max(1.0) * 1.000_001;
        self.weight - self.weight / (1.0 + tf)
    }

    /// For every norm a frequency below which no score is above `thr`.
    pub fn least_freqs(&self, thr: f32, out: &mut [f32; 256]) {
        if self.loose {
            return out.fill(0.0);
        }
        // (the score is reckoned with a few roundings of its weight)
        let (w, thr) = (self.weight as f64, thr as f64 - self.weight as f64 * 3e-7);
        let tf = if thr < w { w / (w - thr) - 1.0 } else { f64::INFINITY };
        for (o, ni) in out.iter_mut().zip(&self.cache) {
            *o = (tf / *ni as f64 * (1.0 - 1e-6)) as f32;
        }
    }

    /// An upper bound of every score (the limit for an unbounded frequency).
    pub fn max(&self) -> f32 {
        self.weight.max(0.0)
    }

    #[inline]
    pub fn score(&self, freq: f32, norm: u8) -> f32 {
        let ni = self.cache[norm as usize];
        self.weight - self.weight / (1.0 + freq.min(self.most) * ni)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::textfmt::NO_MORE;

    /// `TextPicker::pick` gives what `text_values_in` gives for every document it answers, and it answers the
    /// plain ones.
    #[test]
    fn picked_text_values_are_those_of_the_parsed_source() {
        let m = crate::mapping::Mapping::from_json(&serde_json::json!({"properties": {
            "name": {"type": "text", "fields": {"raw": {"type": "keyword"}, "en": {"type": "text"}}},
            "dem": {"type": "text"},
            "n": {"type": "long"},
            "o": {"properties": {"t": {"type": "text", "copy_to": "all"}, "u": {"type": "text"}}},
            "k": {"type": "keyword", "copy_to": "all"},
            "all": {"type": "text"},
            "deep": {"properties": {"x": {"properties": {"y": {"type": "text"}}}}},
            "arr": {"type": "nested", "properties": {"t": {"type": "text"}}}
        }}))
        .unwrap();
        let mut fields: Vec<FieldDef> = m.fields.values().filter(|f| f.ty.is_text()).cloned().collect();
        fields.sort_by_key(|f| f.col);
        assert!(fields.len() >= 7, "{fields:?}");
        let docs = [
            r#"{"name": "Saint-Étienne", "dem": 512, "n": 3, "o": {"t": "a b", "u": null}, "k": "kw", "all": "x"}"#,
            r#"{"name": ["a", ["b", null, 7.5], {"x": 1}], "dem": "12", "o": [{"t": "one"}, {"t": ["two", "three"]}, 5, null]}"#,
            r#"{"o": {"t": {"inner": "no"}}, "deep": {"x": [{"y": "p"}, {"y": ["q", true]}]}, "k": ["k1", "k2"]}"#,
            r#"{"name": "é\n\"quoted\"", "name2": "esc key", "dem": 1e3, "deep": {"x": {"y": 18446744073709551615}}}"#,
            r#"{"name": 1.0, "dem": -0.0, "big": {"a": [1, {"b": "c"}]}, "arr": [{"t": "nested one"}]}"#,
            r#"{}"#,
            // left to `text_values_in`: a key twice, a dotted key, the document not an object
            r#"{"name": "first", "name": "second"}"#,
            r#"{"o.t": "dotted", "o": {"t": "plain"}}"#,
            r#"{"o": {"t": "x", "t": "y"}}"#,
            r#"[{"name": "x"}]"#,
        ];
        let picker = TextPicker::new(None, &fields).expect("a plain mapping is answered");
        let mut answered = 0;
        for d in docs {
            let v: serde_json::Value = crate::jsonin::from_slice(d.as_bytes()).unwrap();
            let want: Vec<Option<Vec<Arc<str>>>> = fields
                .iter()
                .map(|f| crate::index::text_values_in(None, f, &v))
                .collect();
            if let Some(got) = picker.pick(d.as_bytes()) {
                assert_eq!(got, want, "{d}");
                answered += 1;
            }
        }
        assert_eq!(answered, 6);
        // the rows of a table of nested objects: paths inside its scope
        let child = crate::index::ChildOf {
            path: "arr".into(),
            tag: "n0".into(),
        };
        let inner: Vec<FieldDef> = fields.iter().filter(|f| f.in_scope(Some("arr"))).cloned().collect();
        assert!(!inner.is_empty());
        let picker = TextPicker::new(Some(&child), &inner).unwrap();
        for d in [r#"{"t": "nested one"}"#, r#"{"t": ["a", 2]}"#, r#"{"u": "x"}"#] {
            let v: serde_json::Value = crate::jsonin::from_slice(d.as_bytes()).unwrap();
            let want: Vec<Option<Vec<Arc<str>>>> = inner
                .iter()
                .map(|f| crate::index::text_values_in(Some(&child), f, &v))
                .collect();
            assert_eq!(picker.pick(d.as_bytes()), Some(want), "{d}");
        }
    }

    #[test]
    fn score_once_is_the_table_score() {
        for (boost, idf, dc, ttf) in [(1.0f32, 0.7f32, 1000u64, 5000u64), (2.5, 3.1, 0, 0), (0.3, 11.0, 7, 7)] {
            for norm in [0u8, 1, 2, 17, 120, 255] {
                for freq in [1.0f32, 2.0, 7.0] {
                    let a = Bm25::new(boost, idf, dc, ttf).score(freq, norm);
                    let b = Bm25::score_once(boost, idf, dc, ttf, false, freq, norm);
                    assert_eq!(a.to_bits(), b.to_bits());
                    let a = Bm25::plain(boost, idf, dc, ttf).score(freq, norm);
                    let b = Bm25::score_once(boost, idf, dc, ttf, true, freq, norm);
                    assert_eq!(a.to_bits(), b.to_bits());
                }
            }
        }
    }

    #[test]
    fn small_float_roundtrip() {
        for i in 0..24 {
            assert_eq!(byte4_to_int(int_to_byte4(i)), i);
        }
        assert_eq!(int_to_byte4(24), 24);
        // values from Lucene: lengths after 24 are quantized
        assert!(byte4_to_int(int_to_byte4(100)) <= 100);
        // decoding monotonicity
        for b in 1..=255u8 {
            assert!(byte4_to_int(b) > byte4_to_int(b - 1));
        }
    }

    fn sample_rows(n: u32) -> Vec<Option<Vec<Arc<str>>>> {
        let words = ["alpha", "beta", "gamma", "delta", "eps", "zeta", "eta", "theta"];
        (0..n)
            .map(|r| {
                (r % 7 != 3).then(|| {
                    let a: String = (0..(r % 11 + 1))
                        .map(|i| words[((r + i * 3) % 8) as usize])
                        .collect::<Vec<_>>()
                        .join(" ");
                    let mut v = vec![a];
                    if r % 5 == 0 {
                        v.push(format!("w{} beta", r % 97));
                    }
                    if r % 13 == 0 {
                        v.push(String::new());
                    }
                    v.into_iter().map(Arc::from).collect()
                })
            })
            .collect()
    }

    /// The terms of the default analyzer without tokens equal those of `analyze`.
    #[test]
    fn terms_without_tokens_equal_the_analyzer() {
        let reg = Registry::from_settings(&serde_json::json!({})).unwrap();
        let an = reg.get("standard").unwrap();
        for text in [
            "The QUICK brown fox's 3.5 Ünïcödé İstanbul ΣΑΣ straße",
            "a\u{301}B 日本語 🏥 x_Y, end.",
            "",
            "   ",
            &"Long".repeat(100),
        ] {
            let mut got = Vec::new();
            for_each_term(&an, 0, text, &mut |t, p| got.push((t.to_string(), p)));
            let want: Vec<(String, u32)> = an.analyze(text).into_iter().map(|t| (t.term, t.pos)).collect();
            assert_eq!(got, want, "{text}");
        }
    }

    /// Analysis throughput of the indexing path, per chain (run by hand, see docs/compatibility.md, "Text
    /// analysis"): `test --config profile.test.opt-level=3 -- --ignored --nocapture analysis_throughput`.
    #[test]
    #[ignore]
    fn analysis_throughput() {
        let reg = Registry::from_settings(&serde_json::json!({"analyzer": {
            "stemmed": {"tokenizer": "standard", "filter": ["lowercase", {"type": "stop"}, "porter_stem"]},
            "folded": {"tokenizer": "whitespace", "filter": ["lowercase", "asciifolding"]},
        }}))
        .unwrap();
        let words = "The quick brown fox jumps over the lazy dog while Natalia counts 42 boxes of café supplies in \
                     Wi-Fi covered warehouses, O'Neill said; Клиника работает ежедневно";
        let rows: Vec<String> = (0..4000)
            .map(|i| {
                let shift = words.char_indices().nth(i % 60).map_or(0, |c| c.0);
                format!("{} {i} {} {words}", &words[shift..], i * 7919 % 10007)
            })
            .collect();
        let bytes: usize = rows.iter().map(String::len).sum();
        let get = |r: u32| Ok(rows.get(r as usize).map(|v| vec![v.as_str().into()]));
        for name in ["standard", "stemmed", "folded", "nori", "kuromoji"] {
            let an = reg.get(name).unwrap();
            let mut best = f64::MAX;
            for _ in 0..15 {
                let t = std::time::Instant::now();
                std::hint::black_box(
                    analyze_range(
                        &an,
                        0,
                        true,
                        POSITION_GAP,
                        0,
                        rows.len() as u32,
                        usize::MAX,
                        &get,
                        &|_, _| unreachable!(),
                    )
                    .unwrap()
                    .sum_ttf,
                );
                best = best.min(t.elapsed().as_secs_f64());
            }
            println!("{name}: {:.1} MB/s", bytes as f64 / best / 1e6);
        }
    }

    /// The streaming build (with runs spilled to disk and merged) writes the same file whatever the run size
    /// and window, and the file holds exactly the postings of the rows.
    #[test]
    fn build_to_writes_the_postings_of_the_rows() {
        let reg = Registry::from_settings(&serde_json::json!({})).unwrap();
        let m =
            crate::mapping::Mapping::from_json(&serde_json::json!({"properties": {"t": {"type": "text"}}})).unwrap();
        let f = m.get("t").unwrap().clone();
        let n = 3000u32;
        let rows = sample_rows(n);
        // the reference: term -> doc -> positions, by analysing every row
        let an = analyzer_of(&f, &reg).unwrap();
        let mut want: crate::btree::BTreeMap<Vec<u8>, Vec<(u32, Vec<u32>)>> = Default::default();
        let mut norms = vec![0u8; n as usize];
        let mut present = roaring::RoaringBitmap::new();
        let (mut dc, mut ttf) = (0u64, 0u64);
        for (r, v) in rows.iter().enumerate() {
            let Some(v) = v else { continue };
            present.insert(r as u32);
            let mut per: crate::btree::BTreeMap<Vec<u8>, Vec<u32>> = Default::default();
            let (mut base, mut len) = (0u32, 0u32);
            for s in v {
                let toks = an.analyze(s);
                // (an empty value has no position of its own)
                let next = toks.last().map_or(0, |t| t.pos + 1);
                for t in toks {
                    len += 1;
                    per.entry(t.term.into_bytes()).or_default().push(base + t.pos);
                }
                base += next + POSITION_GAP;
            }
            if per.is_empty() {
                continue;
            }
            dc += 1;
            norms[r] = int_to_byte4(len);
            for (t, p) in per {
                ttf += p.len() as u64;
                want.entry(t).or_default().push((r as u32, p));
            }
        }
        let st: rdb_common::sync::Arc<dyn rdb_format::storage::Storage> =
            rdb_common::sync::Arc::new(rdb_format::storage::MemStorage::new());
        let mut files = Vec::new();
        for (run, window, name) in [(usize::MAX, 4096, "a"), (2000, 100, "b"), (1, 7, "c"), (1, 4096, "d")] {
            // (as the flush does: each row is given out once)
            let left: Vec<rdb_common::sync::Mutex<_>> = rows
                .iter()
                .map(|r| rdb_common::sync::Mutex::new(Some(r.clone())))
                .collect();
            let get = |r: u32| -> EsResult<Option<Vec<Arc<str>>>> {
                Ok(left[r as usize].lock().unwrap().take().expect("a row asked for twice"))
            };
            TextField::build_to_with(&f, &reg, n, &get, &st, name, run, window).unwrap();
            files.push(st.read_all(name).unwrap());
            let disk = TextField::open(st.clone(), name).unwrap();
            assert_eq!(disk.terms().expect("terms").iter().count(), want.len());
            assert_eq!(&*disk.norms, &norms[..]);
            assert_eq!((disk.doc_count, disk.sum_ttf), (dc, ttf));
            assert_eq!(disk.present, present);
            let terms = disk.terms().unwrap();
            assert_eq!(
                terms.iter().map(|t| t.as_bytes().to_vec()).collect::<Vec<_>>(),
                want.keys().cloned().collect::<Vec<_>>()
            );
            for (i, (t, docs)) in want.iter().enumerate() {
                let ts = std::str::from_utf8(t).unwrap();
                assert_eq!(disk.find(ts).unwrap(), Some(i), "{ts}");
                let p = disk.posting(i);
                assert_eq!(p.docs, docs.iter().map(|d| d.0).collect::<Vec<_>>());
                for (k, (_, pos)) in docs.iter().enumerate() {
                    assert_eq!(p.positions_of(k), &pos[..]);
                    assert_eq!(p.freqs[k] as usize, pos.len());
                }
                // a cursor advancing in steps agrees with the list
                let ti = disk.term_info(ts).unwrap().unwrap();
                assert_eq!(ti.ttf, docs.iter().map(|d| d.1.len() as u64).sum::<u64>());
                for step in [1u32, 3, 50, 700] {
                    let mut c = disk.postings(&ti).unwrap();
                    let mut target = 0u32;
                    let mut pos = Vec::new();
                    loop {
                        let d = c.advance(target);
                        let k = docs.partition_point(|x| x.0 < target);
                        if k == docs.len() {
                            assert_eq!(d, NO_MORE);
                            break;
                        }
                        assert_eq!(d, docs[k].0, "{ts} step {step} target {target}");
                        if step % 2 == 1 {
                            c.positions(&mut pos).unwrap();
                            assert_eq!(pos, docs[k].1);
                        }
                        target = d + step;
                    }
                    c.status().unwrap();
                }
            }
            assert_eq!(disk.find("").unwrap(), None);
            assert_eq!(disk.find("zzzz").unwrap(), None);
            assert_eq!(
                disk.prefix("w1").count(),
                want.keys().filter(|k| k.starts_with(b"w1")).count()
            );
            assert_eq!(disk.prefix("w").count(), 97);
            // no temporary files are left
            let mut left = st.list("").unwrap();
            left.sort();
            assert!(left.iter().all(|x| !x.contains("tmp")), "{left:?}");
        }
        assert!(files.windows(2).all(|w| w[0] == w[1]));
    }

    /// Without frequencies a document is as long as it has distinct words, also when it was written out in pieces; and a
    /// word of every row, whose postings are in all the runs, comes out as from memory.
    #[test]
    fn pieces_of_a_row_count_its_words_once() {
        let reg = Registry::from_settings(&serde_json::json!({})).unwrap();
        let props = serde_json::json!({"properties": {"t": {"type": "text", "index_options": "docs"},
            "p": {"type": "text"}}});
        let m = crate::mapping::Mapping::from_json(&props).unwrap();
        let row = |r: u32| (0..40).map(|i| format!("a w{} ", (i + r) % 9)).collect::<String>();
        let get = |r: u32| -> EsResult<Option<Vec<Arc<str>>>> { Ok(Some(vec![row(r).into(), "a".into()])) };
        let st: rdb_common::sync::Arc<dyn rdb_format::storage::Storage> =
            rdb_common::sync::Arc::new(rdb_format::storage::MemStorage::new());
        for name in ["t", "p"] {
            let f = m.get(name).unwrap().clone();
            let build = |path: &str, run: usize| {
                TextField::build_to_with(&f, &reg, 300, &get, &st, path, run, 50).unwrap();
                st.read_all(path).unwrap()
            };
            assert!(build("whole", usize::MAX) == build("pieces", 1), "{name}");
            let disk = TextField::open(st.clone(), "pieces").unwrap();
            let words = if name == "t" { 10 } else { 81 };
            assert_eq!(disk.norms[7], int_to_byte4(words), "{name}");
        }
    }

    /// Long postings (several blocks, frequencies above one, rows near the end) survive the block encoding.
    #[test]
    fn long_postings_roundtrip() {
        let st: rdb_common::sync::Arc<dyn rdb_format::storage::Storage> =
            rdb_common::sync::Arc::new(rdb_format::storage::MemStorage::new());
        let rows = 1_000_003u32;
        let norms: Vec<u8> = (0..rows).map(|r| (r % 200) as u8 + 1).collect();
        let present: roaring::RoaringBitmap = (0..rows).collect();
        let mut w = TextWriter::create(&*st, "x", &norms, &present, false).unwrap();
        let mut want = Vec::new();
        let mut pb = Vec::new();
        for (t, step) in [("a", 1u32), ("b", 7), ("c", 1000), ("d", 333_333), ("e", 9_999)] {
            w.start_term(t.as_bytes());
            let mut docs = Vec::new();
            let mut d = (step / 2) % rows;
            while d < rows {
                let freq = 1 + (d % 5) * (d % 3);
                let pos: Vec<u32> = (0..freq).map(|i| i * 3 + d % 7).collect();
                pb.clear();
                encode_positions(&pos, &mut pb);
                w.add_doc(d, freq, &pb).unwrap();
                docs.push((d, freq, pos));
                d += step + (d % 3);
            }
            w.finish_term().unwrap();
            want.push((t, docs));
        }
        w.finish(1, 2).unwrap();
        let tf = TextField::open(st.clone(), "x").unwrap();
        assert_eq!((tf.doc_count, tf.sum_ttf), (1, 2));
        for (t, docs) in &want {
            let ti = tf.term_info(t).unwrap().unwrap();
            assert_eq!(ti.df as usize, docs.len());
            let p = tf.materialize(&ti).unwrap();
            assert_eq!(p.docs, docs.iter().map(|x| x.0).collect::<Vec<_>>(), "{t}");
            assert_eq!(p.freqs, docs.iter().map(|x| x.1).collect::<Vec<_>>(), "{t}");
            for (k, x) in docs.iter().enumerate() {
                assert_eq!(p.positions_of(k), &x.2[..]);
            }
            // block bounds hold the documents of the blocks
            let mut c = tf.postings(&ti).unwrap();
            for b in 0..c.blocks() {
                let (last, mf, mn) = c.block_info(b);
                let chunk = &docs[b * BLOCK..((b + 1) * BLOCK).min(docs.len())];
                assert_eq!(last, chunk.last().unwrap().0);
                assert_eq!(mf, chunk.iter().map(|x| x.1).max().unwrap());
                assert_eq!(mn, chunk.iter().map(|x| norms[x.0 as usize]).min().unwrap());
            }
            let mut n = 0;
            let mut all = Vec::new();
            c.add_all(&mut all);
            n += all.len();
            assert_eq!(n, docs.len());
        }
    }
}
