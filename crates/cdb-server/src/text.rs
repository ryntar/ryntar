//! Segment full-text index: term dictionary, postings with frequencies and positions, length norms (as in Lucene)
//! and BM25 with the same float arithmetic as Lucene (`BM25Similarity`, k1 = 1.2, b = 0.75).
use crate::analysis::Registry;
use crate::error::EsResult;
use crate::mapping::{FType, FieldDef};
use std::collections::HashMap;

/// Text values of a field by segment rows.
#[cfg(test)]
pub struct TextVals {
    pub rows: Vec<Option<Box<[String]>>>,
}

#[cfg(test)]
impl TextVals {
    pub fn from_rows(v: Vec<Option<Vec<String>>>) -> Self {
        TextVals {
            rows: v.into_iter().map(|r| r.map(|x| x.into_boxed_slice())).collect(),
        }
    }
    pub fn get(&self, row: u32) -> Option<&[String]> {
        self.rows.get(row as usize).and_then(|r| r.as_deref())
    }
}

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

/// Terms per block of the on-disk dictionary: the first term of each block stays in memory.
const DICT_BLOCK: usize = 64;
/// Start of an index file (files of the earlier format, which began with the header length, are rebuilt).
const MAGIC: &[u8; 8] = b"RTXD0002";

/// The term dictionary. On disk, only the first term of every [`DICT_BLOCK`] terms is kept in memory: a node
/// with many segments of articles would otherwise hold every term of every segment (GBs), more than the cache
/// holds, and every query would read the dictionaries again.
enum Dict {
    /// an index built in memory (tests)
    #[cfg(test)]
    Mem(Vec<String>),
    File(FileDict),
}

struct FileDict {
    storage: std::sync::Arc<dyn cdb_format::storage::Storage>,
    path: String,
    n: usize,
    /// file offsets of the term blocks and of the postings
    blocks_at: u64,
    post_at: u64,
    /// the first term of every block, and the offset of every block in the block area (one more at the end)
    firsts: Vec<String>,
    offs: Vec<u64>,
}

/// One dictionary entry on disk: the term, and the offset and length of its postings in the postings area.
type Entry = (String, u64, u32);

fn decode_block(b: &[u8], out: &mut Vec<Entry>) -> EsResult<()> {
    let bad = || crate::error::EsError::new(500, "corrupt_index_exception", "text index: bad term block".to_string());
    let mut i = 0usize;
    while i < b.len() {
        let l = u32::from_le_bytes(b.get(i..i + 4).ok_or_else(bad)?.try_into().map_err(|_| bad())?) as usize;
        i += 4;
        let t = std::str::from_utf8(b.get(i..i + l).ok_or_else(bad)?).map_err(|_| bad())?.to_string();
        i += l;
        let o = u64::from_le_bytes(b.get(i..i + 8).ok_or_else(bad)?.try_into().map_err(|_| bad())?);
        let n = u32::from_le_bytes(b.get(i + 8..i + 12).ok_or_else(bad)?.try_into().map_err(|_| bad())?);
        i += 12;
        out.push((t, o, n));
    }
    Ok(())
}

impl FileDict {
    fn block(&self, b: usize) -> EsResult<Vec<Entry>> {
        let (a, z) = (self.offs[b], self.offs[b + 1]);
        let raw = self.storage.read_at(&self.path, self.blocks_at + a, (z - a) as usize)?;
        let mut out = Vec::with_capacity(DICT_BLOCK);
        decode_block(&raw, &mut out)?;
        Ok(out)
    }
    /// The block that would hold `t`.
    fn block_of(&self, t: &str) -> usize {
        self.firsts.partition_point(|x| x.as_bytes() <= t.as_bytes()).saturating_sub(1)
    }
}

/// Writes the dictionary blocks while the postings are written.
struct DictWriter {
    w: Box<dyn cdb_format::storage::StorageWrite>,
    buf: Vec<u8>,
    in_block: usize,
    n: usize,
    written: u64,
    firsts: Vec<String>,
    offs: Vec<u64>,
}

impl DictWriter {
    fn push(&mut self, t: &str, off: u64, len: u32) -> EsResult<()> {
        if self.in_block == 0 {
            self.firsts.push(t.to_string());
            self.offs.push(self.written);
        }
        self.buf.extend_from_slice(&(t.len() as u32).to_le_bytes());
        self.buf.extend_from_slice(t.as_bytes());
        self.buf.extend_from_slice(&off.to_le_bytes());
        self.buf.extend_from_slice(&len.to_le_bytes());
        self.in_block += 1;
        self.n += 1;
        if self.in_block == DICT_BLOCK {
            self.end_block()?;
        }
        Ok(())
    }
    fn end_block(&mut self) -> EsResult<()> {
        self.w.write_all(&self.buf)?;
        self.written += self.buf.len() as u64;
        self.buf.clear();
        self.in_block = 0;
        Ok(())
    }
}

pub struct TextField {
    dict: Dict,
    /// postings loaded so far, by term number. Entries are only added, never replaced or removed, so a
    /// reference to a boxed `Postings` stays valid while the index lives.
    postings: std::sync::Mutex<HashMap<u32, Box<Postings>>>,
    /// the key of the index in [`crate::index::STRUCTS`], which is told of the postings loaded later
    pub cache_key: std::sync::OnceLock<(u64, u8, u32)>,
    /// encoded length norm per row (0 — no field)
    pub norms: Vec<u8>,
    pub doc_count: u64,
    pub sum_ttf: u64,
    /// the analyzer is approximate (dictionary-based scripts), see compatibility.md
    #[allow(dead_code)]
    pub approximate: bool,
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
    fn new() -> Acc {
        Acc {
            docs: Vec::new(),
            freqs: Vec::new(),
            pos_start: vec![0],
            positions: Vec::new(),
        }
    }
    /// Appends the postings of later rows.
    fn append(&mut self, o: Acc) {
        let base = self.positions.len() as u32;
        self.docs.extend(o.docs);
        self.freqs.extend(o.freqs);
        self.pos_start.extend(o.pos_start[1..].iter().map(|p| p + base));
        self.positions.extend(o.positions);
    }
}

/// What one range of rows contributes to an index being built.
#[derive(Default)]
struct Part {
    map: HashMap<String, Acc>,
    norms: Vec<(u32, u8)>,
    present: Vec<u32>,
    doc_count: u64,
    sum_ttf: u64,
}

fn analyzer_of(f: &FieldDef, reg: &Registry) -> EsResult<std::sync::Arc<crate::analysis::Analyzer>> {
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
    /// The postings of the term, with the per-block score bounds.
    fn finish(self, norms: &[u8]) -> Postings {
        let mut p = Postings {
            docs: self.docs,
            freqs: self.freqs,
            pos_start: self.pos_start,
            positions: self.positions,
            bmax: Vec::new(),
        };
        p.docs.shrink_to_fit();
        p.freqs.shrink_to_fit();
        p.pos_start.shrink_to_fit();
        p.positions.shrink_to_fit();
        for (b, chunk) in p.docs.chunks(BLOCK).enumerate() {
            let mf = p.freqs[b * BLOCK..b * BLOCK + chunk.len()]
                .iter()
                .copied()
                .max()
                .unwrap_or(0);
            let mn = chunk.iter().map(|d| norms.get(*d as usize).copied().unwrap_or(0)).min().unwrap_or(0);
            p.bmax.push((mf, mn));
        }
        p
    }
}

fn join(map: &mut HashMap<String, Acc>, t: String, acc: Acc) -> usize {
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

/// Analyses rows `a..b` (their values come from `get`).
fn analyze_range(
    an: &crate::analysis::Analyzer,
    shingle: u8,
    a: u32,
    b: u32,
    get: &(dyn Fn(u32) -> EsResult<Option<Vec<String>>> + Sync),
) -> EsResult<Part> {
    let mut part = Part::default();
    for row in a..b {
        let Some(values) = get(row)? else { continue };
        part.present.push(row);
        let mut per_doc: HashMap<String, Vec<u32>> = HashMap::new();
        let mut base = 0u32;
        let mut len = 0u32;
        for v in &values {
            let toks = shingle_for(shingle, an.analyze(v));
            let mut last = 0u32;
            let mut prev_pos: Option<u32> = None;
            for t in toks {
                // overlapping tokens (same position) do not count towards length (discountOverlaps)
                if prev_pos != Some(t.pos) {
                    len += 1;
                }
                prev_pos = Some(t.pos);
                last = last.max(t.pos);
                per_doc.entry(t.term).or_default().push(base + t.pos);
            }
            base += last + 1 + POSITION_GAP;
        }
        if per_doc.is_empty() {
            continue;
        }
        part.doc_count += 1;
        part.sum_ttf += per_doc.values().map(|p| p.len() as u64).sum::<u64>();
        part.norms.push((row, int_to_byte4(len)));
        for (t, mut pos) in per_doc {
            pos.sort_unstable();
            let acc = part.map.entry(t).or_insert_with(Acc::new);
            acc.docs.push(row);
            acc.freqs.push(pos.len() as u32);
            acc.positions.extend_from_slice(&pos);
            acc.pos_start.push(acc.positions.len() as u32);
        }
    }
    Ok(part)
}

/// Postings collected in memory up to this size before they are written out as a sorted run.
const RUN_BYTES: usize = 128 << 20;
/// Rows analysed at a time (their text is in memory together).
const WINDOW_ROWS: u32 = 2048;

fn wr_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

/// Writes the collected postings, sorted by term, as a run file; returns its path.
fn spill(
    storage: &dyn cdb_format::storage::Storage,
    path: &str,
    k: usize,
    map: &mut HashMap<String, Acc>,
) -> EsResult<String> {
    let p = format!("{path}.r{k}.tmp");
    let mut list: Vec<(String, Acc)> = map.drain().collect();
    list.sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
    let mut w = storage.create(&p)?;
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
    storage: &'a dyn cdb_format::storage::Storage,
    path: String,
    size: u64,
    off: u64,
    buf: Vec<u8>,
    at: usize,
}

impl<'a> Run<'a> {
    fn open(storage: &'a dyn cdb_format::storage::Storage, path: String) -> EsResult<Run<'a>> {
        let size = storage.size(&path)?;
        Ok(Run {
            storage,
            path,
            size,
            off: 0,
            buf: Vec::new(),
            at: 0,
        })
    }
    fn take(&mut self, n: usize) -> EsResult<&[u8]> {
        if self.buf.len() - self.at < n {
            let mut rest = self.buf.split_off(self.at);
            let want = (n - rest.len()).max(1 << 20).min((self.size - self.off) as usize);
            if rest.len() + want < n {
                return Err(crate::error::EsError::new(500, "exception", format!("{}: truncated run", self.path)));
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
        Ok(b.chunks_exact(4).map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]])).collect())
    }
    fn next(&mut self) -> EsResult<Option<(String, Acc)>> {
        if self.off >= self.size && self.at >= self.buf.len() {
            return Ok(None);
        }
        let tl = self.u32s(1)?[0] as usize;
        let t = String::from_utf8_lossy(self.take(tl)?).into_owned();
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
        Ok(Some((
            t,
            Acc {
                docs,
                freqs,
                pos_start,
                positions,
            },
        )))
    }
}

impl TextField {
    /// Builds the index of a field of `rows` rows straight into the index file at `path`, with bounded
    /// memory: rows are analysed a window at a time (in parallel), the postings are written out as sorted runs
    /// whenever they grow past [`RUN_BYTES`], and the runs are merged term by term into the file. Only the term
    /// dictionary and the per-row norms stay in memory. (Building a whole shard's index in memory took many
    /// gigabytes on large text corpora.)
    pub fn build_to(
        f: &FieldDef,
        reg: &Registry,
        rows: u32,
        get: &(dyn Fn(u32) -> EsResult<Option<Vec<String>>> + Sync),
        storage: &std::sync::Arc<dyn cdb_format::storage::Storage>,
        path: &str,
    ) -> EsResult<()> {
        Self::build_to_with(f, reg, rows, get, storage, path, RUN_BYTES, WINDOW_ROWS)
    }

    #[allow(clippy::too_many_arguments)]
    fn build_to_with(
        f: &FieldDef,
        reg: &Registry,
        rows: u32,
        get: &(dyn Fn(u32) -> EsResult<Option<Vec<String>>> + Sync),
        storage: &std::sync::Arc<dyn cdb_format::storage::Storage>,
        path: &str,
        run_bytes: usize,
        window: u32,
    ) -> EsResult<()> {
        use rayon::prelude::*;
        let an = analyzer_of(f, reg)?;
        let n = rows as usize;
        let mut st = Stats::new(n);
        let mut map: HashMap<String, Acc> = HashMap::new();
        let mut held = 0usize;
        let mut runs: Vec<String> = Vec::new();
        let threads = rayon::current_num_threads().max(1) as u32;
        let mut a = 0u32;
        let res = (|| -> EsResult<()> {
            while a < rows {
                let b = rows.min(a + window);
                let step = (b - a).div_ceil(threads).max(1);
                let ranges: Vec<(u32, u32)> = (a..b).step_by(step as usize).map(|x| (x, (x + step).min(b))).collect();
                let parts: Vec<Part> = ranges
                    .par_iter()
                    .map(|&(x, y)| analyze_range(&an, f.shingle, x, y, get))
                    .collect::<EsResult<_>>()?;
                for part in parts {
                    st.add(&part);
                    for (t, acc) in part.map {
                        held += join(&mut map, t, acc);
                    }
                }
                if held > run_bytes {
                    runs.push(spill(&**storage, path, runs.len(), &mut map)?);
                    held = 0;
                }
                a = b;
            }
            if !runs.is_empty() && !map.is_empty() {
                runs.push(spill(&**storage, path, runs.len(), &mut map)?);
            }
            Ok(())
        })();
        let out = res.and_then(|_| write_index(storage, path, an.approximate, st, map, &runs));
        for r in &runs {
            let _ = storage.delete(r);
        }
        out
    }
}

/// Writes the index file from the postings in memory (`map`) or, when there are runs, by merging the runs.
fn write_index(
    storage: &std::sync::Arc<dyn cdb_format::storage::Storage>,
    path: &str,
    approximate: bool,
    st: Stats,
    mut map: HashMap<String, Acc>,
    runs: &[String],
) -> EsResult<()> {
    let e = |x: Box<bincode::ErrorKind>| crate::error::EsError::new(500, "exception", x.to_string());
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let data_path = format!("{path}.{seq}.d.tmp");
    let dict_path = format!("{path}.{seq}.t.tmp");
    let mut dict = DictWriter {
        w: storage.create(&dict_path)?,
        buf: Vec::new(),
        in_block: 0,
        n: 0,
        written: 0,
        firsts: Vec::new(),
        offs: Vec::new(),
    };
    let mut dw = storage.create(&data_path)?;
    let mut written = 0u64;
    // postings are finished and encoded in parallel, a batch of terms at a time, and written in term order
    let norms = &st.norms;
    let mut batch: Vec<(String, Acc)> = Vec::new();
    let mut batch_bytes = 0usize;
    let mut flush = |batch: &mut Vec<(String, Acc)>, dict: &mut DictWriter| -> EsResult<()> {
        use rayon::prelude::*;
        let encoded: Vec<(String, Vec<u8>)> = std::mem::take(batch)
            .into_par_iter()
            .map(|(t, acc)| {
                let b = bincode::serialize(&acc.finish(norms)).map_err(e)?;
                Ok((t, b))
            })
            .collect::<EsResult<Vec<(String, Vec<u8>)>>>()?;
        for (t, b) in encoded {
            dw.write_all(&b)?;
            dict.push(&t, written, b.len() as u32)?;
            written += b.len() as u64;
        }
        Ok(())
    };
    const BATCH_BYTES: usize = 64 << 20;
    let res = (|| -> EsResult<()> {
        let mut add = |t: String, acc: Acc, dict: &mut DictWriter| -> EsResult<()> {
            batch_bytes += acc.bytes();
            batch.push((t, acc));
            if batch_bytes > BATCH_BYTES || batch.len() >= 65536 {
                flush(&mut batch, dict)?;
                batch_bytes = 0;
            }
            Ok(())
        };
        if runs.is_empty() {
            let mut list: Vec<(String, Acc)> = map.drain().collect();
            list.sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
            for (t, acc) in list {
                add(t, acc, &mut dict)?;
            }
        } else {
            use std::cmp::Reverse;
            let mut readers: Vec<Run> = runs
                .iter()
                .map(|p| Run::open(&**storage, p.clone()))
                .collect::<EsResult<_>>()?;
            // the head of every run; the heap orders them by (term bytes, run), so the postings of a term are
            // joined in run (= row) order
            let mut heads: Vec<Option<Acc>> = Vec::with_capacity(readers.len());
            let mut heap: std::collections::BinaryHeap<Reverse<(Vec<u8>, usize)>> = std::collections::BinaryHeap::new();
            for (i, r) in readers.iter_mut().enumerate() {
                match r.next()? {
                    Some((t, a)) => {
                        heap.push(Reverse((t.into_bytes(), i)));
                        heads.push(Some(a));
                    }
                    None => heads.push(None),
                }
            }
            while let Some(Reverse((t, i))) = heap.pop() {
                let mut acc = heads[i].take().expect("head");
                let mut advance = |i: usize, heads: &mut Vec<Option<Acc>>, heap: &mut std::collections::BinaryHeap<Reverse<(Vec<u8>, usize)>>| -> EsResult<()> {
                    if let Some((nt, na)) = readers[i].next()? {
                        heap.push(Reverse((nt.into_bytes(), i)));
                        heads[i] = Some(na);
                    }
                    Ok(())
                };
                advance(i, &mut heads, &mut heap)?;
                while heap.peek().is_some_and(|Reverse((x, _))| *x == t) {
                    let Some(Reverse((_, j))) = heap.pop() else { break };
                    acc.append(heads[j].take().expect("head"));
                    advance(j, &mut heads, &mut heap)?;
                }
                add(String::from_utf8_lossy(&t).into_owned(), acc, &mut dict)?;
            }
        }
        if !batch.is_empty() {
            flush(&mut batch, &mut dict)?;
        }
        if dict.in_block > 0 {
            dict.end_block()?;
        }
        Ok(())
    })();
    let DictWriter { w: tw, n, written: dict_len, firsts, mut offs, .. } = dict;
    offs.push(dict_len);
    let fin = dw.finish();
    let tfin = tw.finish();
    let res = res
        .and(fin.map(|_| ()).map_err(Into::into))
        .and(tfin.map(|_| ()).map_err(Into::into))
        .and_then(|_| {
        let mut present = Vec::new();
        st.present
            .serialize_into(&mut present)
            .map_err(|x| crate::error::EsError::new(500, "exception", x.to_string()))?;
        let head = bincode::serialize(&(
            n as u64,
            &firsts,
            &offs,
            &st.norms,
            st.doc_count,
            st.sum_ttf,
            approximate,
            present,
        ))
        .map_err(e)?;
        let tmp = format!("{path}.{seq}.tmp");
        let mut w = storage.create(&tmp)?;
        w.write_all(MAGIC)?;
        w.write_all(&(head.len() as u64).to_le_bytes())?;
        w.write_all(&head)?;
        drop(head);
        for (src, len) in [(&dict_path, dict_len), (&data_path, written)] {
            let mut off = 0u64;
            while off < len {
                let n = (len - off).min(8 << 20) as usize;
                w.write_all(&storage.read_at(src, off, n)?)?;
                off += n as u64;
            }
        }
        w.finish()?;
        storage.rename(&tmp, path)?;
        Ok(())
    });
    let _ = storage.delete(&data_path);
    let _ = storage.delete(&dict_path);
    res
}

/// Position gap between array values (default position_increment_gap).
const POSITION_GAP: u32 = 100;

impl TextField {
    /// The index built in memory (tests compare [`TextField::build_to`] with it).
    #[cfg(test)]
    pub fn build(f: &FieldDef, reg: &Registry, vals: Option<&TextVals>, rows: u32) -> EsResult<TextField> {
        let an = analyzer_of(f, reg)?;
        // rows are analysed in parallel in ranges; each range collects its postings (rows ascending), and the
        // ranges are then joined in row order, so every term's documents stay sorted
        let n = rows as usize;
        let threads = rayon::current_num_threads().max(1);
        let chunk = n.div_ceil(threads * 4).max(4096);
        let ranges: Vec<(u32, u32)> = (0..n)
            .step_by(chunk.max(1))
            .map(|a| (a as u32, (a + chunk).min(n) as u32))
            .collect();
        use rayon::prelude::*;
        let parts: Vec<Part> = match vals {
            None => Vec::new(),
            Some(vals) => {
                let get = |r: u32| -> EsResult<Option<Vec<String>>> { Ok(vals.get(r).map(|v| v.to_vec())) };
                ranges
                    .par_iter()
                    .map(|&(a, b)| analyze_range(&an, f.shingle, a, b, &get))
                    .collect::<EsResult<_>>()?
            }
        };
        let mut st = Stats::new(n);
        let mut map: HashMap<String, Acc> = HashMap::new();
        for part in parts {
            st.add(&part);
            for (t, acc) in part.map {
                join(&mut map, t, acc);
            }
        }
        let Stats {
            norms,
            doc_count,
            sum_ttf,
            present,
        } = st;
        let mut list: Vec<(String, Acc)> = map.into_iter().collect();
        list.par_sort_unstable_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
        let (terms, accs): (Vec<String>, Vec<Acc>) = list.into_iter().unzip();
        let postings: Vec<Postings> = accs.into_par_iter().map(|acc| acc.finish(&norms)).collect();
        let postings = postings.into_iter().enumerate().map(|(i, p)| (i as u32, Box::new(p))).collect();
        Ok(TextField {
            dict: Dict::Mem(terms),
            postings: std::sync::Mutex::new(postings),
            cache_key: std::sync::OnceLock::new(),
            norms,
            doc_count,
            sum_ttf,
            approximate: an.approximate,
            present,
        })
    }

    /// Index memory estimate (cache weight): the dictionary sample and the postings in memory. The postings
    /// loaded later are added to the weight as they come (see [`TextField::try_posting`]).
    pub fn bytes(&self) -> usize {
        let d = match &self.dict {
            #[cfg(test)]
            Dict::Mem(t) => t.iter().map(|s| s.len() + 40).sum(),
            Dict::File(f) => f.firsts.iter().map(|s| s.len() + 40).sum::<usize>() + f.offs.len() * 8,
        };
        let p: usize = self.postings.lock().unwrap_or_else(|p| p.into_inner()).values().map(|p| p.bytes()).sum();
        d + p + self.norms.len() + self.present.serialized_size()
    }

    /// Open an index from disk: the header with the first term of every dictionary block.
    pub fn open(storage: std::sync::Arc<dyn cdb_format::storage::Storage>, path: &str) -> EsResult<TextField> {
        let bad = |m: String| crate::error::EsError::new(500, "corrupt_index_exception", format!("{path}: {m}"));
        let h = storage.read_at(path, 0, 16)?;
        if h.len() < 16 || &h[..8] != MAGIC {
            return Err(bad("not a text index of this version".into()));
        }
        let hl = u64::from_le_bytes(h[8..16].try_into().map_err(|_| bad("header".into()))?);
        let head = storage.read_at(path, 16, hl as usize)?;
        type Wire = (u64, Vec<String>, Vec<u64>, Vec<u8>, u64, u64, bool, Vec<u8>);
        let (n, firsts, offs, norms, doc_count, sum_ttf, approximate, present): Wire =
            bincode::deserialize(&head).map_err(|x| bad(x.to_string()))?;
        if offs.len() != firsts.len() + 1 {
            return Err(bad("dictionary blocks".into()));
        }
        let present = roaring::RoaringBitmap::deserialize_from(&present[..]).map_err(|x| bad(x.to_string()))?;
        let blocks_at = 16 + hl;
        let post_at = blocks_at + offs.last().copied().unwrap_or(0);
        Ok(TextField {
            dict: Dict::File(FileDict {
                storage,
                path: path.to_string(),
                n: n as usize,
                blocks_at,
                post_at,
                firsts,
                offs,
            }),
            postings: std::sync::Mutex::new(HashMap::new()),
            cache_key: std::sync::OnceLock::new(),
            norms,
            doc_count,
            sum_ttf,
            approximate,
            present,
        })
    }

    /// The number of terms.
    pub fn term_count(&self) -> usize {
        match &self.dict {
            #[cfg(test)]
            Dict::Mem(t) => t.len(),
            Dict::File(f) => f.n,
        }
    }

    /// The number of a term, if the dictionary has it.
    pub fn find(&self, t: &str) -> EsResult<Option<usize>> {
        // (the terms are sorted by their bytes)
        match &self.dict {
            #[cfg(test)]
            Dict::Mem(v) => Ok(v.binary_search_by(|x| x.as_bytes().cmp(t.as_bytes())).ok()),
            Dict::File(f) => {
                if f.n == 0 {
                    return Ok(None);
                }
                let b = f.block_of(t);
                let block = f.block(b)?;
                Ok(block
                    .binary_search_by(|x| x.0.as_bytes().cmp(t.as_bytes()))
                    .ok()
                    .map(|i| b * DICT_BLOCK + i))
            }
        }
    }

    /// The number of a term and its document frequency, if the dictionary has it. The frequency comes from
    /// the postings when they are loaded, else from the length prefix of their encoding (8 bytes read, nothing
    /// decoded).
    pub fn find_df(&self, t: &str) -> EsResult<Option<(usize, u64)>> {
        let cached = |i: usize| {
            self.postings
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get(&(i as u32))
                .map(|p| p.docs.len() as u64)
        };
        match &self.dict {
            #[cfg(test)]
            Dict::Mem(_) => match self.find(t)? {
                Some(i) => Ok(Some((i, cached(i).unwrap_or(0)))),
                None => Ok(None),
            },
            Dict::File(f) => {
                if f.n == 0 {
                    return Ok(None);
                }
                let b = f.block_of(t);
                let block = f.block(b)?;
                let Ok(j) = block.binary_search_by(|x| x.0.as_bytes().cmp(t.as_bytes())) else {
                    return Ok(None);
                };
                let i = b * DICT_BLOCK + j;
                if let Some(df) = cached(i) {
                    return Ok(Some((i, df)));
                }
                // (`Postings` is encoded by bincode with its `docs` first: a u64 length, little-endian)
                let (_, o, n) = &block[j];
                let raw = if *n >= 8 { f.storage.read_at(&f.path, f.post_at + o, 8)? } else { Vec::new() };
                let df = raw.get(..8).and_then(|b| b.try_into().ok()).map(u64::from_le_bytes).ok_or_else(|| {
                    crate::error::EsError::new(500, "corrupt_index_exception", format!("{}: postings of term {i}", f.path))
                })?;
                Ok(Some((i, df)))
            }
        }
    }

    /// All terms in dictionary order, for queries that look at the whole dictionary (fuzzy, wildcard, regexp,
    /// statistics). Read from disk on first use and kept in the cache next to the index, under its own key, so
    /// the cache can drop it alone.
    #[allow(clippy::infallible_destructuring_match)] // (the other variant exists in tests)
    pub fn terms(&self) -> EsResult<std::sync::Arc<Vec<String>>> {
        let f = match &self.dict {
            #[cfg(test)]
            Dict::Mem(v) => return Ok(std::sync::Arc::new(v.clone())),
            Dict::File(f) => f,
        };
        let read = || -> EsResult<(Vec<String>, usize)> {
            let raw = f.storage.read_at(&f.path, f.blocks_at, (f.post_at - f.blocks_at) as usize)?;
            let mut out = Vec::with_capacity(f.n);
            let mut entries = Vec::with_capacity(DICT_BLOCK);
            for b in 0..f.firsts.len() {
                entries.clear();
                decode_block(&raw[f.offs[b] as usize..f.offs[b + 1] as usize], &mut entries)?;
                out.extend(entries.drain(..).map(|e| e.0));
            }
            let w = out.iter().map(|s| s.len() + 40).sum();
            Ok((out, w))
        };
        match self.cache_key.get() {
            Some(k) => crate::index::STRUCTS.get_or_build((k.0, 12, k.2), read),
            None => read().map(|x| std::sync::Arc::new(x.0)),
        }
    }

    /// Postings of a term by number (loaded from disk on first access). A read or decode error is returned,
    /// not cached: a later call reads again.
    pub fn try_posting(&self, i: usize) -> EsResult<&Postings> {
        let stable = |p: &Postings| -> &Postings {
            // SAFETY: the box is never replaced nor removed while `self` lives (see `postings`), so its heap
            // address — not moved by the map growing — outlives the lock guard
            unsafe { &*(p as *const Postings) }
        };
        if let Some(p) = self.postings.lock().unwrap_or_else(|p| p.into_inner()).get(&(i as u32)) {
            return Ok(stable(p));
        }
        let p: Postings = match &self.dict {
            #[cfg(test)]
            Dict::Mem(_) => Postings::default(),
            Dict::File(f) => {
                let bad = |m: String| crate::error::EsError::new(500, "corrupt_index_exception", format!("{}: {m}", f.path));
                if i >= f.n {
                    return Err(bad(format!("no postings for term {i}")));
                }
                let block = f.block(i / DICT_BLOCK)?;
                let (_, o, n) = block.get(i % DICT_BLOCK).ok_or_else(|| bad(format!("no postings for term {i}")))?;
                let b = f
                    .storage
                    .read_at(&f.path, f.post_at + o, *n as usize)
                    .map_err(|e| crate::error::EsError::new(500, "exception", format!("{}: {e}", f.path)))?;
                bincode::deserialize(&b).map_err(|e| bad(e.to_string()))?
            }
        };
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
            Err(e) => panic!("postings of term {i} cannot be read: {}", e.reason),
        }
    }

    pub fn term(&self, t: &str) -> Option<&Postings> {
        match self.find(t) {
            Ok(i) => Some(self.posting(i?)),
            Err(e) => panic!("text index cannot be read: {}", e.reason),
        }
    }

    /// Terms with a prefix (in dictionary order), with their numbers.
    pub fn prefix<'a>(&'a self, p: &'a str) -> Box<dyn Iterator<Item = (usize, String)> + 'a> {
        match &self.dict {
            #[cfg(test)]
            Dict::Mem(v) => {
                let start = v.partition_point(|t| t.as_bytes() < p.as_bytes());
                Box::new(
                    v[start..]
                        .iter()
                        .enumerate()
                        .take_while(move |(_, t)| t.starts_with(p))
                        .map(move |(i, t)| (start + i, t.clone())),
                )
            }
            Dict::File(f) => {
                let mut b = f.block_of(p);
                let mut block: std::vec::IntoIter<Entry> = Vec::new().into_iter();
                let mut i = b * DICT_BLOCK;
                let mut loaded = false;
                Box::new(
                    std::iter::from_fn(move || loop {
                        if !loaded {
                            if b >= f.firsts.len() {
                                return None;
                            }
                            block = match f.block(b) {
                                Ok(v) => v.into_iter(),
                                Err(e) => panic!("text index cannot be read: {}", e.reason),
                            };
                            i = b * DICT_BLOCK;
                            loaded = true;
                        }
                        match block.next() {
                            Some(e) => {
                                i += 1;
                                return Some((i - 1, e.0));
                            }
                            None => {
                                b += 1;
                                loaded = false;
                            }
                        }
                    })
                    .skip_while(move |(_, t)| t.as_bytes() < p.as_bytes())
                    .take_while(move |(_, t)| t.starts_with(p)),
                )
            }
        }
    }
}

/// Shingles for search_as_you_type subfields (._2gram, ._3gram) and the prefix field.
pub fn shingle_for(shingle: u8, toks: Vec<crate::analysis::Token>) -> Vec<crate::analysis::Token> {
    use crate::analysis::Token;
    match shingle {
        0 => toks,
        255 => {
            // _index_prefix: shingles of 1..=3 words, then edge n-grams of 1..=20 characters of each shingle
            let mut out = Vec::new();
            for i in 0..toks.len() {
                for n in 1..=3usize.min(toks.len() - i) {
                    let w = &toks[i..i + n];
                    let term = w.iter().map(|t| t.term.as_str()).collect::<Vec<_>>().join(" ");
                    let chars: Vec<(usize, char)> = term.char_indices().collect();
                    for len in 1..=20usize.min(chars.len()) {
                        let e = chars[len - 1].0 + chars[len - 1].1.len_utf8();
                        out.push(Token {
                            term: term[..e].to_string(),
                            pos: toks[i].pos,
                            start: w[0].start,
                            end: w[n - 1].end,
                        });
                    }
                }
            }
            out
        }
        n => {
            let n = n as usize;
            toks.windows(n)
                .map(|w| Token {
                    term: w.iter().map(|t| t.term.as_str()).collect::<Vec<_>>().join(" "),
                    pos: w[0].pos,
                    start: w[0].start,
                    end: w[n - 1].end,
                })
                .collect()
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

/// BM25 scorer for a single term (or phrase): weight and the table of inverse norms.
pub struct Bm25 {
    weight: f32,
    cache: [f32; 256],
}

impl Bm25 {
    pub fn new(boost: f32, idf: f32, doc_count: u64, sum_ttf: u64) -> Bm25 {
        let mut s = Self::plain(boost, idf, doc_count, sum_ttf);
        // as in ES 9 (Lucene BM25Similarity with the k1 + 1 multiplier in the weight)
        s.weight = boost * idf * (K1 + 1.0);
        s
    }

    /// Lucene's own BM25 (no `k1 + 1` multiplier), as its memory index scores.
    pub fn plain(boost: f32, idf: f32, doc_count: u64, sum_ttf: u64) -> Bm25 {
        let avgdl = if doc_count == 0 {
            1.0
        } else {
            (sum_ttf as f64 / doc_count as f64) as f32
        };
        let mut cache = [0f32; 256];
        for (i, c) in cache.iter_mut().enumerate() {
            *c = 1.0 / (K1 * ((1.0 - B) + B * byte4_to_int(i as u8) as f32 / avgdl));
        }
        Bm25 {
            weight: boost * idf,
            cache,
        }
    }
    #[inline]
    pub fn score(&self, freq: f32, norm: u8) -> f32 {
        let ni = self.cache[norm as usize];
        self.weight - self.weight / (1.0 + freq * ni)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
    /// The streaming build (with runs spilled to disk and merged) writes the same index as the build in memory.
    #[test]
    fn build_to_matches_build() {
        let reg = Registry::from_settings(&serde_json::json!({})).unwrap();
        let m = crate::mapping::Mapping::from_json(&serde_json::json!({"properties": {"t": {"type": "text"}}})).unwrap();
        let f = m.get("t").unwrap().clone();
        let words = ["alpha", "beta", "gamma", "delta", "eps", "zeta", "eta", "theta"];
        let rows: Vec<Option<Vec<String>>> = (0..3000u32)
            .map(|r| {
                (r % 7 != 3).then(|| {
                    let a: String = (0..(r % 11 + 1)).map(|i| words[((r + i * 3) % 8) as usize]).collect::<Vec<_>>().join(" ");
                    let mut v = vec![a];
                    if r % 5 == 0 {
                        v.push(format!("w{} beta", r % 97));
                    }
                    v
                })
            })
            .collect();
        let vals = TextVals::from_rows(rows.clone());
        let mem = TextField::build(&f, &reg, Some(&vals), 3000).unwrap();
        let st: std::sync::Arc<dyn cdb_format::storage::Storage> =
            std::sync::Arc::new(cdb_format::storage::MemStorage::new());
        let get = |r: u32| -> EsResult<Option<Vec<String>>> { Ok(rows[r as usize].clone()) };
        for (run, window, name) in [(usize::MAX, 4096, "a"), (2000, 100, "b"), (1, 7, "c")] {
            TextField::build_to_with(&f, &reg, 3000, &get, &st, name, run, window).unwrap();
            let disk = TextField::open(st.clone(), name).unwrap();
            let terms = mem.terms().unwrap();
            assert_eq!(*disk.terms().unwrap(), *terms, "{name}");
            assert_eq!(disk.term_count(), terms.len());
            for (i, t) in terms.iter().enumerate() {
                assert_eq!(disk.find(t).unwrap(), Some(i), "{t}");
            }
            assert_eq!(disk.find("").unwrap(), None);
            assert_eq!(disk.find("zzzz").unwrap(), None);
            assert_eq!(disk.prefix("w1").collect::<Vec<_>>(), mem.prefix("w1").collect::<Vec<_>>());
            assert_eq!(disk.prefix("w").count(), 97);
            assert_eq!(disk.norms, mem.norms);
            assert_eq!((disk.doc_count, disk.sum_ttf), (mem.doc_count, mem.sum_ttf));
            assert_eq!(disk.present, mem.present);
            for i in 0..mem.term_count() {
                let (a, b) = (disk.posting(i), mem.posting(i));
                assert_eq!((&a.docs, &a.freqs, &a.pos_start, &a.positions, &a.bmax), (&b.docs, &b.freqs, &b.pos_start, &b.positions, &b.bmax));
            }
            // no temporary files are left
            assert_eq!(st.list("").unwrap(), {
                let mut v: Vec<String> = ["a", "b", "c"].iter().take_while(|x| **x <= name).map(|x| x.to_string()).collect();
                v.sort();
                v
            });
        }
    }
}
