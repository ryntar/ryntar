//! Segment full-text index: term dictionary, postings with frequencies and positions, length norms (as in Lucene)
//! and BM25 with the same float arithmetic as Lucene (`BM25Similarity`, k1 = 1.2, b = 0.75).
use crate::analysis::Registry;
use crate::error::EsResult;
use crate::mapping::{FType, FieldDef};
use std::collections::HashMap;

/// Text values of a field by segment rows.
pub struct TextVals {
    pub rows: Vec<Option<Box<[String]>>>,
}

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

/// Lazy postings loading source: the index file and (offset, length) of each term's postings.
struct Lazy {
    storage: std::sync::Arc<dyn cdb_format::storage::Storage>,
    path: String,
    base: u64,
    offs: Vec<(u64, u32)>,
}

pub struct TextField {
    /// sorted terms
    pub terms: Vec<String>,
    /// postings per term: in memory right away (after build) or lazily from disk on first access to the term
    /// (boxed: a slot of a term nobody asked for costs a pointer, not an empty `Postings`)
    postings: Vec<std::sync::OnceLock<Box<Postings>>>,
    lazy: Option<Lazy>,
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

/// Position gap between array values (default position_increment_gap).
const POSITION_GAP: u32 = 100;

impl TextField {
    pub fn build(f: &FieldDef, reg: &Registry, vals: Option<&TextVals>, rows: u32) -> EsResult<TextField> {
        let an = match &f.ty {
            FType::Text { analyzer, .. } | FType::SearchAsYouType { analyzer } => reg.get(analyzer)?,
            _ => reg.get("keyword")?,
        };
        let mut map: HashMap<String, Vec<(u32, Vec<u32>)>> = HashMap::new();
        let mut norms = vec![0u8; rows as usize];
        let (mut doc_count, mut sum_ttf) = (0u64, 0u64);
        let mut present = roaring::RoaringBitmap::new();
        if let Some(vals) = vals {
            for row in 0..rows {
                let Some(values) = vals.get(row) else { continue };
                present.insert(row);
                let mut per_doc: HashMap<String, Vec<u32>> = HashMap::new();
                let mut base = 0u32;
                let mut len = 0u32;
                for v in values {
                    let mut toks = an.analyze(v);
                    toks = shingle_for(f.shingle, toks);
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
                doc_count += 1;
                sum_ttf += per_doc.values().map(|p| p.len() as u64).sum::<u64>();
                norms[row as usize] = int_to_byte4(len);
                for (t, p) in per_doc {
                    map.entry(t).or_default().push((row, p));
                }
            }
        }
        let mut terms: Vec<String> = map.keys().cloned().collect();
        terms.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        let mut postings = Vec::with_capacity(terms.len());
        for t in terms.iter() {
            let mut list = map.remove(t).unwrap_or_default();
            list.sort_by_key(|x| x.0);
            let mut p = Postings {
                docs: Vec::with_capacity(list.len()),
                freqs: Vec::with_capacity(list.len()),
                pos_start: vec![0],
                positions: Vec::new(),
                bmax: Vec::new(),
            };
            for (d, mut pos) in list {
                pos.sort_unstable();
                p.docs.push(d);
                p.freqs.push(pos.len() as u32);
                p.positions.extend_from_slice(&pos);
                p.pos_start.push(p.positions.len() as u32);
            }
            for (b, chunk) in p.docs.chunks(BLOCK).enumerate() {
                let mf = p.freqs[b * BLOCK..b * BLOCK + chunk.len()]
                    .iter()
                    .copied()
                    .max()
                    .unwrap_or(0);
                let mn = chunk.iter().map(|d| norms[*d as usize]).min().unwrap_or(0);
                p.bmax.push((mf, mn));
            }
            postings.push(std::sync::OnceLock::from(Box::new(p)));
        }
        Ok(TextField {
            terms,
            postings,
            lazy: None,
            cache_key: std::sync::OnceLock::new(),
            norms,
            doc_count,
            sum_ttf,
            approximate: an.approximate,
            present,
        })
    }

    /// Index memory estimate (cache weight): the dictionary and the postings in memory. The postings a lazy
    /// index loads later are added to its weight as they come (see [`TextField::posting`]).
    pub fn bytes(&self) -> usize {
        // a term: its text, the `String`, and an allocation's overhead
        let t: usize = self.terms.iter().map(|s| s.len() + 40).sum();
        let slots = self.postings.len() * std::mem::size_of::<std::sync::OnceLock<Box<Postings>>>();
        let p: usize = match &self.lazy {
            Some(l) => l.offs.len() * std::mem::size_of::<(u64, u32)>(),
            None => self.postings.iter().filter_map(|p| p.get()).map(|p| p.bytes()).sum(),
        };
        p + t + slots + self.norms.len() + self.present.serialized_size()
    }

    /// Index file: [header length u64][header: terms, postings offsets, norms, statistics, present]
    /// [term postings back to back]. Read in parts: the header at once, a term's postings — on access.
    pub fn to_bytes(&self) -> EsResult<Vec<u8>> {
        let e = |x: Box<bincode::ErrorKind>| crate::error::EsError::new(500, "exception", x.to_string());
        let mut present = Vec::new();
        self.present
            .serialize_into(&mut present)
            .map_err(|x| crate::error::EsError::new(500, "exception", x.to_string()))?;
        let mut data = Vec::new();
        let mut offs: Vec<(u64, u32)> = Vec::with_capacity(self.terms.len());
        for i in 0..self.terms.len() {
            let b = bincode::serialize(self.try_posting(i)?).map_err(e)?;
            offs.push((data.len() as u64, b.len() as u32));
            data.extend_from_slice(&b);
        }
        let head = bincode::serialize(&(
            &self.terms,
            &offs,
            &self.norms,
            self.doc_count,
            self.sum_ttf,
            self.approximate,
            present,
        ))
        .map_err(e)?;
        let mut out = Vec::with_capacity(8 + head.len() + data.len());
        out.extend_from_slice(&(head.len() as u64).to_le_bytes());
        out.extend_from_slice(&head);
        out.extend_from_slice(&data);
        Ok(out)
    }

    /// Open an index from disk: only the header is read.
    pub fn open(storage: std::sync::Arc<dyn cdb_format::storage::Storage>, path: &str) -> EsResult<TextField> {
        let bad = |m: String| crate::error::EsError::new(500, "corrupt_index_exception", m);
        let h = storage.read_at(path, 0, 8)?;
        let hl = u64::from_le_bytes(h[..8].try_into().map_err(|_| bad("text index header".into()))?);
        let head = storage.read_at(path, 8, hl as usize)?;
        type Wire = (Vec<String>, Vec<(u64, u32)>, Vec<u8>, u64, u64, bool, Vec<u8>);
        let (terms, offs, norms, doc_count, sum_ttf, approximate, present): Wire =
            bincode::deserialize(&head).map_err(|x| bad(x.to_string()))?;
        let present = roaring::RoaringBitmap::deserialize_from(&present[..]).map_err(|x| bad(x.to_string()))?;
        let postings = (0..terms.len()).map(|_| std::sync::OnceLock::new()).collect();
        Ok(TextField {
            terms,
            postings,
            lazy: Some(Lazy {
                storage,
                path: path.to_string(),
                base: 8 + hl,
                offs,
            }),
            cache_key: std::sync::OnceLock::new(),
            norms,
            doc_count,
            sum_ttf,
            approximate,
            present,
        })
    }

    /// Postings of a term by number (lazy loading from disk). A read or decode error is returned, not cached:
    /// a later call reads again.
    pub fn try_posting(&self, i: usize) -> EsResult<&Postings> {
        if let Some(p) = self.postings[i].get() {
            return Ok(&**p);
        }
        let p: Postings = match &self.lazy {
            Some(l) => {
                let bad = |m: String| crate::error::EsError::new(500, "corrupt_index_exception", format!("{}: {m}", l.path));
                let (o, n) = l.offs.get(i).ok_or_else(|| bad(format!("no postings for term {i}")))?;
                let b = l
                    .storage
                    .read_at(&l.path, l.base + o, *n as usize)
                    .map_err(|e| crate::error::EsError::new(500, "exception", format!("{}: {e}", l.path)))?;
                bincode::deserialize(&b).map_err(|e| bad(e.to_string()))?
            }
            None => Postings::default(),
        };
        let p: &Postings = self.postings[i].get_or_init(|| {
            if let Some(k) = self.cache_key.get() {
                crate::index::STRUCTS.grow(*k, p.bytes());
            }
            Box::new(p)
        });
        Ok(p)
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
        // (the terms are sorted by their bytes)
        let i = self.terms.binary_search_by(|x| x.as_bytes().cmp(t.as_bytes())).ok()?;
        Some(self.posting(i))
    }
    /// Terms with a prefix (in dictionary order).
    pub fn prefix<'a>(&'a self, p: &'a str) -> impl Iterator<Item = (usize, &'a str)> + 'a {
        let start = self.terms.partition_point(|t| t.as_bytes() < p.as_bytes());
        self.terms[start..]
            .iter()
            .enumerate()
            .take_while(move |(_, t)| t.starts_with(p))
            .map(move |(i, t)| (start + i, t.as_str()))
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
}
