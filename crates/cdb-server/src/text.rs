//! Полнотекстовый индекс сегмента: словарь термов, постинги с частотами и позициями, нормы длины (как в Lucene)
//! и BM25 с той же арифметикой во float, что у Lucene (`BM25Similarity`, k1 = 1.2, b = 0.75).
use crate::analysis::Registry;
use crate::error::EsResult;
use crate::mapping::{FType, FieldDef};
use std::collections::HashMap;

/// Текстовые значения поля по строкам сегмента.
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

#[derive(serde::Serialize, serde::Deserialize)]
pub struct Postings {
    pub docs: Vec<u32>,
    pub freqs: Vec<u32>,
    /// позиции документа i: positions[pos_start[i]..pos_start[i+1]]
    pub pos_start: Vec<u32>,
    pub positions: Vec<u32>,
    /// по блокам из BLOCK документов: (максимальная частота, минимальная норма длины) — верхняя граница счёта
    pub bmax: Vec<(u32, u8)>,
}

/// Размер блока постингов для отсечения по верхней границе счёта.
pub const BLOCK: usize = 128;

impl Postings {
    pub fn positions_of(&self, i: usize) -> &[u32] {
        &self.positions[self.pos_start[i] as usize..self.pos_start[i + 1] as usize]
    }
}

pub struct TextField {
    /// отсортированные термы
    pub terms: Vec<String>,
    pub postings: Vec<Postings>,
    lookup: HashMap<String, u32>,
    /// закодированная норма длины по строке (0 — поля нет)
    pub norms: Vec<u8>,
    pub doc_count: u64,
    pub sum_ttf: u64,
    /// анализатор приближённый (словарные письменности), см. compatibility.md
    #[allow(dead_code)]
    pub approximate: bool,
    /// строки, где у поля есть значение (для exists)
    pub present: roaring::RoaringBitmap,
}

/// Позиционный промежуток между значениями массива (position_increment_gap по умолчанию).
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
                        // перекрывающиеся токены (та же позиция) в длину не входят (discountOverlaps)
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
        let mut lookup = HashMap::with_capacity(terms.len());
        for (ti, t) in terms.iter().enumerate() {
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
                let mf = p.freqs[b * BLOCK..b * BLOCK + chunk.len()].iter().copied().max().unwrap_or(0);
                let mn = chunk.iter().map(|d| norms[*d as usize]).min().unwrap_or(0);
                p.bmax.push((mf, mn));
            }
            postings.push(p);
            lookup.insert(t.clone(), ti as u32);
        }
        Ok(TextField {
            terms,
            postings,
            lookup,
            norms,
            doc_count,
            sum_ttf,
            approximate: an.approximate,
            present,
        })
    }

    /// Оценка памяти индекса (вес в кэше).
    pub fn bytes(&self) -> usize {
        let p: usize = self.postings.iter().map(|p| (p.docs.len() + p.freqs.len() + p.pos_start.len() + p.positions.len()) * 4 + 96).sum();
        let t: usize = self.terms.iter().map(|s| s.len() * 2 + 64).sum();
        p + t + self.norms.len() + self.present.serialized_size()
    }

    /// Сохранение на диск (bincode): термы, постинги, нормы, статистика, `present`; словарь поиска строится при чтении.
    pub fn to_bytes(&self) -> EsResult<Vec<u8>> {
        let mut present = Vec::new();
        self.present.serialize_into(&mut present).map_err(|e| crate::error::EsError::new(500, "exception", e.to_string()))?;
        bincode::serialize(&(&self.terms, &self.postings, &self.norms, self.doc_count, self.sum_ttf, self.approximate, present))
            .map_err(|e| crate::error::EsError::new(500, "exception", e.to_string()))
    }

    pub fn from_bytes(b: &[u8]) -> EsResult<TextField> {
        type Wire = (Vec<String>, Vec<Postings>, Vec<u8>, u64, u64, bool, Vec<u8>);
        let (terms, postings, norms, doc_count, sum_ttf, approximate, present): Wire =
            bincode::deserialize(b).map_err(|e| crate::error::EsError::new(500, "corrupt_index_exception", e.to_string()))?;
        let lookup = terms.iter().enumerate().map(|(i, s)| (s.clone(), i as u32)).collect();
        let present = roaring::RoaringBitmap::deserialize_from(&present[..]).map_err(|e| crate::error::EsError::new(500, "corrupt_index_exception", e.to_string()))?;
        Ok(TextField { terms, postings, lookup, norms, doc_count, sum_ttf, approximate, present })
    }

    pub fn term(&self, t: &str) -> Option<&Postings> {
        self.lookup.get(t).map(|i| &self.postings[*i as usize])
    }
    /// Термы с префиксом (в порядке словаря).
    pub fn prefix<'a>(&'a self, p: &'a str) -> impl Iterator<Item = (usize, &'a str)> + 'a {
        let start = self.terms.partition_point(|t| t.as_bytes() < p.as_bytes());
        self.terms[start..]
            .iter()
            .enumerate()
            .take_while(move |(_, t)| t.starts_with(p))
            .map(move |(i, t)| (start + i, t.as_str()))
    }
}

/// Шинглы для подполей search_as_you_type (._2gram, ._3gram) и префиксного поля.
pub fn shingle_for(shingle: u8, toks: Vec<crate::analysis::Token>) -> Vec<crate::analysis::Token> {
    use crate::analysis::Token;
    match shingle {
        0 => toks,
        255 => {
            // _index_prefix: шинглы 1..=3 слов, затем edge n-gram 1..=20 символов каждого шингла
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

// ------------------------------------------------------------------ нормы и BM25 (Lucene SmallFloat / BM25Similarity)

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

/// Оценщик BM25 одного терма (или фразы): вес и таблица обратных норм.
pub struct Bm25 {
    weight: f32,
    cache: [f32; 256],
}

impl Bm25 {
    pub fn new(boost: f32, idf: f32, doc_count: u64, sum_ttf: u64) -> Bm25 {
        let avgdl = if doc_count == 0 {
            1.0
        } else {
            (sum_ttf as f64 / doc_count as f64) as f32
        };
        let mut cache = [0f32; 256];
        for (i, c) in cache.iter_mut().enumerate() {
            *c = 1.0 / (K1 * ((1.0 - B) + B * byte4_to_int(i as u8) as f32 / avgdl));
        }
        // как в ES 9 (Lucene BM25Similarity с множителем k1 + 1 в весе)
        Bm25 {
            weight: boost * idf * (K1 + 1.0),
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
        // значения из Lucene: длины после 24 квантуются
        assert!(byte4_to_int(int_to_byte4(100)) <= 100);
        // монотонность декодирования
        for b in 1..=255u8 {
            assert!(byte4_to_int(b) > byte4_to_int(b - 1));
        }
    }
}
