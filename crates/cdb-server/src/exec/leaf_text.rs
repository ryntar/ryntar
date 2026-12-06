//! Unscored single-term text leaf: a `term` query on a text field, or a `match` whose text analyzes to one
//! term, in filter context or in a request that needs no scores. Its rows are the term's postings in the
//! segment's text index (deleted rows included, as the clause contract allows): the estimate is the term's
//! document frequency, the verifier searches the postings (galloping forward from the last position), and a
//! bitmap is built only when asked, for the rows asked.
//!
//! The leaf reads the index only through [`TermDocs`], so that the text index v3 (plan stage 6) replaces one
//! small adaptor; scored text terms stay on the legacy evaluator until stage 6 gives them a scorer.

use super::clause::{BitSink, Clause, Est, Verifier, Within};
use crate::error::EsResult;
use crate::text::TextField;
use roaring::RoaringBitmap;
use std::sync::Arc;

/// The postings of one term of a segment's text index.
pub(crate) struct TermDocs {
    tf: Arc<TextField>,
    ord: usize,
    df: u64,
}

impl TermDocs {
    /// The term in the index, `None` when the segment has no row with it.
    pub(crate) fn open(tf: Arc<TextField>, term: &str) -> EsResult<Option<TermDocs>> {
        Ok(tf.find_df(term)?.map(|(ord, df)| TermDocs { tf, ord, df }))
    }

    /// Rows holding the term (deleted rows included).
    pub(crate) fn df(&self) -> u64 {
        self.df
    }

    /// The rows holding the term, ascending (loaded on first use and kept with the index).
    pub(crate) fn docs(&self) -> EsResult<&[u32]> {
        Ok(&self.tf.try_posting(self.ord)?.docs)
    }
}

/// `M` = the rows of one term's postings (empty when the term is not in the segment).
pub(crate) struct TextTermLeaf {
    term: Option<TermDocs>,
    rows: u32,
}

impl TextTermLeaf {
    pub(crate) fn new(tf: Arc<TextField>, term: &str, rows: u32) -> EsResult<TextTermLeaf> {
        Ok(TextTermLeaf {
            term: TermDocs::open(tf, term)?,
            rows,
        })
    }

    fn docs(&self) -> EsResult<&[u32]> {
        match &self.term {
            Some(t) => t.docs(),
            None => Ok(&[]),
        }
    }
}

/// The bitmap of sorted rows: one insert per row for a sparse list, 64-row words otherwise.
fn sorted_bitmap(docs: &[u32], span: u32) -> RoaringBitmap {
    if (docs.len() as u64) * 64 < span as u64 {
        return RoaringBitmap::from_sorted_iter(docs.iter().copied()).unwrap_or_default();
    }
    let mut sink = BitSink::new();
    let mut i = 0;
    while i < docs.len() {
        let base = docs[i] & !63;
        let mut w = 0u64;
        while i < docs.len() && docs[i] - base < 64 {
            w |= 1u64 << (docs[i] - base);
            i += 1;
        }
        sink.put_word(base, w);
    }
    sink.finish()
}

/// The part of `docs` inside `lo..hi`.
fn slice(docs: &[u32], lo: u32, hi: u32) -> &[u32] {
    let a = docs.partition_point(|&d| d < lo);
    let b = a + docs[a..].partition_point(|&d| d < hi);
    &docs[a..b]
}

/// Membership in sorted rows for rows asked mostly in ascending order: gallops forward from the last
/// position, binary search over the part before it when a row goes back.
pub(crate) struct PostingsVerifier<'a> {
    docs: &'a [u32],
    pos: usize,
}

impl<'a> PostingsVerifier<'a> {
    pub(crate) fn new(docs: &'a [u32]) -> Self {
        PostingsVerifier { docs, pos: 0 }
    }

    #[inline]
    pub(crate) fn contains(&mut self, row: u32) -> bool {
        let d = self.docs;
        let p = self.pos;
        let i = if p < d.len() && d[p] < row {
            // forward: the first index at or after `row`, searched in growing steps from `p`
            let (mut lo, mut step) = (p + 1, 1usize);
            while lo + step < d.len() && d[lo + step] < row {
                lo += step;
                step *= 2;
            }
            let hi = (lo + step + 1).min(d.len());
            lo + d[lo..hi].partition_point(|&x| x < row)
        } else if p == 0 || d[p - 1] < row {
            p
        } else {
            d[..p].partition_point(|&x| x < row)
        };
        self.pos = i;
        i < d.len() && d[i] == row
    }
}

impl Verifier for PostingsVerifier<'_> {
    #[inline]
    fn matches(&mut self, row: u32) -> EsResult<bool> {
        Ok(self.contains(row))
    }
}

/// A verifier whose postings could not be read: every test reports the error.
struct Failed(crate::error::EsError);
impl Verifier for Failed {
    fn matches(&mut self, _row: u32) -> EsResult<bool> {
        Err(self.0.clone())
    }
}

impl Clause for TextTermLeaf {
    fn est(&self) -> Est {
        Est::exact(self.term.as_ref().map_or(0, |t| t.df()))
    }

    fn bitmap(&self, within: Option<&Within>) -> EsResult<RoaringBitmap> {
        let docs = self.docs()?;
        Ok(match within {
            None => sorted_bitmap(docs, self.rows),
            Some(Within::Rows(w)) => sorted_bitmap(slice(docs, w.start, w.end), w.end.saturating_sub(w.start)),
            Some(Within::Set(s)) => {
                let (Some(lo), Some(hi)) = (s.min(), s.max()) else {
                    return Ok(RoaringBitmap::new());
                };
                let part = slice(docs, lo, hi.saturating_add(1));
                if s.len() <= part.len() as u64 / 4 {
                    // few candidates: each looked up
                    let mut v = PostingsVerifier::new(part);
                    RoaringBitmap::from_sorted_iter(s.iter().filter(|&r| v.contains(r))).unwrap_or_default()
                } else {
                    let mut b = sorted_bitmap(part, hi - lo + 1);
                    b &= *s;
                    b
                }
            }
        })
    }

    fn verifier(&self) -> Option<Box<dyn Verifier + '_>> {
        Some(match self.docs() {
            Ok(d) => Box::new(PostingsVerifier::new(d)),
            Err(e) => Box::new(Failed(e)),
        })
    }

    fn const_score(&self) -> Option<f32> {
        // compiled only where nothing is scored
        Some(0.0)
    }

    fn name(&self) -> &'static str {
        "text_term"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verifier_and_bitmaps_agree_with_the_rows() {
        let mut seed = 0x2545_F491_4F6C_DD1Du64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for rows in [1u32, 64, 1000, 70_000, 200_003] {
            for step in [1u32, 2, 3, 63, 64, 65, 5000] {
                let docs: Vec<u32> = (0..rows)
                    .filter(|r| (r * 7 + next() as u32 % 3).is_multiple_of(step))
                    .collect();
                let want = RoaringBitmap::from_sorted_iter(docs.iter().copied()).unwrap();
                assert_eq!(sorted_bitmap(&docs, rows), want, "rows {rows} step {step}");
                // rows in random order, then ascending runs
                let mut v = PostingsVerifier::new(&docs);
                for _ in 0..2000 {
                    let r = (next() % rows as u64) as u32;
                    assert_eq!(v.contains(r), want.contains(r), "row {r}");
                }
                let mut v = PostingsVerifier::new(&docs);
                let mut r = 0;
                while r < rows {
                    assert_eq!(v.contains(r), want.contains(r), "row {r}");
                    r += 1 + (next() % 200) as u32;
                }
                let (a, b) = ((next() % rows as u64) as u32, (next() % rows as u64) as u32);
                let (a, b) = (a.min(b), a.max(b));
                let mut w = want.clone();
                w.remove_range(..a);
                w.remove_range(b..);
                assert_eq!(sorted_bitmap(slice(&docs, a, b), b - a), w);
            }
        }
    }
}
