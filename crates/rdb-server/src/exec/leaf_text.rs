//! Text term leaves over the text index v3 (`textfmt.rs`): the unscored term clause and the BM25 term scorer.
//!
//! - [`TextTermLeaf`]: a `term` query on a text field, or a `match` whose text analyzes to one term, in filter
//!   context or in a request that needs no scores. Its rows are the term's postings (deleted rows included, as
//!   the clause contract allows): the estimate is the term's document frequency, the verifier advances a
//!   postings cursor (a row asked out of order starts a new cursor), and bitmaps are built from the documents
//!   of the cursor inside the window or candidate range asked.
//! - [`TermScorer`]: the same postings with BM25 scores, `sim.score(freq, norm)` exactly as the legacy
//!   `term_res` computes them, and block-max skipping once a top-k collector says which score is competitive.

use super::clause::{BitSink, Clause, Est, Verifier, Within};
use super::wand::{loose, DocScorer, Filled, LAST_ROW};
use crate::error::{EsError, EsResult};
use crate::text::{Bm25, TextField};
use crate::textfmt::{PostingsCursor, TermInfo, GROUP, NO_MORE};
use rdb_common::sync::Arc;
use roaring::RoaringBitmap;

/// One term of a segment's text index.
pub(crate) struct TermDocs {
    pub(crate) tf: Arc<TextField>,
    pub(crate) ti: TermInfo,
}

impl TermDocs {
    /// The term in the index, `None` when the segment has no row with it.
    pub(crate) fn open(tf: Arc<TextField>, term: &str) -> EsResult<Option<TermDocs>> {
        Ok(tf.term_info(term)?.map(|ti| TermDocs { tf, ti }))
    }

    /// Rows holding the term (deleted rows included).
    pub(crate) fn df(&self) -> u64 {
        self.ti.df as u64
    }

    pub(crate) fn cursor(&self) -> EsResult<PostingsCursor<'_>> {
        self.tf.postings(&self.ti)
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

    /// The documents in `lo..hi`, ascending.
    fn docs_in(&self, lo: u32, hi: u32) -> EsResult<Vec<u32>> {
        let mut out = Vec::new();
        let Some(t) = &self.term else { return Ok(out) };
        let mut c = t.cursor()?;
        if lo == 0 && hi >= self.rows {
            out.reserve(t.df() as usize);
            c.add_all(&mut out);
        } else {
            let mut d = c.advance(lo);
            while d < hi {
                out.push(d);
                d = c.next();
            }
        }
        c.status()?;
        Ok(out)
    }
}

/// The bitmap of sorted rows: one insert per row for a sparse list, 64-row words otherwise.
pub(crate) fn sorted_bitmap(docs: &[u32], span: u32) -> RoaringBitmap {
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

/// Membership in a term's postings for rows asked mostly in ascending order: a cursor advanced to each row,
/// replaced by a new one when a row goes back.
pub(crate) struct CursorVerifier<'a> {
    t: &'a TermDocs,
    c: PostingsCursor<'a>,
    /// the last row asked (the cursor is at the first document >= it)
    last: u32,
}

impl<'a> CursorVerifier<'a> {
    pub(crate) fn new(t: &'a TermDocs) -> EsResult<Self> {
        Ok(CursorVerifier {
            t,
            c: t.cursor()?,
            last: 0,
        })
    }

    #[inline]
    pub(crate) fn contains(&mut self, row: u32) -> EsResult<bool> {
        if row < self.last {
            self.c = self.t.cursor()?;
        }
        self.last = row;
        let d = self.c.advance(row);
        if d == NO_MORE {
            self.c.status()?;
        }
        Ok(d == row)
    }
}

impl Verifier for CursorVerifier<'_> {
    #[inline]
    fn matches(&mut self, row: u32) -> EsResult<bool> {
        self.contains(row)
    }
}

/// A verifier that matches nothing.
pub(crate) struct NoRows;
impl Verifier for NoRows {
    fn matches(&mut self, _row: u32) -> EsResult<bool> {
        Ok(false)
    }
}

/// A verifier whose postings could not be read: every test reports the error.
pub(crate) struct Failed(pub(crate) EsError);
impl Verifier for Failed {
    fn matches(&mut self, _row: u32) -> EsResult<bool> {
        Err(self.0.clone())
    }
}

impl Clause for TextTermLeaf {
    fn est(&self) -> Est {
        Est::exact(self.term.as_ref().map_or(0, |t| t.df()))
    }

    fn as_term(&self) -> Option<Option<&TermDocs>> {
        Some(self.term.as_ref())
    }

    fn bitmap(&self, within: Option<&Within>) -> EsResult<RoaringBitmap> {
        Ok(match within {
            None => sorted_bitmap(&self.docs_in(0, self.rows)?, self.rows),
            Some(Within::Rows(w)) => sorted_bitmap(&self.docs_in(w.start, w.end)?, w.end.saturating_sub(w.start)),
            Some(Within::Set(s)) => {
                let (Some(lo), Some(hi)) = (s.min(), s.max()) else {
                    return Ok(RoaringBitmap::new());
                };
                let Some(t) = &self.term else {
                    return Ok(RoaringBitmap::new());
                };
                if s.len() <= t.df() / 4 {
                    // few candidates: each looked up
                    let mut v = CursorVerifier::new(t)?;
                    let mut out = Vec::new();
                    for r in s.iter() {
                        if v.contains(r)? {
                            out.push(r);
                        }
                    }
                    RoaringBitmap::from_sorted_iter(out).unwrap_or_default()
                } else {
                    let mut b = sorted_bitmap(&self.docs_in(lo, hi.saturating_add(1))?, hi - lo + 1);
                    b &= *s;
                    b
                }
            }
        })
    }

    fn verifier(&self) -> Option<Box<dyn Verifier + '_>> {
        Some(match &self.term {
            None => Box::new(NoRows),
            Some(t) => match CursorVerifier::new(t) {
                Ok(v) => Box::new(v),
                Err(e) => Box::new(Failed(e)),
            },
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

/// How many rows that are not in `deletes` have all the terms. The rows of the rarest are taken from one part of the
/// segment after another; which of them another term has is told by marks of all its rows in the part, or, where it is far
/// more frequent, by looking each up.
pub(crate) fn count_all(mut terms: Vec<&TermDocs>, deletes: Option<&RoaringBitmap>, rows: u32) -> EsResult<u64> {
    const ROWS: usize = 1 << 16;
    /// how a term is asked
    enum Ask {
        /// a byte per row (the frequent ones: many rows are near each other)
        Bytes,
        Bits,
        LookUp,
    }
    terms.sort_by_key(|t| t.df());
    let Some((lead, others)) = terms.split_first() else {
        return Ok(0);
    };
    let mut c = lead.cursor()?;
    let mut others = others
        .iter()
        .map(|t| {
            let ask = match t.df() {
                df if df / 16 >= lead.df() => Ask::LookUp,
                df if df > u64::from(rows) / 64 => Ask::Bytes,
                _ => Ask::Bits,
            };
            Ok((t.cursor()?, ask))
        })
        .collect::<EsResult<Vec<_>>>()?;
    fn keep(rows: &mut [u32], mut has: impl FnMut(u32) -> bool) -> usize {
        let mut n = 0;
        for i in 0..rows.len() {
            let d = rows[i];
            rows[n] = d;
            n += usize::from(has(d));
        }
        n
    }
    let (mut found, mut bits) = (vec![0u32; ROWS], [0u64; ROWS / 64]);
    let mut bytes = Box::new([0u8; ROWS]);
    let mut n = 0;
    while c.doc() < rows {
        crate::util::paced(1024);
        let lo = c.doc() - c.doc() % ROWS as u32;
        let hi = lo.saturating_add(ROWS as u32).min(rows);
        let mut k = c.docs_before(hi, &mut found);
        for (o, ask) in &mut others {
            let of = &mut found[..k];
            let Some(&first) = of.first() else {
                break;
            };
            k = match ask {
                Ask::LookUp => keep(of, |d| o.advance_docs(d) == d),
                Ask::Bytes => {
                    bytes.fill(0);
                    o.advance_docs(first);
                    o.set_bytes(hi, &mut bytes);
                    keep(of, |d| bytes[d as usize % ROWS] != 0)
                }
                Ask::Bits => {
                    bits.fill(0);
                    o.advance_docs(first);
                    o.set_bits(lo, hi, &mut bits);
                    keep(of, |d| bits[d as usize % ROWS / 64] >> (d % 64) & 1 != 0)
                }
            };
        }
        if let Some(gone) = deletes {
            k = keep(&mut found[..k], |d| !gone.contains(d));
        }
        n += k as u64;
    }
    c.status()?;
    others.iter().try_for_each(|(o, _)| o.status())?;
    Ok(n)
}

/// A look at the bounds of a term's postings ahead of its cursor. The rows asked for ascend.
#[derive(Default)]
pub(crate) struct Look {
    /// the block of the row last asked for (the cursor's or a later one), and its bound once known
    block: usize,
    bound: Option<f32>,
}

impl Look {
    /// The block that has the first row `>= target`; the number of blocks when there is none.
    #[inline]
    fn at(&mut self, c: &PostingsCursor, target: u32) -> usize {
        let k = c.block_with(self.block.max(c.block()), target);
        if k != self.block {
            self.block = k;
            self.bound = None;
        }
        k
    }

    #[inline]
    pub(crate) fn block_end(&mut self, c: &PostingsCursor, target: u32) -> u32 {
        match self.at(c, target) {
            k if k < c.blocks() => c.last_of(k),
            _ => LAST_ROW,
        }
    }

    pub(crate) fn group_end(&mut self, c: &PostingsCursor, target: u32) -> u32 {
        match self.at(c, target) {
            k if k < c.blocks() => c.last_of((k / GROUP * GROUP + GROUP).min(c.blocks()) - 1),
            _ => LAST_ROW,
        }
    }

    /// The greatest score of a row in `target..=end`; `max`: of any row.
    #[inline]
    pub(crate) fn bound_upto(&mut self, c: &PostingsCursor, sim: &Bm25, max: f32, target: u32, end: u32) -> f32 {
        let (k, nb) = (self.at(c, target), c.blocks());
        if k >= nb {
            return 0.0;
        }
        if c.last_of(k) >= end {
            return *self.bound.get_or_insert_with(|| c.block_bound(k, sim));
        }
        Self::over(c, sim, max, k, c.block_with(k, end).min(nb - 1))
    }

    fn over(c: &PostingsCursor, sim: &Bm25, max: f32, mut k: usize, last: usize) -> f32 {
        if !c.has_bounds() && last - k > GROUP {
            return max;
        }
        let mut b = 0f32;
        while k <= last {
            // (a few blocks of a group by themselves, more by the bound of the group)
            let stop = (k / GROUP * GROUP + GROUP).min(last + 1);
            match (stop - k > 4).then_some(k / GROUP).and_then(|g| c.group_bound(g, sim)) {
                Some(g) => b = b.max(g),
                None => (k..stop).for_each(|k| b = b.max(c.block_bound(k, sim))),
            }
            k = stop;
        }
        b
    }
}

/// BM25 scores of one term's postings (the legacy `term_res` arithmetic).
pub(crate) struct TermScorer<'a> {
    c: PostingsCursor<'a>,
    sim: &'a Bm25,
    norms: &'a [u8],
    max: f32,
    /// scores at or below this are not wanted (top-k threshold), `None`: every document
    thr: Option<f32>,
    /// the block the cursor may stay in (its bound is above the threshold)
    checked_block: usize,
    look: Look,
}

impl<'a> TermScorer<'a> {
    pub(crate) fn new(t: &'a TermDocs, sim: &'a Bm25) -> EsResult<TermScorer<'a>> {
        let c = t.cursor()?;
        t.tf.reads(crate::usage::NORMS);
        let max = match c.has_bounds() {
            true => {
                (0..c.blocks().div_ceil(GROUP)).fold(0f32, |m, g| m.max(c.group_bound(g, sim).unwrap_or(sim.max())))
            }
            false => (0..c.blocks()).fold(0f32, |m, b| m.max(c.block_bound(b, sim))),
        };
        Ok(TermScorer {
            c,
            sim,
            norms: &t.tf.norms,
            max,
            thr: None,
            checked_block: usize::MAX,
            look: Look::default(),
        })
    }

    /// Moves from the current document past the blocks whose bound is not above the threshold.
    #[inline]
    fn skip_blocks(&mut self) -> u32 {
        let d = self.c.doc();
        if self.thr.is_none() || d == NO_MORE || self.c.block() == self.checked_block {
            return d;
        }
        self.jump_from(self.c.block())
    }

    /// Moves to the first document of the first block `>= k` whose bound is above the threshold (the bounds
    /// are read from the skip table: the blocks passed over are not decoded); `k` is the cursor's block or a
    /// later one.
    fn jump_from(&mut self, mut k: usize) -> u32 {
        let Some(thr) = self.thr else { return self.c.doc() };
        let nb = self.c.blocks();
        while k < nb {
            if k.is_multiple_of(GROUP) && self.c.group_bound(k / GROUP, self.sim).is_some_and(|b| b <= thr) {
                k += GROUP;
                continue;
            }
            if self.c.block_bound(k, self.sim) > thr {
                break;
            }
            k += 1;
        }
        if k >= nb {
            return self.c.advance(NO_MORE);
        }
        if k > self.c.block() {
            // the first document of block `k` is the one after the last of block `k - 1`
            self.c.advance(self.c.last_of(k - 1) + 1);
        }
        self.checked_block = k;
        self.c.doc()
    }
}

impl DocScorer for TermScorer<'_> {
    #[inline]
    fn doc(&self) -> u32 {
        self.c.doc()
    }

    #[inline]
    fn next(&mut self) -> u32 {
        if self.thr.is_some() && self.c.last_in_block() {
            // (the next block is not decoded unless its bound is above the threshold)
            return self.jump_from(self.c.block() + 1);
        }
        self.c.next();
        self.skip_blocks()
    }

    #[inline]
    fn advance(&mut self, target: u32) -> u32 {
        self.c.advance(target);
        self.skip_blocks()
    }

    #[inline]
    fn score(&mut self) -> f32 {
        let d = self.c.doc();
        self.sim.score(self.c.freq() as f32, self.norms[d as usize])
    }

    fn max_score(&self) -> f32 {
        self.max
    }

    fn cost(&self) -> u64 {
        self.c.df() as u64
    }

    fn set_min_competitive(&mut self, thr: f32) {
        self.thr = Some(thr);
        self.checked_block = usize::MAX;
    }

    fn block_end(&mut self, target: u32) -> u32 {
        self.look.block_end(&self.c, target)
    }

    fn group_end(&mut self, target: u32) -> u32 {
        self.look.group_end(&self.c, target)
    }

    fn by_blocks(&self) -> bool {
        true
    }

    fn best(&mut self, end: u32, rest: f64, thr: f32, out: &mut Vec<(u32, f32)>) {
        let (sim, norms) = (self.sim, self.norms);
        self.c.each_before(end.saturating_add(1), |docs, freqs| {
            for (&d, &f) in docs.iter().zip(freqs) {
                let s = sim.score(f as f32, norms[d as usize]);
                if loose(s as f64 + rest) > thr {
                    out.push((d, s));
                }
            }
        });
    }

    fn fill(&mut self, end: u32, out: &mut Filled) {
        let (sim, norms) = (self.sim, self.norms);
        self.c.each_before(end, |docs, freqs| {
            for (&d, &f) in docs.iter().zip(freqs) {
                out.put(d, sim.score(f as f32, norms[d as usize]));
            }
        });
    }

    fn bound_upto(&mut self, target: u32, end: u32) -> f32 {
        self.look.bound_upto(&self.c, self.sim, self.max, target, end)
    }

    fn status(&self) -> EsResult<()> {
        self.c.status()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A term in every row of 5000 (40 blocks) with frequencies and lengths that vary in runs, so that some
    /// blocks are below a threshold and others above.
    fn field() -> Arc<TextField> {
        let reg = crate::analysis::Registry::from_settings(&serde_json::json!({})).unwrap();
        let m =
            crate::mapping::Mapping::from_json(&serde_json::json!({"properties": {"t": {"type": "text"}}})).unwrap();
        let f = m.get("t").unwrap().clone();
        let n = 5000u32;
        let rows: Vec<Option<Vec<Arc<str>>>> = (0..n)
            .map(|r| {
                let run = r / 300;
                let freq = if run % 3 == 0 { 1 } else { 1 + (r * 7 + run) % 6 };
                let filler = (r * 13 + run * 5) % 40;
                let mut words: Vec<String> = (0..freq).map(|_| "zq".to_string()).collect();
                words.extend((0..filler).map(|i| format!("w{}", i % 9)));
                Some(vec![words.join(" ").into()])
            })
            .collect();
        let st: Arc<dyn rdb_format::storage::Storage> = Arc::new(rdb_format::storage::MemStorage::new());
        let get = |r: u32| -> EsResult<Option<Vec<Arc<str>>>> { Ok(rows[r as usize].clone()) };
        TextField::build_to(&f, &reg, n, &get, &st, "t").unwrap();
        Arc::new(TextField::open(st, "t").unwrap())
    }

    #[test]
    fn block_skipping_keeps_every_competitive_document() {
        let tf = field();
        let t = TermDocs::open(tf.clone(), "zq").unwrap().unwrap();
        assert!(t.cursor().unwrap().blocks() > 30);
        let sim = Bm25::new(1.0, 1.3, tf.doc_count, tf.sum_ttf);
        let mut all = Vec::new();
        let mut s = TermScorer::new(&t, &sim).unwrap();
        while s.doc() != NO_MORE {
            all.push((s.doc(), s.score()));
            s.next();
        }
        s.status().unwrap();
        assert_eq!(all.len(), 5000);
        let mut scores: Vec<f32> = all.iter().map(|x| x.1).collect();
        scores.sort_by(f32::total_cmp);
        for q in [0usize, 100, 2500, 4000, 4990, 4999] {
            let thr = scores[q];
            let want: Vec<(u32, f32)> = all.iter().copied().filter(|x| x.1 > thr).collect();
            // by `next`, the threshold known from the start
            let mut s = TermScorer::new(&t, &sim).unwrap();
            s.set_min_competitive(thr);
            let mut got = Vec::new();
            let mut d = s.advance(0);
            let mut visited = 0;
            while d != NO_MORE {
                visited += 1;
                let sc = s.score();
                if sc > thr {
                    got.push((d, sc));
                }
                d = s.next();
            }
            s.status().unwrap();
            assert_eq!(got, want, "threshold {thr}");
            if q >= 4000 {
                assert!(visited < 5000, "nothing skipped at {thr}");
            }
            // by `advance` in steps
            for step in [1u32, 7, 129, 1000] {
                let mut s = TermScorer::new(&t, &sim).unwrap();
                s.set_min_competitive(thr);
                let mut target = 0u32;
                loop {
                    let d = s.advance(target);
                    // no competitive document is passed over
                    let first = want.iter().find(|x| x.0 >= target).map_or(NO_MORE, |x| x.0);
                    assert!(
                        d <= first,
                        "threshold {thr} step {step} target {target}: {d} past {first}"
                    );
                    if d == NO_MORE {
                        break;
                    }
                    assert_eq!(s.score().to_bits(), all[d as usize].1.to_bits());
                    target = d + step;
                }
                s.status().unwrap();
            }
        }
    }

    #[test]
    fn sorted_bitmaps_agree_with_the_rows() {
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
            }
        }
    }
}
