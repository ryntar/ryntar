//! Phrase scorer (plan task 6.6): `match_phrase` (and a phrase inside other queries the scorers cover) over the
//! text index v3, in two phases: a conjunction of the terms' postings cursors with `advance` (led by the rarest
//! term), then, for a document every term holds, the positions of the terms decoded and matched by the legacy
//! matcher (`query::phrase_freq`: exact phrases for slop 0, Lucene's sloppy matcher otherwise). The score is
//! `sim.score(phrase frequency, norm)`, the legacy `phrase_lists` arithmetic; documents whose positions do not
//! form the phrase are not matches. The last word of a `match_phrase_prefix` is any of the terms it expands to
//! ([`AnyOf`], a merge of their cursors). Spans and intervals stay on whole postings lists.

use super::leaf_text::{Look, TermDocs};
use super::wand::{DocScorer, LAST_ROW};
use crate::error::{EsError, EsResult};
use crate::phrasematch::Repeats;
use crate::text::Bm25;
use crate::textfmt::{PostingsCursor, NO_MORE};
use std::cmp::Reverse;
use std::collections::{binary_heap::PeekMut, BinaryHeap};

/// The documents any of several terms stands in: their cursors merged by document, none decoded past what is asked.
struct AnyOf<'a> {
    cs: Vec<PostingsCursor<'a>>,
    /// the cursors not in `here`, by their documents
    heap: BinaryHeap<Reverse<(u32, usize)>>,
    /// the cursors whose positions in `doc` were read
    here: Vec<usize>,
    doc: u32,
    /// the documents of all terms together (one with several terms counts for each)
    df: u64,
    one: Vec<u32>,
}

impl<'a> AnyOf<'a> {
    fn new(terms: &'a [TermDocs]) -> EsResult<AnyOf<'a>> {
        let cs = terms.iter().map(TermDocs::cursor).collect::<EsResult<Vec<_>>>()?;
        let heap: BinaryHeap<_> = cs
            .iter()
            .enumerate()
            .filter(|(_, c)| c.doc() != NO_MORE)
            .map(|(i, c)| Reverse((c.doc(), i)))
            .collect();
        Ok(AnyOf {
            doc: heap.peek().map_or(NO_MORE, |t| t.0 .0),
            df: terms.iter().map(TermDocs::df).sum(),
            cs,
            heap,
            here: Vec::new(),
            one: Vec::new(),
        })
    }

    fn advance(&mut self, target: u32) -> u32 {
        if self.doc >= target {
            return self.doc;
        }
        for i in self.here.drain(..) {
            let d = self.cs[i].advance(target);
            if d != NO_MORE {
                self.heap.push(Reverse((d, i)));
            }
        }
        self.doc = loop {
            let Some(mut top) = self.heap.peek_mut() else {
                break NO_MORE;
            };
            let (d, i) = top.0;
            if d >= target {
                break d;
            }
            match self.cs[i].advance(target) {
                NO_MORE => {
                    PeekMut::pop(top);
                }
                d => top.0 .0 = d,
            }
        };
        self.doc
    }

    /// The positions of every term in the current document, ascending.
    fn positions(&mut self, out: &mut Vec<u32>) -> EsResult<()> {
        out.clear();
        while let Some(top) = self.heap.peek_mut().filter(|t| t.0 .0 == self.doc) {
            self.here.push(PeekMut::pop(top).0 .1);
        }
        for &i in &self.here {
            self.cs[i].positions(&mut self.one)?;
            out.extend_from_slice(&self.one);
        }
        if self.here.len() > 1 {
            out.sort_unstable();
        }
        Ok(())
    }
}

pub(crate) struct PhraseScorer<'a> {
    /// one cursor per word of the phrase, in phrase order
    cs: Vec<PostingsCursor<'a>>,
    /// the last word of a phrase prefix (numbered after the words of `cs`)
    any: Option<AnyOf<'a>>,
    /// for each phrase position its word in `cs`: a phrase may be one word many times
    word: Vec<usize>,
    /// cursor indexes by document frequency, rarest first
    order: Vec<usize>,
    offs: &'a [u32],
    slop: u32,
    repeats: Repeats,
    sim: &'a Bm25,
    norms: &'a [u8],
    tf: &'a crate::text::TextField,
    /// a match was scored, by the length of its field
    scored: bool,
    /// document frequency of the rarest word
    cost: u64,
    doc: u32,
    freq: f32,
    /// `doc` was found to have the phrase (else only its words are there)
    confirmed: bool,
    pos: Vec<Vec<u32>>,
    err: Option<EsError>,
    /// every word at its place (slop 0, no prefix)
    exact: bool,
    /// and none twice at one place: a row has the phrase at most as often as any word of it
    bounded: bool,
    looks: Vec<Look>,
    /// scores at or below this are not wanted; the rows up to `end` may have others
    thr: Option<f32>,
    end: Option<u32>,
    /// the frequency every word needs for a score above it, by the norm of the row
    least: Box<[f32; 256]>,
    /// (frequency in the row, word), and where the phrase may begin there
    by_freq: Vec<(u32, usize)>,
    starts: Vec<i64>,
}

impl<'a> PhraseScorer<'a> {
    /// `terms[i]` at offset `offs[i]` of the phrase (every term is in the segment). [`PhraseScorer::start`] finds
    /// the first match; without it the scorer only tells whether a row is one ([`PhraseScorer::is_match`]).
    pub(crate) fn new(terms: &'a [TermDocs], offs: &'a [u32], slop: u32, sim: &'a Bm25) -> EsResult<PhraseScorer<'a>> {
        let repeats = if slop > 0 {
            let words: Vec<[u32; 1]> = terms.iter().map(|t| [t.ti.ord]).collect();
            Repeats::of(&words.iter().map(|w| &w[..]).collect::<Vec<_>>())
        } else {
            Repeats::default()
        };
        Self::build(terms, None, offs, slop, repeats, sim)
    }

    /// The phrase of `lead` (at least one word) and, after it, any of `last`; `offs` has one offset more than
    /// `lead` has words. `repeats`: the positions that share words, by the terms of the whole shard.
    pub(crate) fn with_prefix(
        lead: &'a [TermDocs],
        last: &'a [TermDocs],
        offs: &'a [u32],
        slop: u32,
        repeats: Repeats,
        sim: &'a Bm25,
    ) -> EsResult<PhraseScorer<'a>> {
        Self::build(lead, Some(AnyOf::new(last)?), offs, slop, repeats, sim)
    }

    fn build(
        terms: &'a [TermDocs],
        any: Option<AnyOf<'a>>,
        offs: &'a [u32],
        slop: u32,
        repeats: Repeats,
        sim: &'a Bm25,
    ) -> EsResult<PhraseScorer<'a>> {
        let mut cs: Vec<PostingsCursor<'a>> = Vec::new();
        let mut known: std::collections::HashMap<u32, usize> = Default::default();
        let mut word = Vec::with_capacity(terms.len());
        for t in terms {
            let next = cs.len();
            let at = *known.entry(t.ti.ord).or_insert(next);
            if at == next {
                cs.push(t.cursor()?);
            }
            word.push(at);
        }
        if let Some(t) = terms.first() {
            t.tf.reads(crate::usage::POSITIONS | crate::usage::PROXIMITY);
        }
        let n = cs.len() + any.is_some() as usize;
        if any.is_some() {
            word.push(cs.len());
        }
        let df = |i: usize| {
            cs.get(i)
                .map_or_else(|| any.as_ref().map_or(0, |a| a.df), |c| c.df() as u64)
        };
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&i| (df(i), i));
        let cost = df(order[0]);
        Ok(PhraseScorer {
            pos: vec![Vec::new(); n],
            exact: slop == 0 && any.is_none(),
            bounded: slop == 0 && any.is_none(),
            looks: cs.iter().map(|_| Look::default()).collect(),
            thr: None,
            end: None,
            least: Box::new([0.0; 256]),
            by_freq: Vec::with_capacity(cs.len()),
            starts: Vec::new(),
            confirmed: false,
            cs,
            any,
            cost,
            word,
            order,
            offs,
            slop,
            repeats,
            sim,
            norms: &terms[0].tf.norms,
            tf: &terms[0].tf,
            scored: false,
            doc: 0,
            freq: 0.0,
            err: None,
        })
    }

    /// `twice`: the analyzer of the field may put a word twice at one place. A phrase that begins there counts twice, and
    /// more often than its other words are in the row, so these are no bounds of its score.
    pub(crate) fn with_words(mut self, twice: bool) -> PhraseScorer<'a> {
        self.bounded &= !twice;
        self
    }

    /// Moves to the first match from row `from` on.
    pub(crate) fn start(mut self, from: u32) -> PhraseScorer<'a> {
        self.doc = self.find(from);
        self
    }

    /// Whether `row` is a match; the rows asked ascend. Nothing past the row is read.
    pub(crate) fn is_match(&mut self, row: u32) -> EsResult<bool> {
        for k in 0..self.order.len() {
            if self.advance_word(self.order[k], row) != row {
                self.status()?;
                return Ok(false);
            }
        }
        Ok(self.freq_here()? > 0.0)
    }

    /// The words the scorer reads, and the document frequency of the rarest one.
    pub(crate) fn size(&self) -> (usize, u64) {
        (self.cs.len() + self.any.as_ref().map_or(0, |a| a.cs.len()), self.cost)
    }

    #[inline]
    fn advance_word(&mut self, i: usize, target: u32) -> u32 {
        match self.cs.get_mut(i) {
            Some(c) => c.advance(target),
            None => self.any.as_mut().map_or(NO_MORE, |a| a.advance(target)),
        }
    }

    /// The frequency of the phrase in the row every word is at.
    fn freq_here(&mut self) -> EsResult<f32> {
        if self.exact && self.word.len() > 1 {
            return self.exact_freq();
        }
        for (p, c) in self.pos.iter_mut().zip(&mut self.cs) {
            c.positions(p)?;
        }
        if let Some(a) = &mut self.any {
            a.positions(&mut self.pos[self.cs.len()])?;
        }
        Ok(if self.word.len() <= 8 {
            // (no allocation per candidate for the usual short phrase)
            let mut refs: [&[u32]; 8] = [&[]; 8];
            for (r, w) in refs.iter_mut().zip(&self.word) {
                *r = self.pos[*w].as_slice();
            }
            crate::query::phrase_freq(&refs[..self.word.len()], self.offs, self.slop, &self.repeats)
        } else {
            let refs: Vec<&[u32]> = self.word.iter().map(|w| self.pos[*w].as_slice()).collect();
            crate::query::phrase_freq(&refs, self.offs, self.slop, &self.repeats)
        })
    }

    /// How often an exact phrase is in the row, by the words with the fewest positions first: the many positions of a
    /// common word are read only where the others stand together.
    fn exact_freq(&mut self) -> EsResult<f32> {
        self.by_freq.clear();
        self.by_freq
            .extend(self.cs.iter().enumerate().map(|(w, c)| (c.freq(), w)));
        self.by_freq.sort_unstable();
        self.starts.clear();
        let mut first = true;
        for &(_, w) in &self.by_freq {
            self.cs[w].positions(&mut self.pos[w])?;
            let pos = self.pos[w].as_slice();
            for (n, j) in (0..self.word.len()).filter(|j| self.word[*j] == w).enumerate() {
                if n % 1024 == 1023 {
                    crate::util::in_time();
                }
                let off = self.offs[j] as i64;
                if first {
                    self.starts.extend(pos.iter().map(|&p| p as i64 - off));
                    self.starts.dedup();
                    first = false;
                    continue;
                }
                // (both ascend)
                let mut at = 0;
                self.starts.retain(|s| {
                    let p = s + off;
                    at = seek(pos, at, p);
                    pos.get(at).is_some_and(|&x| x as i64 == p)
                });
                if self.starts.is_empty() {
                    return Ok(0.0);
                }
            }
        }
        // (a place that has the first word twice counts twice)
        let (pos, off) = (self.pos[self.word[0]].as_slice(), self.offs[0] as i64);
        let (mut at, mut n) = (0, 0);
        for s in &self.starts {
            let p = s + off;
            at = seek(pos, at, p);
            while pos.get(at).is_some_and(|&x| x as i64 == p) {
                at += 1;
                n += 1;
            }
        }
        Ok(n as f32)
    }

    /// The first row `>= target` in a range whose bound is above the threshold.
    fn in_range(&mut self, mut target: u32, thr: f32) -> u32 {
        while self.end.is_none_or(|e| target > e) {
            crate::util::paced(self.cs.len());
            let lead = self.order[0];
            let mut end = self.looks[lead].group_end(&self.cs[lead], target);
            if self.range_bound(target, end) > thr {
                end = self.looks[lead].block_end(&self.cs[lead], target);
                if self.range_bound(target, end) > thr {
                    self.end = Some(end);
                    return target;
                }
            }
            if end >= LAST_ROW {
                return NO_MORE;
            }
            target = end + 1;
        }
        target
    }

    /// An upper bound of the scores in `target..=end`: of the word that allows least.
    fn range_bound(&mut self, target: u32, end: u32) -> f32 {
        if !self.bounded {
            return self.sim.max();
        }
        let mut least = f32::INFINITY;
        for (l, c) in self.looks.iter_mut().zip(&self.cs) {
            least = least.min(l.bound_upto(c, self.sim, self.sim.max(), target, end));
        }
        least
    }

    /// The first row `>= target` that has the phrase, and above the threshold if there is one.
    fn find(&mut self, target: u32) -> u32 {
        let mut row = self.approx(target);
        while row != NO_MORE {
            self.doc = row;
            if self.thr.is_none_or(|t| self.bound_here() > t) && self.confirm() {
                return row;
            }
            if self.err.is_some() {
                return NO_MORE;
            }
            row = self.approx(row + 1);
        }
        NO_MORE
    }

    /// The first row `>= target` where every word is.
    fn approx(&mut self, mut target: u32) -> u32 {
        self.confirmed = false;
        if self.err.is_some() {
            return NO_MORE;
        }
        'outer: loop {
            crate::util::paced(1 + self.word.len());
            if let Some(thr) = self.thr {
                target = self.in_range(target, thr);
            }
            if target == NO_MORE {
                return NO_MORE;
            }
            let lead = self.order[0];
            target = self.advance_word(lead, target);
            if target == NO_MORE {
                return NO_MORE;
            }
            // (a word that is there too rarely ends it before the others are looked for)
            let least = match self.thr {
                Some(_) => self.least[self.norms[target as usize] as usize],
                None => 0.0,
            };
            let rare = |s: &Self, i: usize| s.thr.is_some() && (s.cs[i].freq() as f32) < least;
            if rare(self, lead) {
                target += 1;
                continue;
            }
            for k in 1..self.order.len() {
                let i = self.order[k];
                let d = self.advance_word(i, target);
                if d != target {
                    target = d;
                    continue 'outer;
                }
                if rare(self, i) {
                    target += 1;
                    continue 'outer;
                }
            }
            return target;
        }
    }
}

/// The first place from `at` on that is not before `p`.
#[inline]
fn seek(pos: &[u32], mut at: usize, p: i64) -> usize {
    for _ in 0..8 {
        match pos.get(at) {
            Some(&x) if (x as i64) < p => at += 1,
            _ => return at,
        }
    }
    at + pos[at..].partition_point(|&x| (x as i64) < p)
}

impl DocScorer for PhraseScorer<'_> {
    #[inline]
    fn doc(&self) -> u32 {
        self.doc
    }

    fn next(&mut self) -> u32 {
        if self.doc != NO_MORE {
            self.doc = self.find(self.doc + 1);
        }
        self.doc
    }

    fn advance(&mut self, target: u32) -> u32 {
        if self.doc < target {
            self.doc = self.find(target);
        }
        self.doc
    }

    #[inline]
    fn score(&mut self) -> f32 {
        if !self.scored {
            self.scored = true;
            self.tf.reads(crate::usage::NORMS);
        }
        self.sim.score(self.freq, self.norms[self.doc as usize])
    }

    fn max_score(&self) -> f32 {
        self.sim.max()
    }

    fn set_min_competitive(&mut self, thr: f32) {
        if self.bounded && self.thr.is_none_or(|t| t < thr) {
            self.thr = Some(thr);
            self.sim.least_freqs(thr, &mut self.least);
        }
    }

    fn block_end(&mut self, target: u32) -> u32 {
        match (self.exact, self.order[0]) {
            (true, l) => self.looks[l].block_end(&self.cs[l], target),
            _ => LAST_ROW,
        }
    }

    fn group_end(&mut self, target: u32) -> u32 {
        match (self.exact, self.order[0]) {
            (true, l) => self.looks[l].group_end(&self.cs[l], target),
            _ => LAST_ROW,
        }
    }

    fn bound_upto(&mut self, target: u32, end: u32) -> f32 {
        self.range_bound(target, end)
    }

    fn approach(&mut self, target: u32) -> u32 {
        if self.doc < target {
            self.doc = self.approx(target);
        }
        self.doc
    }

    fn bound_here(&mut self) -> f32 {
        match self.cs.iter().map(|c| c.freq()).min() {
            Some(f) if self.bounded && self.doc != NO_MORE => self.sim.score(f as f32, self.norms[self.doc as usize]),
            _ => self.sim.max(),
        }
    }

    fn confirm(&mut self) -> bool {
        if !self.confirmed && self.err.is_none() {
            match self.freq_here() {
                Ok(f) => (self.freq, self.confirmed) = (f, f > 0.0),
                Err(e) => self.err = Some(e),
            }
        }
        self.confirmed
    }

    fn cost(&self) -> u64 {
        self.cost
    }

    fn status(&self) -> EsResult<()> {
        if let Some(e) = &self.err {
            return Err(e.clone());
        }
        for c in self.cs.iter().chain(self.any.iter().flat_map(|a| &a.cs)) {
            c.status()?;
        }
        Ok(())
    }
}
