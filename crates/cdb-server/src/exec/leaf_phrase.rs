//! Phrase scorer (plan task 6.6): `match_phrase` (and a phrase inside other queries the scorers cover) over the
//! text index v3, in two phases: a conjunction of the terms' postings cursors with `advance` (led by the rarest
//! term), then, for a document every term holds, the positions of the terms decoded and matched by the legacy
//! matcher (`query::phrase_freq`: exact phrases for slop 0, Lucene's sloppy matcher otherwise). The score is
//! `sim.score(phrase frequency, norm)`, the legacy `phrase_lists` arithmetic; documents whose positions do not
//! form the phrase are not matches. The last word of a `match_phrase_prefix` is any of the terms it expands to
//! ([`AnyOf`], a merge of their cursors). Spans and intervals stay on whole postings lists.

use super::leaf_text::TermDocs;
use super::wand::DocScorer;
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
    /// document frequency of the rarest word
    cost: u64,
    doc: u32,
    freq: f32,
    pos: Vec<Vec<u32>>,
    err: Option<EsError>,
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
        let mut s = PhraseScorer {
            pos: vec![Vec::new(); n],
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
            doc: 0,
            freq: 0.0,
            err: None,
        };
        s.doc = 0;
        Ok(s)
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

    /// The first document `>= target` where every term is and the positions form the phrase.
    fn find(&mut self, mut target: u32) -> u32 {
        'outer: loop {
            crate::util::paced(1 + self.word.len());
            if target == NO_MORE {
                return NO_MORE;
            }
            let lead = self.order[0];
            target = self.advance_word(lead, target);
            if target == NO_MORE {
                return NO_MORE;
            }
            for k in 1..self.order.len() {
                let i = self.order[k];
                let d = self.advance_word(i, target);
                if d != target {
                    target = d;
                    continue 'outer;
                }
            }
            // every term is in `target`: match the positions
            let fr = match self.freq_here() {
                Ok(f) => f,
                Err(e) => {
                    self.err = Some(e);
                    return NO_MORE;
                }
            };
            if fr > 0.0 {
                self.freq = fr;
                return target;
            }
            target += 1;
        }
    }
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
        self.sim.score(self.freq, self.norms[self.doc as usize])
    }

    fn max_score(&self) -> f32 {
        self.sim.max()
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
