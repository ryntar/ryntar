//! Phrase scorer (plan task 6.6): `match_phrase` (and a phrase inside other queries the scorers cover) over the
//! text index v3, in two phases: a conjunction of the terms' postings cursors with `advance` (led by the rarest
//! term), then, for a document every term holds, the positions of the terms decoded and matched by the legacy
//! matcher (`query::phrase_freq`: exact phrases for slop 0, Lucene's sloppy matcher otherwise). The score is
//! `sim.score(phrase frequency, norm)`, the legacy `phrase_lists` arithmetic; documents whose positions do not
//! form the phrase are not matches. `match_phrase_prefix`, spans and intervals stay on whole postings lists.

use super::leaf_text::TermDocs;
use super::wand::DocScorer;
use crate::error::{EsError, EsResult};
use crate::phrasematch::Repeats;
use crate::text::Bm25;
use crate::textfmt::{PostingsCursor, NO_MORE};

pub(crate) struct PhraseScorer<'a> {
    /// one cursor per word of the phrase, in phrase order
    cs: Vec<PostingsCursor<'a>>,
    /// for each phrase position its word in `cs`: a phrase may be one word many times
    word: Vec<usize>,
    /// cursor indexes by document frequency, rarest first
    order: Vec<usize>,
    offs: &'a [u32],
    slop: u32,
    repeats: Repeats,
    sim: &'a Bm25,
    norms: &'a [u8],
    doc: u32,
    freq: f32,
    pos: Vec<Vec<u32>>,
    err: Option<EsError>,
}

impl<'a> PhraseScorer<'a> {
    /// `terms[i]` at offset `offs[i]` of the phrase (every term is in the segment).
    pub(crate) fn new(terms: &'a [TermDocs], offs: &'a [u32], slop: u32, sim: &'a Bm25) -> EsResult<PhraseScorer<'a>> {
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
        let mut order: Vec<usize> = (0..cs.len()).collect();
        order.sort_by_key(|&i| (cs[i].df(), i));
        let repeats = if slop > 0 {
            let words: Vec<[u32; 1]> = terms.iter().map(|t| [t.ti.ord]).collect();
            Repeats::of(&words.iter().map(|w| &w[..]).collect::<Vec<_>>())
        } else {
            Repeats::default()
        };
        let mut s = PhraseScorer {
            pos: vec![Vec::new(); cs.len()],
            cs,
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
        let first = s.cs[s.order[0]].doc();
        s.doc = s.find(first);
        Ok(s)
    }

    /// The first document `>= target` where every term is and the positions form the phrase.
    fn find(&mut self, mut target: u32) -> u32 {
        'outer: loop {
            if target == NO_MORE {
                return NO_MORE;
            }
            let lead = self.order[0];
            target = self.cs[lead].advance(target);
            if target == NO_MORE {
                return NO_MORE;
            }
            for k in 1..self.order.len() {
                let i = self.order[k];
                let d = self.cs[i].advance(target);
                if d != target {
                    target = d;
                    continue 'outer;
                }
            }
            // every term is in `target`: match the positions
            for (i, c) in self.cs.iter_mut().enumerate() {
                if let Err(e) = c.positions(&mut self.pos[i]) {
                    self.err = Some(e);
                    return NO_MORE;
                }
            }
            let fr = if self.word.len() <= 8 {
                // (no allocation per candidate for the usual short phrase)
                let mut refs: [&[u32]; 8] = [&[]; 8];
                for (r, w) in refs.iter_mut().zip(&self.word) {
                    *r = self.pos[*w].as_slice();
                }
                crate::query::phrase_freq(&refs[..self.word.len()], self.offs, self.slop, &self.repeats)
            } else {
                let refs: Vec<&[u32]> = self.word.iter().map(|w| self.pos[*w].as_slice()).collect();
                crate::query::phrase_freq(&refs, self.offs, self.slop, &self.repeats)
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
        self.cs[self.order[0]].df() as u64
    }

    fn status(&self) -> EsResult<()> {
        if let Some(e) = &self.err {
            return Err(e.clone());
        }
        for c in &self.cs {
            c.status()?;
        }
        Ok(())
    }
}
