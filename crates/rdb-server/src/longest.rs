//! The longest word of a list that a text has at a place: the user dictionaries of `kuromoji` and `nori`.
use std::collections::HashMap;

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Longest {
    /// the words in order, each with its number
    words: Vec<(Vec<u16>, usize)>,
    /// first unit → the words that begin with it, a range of `words`
    first: HashMap<u16, (usize, usize)>,
}

impl Longest {
    /// Of equal words the first counts, an empty one is never found.
    pub fn new<'a>(words: impl Iterator<Item = &'a [u16]>) -> Longest {
        let mut words: Vec<(Vec<u16>, usize)> = words.enumerate().map(|(i, w)| (w.to_vec(), i)).collect();
        words.sort_unstable();
        words.dedup_by(|b, a| a.0 == b.0);
        let mut first: HashMap<u16, (usize, usize)> = HashMap::new();
        for (i, (w, _)) in words.iter().enumerate() {
            if let Some(u) = w.first() {
                first.entry(*u).or_insert((i, i)).1 = i + 1;
            }
        }
        Longest { words, first }
    }

    /// The number of the longest word that starts at `pos`.
    pub fn find(&self, text: &[u16], pos: usize) -> Option<usize> {
        let (mut lo, mut hi) = *self.first.get(text.get(pos)?)?;
        let (mut found, mut len) = (None, 1);
        // the words in lo..hi share the first `len` units with the text; one that ends there is the first of them
        loop {
            if self.words[lo].0.len() == len {
                found = Some(self.words[lo].1);
                lo += 1;
            }
            let Some(next) = text.get(pos + len).filter(|_| lo < hi) else {
                break;
            };
            lo += self.words[lo..hi].partition_point(|w| w.0[len] < *next);
            hi = lo + self.words[lo..hi].partition_point(|w| w.0[len] == *next);
            if lo == hi {
                break;
            }
            len += 1;
        }
        crate::analysis::work(2 * len);
        found
    }
}

/// The end of the run of characters a place is in, for a scan that is made again at each place of the run.
#[derive(Clone, Copy, Default)]
pub(crate) struct Run {
    pub end: usize,
    /// whether the run ends there, not only the look at it
    pub closed: bool,
}

impl Run {
    /// The end of the run `pos` is in, `most` characters after it at most; `goes_on`: whether a character belongs to it.
    /// (The places of a run are asked in order.)
    pub fn end_from(&mut self, pos: usize, len: usize, most: usize, mut goes_on: impl FnMut(usize) -> bool) -> usize {
        if self.end <= pos {
            *self = Run {
                end: pos + 1,
                closed: false,
            };
        }
        let limit = len.min(pos + most);
        let from = self.end;
        while !self.closed && self.end < limit {
            match goes_on(self.end) {
                true => self.end += 1,
                false => self.closed = true,
            }
        }
        crate::analysis::work(1 + self.end - from);
        self.end
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_longest_word_is_found() {
        let units = |s: &str| s.encode_utf16().collect::<Vec<u16>>();
        let words: Vec<Vec<u16>> = ["ab", "abcd", "b", "abc", "ab", "", "x", "abce"].map(units).into();
        let l = Longest::new(words.iter().map(|w| w.as_slice()));
        for (text, pos, found) in [
            ("abcd", 0, Some(1)),
            ("abcf", 0, Some(3)),
            ("abx", 0, Some(0)),
            ("ab", 0, Some(0)),
            ("a", 0, None),
            ("zab", 1, Some(0)),
            ("zab", 2, Some(2)),
            ("zab", 3, None),
        ] {
            assert_eq!(l.find(&units(text), pos), found, "{text} {pos}");
        }
        assert_eq!(Longest::new([].into_iter()).find(&units("a"), 0), None);
    }
}
