//! The longest word of a list at each place of a text, in time that does not depend on how long the words are
//! (Aho-Corasick, from the end of the text to its beginning).
use std::collections::HashMap;

#[derive(Debug, Default)]
pub struct Matcher {
    /// the words as a tree, from their last unit on: from a node (0 is the root) by a unit to the next one
    next: HashMap<(u32, u16), u32>,
    /// by node: that of the longest other way in the tree that ends like the one to it
    fail: Vec<u32>,
    /// by node: how long the longest word is that ends the way to it
    best: Vec<u32>,
}

/// About what [`Matcher::of`] takes for a unit of a word.
pub const UNIT: usize = 64;

impl Matcher {
    pub fn of<'a>(words: impl Iterator<Item = &'a [u16]>) -> Matcher {
        let mut next: HashMap<(u32, u16), u32> = HashMap::new();
        let mut best = vec![0u32];
        // (by node: the one before it, the unit from there, how far it is from the root)
        let mut from = vec![(0u32, 0u16, 0u32)];
        for w in words {
            let mut at = 0;
            for (i, u) in w.iter().rev().enumerate() {
                let new = best.len() as u32;
                let to = *next.entry((at, *u)).or_insert(new);
                if to == new {
                    best.push(0);
                    from.push((at, *u, i as u32 + 1));
                }
                at = to;
            }
            best[at as usize] = w.len() as u32;
        }
        let mut order: Vec<u32> = (1..best.len() as u32).collect();
        order.sort_by_key(|n| from[*n as usize].2);
        let mut all = Matcher {
            next,
            fail: vec![0; best.len()],
            best,
        };
        // (the nearest to the root first: what a node falls back to is nearer than it)
        for n in order {
            crate::util::paced(1);
            let (before, u, deep) = from[n as usize];
            if deep > 1 {
                let back = all.step(all.fail[before as usize], u);
                all.fail[n as usize] = back;
                if all.best[n as usize] == 0 {
                    all.best[n as usize] = all.best[back as usize];
                }
            }
        }
        all
    }

    fn step(&self, mut at: u32, u: u16) -> u32 {
        loop {
            match self.next.get(&(at, u)) {
                Some(n) => return *n,
                None if at == 0 => return 0,
                None => at = self.fail[at as usize],
            }
        }
    }

    /// For each unit of the text the length of the longest word that begins with it, 0 where none does.
    pub fn at_each(&self, text: &[u16]) -> Vec<u32> {
        crate::analysis::charge(4 * text.len());
        let mut out = vec![0; text.len()];
        let mut at = 0;
        for (i, u) in text.iter().enumerate().rev() {
            crate::util::paced(1);
            at = self.step(at, *u);
            out[i] = self.best[at as usize];
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_longest_word_is_found_at_each_place() {
        let units = |s: &str| s.encode_utf16().collect::<Vec<_>>();
        let found = |words: &[&str], text: &str| {
            let words: Vec<_> = words.iter().map(|w| units(w)).collect();
            Matcher::of(words.iter().map(Vec::as_slice)).at_each(&units(text))
        };
        assert_eq!(found(&["ab", "abcd", "bc", "c"], "xabcabcd"), [0, 2, 2, 1, 4, 2, 1, 0]);
        assert_eq!(found(&[], "ab"), [0, 0]);
        // (every text of three letters up to a length, by lists of all kinds of words)
        let mut seed = 7u64;
        let mut chance = |n: u64| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) % n
        };
        for _ in 0..500 {
            let mut word = |most: u64| -> Vec<u16> { (0..1 + chance(most)).map(|_| chance(3) as u16).collect() };
            let words: Vec<_> = (0..6).map(|_| word(5)).collect();
            let text = word(30);
            let plain = |i: usize| {
                words
                    .iter()
                    .filter(|w| text[i..].starts_with(w))
                    .map(|w| w.len() as u32)
                    .max()
            };
            let plain: Vec<_> = (0..text.len()).map(|i| plain(i).unwrap_or(0)).collect();
            assert_eq!(
                Matcher::of(words.iter().map(Vec::as_slice)).at_each(&text),
                plain,
                "{words:?} {text:?}"
            );
        }
    }
}
