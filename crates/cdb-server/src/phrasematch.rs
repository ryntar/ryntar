//! Phrases with a slop whose words repeat, and where a phrase with a slop stands: Lucene's `SloppyPhraseMatcher`
//! (Apache License 2.0). Two slots of the phrase with the same word must not stand on the same token of the text.

/// The slots of a phrase that share words, as groups of at least two, each in the order of the slots.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Repeats {
    groups: Vec<Vec<usize>>,
    /// a slot of a group has several words: the group is more than one word at several offsets
    several: bool,
}

impl Repeats {
    /// `slots`: the words of each slot.
    pub(crate) fn of<T: Eq + std::hash::Hash>(slots: &[&[T]]) -> Repeats {
        if slots.iter().all(|s| s.len() == 1) {
            return Repeats::of_words(slots);
        }
        Repeats::of_sets(slots)
    }

    /// Slots of one word each: the groups in the order of their second slots, as [`Repeats::of_sets`] finds them.
    fn of_words<T: Eq + std::hash::Hash>(slots: &[&[T]]) -> Repeats {
        let mut out = Repeats::default();
        // the first slot of a word, and its group once there is a second one
        let mut seen: std::collections::HashMap<&T, (usize, Option<usize>)> = Default::default();
        for (i, w) in slots.iter().enumerate() {
            match seen.entry(&w[0]) {
                std::collections::hash_map::Entry::Vacant(e) => {
                    e.insert((i, None));
                }
                std::collections::hash_map::Entry::Occupied(mut e) => match *e.get() {
                    (_, Some(g)) => out.groups[g].push(i),
                    (first, None) => {
                        e.insert((first, Some(out.groups.len())));
                        out.groups.push(vec![first, i]);
                    }
                },
            }
        }
        out
    }

    fn of_sets<T: PartialEq>(slots: &[&[T]]) -> Repeats {
        let mut out = Repeats::default();
        let mut group: Vec<Option<usize>> = vec![None; slots.len()];
        for i in 1..slots.len() {
            for k in 0..i {
                if !slots[i].iter().any(|t| slots[k].contains(t)) {
                    continue;
                }
                let to = *group[k].get_or_insert_with(|| {
                    out.groups.push(vec![k]);
                    out.groups.len() - 1
                });
                match group[i] {
                    None => {
                        group[i] = Some(to);
                        out.groups[to].push(i);
                    }
                    Some(from) if from != to => {
                        let moved = std::mem::take(&mut out.groups[from]);
                        moved.iter().for_each(|s| group[*s] = Some(to));
                        out.groups[to].extend(moved);
                    }
                    Some(_) => {}
                }
            }
        }
        out.groups.retain(|g| !g.is_empty());
        for g in &mut out.groups {
            g.sort_unstable();
            out.several |= g.iter().any(|s| slots[*s].len() > 1);
        }
        out
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }
}

/// The matches of a phrase in one document. `pos[k]`: where the words of slot `k` stand (not empty), `offs[k]`: the
/// place of the slot in the phrase.
pub(crate) struct Sloppy<'a> {
    pos: &'a [&'a [u32]],
    offs: &'a [u32],
    slop: i64,
    repeats: &'a Repeats,
    at: Vec<usize>,
    queued: Vec<bool>,
    end: i64,
    positioned: bool,
    /// the slot advanced last and its token before that
    lead: (usize, usize),
}

impl<'a> Sloppy<'a> {
    pub(crate) fn new(pos: &'a [&'a [u32]], offs: &'a [u32], slop: u32, repeats: &'a Repeats) -> Sloppy<'a> {
        let mut m = Sloppy {
            pos,
            offs,
            slop: slop.into(),
            repeats,
            at: vec![0; pos.len()],
            queued: vec![true; pos.len()],
            end: i64::MIN,
            positioned: false,
            lead: (0, 0),
        };
        m.positioned = m.part_repeats();
        m.end = (0..pos.len()).map(|k| m.place(k)).max().unwrap_or(0);
        m
    }

    /// Where the phrase would start for the token of slot `k`.
    fn place(&self, k: usize) -> i64 {
        i64::from(self.pos[k][self.at[k]]) - i64::from(self.offs[k])
    }

    fn token(&self, k: usize) -> u32 {
        self.pos[k][self.at[k]]
    }

    fn advance(&mut self, k: usize) -> bool {
        if self.at[k] + 1 >= self.pos[k].len() {
            return false;
        }
        self.at[k] += 1;
        self.end = self.end.max(self.place(k));
        true
    }

    /// The slot of the group (by its index in it) that stands on the same token as slot `k`.
    fn collide(&self, group: &[usize], k: usize) -> Option<usize> {
        group.iter().position(|&o| o != k && self.token(o) == self.token(k))
    }

    fn lesser(&self, a: usize, b: usize) -> usize {
        if (self.place(a), self.offs[a]) < (self.place(b), self.offs[b]) {
            a
        } else {
            b
        }
    }

    /// Moves the slots of every group to different tokens at the start; whether there are enough.
    fn part_repeats(&mut self) -> bool {
        let repeats = self.repeats;
        for g in &repeats.groups {
            if !repeats.several {
                for (j, &k) in g.iter().enumerate() {
                    for _ in 0..j {
                        if !self.advance(k) {
                            return false;
                        }
                    }
                }
                continue;
            }
            let mut i = 0;
            while i < g.len() {
                let mut next = i + 1;
                while let Some(o) = self.collide(g, g[i]) {
                    let k = self.lesser(g[i], g[o]);
                    if !self.advance(k) {
                        return false;
                    }
                    if g.iter().position(|x| *x == k).is_some_and(|at| at < i) {
                        next = i;
                        break;
                    }
                }
                i = next;
            }
        }
        true
    }

    /// After slot `k` moved: moves the slots of its group until no two stand on the same token.
    fn part(&mut self, mut k: usize) -> bool {
        let repeats = self.repeats;
        let Some(g) = repeats.groups.iter().find(|g| g.contains(&k)) else {
            return true;
        };
        while let Some(o) = self.collide(g, k) {
            k = self.lesser(k, g[o]);
            if !self.advance(k) {
                return false;
            }
        }
        true
    }

    fn top(&self) -> Option<usize> {
        (0..self.pos.len())
            .filter(|k| self.queued[*k])
            .min_by_key(|k| (self.place(*k), self.offs[*k], *k))
    }

    fn pop(&mut self) -> Option<usize> {
        let k = self.top()?;
        self.queued[k] = false;
        Some(k)
    }

    /// How much longer than the phrase the next match is.
    pub(crate) fn next(&mut self) -> Option<u32> {
        if !self.positioned {
            return None;
        }
        let mut k = self.pop()?;
        self.lead = (k, self.at[k]);
        let mut len = self.end - self.place(k);
        let mut next = self.top().map_or(i64::MAX, |t| self.place(t));
        while self.advance(k) && self.part(k) {
            if self.place(k) > next {
                self.queued[k] = true;
                if len <= self.slop {
                    return Some(len as u32);
                }
                k = self.pop()?;
                next = self.top().map_or(i64::MAX, |t| self.place(t));
                len = self.end - self.place(k);
            } else {
                len = len.min(self.end - self.place(k));
            }
            self.lead = (k, self.at[k]);
        }
        self.positioned = false;
        (len <= self.slop).then_some(len as u32)
    }

    /// The tokens of the match found last, by slot.
    pub(crate) fn tokens(&self) -> impl Iterator<Item = u32> + '_ {
        (0..self.pos.len()).map(|k| {
            let at = if k == self.lead.0 { self.lead.1 } else { self.at[k] };
            self.pos[k][at]
        })
    }

    /// The frequency of the phrase: each match weighs 1 / (1 + its length).
    pub(crate) fn freq(mut self) -> f32 {
        let mut freq = 0f32;
        while let Some(len) = self.next() {
            freq += 1.0 / (1.0 + len as f32);
        }
        freq
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeats_of_words_are_those_of_sets() {
        let mut x = 7u32;
        for n in 0..200 {
            let words: Vec<[u32; 1]> = (0..n % 23)
                .map(|_| {
                    x = x.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                    [(x >> 16) % (1 + n % 7)]
                })
                .collect();
            let slots: Vec<&[u32]> = words.iter().map(|w| &w[..]).collect();
            assert_eq!(Repeats::of_words(&slots), Repeats::of_sets(&slots), "{words:?}");
        }
    }

    #[test]
    fn slots_that_share_words() {
        let of = |slots: &[&[&str]]| Repeats::of(slots);
        assert!(of(&[&["a"], &["b"]]).is_empty());
        assert_eq!(of(&[&["a"], &["b"], &["a"]]).groups, [[0, 2]]);
        let r = of(&[&["a"], &["b"], &["c"], &["a", "b"]]);
        assert_eq!((r.groups, r.several), (vec![vec![0, 1, 3]], true));
    }

    #[test]
    fn repeated_words_stand_on_different_tokens() {
        let freq = |pos: &[&[u32]], offs: &[u32], slop, words: &[&[&str]]| {
            Sloppy::new(pos, offs, slop, &Repeats::of(words)).freq()
        };
        let aa: &[&[&str]] = &[&["a"], &["a"]];
        // "a" once does not hold "a a"
        assert_eq!(freq(&[&[3], &[3]], &[0, 1], 3, aa), 0.0);
        // "a x a"
        assert_eq!(freq(&[&[0, 2], &[0, 2]], &[0, 1], 3, aa), 0.5);
        // "a a"
        assert_eq!(freq(&[&[0, 1], &[0, 1]], &[0, 1], 3, aa), 1.0);
    }

    #[test]
    fn the_tokens_of_a_match() {
        // "b x a" holds "a b" within 3
        let none = Repeats::default();
        let pos: [&[u32]; 2] = [&[2], &[0]];
        let mut m = Sloppy::new(&pos, &[0, 1], 3, &none);
        assert_eq!(m.next(), Some(3));
        let mut at: Vec<u32> = m.tokens().collect();
        at.sort_unstable();
        assert_eq!(at, [0, 2]);
        assert_eq!(m.next(), None);
    }
}
