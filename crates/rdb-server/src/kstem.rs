//! The Krovetz stemmer (`kstem`): English words are cut down only to words that a dictionary knows.
//!
//! After `KStemmer` of Apache Lucene, which was developed by Bob Krovetz and Sergio Guzman-Lara (CIIR, University
//! of Massachusetts Amherst); the word lists are theirs. See THIRD-PARTY.md for the licence.
use rdb_common::sync::LazyLock;
use std::collections::HashMap;

static WORDS: &[u8] = include_bytes!("../data/kstem.txt.gz");

/// A known word: what it stems to when that is another word, and whether it only looks like an inflected one.
#[derive(Clone, Copy)]
struct Entry {
    root: Option<&'static str>,
    exception: bool,
}

/// Lines `word` (it is its own stem), `word stem`, `word !` (its own stem although it ends like an inflected word).
static DICT: LazyLock<HashMap<&'static [u8], Entry>> = LazyLock::new(|| {
    use std::io::Read;
    let mut text = String::new();
    // (the file is part of the program)
    let _ = flate2::read::GzDecoder::new(WORDS).read_to_string(&mut text);
    let text: &'static str = Box::leak(text.into_boxed_str());
    text.lines()
        .map(|l| {
            let (word, stem) = l.split_once(' ').map_or((l, None), |(w, s)| (w, Some(s)));
            let exception = stem == Some("!");
            let root = if exception { Some(word) } else { stem };
            (word.as_bytes(), Entry { root, exception })
        })
        .collect()
});

const MAX: usize = 50;

/// The word at work. `k` is its last letter, `j` the last letter before the ending found by `ends`. The letters
/// after `len` stay readable, as the rules put them back.
struct Word {
    buf: [u8; MAX + 14],
    len: usize,
    j: isize,
    k: isize,
    found: Option<Entry>,
}

impl Word {
    fn at(&self, i: isize) -> u8 {
        usize::try_from(i)
            .ok()
            .and_then(|i| self.buf.get(i))
            .copied()
            .unwrap_or(0)
    }
    fn set(&mut self, i: isize, c: u8) {
        if let Some(b) = usize::try_from(i).ok().and_then(|i| self.buf.get_mut(i)) {
            *b = c;
        }
    }
    /// Cuts the word (or gives it back letters) to `n` letters.
    fn cut(&mut self, n: isize) {
        self.len = n.clamp(0, self.buf.len() as isize) as usize;
    }
    fn push(&mut self, s: &str) {
        for c in s.bytes() {
            self.set(self.len as isize, c);
            self.len += 1;
        }
    }
    fn push_letter(&mut self, c: u8) {
        self.set(self.len as isize, c);
        self.len += 1;
    }
    /// The stem (`j` and before) with an ending; `k` is its last letter.
    fn stem_with(&mut self, ending: &str) {
        self.cut(self.j + 1);
        self.push(ending);
        self.k = self.j + ending.len() as isize;
    }
    fn vowel(&self, i: isize) -> bool {
        !self.consonant(i)
    }
    fn consonant(&self, i: isize) -> bool {
        match self.at(i) {
            b'a' | b'e' | b'i' | b'o' | b'u' => false,
            b'y' if i > 0 => !self.consonant(i - 1),
            _ => true,
        }
    }
    fn double(&self, i: isize) -> bool {
        i >= 1 && self.at(i) == self.at(i - 1) && self.consonant(i)
    }
    fn vowel_in_stem(&self) -> bool {
        (0..=self.j).any(|i| self.vowel(i))
    }
    fn ends(&mut self, ending: &str) -> bool {
        let n = ending.len() as isize;
        if n > self.k || !self.buf[..(self.k + 1) as usize].ends_with(ending.as_bytes()) {
            return false;
        }
        self.j = self.k - n;
        true
    }
    fn entry(&self) -> Option<Entry> {
        DICT.get(&self.buf[..self.len.min(self.buf.len())]).copied()
    }
    /// Whether the dictionary has the word as it is now; then the work is done.
    fn known(&mut self) -> bool {
        self.found = self.entry();
        self.found.is_some()
    }
    /// A word of the dictionary that is no exception (those are left to the other rules).
    fn plain(&mut self) -> bool {
        match self.entry() {
            Some(e) if !e.exception => {
                self.found = Some(e);
                true
            }
            _ => false,
        }
    }

    fn plural(&mut self) {
        if self.at(self.k) != b's' {
            return;
        }
        if self.ends("ies") {
            self.cut(self.j + 3);
            self.k -= 1;
            if self.known() {
                // (calories -> calorie)
                return;
            }
            self.stem_with("y");
            self.known();
        } else if self.ends("es") {
            self.cut(self.j + 2);
            self.k -= 1;
            // the word with its `e` first, except after a double `s`
            let with_e = self.j > 0 && !(self.at(self.j) == b's' && self.at(self.j - 1) == b's');
            if with_e && self.known() {
                return;
            }
            self.cut(self.j + 1);
            self.k -= 1;
            if self.known() {
                return;
            }
            self.push_letter(b'e');
            self.k += 1;
            if !with_e {
                self.known();
            }
        } else if self.len > 3 && self.at(self.k - 1) != b's' && !self.ends("ous") {
            self.cut(self.k);
            self.k -= 1;
            self.known();
        }
    }

    fn past_tense(&mut self) {
        if self.len <= 4 {
            return;
        }
        if self.ends("ied") {
            self.cut(self.j + 3);
            self.k -= 1;
            if self.known() {
                return;
            }
            self.stem_with("y");
            self.known();
            return;
        }
        if !self.ends("ed") || !self.vowel_in_stem() {
            return;
        }
        self.cut(self.j + 2);
        self.k = self.j + 1;
        if self.plain() {
            return;
        }
        self.cut(self.j + 1);
        self.k = self.j;
        if self.known() {
            return;
        }
        if self.double(self.k) {
            self.cut(self.k);
            self.k -= 1;
            if self.known() {
                return;
            }
            self.push_letter(self.at(self.k));
            self.k += 1;
            self.known();
            return;
        }
        if self.at(0) == b'u' && self.at(1) == b'n' {
            // (`un...ed` is an adjective)
            self.push("ed");
            self.k += 2;
            return;
        }
        self.stem_with("e");
    }

    fn aspect(&mut self) {
        if self.len <= 5 || !self.ends("ing") || !self.vowel_in_stem() {
            return;
        }
        self.stem_with("e");
        if self.plain() {
            return;
        }
        self.cut(self.k);
        self.k -= 1;
        if self.known() {
            return;
        }
        if self.double(self.k) {
            self.k -= 1;
            self.cut(self.k + 1);
            if self.known() {
                return;
            }
            self.push_letter(self.at(self.k));
            self.k += 1;
            self.known();
            return;
        }
        if self.j > 0 && self.consonant(self.j) && self.consonant(self.j - 1) {
            self.k = self.j;
            self.cut(self.k + 1);
            return;
        }
        self.stem_with("e");
    }

    fn ity(&mut self) {
        let k = self.k;
        if !self.ends("ity") {
            return;
        }
        self.stem_with("");
        if self.known() {
            return;
        }
        self.stem_with("e");
        if self.known() {
            return;
        }
        self.set(self.j + 1, b'i');
        self.push("ty");
        self.k = k;
        match (self.at(self.j - 1), self.at(self.j)) {
            (b'i', b'l') if self.j > 0 => {
                self.cut(self.j - 1);
                self.push("le");
                self.k = self.j;
                self.known();
            }
            (b'i', b'v') if self.j > 0 => {
                self.stem_with("e");
                self.known();
            }
            (b'a', b'l') if self.j > 0 => {
                self.stem_with("");
                self.known();
            }
            _ => {
                if !self.known() {
                    self.stem_with("");
                }
            }
        }
    }

    fn ness(&mut self) {
        if self.ends("ness") {
            self.stem_with("");
            if self.at(self.j) == b'i' {
                self.set(self.j, b'y');
            }
            self.known();
        }
    }

    fn ion(&mut self) {
        let k = self.k;
        if !self.ends("ion") {
            return;
        }
        if self.ends("ization") {
            self.cut(self.j + 3);
            self.push("e");
            self.k = self.j + 3;
            self.known();
            return;
        }
        if self.ends("ition") {
            self.stem_with("e");
            if self.known() {
                return;
            }
            self.stem_with("ition");
            self.k = k;
        } else if self.ends("ation") {
            self.cut(self.j + 3);
            self.push("e");
            self.k = self.j + 3;
            if self.known() {
                return;
            }
            self.stem_with("e");
            if self.known() {
                return;
            }
            self.stem_with("");
            if self.known() {
                return;
            }
            self.stem_with("ation");
            self.k = k;
        }
        if self.ends("ication") {
            self.stem_with("y");
            if self.known() {
                return;
            }
            self.stem_with("ication");
            self.k = k;
        }
        self.j = self.k - 3;
        self.stem_with("e");
        if self.known() {
            return;
        }
        self.stem_with("");
        if self.known() {
            return;
        }
        self.stem_with("ion");
        self.k = k;
    }

    fn er_or(&mut self) {
        let k = self.k;
        if self.at(self.k) != b'r' {
            return;
        }
        if self.ends("izer") {
            self.cut(self.j + 4);
            self.k = self.j + 3;
            self.known();
            return;
        }
        if !self.ends("er") && !self.ends("or") {
            return;
        }
        let vowel = self.at(self.j + 1);
        if self.double(self.j) {
            self.cut(self.j);
            self.k = self.j - 1;
            if self.known() {
                return;
            }
            self.push_letter(self.at(self.j - 1));
        }
        if self.at(self.j) == b'i' {
            self.set(self.j, b'y');
            self.stem_with("");
            if self.known() {
                return;
            }
            self.set(self.j, b'i');
            self.push("e");
        }
        if self.at(self.j) == b'e' {
            self.cut(self.j);
            self.k = self.j - 1;
            if self.known() {
                return;
            }
            self.push("e");
        }
        self.cut(self.j + 2);
        self.k = self.j + 1;
        if self.known() {
            return;
        }
        self.stem_with("");
        if self.known() {
            return;
        }
        self.stem_with("e");
        if self.known() {
            return;
        }
        self.cut(self.j + 1);
        self.push_letter(vowel);
        self.push("r");
        self.k = k;
    }

    fn ly(&mut self) {
        let k = self.k;
        if !self.ends("ly") {
            return;
        }
        self.set(self.j + 2, b'e');
        if self.known() {
            return;
        }
        self.set(self.j + 2, b'y');
        self.stem_with("");
        if self.known() {
            return;
        }
        let al = self.j > 0 && self.at(self.j - 1) == b'a';
        if al && self.at(self.j) == b'l' {
            return;
        }
        self.push("ly");
        self.k = k;
        if al && self.at(self.j) == b'b' {
            self.set(self.j + 2, b'e');
            self.k = self.j + 2;
            return;
        }
        if self.at(self.j) == b'i' {
            self.cut(self.j);
            self.push("y");
            self.k = self.j;
            if self.known() {
                return;
            }
            self.cut(self.j);
            self.push("ily");
            self.k = k;
        }
        self.stem_with("");
    }

    fn al(&mut self) {
        let k = self.k;
        if self.len < 4 || !self.ends("al") {
            return;
        }
        self.stem_with("");
        if self.known() {
            return;
        }
        if self.double(self.j) {
            self.cut(self.j);
            self.k = self.j - 1;
            if self.known() {
                return;
            }
            self.push_letter(self.at(self.j - 1));
        }
        for ending in ["e", "um"] {
            self.stem_with(ending);
            if self.known() {
                return;
            }
        }
        self.stem_with("al");
        self.k = k;
        if self.j > 0 && self.at(self.j - 1) == b'i' && self.at(self.j) == b'c' {
            self.cut(self.j - 1);
            self.k = self.j - 2;
            if self.known() {
                return;
            }
            self.cut(self.j - 1);
            self.push("y");
            self.k = self.j - 1;
            if self.known() {
                return;
            }
            self.cut(self.j - 1);
            self.push("ic");
            self.k = self.j;
            self.known();
            return;
        }
        if self.at(self.j) == b'i' {
            self.cut(self.j);
            self.k = self.j - 1;
            if self.known() {
                return;
            }
            self.push("ial");
            self.k = k;
            self.known();
        }
    }

    fn ive(&mut self) {
        let k = self.k;
        if !self.ends("ive") {
            return;
        }
        self.stem_with("");
        if self.known() {
            return;
        }
        self.stem_with("e");
        if self.known() {
            return;
        }
        self.cut(self.j + 1);
        self.push("ive");
        if self.j > 0 && self.at(self.j - 1) == b'a' && self.at(self.j) == b't' {
            self.set(self.j - 1, b'e');
            self.cut(self.j);
            self.k = self.j - 1;
            if self.known() {
                return;
            }
            self.cut(self.j - 1);
            if self.known() {
                return;
            }
            self.push("ative");
            self.k = k;
        }
        self.set(self.j + 2, b'o');
        self.set(self.j + 3, b'n');
        if self.known() {
            return;
        }
        self.set(self.j + 2, b'v');
        self.set(self.j + 3, b'e');
        self.k = k;
    }

    fn ize(&mut self) {
        let k = self.k;
        if !self.ends("ize") {
            return;
        }
        self.stem_with("");
        if self.known() {
            return;
        }
        self.push("i");
        if self.double(self.j) {
            self.cut(self.j);
            self.k = self.j - 1;
            if self.known() {
                return;
            }
            self.push_letter(self.at(self.j - 1));
        }
        self.stem_with("e");
        if self.known() {
            return;
        }
        self.stem_with("ize");
        self.k = k;
    }

    fn ment(&mut self) {
        let k = self.k;
        if !self.ends("ment") {
            return;
        }
        self.stem_with("");
        if !self.known() {
            self.push("ment");
            self.k = k;
        }
    }

    fn ble(&mut self) {
        let k = self.k;
        if !self.ends("ble") || !matches!(self.at(self.j), b'a' | b'i') {
            return;
        }
        let vowel = self.at(self.j);
        self.cut(self.j);
        self.k = self.j - 1;
        if self.known() {
            return;
        }
        if self.double(self.k) {
            self.cut(self.k);
            self.k -= 1;
            if self.known() {
                return;
            }
            self.k += 1;
            self.push_letter(self.at(self.k - 1));
        }
        for (ending, end) in [("e", 0), ("ate", 2)] {
            self.cut(self.j);
            self.push(ending);
            self.k = self.j + end;
            if self.known() {
                return;
            }
        }
        self.cut(self.j);
        self.push_letter(vowel);
        self.push("ble");
        self.k = k;
    }

    fn ism(&mut self) {
        if self.ends("ism") {
            self.stem_with("");
            self.known();
        }
    }

    fn ic(&mut self) {
        if !self.ends("ic") {
            return;
        }
        for ending in ["ical", "y", "e", ""] {
            self.stem_with(ending);
            if self.known() {
                return;
            }
        }
        self.stem_with("ic");
    }

    fn ncy(&mut self) {
        if !self.ends("ncy") || !matches!(self.at(self.j), b'e' | b'a') {
            return;
        }
        for ending in ["nt", "nce"] {
            self.stem_with(ending);
            if self.known() {
                return;
            }
        }
    }

    fn nce(&mut self) {
        let k = self.k;
        if !self.ends("nce") {
            return;
        }
        let vowel = self.at(self.j);
        if !matches!(vowel, b'e' | b'a') {
            return;
        }
        self.cut(self.j);
        self.push("e");
        self.k = self.j;
        if self.known() {
            return;
        }
        self.cut(self.j);
        self.k = self.j - 1;
        if self.known() {
            return;
        }
        self.push_letter(vowel);
        self.push("nce");
        self.k = k;
    }
}

/// The stem of a word in lower case; `None` — it stays as it is.
pub fn stem(word: &str) -> Option<String> {
    let n = word.len();
    if n <= 2 || n >= MAX || !word.bytes().all(|b| b.is_ascii_lowercase()) {
        return None;
    }
    if let Some(e) = DICT.get(word.as_bytes()) {
        return e.root.filter(|r| *r != word).map(String::from);
    }
    let mut w = Word {
        buf: [0; MAX + 14],
        len: n,
        j: 0,
        k: n as isize - 1,
        found: None,
    };
    w.buf[..n].copy_from_slice(word.as_bytes());
    const RULES: [fn(&mut Word); 16] = [
        Word::plural,
        Word::past_tense,
        Word::aspect,
        Word::ity,
        Word::ness,
        Word::ion,
        Word::er_or,
        Word::ly,
        Word::al,
        |w| {
            // (a word that the rules before have made; the next rule runs all the same)
            w.plain();
            w.ive();
        },
        Word::ize,
        Word::ment,
        Word::ble,
        Word::ism,
        Word::ic,
        |w| {
            w.ncy();
            if w.found.is_none() {
                w.nce();
            }
        },
    ];
    for rule in RULES {
        rule(&mut w);
        if w.found.is_some() {
            break;
        }
    }
    if let Some(root) = w.found.and_then(|e| e.root) {
        return (root != word).then(|| root.to_string());
    }
    let out = String::from_utf8_lossy(&w.buf[..w.len.min(w.buf.len())]).into_owned();
    (out != word).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::stem;

    #[test]
    fn words_go_down_to_words_of_the_dictionary() {
        for (word, want) in [
            ("calories", "calorie"),
            ("ponies", "pony"),
            ("running", "running"), // (a word of its own there)
            ("jumping", "jump"),
            ("stopped", "stop"),
            ("nationality", "nationality"),
            ("is", "is"),
            ("x2s", "x2s"),
            ("naïves", "naïves"),
            ("Running", "Running"),
        ] {
            assert_eq!(stem(word).as_deref().unwrap_or(word), want, "{word}");
        }
    }

    /// No input breaks the rules, which look around in the word.
    #[test]
    fn any_letters_are_accepted() {
        let endings = [
            "", "s", "es", "ies", "ied", "ed", "ing", "ity", "ness", "ization", "ition", "ication", "ation", "izer",
            "er", "or", "ly", "al", "ical", "ive", "ative", "ize", "ment", "able", "ism", "ic", "ency", "ance",
        ];
        for a in ["", "a", "bb", "ee", "qz", "att", "iiii", "un", "sss"] {
            for b in endings {
                for c in endings {
                    let _ = stem(&format!("{a}{b}{c}"));
                }
            }
        }
        for n in 45..55 {
            let _ = stem(&format!("{}ization", "a".repeat(n - 7)));
        }
    }
}
