//! Lucene stemmers and normalizers that rust-stemmers lacks: Porter (Lucene's English analyzer
//! uses the original Porter algorithm, not Porter2), light German and Spanish, Arabic and Hindi.
use std::collections::HashSet;

pub fn english_stop() -> HashSet<String> {
    [
        "a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into", "is", "it", "no", "not",
        "of", "on", "or", "such", "that", "the", "their", "then", "there", "these", "they", "this", "to", "was",
        "will", "with",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect()
}

// ------------------------------------------------------------------ Porter (1980), like org.tartarus PorterStemmer in Lucene

struct P {
    b: Vec<char>,
    k: usize,
    j: usize,
}

impl P {
    fn cons(&self, i: usize) -> bool {
        // a 'y' is a consonant at the start or after a vowel, so in a run of 'y's the answer alternates: counted
        // backwards instead of recursing, which a long run of 'y' would overflow the stack with
        let mut ys = 0;
        let mut j = i;
        while self.b[j] == 'y' {
            if j == 0 {
                return ys % 2 == 0;
            }
            ys += 1;
            j -= 1;
        }
        let before = !matches!(self.b[j], 'a' | 'e' | 'i' | 'o' | 'u');
        if ys == 0 {
            before
        } else if ys % 2 == 1 {
            !before
        } else {
            before
        }
    }
    /// Consonant flags of b[0..=j] in one pass (cons() at every position would be quadratic in a run of 'y').
    fn cons_upto(&self, j: usize) -> Vec<bool> {
        let mut out: Vec<bool> = Vec::with_capacity(j + 1);
        for i in 0..=j {
            let c = match self.b[i] {
                'a' | 'e' | 'i' | 'o' | 'u' => false,
                'y' => i == 0 || !out[i - 1],
                _ => true,
            };
            out.push(c);
        }
        out
    }
    /// m() — number of VC sequences in b[0..=j]
    fn m(&self) -> usize {
        if self.j == usize::MAX {
            return 0;
        }
        let c = self.cons_upto(self.j);
        let mut n = 0;
        let mut i = 0;
        while i < c.len() && c[i] {
            i += 1;
        }
        loop {
            // past the leading C: count each V..C boundary
            while i < c.len() && !c[i] {
                i += 1;
            }
            if i >= c.len() {
                return n;
            }
            n += 1;
            while i < c.len() && c[i] {
                i += 1;
            }
            if i >= c.len() {
                return n;
            }
        }
    }
    fn vowel_in_stem(&self) -> bool {
        self.j != usize::MAX && self.cons_upto(self.j).iter().any(|c| !c)
    }
    fn doublec(&self, j: usize) -> bool {
        j >= 1 && self.b[j] == self.b[j - 1] && self.cons(j)
    }
    fn cvc(&self, i: usize) -> bool {
        if i < 2 || !self.cons(i) || self.cons(i - 1) || !self.cons(i - 2) {
            return false;
        }
        !matches!(self.b[i], 'w' | 'x' | 'y')
    }
    fn ends(&mut self, s: &str) -> bool {
        let l = s.chars().count();
        if l > self.k + 1 {
            return false;
        }
        let start = self.k + 1 - l;
        if self.b[start..=self.k].iter().copied().ne(s.chars()) {
            return false;
        }
        self.j = if start == 0 { usize::MAX } else { start - 1 };
        true
    }
    fn setto(&mut self, s: &str) {
        let start = self.j.wrapping_add(1);
        self.b.truncate(start);
        self.b.extend(s.chars());
        self.k = self.b.len() - 1;
        // the tail after k is not needed
    }
    fn r(&mut self, s: &str) {
        if self.j != usize::MAX && self.m() > 0 {
            self.setto(s);
        }
    }
    fn step1(&mut self) {
        if self.b[self.k] == 's' {
            if self.ends("sses") {
                self.k -= 2;
            } else if self.ends("ies") {
                self.setto("i");
            } else if self.k >= 1 && self.b[self.k - 1] != 's' {
                self.k -= 1;
            }
            self.b.truncate(self.k + 1);
        }
        if self.ends("eed") {
            if self.j != usize::MAX && self.m() > 0 {
                self.k -= 1;
                self.b.truncate(self.k + 1);
            }
        } else if (self.ends("ed") || self.ends("ing")) && self.j != usize::MAX && self.vowel_in_stem() {
            self.k = self.j;
            self.b.truncate(self.k + 1);
            if self.ends("at") {
                self.setto("ate");
            } else if self.ends("bl") {
                self.setto("ble");
            } else if self.ends("iz") {
                self.setto("ize");
            } else if self.doublec(self.k) {
                let ch = self.b[self.k];
                if !matches!(ch, 'l' | 's' | 'z') {
                    self.k -= 1;
                    self.b.truncate(self.k + 1);
                }
            } else if {
                self.j = self.k;
                self.m() == 1
            } && self.cvc(self.k)
            {
                self.setto_at_end("e");
            }
        }
    }
    fn setto_at_end(&mut self, s: &str) {
        self.b.truncate(self.k + 1);
        self.b.extend(s.chars());
        self.k = self.b.len() - 1;
    }
    fn step2(&mut self) {
        if self.ends("y") && self.j != usize::MAX && self.vowel_in_stem() {
            self.b[self.k] = 'i';
        }
    }
    fn step3(&mut self) {
        if self.k == 0 {
            return;
        }
        let pairs: &[(&str, &str)] = match self.b[self.k - 1] {
            'a' => &[("ational", "ate"), ("tional", "tion")],
            'c' => &[("enci", "ence"), ("anci", "ance")],
            'e' => &[("izer", "ize")],
            'l' => &[
                ("bli", "ble"),
                ("alli", "al"),
                ("entli", "ent"),
                ("eli", "e"),
                ("ousli", "ous"),
            ],
            'o' => &[("ization", "ize"), ("ation", "ate"), ("ator", "ate")],
            's' => &[
                ("alism", "al"),
                ("iveness", "ive"),
                ("fulness", "ful"),
                ("ousness", "ous"),
            ],
            't' => &[("aliti", "al"), ("iviti", "ive"), ("biliti", "ble")],
            'g' => &[("logi", "log")],
            _ => &[],
        };
        for (a, b) in pairs {
            if self.ends(a) {
                self.r(b);
                return;
            }
        }
    }
    fn step4(&mut self) {
        let pairs: &[(&str, &str)] = match self.b[self.k] {
            'e' => &[("icate", "ic"), ("ative", ""), ("alize", "al")],
            'i' => &[("iciti", "ic")],
            'l' => &[("ical", "ic"), ("ful", "")],
            's' => &[("ness", "")],
            _ => &[],
        };
        for (a, b) in pairs {
            if self.ends(a) {
                self.r(b);
                return;
            }
        }
    }
    fn step5(&mut self) {
        if self.k == 0 {
            return;
        }
        let list: &[&str] = match self.b[self.k - 1] {
            'a' => &["al"],
            'c' => &["ance", "ence"],
            'e' => &["er"],
            'i' => &["ic"],
            'l' => &["able", "ible"],
            'n' => &["ant", "ement", "ment", "ent"],
            'o' => &["ion", "ou"],
            's' => &["ism"],
            't' => &["ate", "iti"],
            'u' => &["ous"],
            'v' => &["ive"],
            'z' => &["ize"],
            _ => &[],
        };
        let mut hit = false;
        for a in list {
            if self.ends(a) {
                if *a == "ion" {
                    if self.j != usize::MAX && matches!(self.b[self.j], 's' | 't') {
                        hit = true;
                        break;
                    }
                    continue;
                }
                hit = true;
                break;
            }
        }
        if hit && self.j != usize::MAX && self.m() > 1 {
            self.k = self.j;
            self.b.truncate(self.k + 1);
        }
    }
    fn step6(&mut self) {
        self.j = self.k;
        if self.b[self.k] == 'e' {
            let a = self.m();
            if a > 1 || (a == 1 && !self.cvc(self.k - 1)) {
                self.k -= 1;
                self.b.truncate(self.k + 1);
            }
        }
        self.j = self.k;
        if self.b[self.k] == 'l' && self.doublec(self.k) && self.m() > 1 {
            self.k -= 1;
            self.b.truncate(self.k + 1);
        }
    }
}

pub fn porter(w: &str) -> String {
    let b: Vec<char> = w.chars().collect();
    // any word of three characters or more goes through the steps: a character that is not one of the
    // vowels is a consonant, whatever its script
    if b.len() <= 2 {
        return w.to_string();
    }
    let k = b.len() - 1;
    let mut p = P { b, k, j: 0 };
    p.step1();
    if p.k > 0 {
        p.step2();
        p.step3();
        p.step4();
        p.step5();
        p.step6();
    }
    p.b.truncate(p.k + 1);
    p.b.into_iter().collect()
}

// ------------------------------------------------------------------ German

pub fn german_normalize(w: &str) -> String {
    let (n, v, u) = (0, 1, 2);
    let mut state = n;
    let mut out: Vec<char> = Vec::with_capacity(w.len());
    for c in w.chars() {
        match c {
            'a' | 'o' => {
                out.push(c);
                state = u;
            }
            'u' => {
                out.push(c);
                state = if state == n { u } else { v };
            }
            'e' => {
                if state != u {
                    out.push(c);
                }
                state = v;
            }
            'i' | 'q' | 'y' => {
                out.push(c);
                state = v;
            }
            'ä' => {
                out.push('a');
                state = v;
            }
            'ö' => {
                out.push('o');
                state = v;
            }
            'ü' => {
                out.push('u');
                state = v;
            }
            'ß' => {
                out.push('s');
                out.push('s');
                state = n;
            }
            _ => {
                out.push(c);
                state = n;
            }
        }
    }
    out.into_iter().collect()
}

fn st_ending(c: char) -> bool {
    matches!(c, 'b' | 'd' | 'f' | 'g' | 'h' | 'k' | 'l' | 'm' | 'n' | 't')
}

pub fn german_light(w: &str) -> String {
    let mut s: Vec<char> = w
        .chars()
        .map(|c| match c {
            'ä' | 'à' | 'á' | 'â' => 'a',
            'ö' | 'ò' | 'ó' | 'ô' => 'o',
            'ï' | 'ì' | 'í' | 'î' => 'i',
            'ü' | 'ù' | 'ú' | 'û' => 'u',
            c => c,
        })
        .collect();
    let mut len = s.len();
    // step1
    if len > 5 && s[len - 3] == 'e' && s[len - 2] == 'r' && s[len - 1] == 'n' {
        len -= 3;
    } else if len > 4 && s[len - 2] == 'e' && matches!(s[len - 1], 'm' | 'n' | 'r' | 's') {
        len -= 2;
    } else if len > 3 && (s[len - 1] == 'e' || (s[len - 1] == 's' && st_ending(s[len - 2]))) {
        len -= 1;
    }
    // step2
    if len > 5 && s[len - 3] == 'e' && s[len - 2] == 's' && s[len - 1] == 't' {
        len -= 3;
    } else if len > 4
        && ((s[len - 2] == 'e' && (s[len - 1] == 'r' || s[len - 1] == 'n'))
            || (s[len - 2] == 's' && s[len - 1] == 't' && st_ending(s[len - 3])))
    {
        len -= 2;
    }
    s.truncate(len);
    s.into_iter().collect()
}

// ------------------------------------------------------------------ Spanish

pub fn spanish_light(w: &str) -> String {
    let mut s: Vec<char> = w.chars().collect();
    let len = s.len();
    if len < 5 {
        return w.to_string();
    }
    for c in s.iter_mut() {
        *c = match *c {
            'à' | 'á' | 'â' | 'ä' => 'a',
            'ò' | 'ó' | 'ô' | 'ö' => 'o',
            'è' | 'é' | 'ê' | 'ë' => 'e',
            'ù' | 'ú' | 'û' | 'ü' => 'u',
            'ì' | 'í' | 'î' | 'ï' => 'i',
            c => c,
        };
    }
    let new_len = match s[len - 1] {
        'o' | 'a' | 'e' => len - 1,
        's' => {
            if s[len - 2] == 'e' && s[len - 3] == 's' && s[len - 4] == 'e' {
                len - 2
            } else if s[len - 2] == 'e' && s[len - 3] == 'c' {
                s[len - 3] = 'z';
                len - 2
            } else if matches!(s[len - 2], 'o' | 'a' | 'e') {
                len - 2
            } else {
                len
            }
        }
        _ => len,
    };
    s.truncate(new_len);
    s.into_iter().collect()
}

// ------------------------------------------------------------------ Arabic

pub fn arabic_normalize(w: &str) -> String {
    w.chars()
        .filter_map(|c| match c {
            '\u{0622}' | '\u{0623}' | '\u{0625}' => Some('\u{0627}'),
            '\u{0649}' => Some('\u{064A}'),
            '\u{0629}' => Some('\u{0647}'),
            '\u{0640}' => None,
            '\u{064B}'..='\u{0652}' => None,
            c => Some(c),
        })
        .collect()
}

pub fn arabic_stem(w: &str) -> String {
    let mut s: Vec<char> = w.chars().collect();
    let prefixes: [&[char]; 7] = [
        &['\u{0627}', '\u{0644}'],
        &['\u{0648}', '\u{0627}', '\u{0644}'],
        &['\u{0628}', '\u{0627}', '\u{0644}'],
        &['\u{0643}', '\u{0627}', '\u{0644}'],
        &['\u{0641}', '\u{0627}', '\u{0644}'],
        &['\u{0644}', '\u{0644}'],
        &['\u{0648}'],
    ];
    for p in prefixes {
        let ok = if p.len() == 1 {
            s.len() >= 4
        } else {
            s.len() >= p.len() + 2
        };
        if ok && s.starts_with(p) {
            s.drain(..p.len());
            break;
        }
    }
    let suffixes: [&[char]; 10] = [
        &['\u{0647}', '\u{0627}'],
        &['\u{0627}', '\u{0646}'],
        &['\u{0627}', '\u{062A}'],
        &['\u{0648}', '\u{0646}'],
        &['\u{064A}', '\u{0646}'],
        &['\u{064A}', '\u{0647}'],
        &['\u{064A}', '\u{0629}'],
        &['\u{0647}'],
        &['\u{0629}'],
        &['\u{064A}'],
    ];
    for suf in suffixes {
        if s.len() >= suf.len() + 2 && s.ends_with(suf) {
            s.truncate(s.len() - suf.len());
        }
    }
    s.into_iter().collect()
}

// ------------------------------------------------------------------ Hindi

/// Lucene's `HindiNormalizer`: spelling variants written one way.
pub fn hindi_normalize(w: &str) -> String {
    let mut out: Vec<char> = Vec::with_capacity(w.len());
    let mut chars = w.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            // a dead `na` (with its virama) is a bindu
            '\u{0928}' if chars.peek() == Some(&'\u{094D}') => {
                chars.next();
                out.push('\u{0902}');
            }
            // nukta, virama and the joiners are dropped
            '\u{093C}' | '\u{094D}' | '\u{200D}' | '\u{200C}' => {}
            // candra and short vowels
            '\u{0945}' | '\u{0946}' => out.push('\u{0947}'),
            '\u{0949}' | '\u{094A}' => out.push('\u{094B}'),
            '\u{090D}' | '\u{090E}' => out.push('\u{090F}'),
            '\u{0911}' | '\u{0912}' => out.push('\u{0913}'),
            '\u{0972}' => out.push('\u{0905}'),
            '\u{0929}' => out.push('\u{0928}'),
            '\u{0931}' => out.push('\u{0930}'),
            '\u{0934}' => out.push('\u{0933}'),
            '\u{0958}' => out.push('\u{0915}'),
            '\u{0959}' => out.push('\u{0916}'),
            '\u{095A}' => out.push('\u{0917}'),
            '\u{095B}' => out.push('\u{091C}'),
            '\u{095C}' => out.push('\u{0921}'),
            '\u{095D}' => out.push('\u{0922}'),
            '\u{095E}' => out.push('\u{092B}'),
            '\u{095F}' => out.push('\u{092F}'),
            '\u{0901}' => out.push('\u{0902}'),
            '\u{0960}' => out.push('\u{090B}'),
            '\u{0961}' => out.push('\u{090C}'),
            '\u{0944}' => out.push('\u{0943}'),
            '\u{0963}' => out.push('\u{0962}'),
            '\u{0906}' => out.push('\u{0905}'),
            '\u{0908}' => out.push('\u{0907}'),
            '\u{090A}' => out.push('\u{0909}'),
            '\u{0910}' => out.push('\u{090F}'),
            '\u{0914}' => out.push('\u{0913}'),
            '\u{0940}' => out.push('\u{093F}'),
            '\u{0942}' => out.push('\u{0941}'),
            '\u{0948}' => out.push('\u{0947}'),
            '\u{094C}' => out.push('\u{094B}'),
            c => out.push(c),
        }
    }
    out.into_iter().collect()
}

pub fn hindi_stem(w: &str) -> String {
    let s: Vec<char> = w.chars().collect();
    let len = s.len();
    let ends = |suf: &str| {
        let t: Vec<char> = suf.chars().collect();
        len >= t.len() && s[len - t.len()..] == t[..]
    };
    let groups: [(usize, &[&str]); 5] = [
        (5, &["ाएंगी", "ाएंगे", "ाऊंगी", "ाऊंगा", "ाइयाँ", "ाइयों", "ाइयां"]),
        (
            4,
            &[
                "ाएगी",
                "ाएगा",
                "ाओगी",
                "ाओगे",
                "एंगी",
                "ेंगी",
                "एंगे",
                "ेंगे",
                "ूंगी",
                "ूंगा",
                "ातीं",
                "नाओं",
                "नाएं",
                "ताओं",
                "ताएं",
                "ियाँ",
                "ियों",
                "ियां",
            ],
        ),
        (
            3,
            &[
                "ाकर",
                "ाइए",
                "ाईं",
                "ाया",
                "ेगी",
                "ेगा",
                "ोगी",
                "ोगे",
                "ाने",
                "ाना",
                "ाते",
                "ाती",
                "ाता",
                "तीं",
                "ाओं",
                "ाएं",
                "ुओं",
                "ुएं",
                "ुआं",
            ],
        ),
        (
            2,
            &[
                "कर", "ाओ", "िए", "ाई", "ाए", "ने", "नी", "ना", "ते", "ीं", "ती", "ता", "ाँ", "ां", "ों", "ें",
            ],
        ),
        (1, &["ो", "े", "ू", "ु", "ी", "ि", "ा"]),
    ];
    for (n, list) in groups {
        if len > n + 1 && list.iter().any(|x| ends(x)) {
            return s[..len - n].iter().collect();
        }
    }
    w.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn porter_classic_examples() {
        for (a, b) in [
            ("caresses", "caress"),
            ("ponies", "poni"),
            ("cats", "cat"),
            ("feed", "feed"),
            ("agreed", "agre"),
            ("plastered", "plaster"),
            ("motoring", "motor"),
            ("hopping", "hop"),
            ("filing", "file"),
            ("happy", "happi"),
            ("relational", "relat"),
            ("generalization", "gener"),
            ("clinic", "clinic"),
            ("screening", "screen"),
            ("patient", "patient"),
            ("vaccination", "vaccin"),
            ("cardiology", "cardiolog"),
            ("medication", "medic"),
        ] {
            assert_eq!(porter(a), b, "{a}");
        }
        assert_eq!(german_light(&german_normalize("größe")), "gross");
        assert_eq!(spanish_light("clínica"), "clinic");
    }
}

#[cfg(test)]
mod porter_y_tests {
    #[test]
    fn long_run_of_y_does_not_overflow() {
        let w = "y".repeat(2_000_000);
        let _ = super::porter(&w);
    }

    #[test]
    fn y_consonant_rule_matches_recursive_definition() {
        fn rec(b: &[char], i: usize) -> bool {
            match b[i] {
                'a' | 'e' | 'i' | 'o' | 'u' => false,
                'y' => i == 0 || !rec(b, i - 1),
                _ => true,
            }
        }
        for w in ["yyy", "ayyy", "byyyy", "syzygy", "yay", "toy", "y", "boyy"] {
            let p = super::P {
                b: w.chars().collect(),
                k: 0,
                j: 0,
            };
            for i in 0..p.b.len() {
                assert_eq!(p.cons(i), rec(&p.b, i), "{w} at {i}");
            }
        }
    }
}
