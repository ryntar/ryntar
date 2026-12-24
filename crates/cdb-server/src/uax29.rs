//! The `standard` tokenizer: Lucene's `StandardTokenizer` grammar (Unicode word boundaries, UAX #29, with
//! Lucene's choices) as a hand-written scanner.
//!
//! At each position the longest of these is a token, and a character that starts none of them is skipped:
//!
//! * an emoji sequence: emoji joined by zero-width joiners, with modifiers, presentation selectors and tags; a
//!   keycap; a flag (two regional indicators);
//! * a word: letters and digits, with the punctuation that may stand between two letters (`o'neil`) or two digits
//!   (`3.5`), joined by connector punctuation (`a_b`); or a run of katakana;
//! * a run of Southeast Asian script (no spaces between words there; a dictionary would be needed to cut it);
//! * one Han ideograph or one hiragana letter.
//!
//! Combining marks and format characters stay with the character before them. The character classes are the
//! ones the grammar is compiled against (`uax29_tables`), not those of the newest Unicode.
use crate::analysis::Token;
use crate::uax29_tables::*;

const SELECTOR_TEXT: char = '\u{FE0E}';
const SELECTOR_EMOJI: char = '\u{FE0F}';
const KEYCAP: char = '\u{20E3}';

#[inline]
fn class_of(c: char) -> u16 {
    let c = c as usize;
    BLOCKS[INDEX[c >> 8] as usize][c & 0xFF]
}

struct Scanner<'a> {
    text: &'a str,
    bytes: &'a [u8],
}

impl Scanner<'_> {
    /// The class of the character at `i` and the offset after it; `None` at the end.
    #[inline]
    fn at(&self, i: usize) -> Option<(u16, usize)> {
        let b = *self.bytes.get(i)?;
        if b < 0x80 {
            return Some((BLOCKS[INDEX[0] as usize][b as usize], i + 1));
        }
        let c = self.text[i..].chars().next()?;
        Some((class_of(c), i + c.len_utf8()))
    }

    #[inline]
    fn char_at(&self, i: usize) -> Option<char> {
        self.text.get(i..)?.chars().next()
    }

    /// Skips the marks and format characters that stay with the character before them.
    #[inline]
    fn extend(&self, mut i: usize) -> usize {
        while let Some((class, next)) = self.at(i) {
            if !matches!(class & WORD_BREAK, EXTEND | FORMAT | ZWJ) {
                break;
            }
            i = next;
        }
        i
    }

    /// Skips connector punctuation (each with its marks).
    #[inline]
    fn connectors(&self, mut i: usize) -> usize {
        while let Some((class, next)) = self.at(i) {
            if class & WORD_BREAK != EXTENDNUMLET {
                break;
            }
            i = self.extend(next);
        }
        i
    }

    /// A run of katakana, or of letters and digits with the punctuation allowed inside it, that starts at `i`.
    fn core(&self, i: usize) -> Option<usize> {
        let (class, next) = self.at(i)?;
        match class & WORD_BREAK {
            KATAKANA => {
                let mut end = self.extend(next);
                loop {
                    let after = self.connectors(end);
                    match self.at(after) {
                        Some((c, n)) if c & WORD_BREAK == KATAKANA => end = self.extend(n),
                        _ => return Some(end),
                    }
                }
            }
            ALETTER | HEBREW_LETTER | NUMERIC => Some(self.letters_and_digits(class & WORD_BREAK, next)),
            _ => None,
        }
    }

    /// The end of the run whose first character (of class `kind`) ends at `i`.
    ///
    /// Punctuation counts only between two letters or between two digits. Around Hebrew letters the grammar
    /// has two more forms — a letter and a single quote (a geresh), two letters around a double quote
    /// (gershayim) — and they are alternatives to the plain chain of letters, not additions to it: a Hebrew
    /// letter reached through punctuation is part of that chain and takes no quote after it, and the letter
    /// after a double quote takes nothing but a directly following letter or digit.
    fn letters_and_digits(&self, mut kind: u16, mut i: usize) -> usize {
        #[derive(PartialEq)]
        enum Reached {
            /// directly after the previous character, or first
            Free,
            /// through punctuation between letters
            Chained,
            /// through a double quote
            AfterDoubleQuote,
        }
        let mut reached = Reached::Free;
        loop {
            i = self.extend(i);
            let Some((class, next)) = self.at(i) else { return i };
            let class = class & WORD_BREAK;
            if matches!(class, ALETTER | HEBREW_LETTER | NUMERIC) {
                kind = class;
                reached = Reached::Free;
                i = next;
                continue;
            }
            let after = self.extend(next);
            let following = self.at(after).map(|(c, n)| (c & WORD_BREAK, n));
            let free_hebrew = kind == HEBREW_LETTER && reached == Reached::Free;
            let then = match (class, following) {
                // a Hebrew letter and its single quote: whatever follows starts afresh
                (SINGLE_QUOTE, Some((ALETTER | HEBREW_LETTER | NUMERIC, _))) if free_hebrew => Reached::Free,
                (SINGLE_QUOTE, _) if free_hebrew => return after,
                (DOUBLE_QUOTE, Some((HEBREW_LETTER, _))) if free_hebrew => Reached::AfterDoubleQuote,
                (MIDLETTER | MIDNUMLET | SINGLE_QUOTE, Some((ALETTER | HEBREW_LETTER, _)))
                    if kind != NUMERIC && reached != Reached::AfterDoubleQuote =>
                {
                    Reached::Chained
                }
                (MIDNUM | MIDNUMLET | SINGLE_QUOTE, Some((NUMERIC, _))) if kind == NUMERIC => Reached::Free,
                _ => return i,
            };
            if let Some((class, next)) = following {
                kind = class;
                reached = then;
                i = next;
            }
        }
    }

    /// A word that starts at `i`: runs joined by connector punctuation, which may also lead and trail.
    fn word(&self, i: usize) -> Option<usize> {
        let mut end = self.core(self.connectors(i))?;
        loop {
            let after = self.connectors(end);
            if after == end {
                return Some(end);
            }
            match self.core(after) {
                Some(e) => end = e,
                None => return Some(after),
            }
        }
    }

    /// A run of characters of class `flag` (each with its marks) that starts at `i`, at most `limit` of them.
    #[inline]
    fn run(&self, i: usize, flag: u16, limit: usize) -> Option<usize> {
        let mut end = None;
        let mut at = i;
        let mut count = 0;
        while count < limit {
            match self.at(at) {
                Some((class, next)) if class & flag != 0 => {
                    at = self.extend(next);
                    end = Some(at);
                    count += 1;
                }
                _ => break,
            }
        }
        end
    }

    /// Every offset reachable from `i` over marks and format characters other than the presentation selectors.
    fn extend_ends(&self, mut i: usize, ends: &mut Vec<usize>) {
        ends.push(i);
        while let Some(c) = self.char_at(i) {
            let class = class_of(c) & WORD_BREAK;
            if !matches!(class, EXTEND | FORMAT | ZWJ) || c == SELECTOR_TEXT || c == SELECTOR_EMOJI {
                break;
            }
            i += c.len_utf8();
            ends.push(i);
        }
    }

    /// Where one element of an emoji sequence that starts at `i` may end: joiners, then an emoji with an
    /// optional emoji presentation selector, or a modifier (after an optional modifier base).
    fn emoji_element(&self, i: usize, ends: &mut Vec<usize>) {
        let mut starts = vec![i];
        let mut at = i;
        while let Some((class, next)) = self.at(at) {
            if class & WORD_BREAK != ZWJ {
                break;
            }
            at = next;
            starts.push(at);
        }
        let mut after = Vec::new();
        for start in starts {
            let Some((class, next)) = self.at(start) else { continue };
            if class & EMOJI_CHAR != 0 {
                after.clear();
                self.extend_ends(next, &mut after);
                for &j in &after {
                    ends.push(j);
                    if self.char_at(j) == Some(SELECTOR_EMOJI) {
                        ends.push(j + SELECTOR_EMOJI.len_utf8());
                    }
                }
            }
            if class & EMOJI_MODIFIER_BASE != 0 {
                after.clear();
                self.extend_ends(next, &mut after);
                for &j in &after {
                    if let Some((c, n)) = self.at(j) {
                        if c & EMOJI_MODIFIER != 0 {
                            self.extend_ends(n, ends);
                        }
                    }
                }
            }
        }
        if let Some((class, next)) = self.at(i) {
            if class & EMOJI_MODIFIER != 0 {
                self.extend_ends(next, ends);
            }
        }
    }

    /// An emoji sequence, a keycap or a flag that starts at `i`.
    #[cold]
    #[inline(never)]
    fn emoji(&self, i: usize) -> Option<usize> {
        let mut best: Option<usize> = None;
        let mut reach = |end: usize| best = Some(best.map_or(end, |b: usize| b.max(end)));
        // elements joined by zero-width joiners
        let mut first = Vec::new();
        self.emoji_element(i, &mut first);
        let mut frontier = first.clone();
        let mut seen: std::collections::HashSet<usize> = std::collections::HashSet::new();
        while let Some(end) = frontier.pop() {
            if !seen.insert(end) {
                continue;
            }
            reach(end);
            if let Some((class, next)) = self.at(end) {
                if class & WORD_BREAK == ZWJ {
                    self.emoji_element(next, &mut frontier);
                }
            }
        }
        // one element and a tag sequence (the flags of regions)
        for &end in &first {
            let mut at = end;
            while self
                .char_at(at)
                .is_some_and(|c| ('\u{E0020}'..='\u{E007E}').contains(&c))
            {
                at += 4;
            }
            if at > end && self.char_at(at) == Some('\u{E007F}') {
                reach(at + 4);
            }
        }
        // a keycap: a digit, `#` or `*`, an optional presentation selector, the enclosing keycap
        if matches!(self.bytes.get(i), Some(b'0'..=b'9' | b'#' | b'*')) {
            let mut ends = Vec::new();
            self.extend_ends(i + 1, &mut ends);
            for &j in &ends {
                let with_selector = (self.char_at(j) == Some(SELECTOR_EMOJI)).then(|| j + SELECTOR_EMOJI.len_utf8());
                for k in [Some(j), with_selector].into_iter().flatten() {
                    if self.char_at(k) == Some(KEYCAP) {
                        // marks after the keycap, up to a presentation selector
                        let mut after = Vec::new();
                        self.extend_ends(k + KEYCAP.len_utf8(), &mut after);
                        after.into_iter().for_each(&mut reach);
                    }
                }
            }
        }
        // a flag: two regional indicators
        if let Some((class, next)) = self.at(i) {
            if class & WORD_BREAK == REGIONAL_INDICATOR {
                if let Some((c, n)) = self.at(self.extend(next)) {
                    if c & WORD_BREAK == REGIONAL_INDICATOR {
                        reach(self.extend(n));
                    }
                }
            }
        }
        best
    }

    /// The end of the longest token that starts at `i` (whose character has class `class`), if any does.
    #[inline]
    fn token(&self, i: usize, class: u16) -> Option<usize> {
        let kind = class & WORD_BREAK;
        let mut best = match kind {
            ALETTER | HEBREW_LETTER | NUMERIC | KATAKANA | EXTENDNUMLET => self.word(i),
            _ => None,
        };
        if class & (HAN | HIRAGANA | COMPLEX_CONTEXT) != 0 {
            let other = if class & COMPLEX_CONTEXT != 0 {
                self.run(i, COMPLEX_CONTEXT, usize::MAX)
            } else {
                self.run(i, HAN | HIRAGANA, 1)
            };
            best = best.max(other);
        }
        // a digit, `#` or `*` starts a keycap only when something other than ASCII follows
        let keycap = self.bytes[i] < 0x80 && self.bytes.get(i + 1).is_some_and(|b| *b >= 0x80);
        if class & (EMOJI_CHAR | EMOJI_MODIFIER | EMOJI_MODIFIER_BASE) != 0
            || matches!(kind, ZWJ | REGIONAL_INDICATOR)
            || (keycap && matches!(self.bytes[i], b'0'..=b'9' | b'#' | b'*'))
        {
            best = best.max(self.emoji(i));
        }
        best
    }
}

/// The type Lucene's `StandardTokenizer` gives a token.
pub fn kind(term: &str) -> crate::analysis::Kind {
    use crate::analysis::Kind;
    let hangul = |c: char| {
        matches!(c as u32, 0x1100..=0x11FF | 0x3131..=0x318E | 0xA960..=0xA97C | 0xAC00..=0xD7A3 | 0xD7B0..=0xD7FB
            | 0xFFA0..=0xFFDC)
    };
    let mut all: Option<Kind> = None;
    for c in term.chars() {
        let class = class_of(c);
        let one = match class & WORD_BREAK {
            _ if c == KEYCAP => return Kind::Emoji,
            REGIONAL_INDICATOR => return Kind::Emoji,
            EXTEND | FORMAT | ZWJ => continue,
            // (what joins the digits of a number)
            MIDNUM | MIDNUMLET | SINGLE_QUOTE | EXTENDNUMLET if all == Some(Kind::Num) => continue,
            NUMERIC => Kind::Num,
            KATAKANA => Kind::Katakana,
            ALETTER if hangul(c) => Kind::Hangul,
            EXTENDNUMLET if all.is_none() => continue,
            _ if class & HAN != 0 => Kind::Ideographic,
            _ if class & HIRAGANA != 0 => Kind::Hiragana,
            _ if class & COMPLEX_CONTEXT != 0 => Kind::SoutheastAsian,
            _ if !c.is_ascii() && class & (EMOJI_CHAR | EMOJI_MODIFIER | EMOJI_MODIFIER_BASE) != 0 => {
                return Kind::Emoji
            }
            _ => return Kind::Alphanum,
        };
        if all.is_some_and(|k| k != one) {
            return Kind::Alphanum;
        }
        all = Some(one);
    }
    all.unwrap_or(Kind::Alphanum)
}

/// UTF-16 length of a piece of text.
fn units(s: &str) -> usize {
    s.chars().map(char::len_utf16).sum()
}

/// Tokens of `text`. A token longer than `max_len` UTF-16 units is cut where the scanner's buffer of that
/// size ends, and the rest is scanned as new text — which is how Lucene splits long tokens.
pub fn tokenize(text: &str, max_len: usize, out: &mut Vec<Token>) {
    scan(text, max_len, |start, end, pos| {
        out.push(Token::word(text[start..end].to_string(), pos, start, end))
    });
}

/// The tokens of [`tokenize`] as (start, end, position), without building them.
pub fn scan(text: &str, max_len: usize, emit: impl FnMut(usize, usize, u32)) {
    scan_with(text, max_len, true, emit)
}

/// An ASCII character `next` after a run of ASCII letters and digits ending in `last` ends the run as a word,
/// whatever follows: a space or a line break, a character of no word-break class of its own (`-`, `(`, `/`, ...,
/// the controls), and `,` or `;` (`MidNum`) after a letter, which only digits on both sides keep inside a word.
/// Left to the scanner: `_` (`ExtendNumLet`), `.` and `'` (`MidNumLet`, `Single_Quote`), `:` (`MidLetter`),
/// `"` (`Double_Quote`), and `,` or `;` after a digit.
#[inline]
fn ends_ascii_word(last: u8, next: u8) -> bool {
    match next {
        b'_' | b'.' | b'\'' | b':' | b'"' => false,
        b',' | b';' => last.is_ascii_alphabetic(),
        _ => next.is_ascii() && !next.is_ascii_alphanumeric(),
    }
}

/// `scan`; `quick`: ASCII letters and digits up to a space, a line break, a character that ends a word whatever
/// follows ([`ends_ascii_word`]) or the end of the text are taken as one token without the scanner (what the
/// grammar makes of them: a word, which nothing extends across such a character).
fn scan_with(text: &str, max_len: usize, quick: bool, mut emit: impl FnMut(usize, usize, u32)) {
    let scanner = Scanner {
        text,
        bytes: text.as_bytes(),
    };
    let max_len = max_len.max(1);
    let mut pos = 0u32;
    let mut i = 0;
    // a buffer of one unit cannot hold a character outside the basic plane: the scanner reads nothing more
    // and the text ends there
    let tiny = max_len < 2;
    let bytes = text.as_bytes();
    while let Some((class, next)) = scanner.at(i) {
        if quick && bytes[i].is_ascii_alphanumeric() {
            let mut j = i + 1;
            // (no further than a token goes: the rest is looked at again)
            while j < bytes.len() && j - i <= max_len && bytes[j].is_ascii_alphanumeric() {
                j += 1;
            }
            if j - i <= max_len && (j == bytes.len() || ends_ascii_word(bytes[j - 1], bytes[j])) {
                emit(i, j, pos);
                pos += 1;
                i = j;
                continue;
            }
        }
        if tiny && next - i == 4 {
            break;
        }
        // the scan looks at most a little past `max_len` characters ahead (4 bytes hold at least one character):
        // a longer token is cut to the buffer below anyway, and an unbounded scan of a long run of letters, redone
        // after every cut, would cost its length squared
        let mut lim = text
            .len()
            .min(i.saturating_add(max_len.saturating_add(16).saturating_mul(4)));
        while !text.is_char_boundary(lim) {
            lim -= 1;
        }
        let bounded = Scanner {
            text: &text[..lim],
            bytes: &text.as_bytes()[..lim],
        };
        let Some(mut end) = bounded.token(i, class) else {
            i = next;
            // No token starts in a run of connectors or joiners either when its end was in sight: each would walk the
            // rest of it again.
            let kind = class & WORD_BREAK;
            if matches!(kind, EXTENDNUMLET | ZWJ) {
                let mut to = next;
                while let Some((c, n)) = bounded.at(to).filter(|(c, _)| c & WORD_BREAK == kind) {
                    let _ = c;
                    to = n;
                }
                if to + 64 <= lim || lim == text.len() {
                    i = to;
                }
            }
            continue;
        };
        // a character takes at least as many bytes as UTF-16 units, so a short token needs no counting
        if end - i > max_len && units(&text[i..end]) > max_len {
            // the scanner sees only what fits in its buffer
            let mut window = i;
            let mut room = max_len;
            for c in text[i..end].chars() {
                if c.len_utf16() > room {
                    break;
                }
                room -= c.len_utf16();
                window += c.len_utf8();
            }
            if window == i {
                break;
            }
            let part = Scanner {
                text: &text[..window],
                bytes: &text.as_bytes()[..window],
            };
            match part.token(i, class) {
                Some(e) => end = e,
                None => {
                    i = next;
                    continue;
                }
            }
        }
        emit(i, end, pos);
        pos += 1;
        i = end;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_run_is_cut_by_max_len() {
        let mut out = Vec::new();
        tokenize(&"a".repeat(1000), 255, &mut out);
        assert_eq!(
            out.iter().map(|t| t.term.len()).collect::<Vec<_>>(),
            vec![255, 255, 255, 235]
        );
    }

    fn terms(s: &str) -> Vec<String> {
        let mut out = Vec::new();
        tokenize(s, 255, &mut out);
        out.into_iter().map(|t| t.term).collect()
    }

    #[test]
    fn words_numbers_and_joiners() {
        assert_eq!(
            terms("O'Brien & Sons <clinic> \"quoted\""),
            ["O'Brien", "Sons", "clinic", "quoted"]
        );
        assert_eq!(
            terms("3.5 1,000 a.b a_b _x_ __ x' 'x a1b2"),
            ["3.5", "1,000", "a.b", "a_b", "_x_", "x", "x", "a1b2"]
        );
        assert_eq!(
            terms("www.example.com user@mail.com 192.168.1.1"),
            ["www.example.com", "user", "mail.com", "192.168.1.1"]
        );
        // a single quote stays after a Hebrew letter; a double quote joins two of them
        assert_eq!(terms("בב' ב\"ב a\"b"), ["בב'", "ב\"ב", "a", "b"]);
        // a Hebrew letter reached through punctuation takes no quote, and nothing joins after a double quote
        assert_eq!(terms("a'ב' ב\"ב.a ב'ב'"), ["a'ב", "ב\"ב", "a", "ב'ב'"]);
    }

    #[test]
    fn scripts_without_spaces() {
        assert_eq!(
            terms("医院 ひら カタカナ 한국어"),
            ["医", "院", "ひ", "ら", "カタカナ", "한국어"]
        );
        assert_eq!(terms("คลินิกสุขภาพ test"), ["คลินิกสุขภาพ", "test"]);
    }

    #[test]
    fn symbols_and_emoji() {
        // not letters: a star, superscript digits, a vulgar fraction
        assert!(terms("☆ ² ½").is_empty());
        // pictographs are tokens, the copyright and trade mark signs among them
        assert_eq!(terms("© ™"), ["©", "™"]);
        assert_eq!(
            terms("🏥 👩‍⚕️ 🇺🇸 1️⃣ 👍🏽 a🏥b"),
            ["🏥", "👩‍⚕️", "🇺🇸", "1️⃣", "👍🏽", "a", "🏥", "b"]
        );
    }

    /// The quick path for ASCII words gives what the scanner gives.
    #[test]
    fn quick_ascii_words_equal_the_scanner() {
        let pieces = [
            "a", "Ab", "x9", "42", "3", "_", "'", "\"", ".", ",", ":", "-", "@", "#", "*", " ", "  ", "\n", "\t", "\r",
            "é", "日本", "ب", "🏥", "\u{200d}", "\u{301}", "\u{fe0f}", "\u{20e3}", "ä", "ﬁ", "ｱ", "ก", "a'b", "1.5",
            ";", "(", ")", "/", "!", "&", "+", "=", "|", "~", "<", "$", "%", "\u{0}", "\u{7}", "\u{b}", "\u{c}",
            "\u{1f}", "\u{7f}", "\u{85}", "\u{a0}", "\u{ad}", "\u{2060}", "a,1", "1,2", "1;2", "a;b", "9,a", "x-1",
            "4/5", "#",
        ];
        let mut seed = 0x2545F4914F6CDD1Du64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for round in 0..100_000 {
            let n = 1 + (next() % 12) as usize;
            let text: String = (0..n)
                .map(|_| pieces[(next() % pieces.len() as u64) as usize])
                .collect();
            for max_len in [1, 2, 3, 255] {
                let (mut a, mut b) = (Vec::new(), Vec::new());
                scan_with(&text, max_len, true, |s, e, p| a.push((s, e, p)));
                scan_with(&text, max_len, false, |s, e, p| b.push((s, e, p)));
                assert_eq!(a, b, "round {round} {text:?} max_len {max_len}");
            }
        }
    }

    #[test]
    fn long_tokens_are_cut_at_the_buffer() {
        let long = "a".repeat(600);
        let mut out = Vec::new();
        tokenize(&long, 255, &mut out);
        assert_eq!(out.iter().map(|t| t.term.len()).collect::<Vec<_>>(), [255, 255, 90]);
        assert_eq!(out.iter().map(|t| t.pos).collect::<Vec<_>>(), [0, 1, 2]);
    }
}

#[test]
fn a_long_run_of_letters_is_read_once() {
    let text = "a".repeat(4 << 20);
    let t = std::time::Instant::now();
    let mut n = 0;
    scan_with(&text, 255, true, |_, _, _| n += 1);
    assert_eq!(n, (4usize << 20).div_ceil(255));
    assert!(t.elapsed().as_secs() < 20, "{:?}", t.elapsed());
}
