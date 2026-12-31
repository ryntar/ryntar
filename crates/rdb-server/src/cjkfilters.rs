//! Token filters for Japanese and Korean: readings, romanization, numbers, completion.
//!
//! Ported from Apache Lucene 10 (Apache License 2.0; see THIRD-PARTY.md): `JapaneseReadingFormFilter`,
//! `ToStringUtil.getRomanization`, `JapaneseNumberFilter`, `KoreanNumberFilter`, `JapaneseCompletionFilter`,
//! `KatakanaRomanizer`.
use crate::analysis::Token;
use crate::kuromoji::katakana_of;
use rdb_common::sync::LazyLock;
use std::collections::HashMap;

// ------------------------------------------------------------------ readings

/// `ToStringUtil.getRomanization`: katakana in Latin letters, the rest as it is.
fn romanize(s: &str) -> String {
    // katakana (up to three letters) → Latin letters, and how many letters of it are used up
    static RULES: LazyLock<HashMap<&'static str, (&'static str, usize)>> = LazyLock::new(|| {
        include_str!("../data/kuromoji/romaji.tsv")
            .lines()
            .filter_map(|l| {
                let mut f = l.split('\t');
                Some((f.next()?, (f.next()?, f.next()?.trim().parse().ok()?)))
            })
            .collect()
    });
    let bounds: Vec<usize> = s.char_indices().map(|(i, _)| i).chain([s.len()]).collect();
    let count = bounds.len() - 1;
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < count {
        let rule = (1..=3usize.min(count - i))
            .rev()
            .find_map(|n| RULES.get(&s[bounds[i]..bounds[i + n]]));
        match rule {
            Some((latin, used)) => {
                out.push_str(latin);
                i += (*used).max(1);
            }
            None => {
                out.push_str(&s[bounds[i]..bounds[i + 1]]);
                i += 1;
            }
        }
    }
    out
}

/// `kuromoji_readingform`.
pub fn reading_form(romaji: bool, mut toks: Vec<Token>) -> Vec<Token> {
    for t in &mut toks {
        let reading = match t.attr.as_ref().and_then(|a| a.japanese_reading()) {
            Some(r) => {
                // (one of a user dictionary may be of any length; in Latin letters up to three times as long)
                crate::analysis::charge(r.len() * if romaji { 4 } else { 1 });
                Some(r.to_string())
            }
            None if t.term.chars().any(|c| ('\u{3041}'..='\u{3096}').contains(&c)) => Some(katakana_of(&t.term)),
            None => None,
        };
        if romaji {
            t.term = romanize(reading.as_deref().unwrap_or(&t.term));
        } else if let Some(r) = reading {
            t.term = r;
        }
    }
    toks
}

// ------------------------------------------------------------------ numbers

/// The letters a language writes numbers with: the digits 0..9, and powers of ten.
#[derive(Debug)]
pub struct Numerals {
    digits: [char; 10],
    powers: &'static [(char, u32)],
}

pub static JAPANESE: Numerals = Numerals {
    digits: ['〇', '一', '二', '三', '四', '五', '六', '七', '八', '九'],
    powers: &[
        ('十', 1),
        ('百', 2),
        ('千', 3),
        ('万', 4),
        ('億', 8),
        ('兆', 12),
        ('京', 16),
        ('垓', 20),
    ],
};

pub static KOREAN: Numerals = Numerals {
    digits: ['영', '일', '이', '삼', '사', '오', '육', '칠', '팔', '구'],
    powers: &[
        ('십', 1),
        ('백', 2),
        ('천', 3),
        ('만', 4),
        ('억', 8),
        ('조', 12),
        ('경', 16),
        ('해', 20),
    ],
};

/// A number written out: the digits before and after the point.
#[derive(Clone, Default)]
struct Decimal {
    whole: Vec<u8>,
    part: Vec<u8>,
}

impl Decimal {
    fn parse(s: &str) -> Option<Decimal> {
        let (whole, part) = s.split_once('.').unwrap_or((s, ""));
        if part.contains('.') || (whole.is_empty() && part.is_empty()) {
            return None;
        }
        let digits = |s: &str| s.bytes().map(|b| b - b'0').collect();
        Some(Decimal {
            whole: digits(whole),
            part: digits(part),
        })
    }
    fn times_ten(mut self, power: u32) -> Decimal {
        let n = (power as usize).min(self.part.len());
        self.whole.extend(self.part.drain(..n));
        self.whole.resize(self.whole.len() + power as usize - n, 0);
        self
    }
    fn plus(mut self, mut other: Decimal) -> Decimal {
        // (into the longer of each: a sum of many small numbers does not walk a long one for every one of them)
        if self.part.len() < other.part.len() {
            std::mem::swap(&mut self.part, &mut other.part);
        }
        if self.whole.len() < other.whole.len() {
            std::mem::swap(&mut self.whole, &mut other.whole);
        }
        let mut carry = 0;
        let common = other.part.len();
        for (a, b) in self.part[..common].iter_mut().zip(&other.part).rev() {
            let sum = *a + b + carry;
            (*a, carry) = (sum % 10, sum / 10);
        }
        let mut rest = other.whole.iter().rev();
        for a in self.whole.iter_mut().rev() {
            let b = rest.next();
            if b.is_none() && carry == 0 {
                break;
            }
            let sum = *a + b.unwrap_or(&0) + carry;
            (*a, carry) = (sum % 10, sum / 10);
        }
        if carry > 0 {
            self.whole.insert(0, carry);
        }
        self
    }
    fn plain(&self) -> String {
        let show = |d: &[u8]| d.iter().map(|b| (b + b'0') as char).collect::<String>();
        let first = self.whole.iter().position(|b| *b != 0).unwrap_or(self.whole.len());
        let last = self.part.iter().rposition(|b| *b != 0).map_or(0, |i| i + 1);
        let mut out = show(&self.whole[first..]);
        if out.is_empty() {
            out.push('0');
        }
        if last > 0 {
            out.push('.');
            out.push_str(&show(&self.part[..last]));
        }
        out
    }
}

impl Numerals {
    fn digit(&self, c: char) -> Option<u8> {
        match c {
            '0'..='9' => Some(c as u8 - b'0'),
            '０'..='９' => Some((c as u32 - '０' as u32) as u8),
            _ => self.digits.iter().position(|d| *d == c).map(|i| i as u8),
        }
    }
    fn power(&self, c: char) -> Option<u32> {
        self.powers.iter().find(|(p, _)| *p == c).map(|(_, n)| *n)
    }
    fn numeral(&self, term: &str) -> bool {
        term.chars().all(|c| self.digit(c).is_some() || self.power(c).is_some())
    }

    /// `normalizeNumber`: the number in plain digits; `text` itself when it is not one.
    fn normalize(&self, text: &str) -> String {
        let chars: Vec<char> = text.chars().collect();
        self.number(&chars).map_or_else(|| text.to_string(), |n| n.plain())
    }

    fn number(&self, chars: &[char]) -> Option<Decimal> {
        let mut i = 0;
        let mut sum: Option<Decimal> = None;
        loop {
            // (digits × a power up to a thousand) + … , × a power from ten thousand on
            let mut medium: Option<Decimal> = None;
            loop {
                let mut digits = String::new();
                while let Some(c) = chars.get(i) {
                    match (self.digit(*c), c) {
                        (Some(d), _) => digits.push((d + b'0') as char),
                        (None, '.' | '．') => digits.push('.'),
                        (None, ',' | '，') => {}
                        _ => break,
                    }
                    i += 1;
                }
                let basic = match digits.is_empty() {
                    true => None,
                    false => Some(Decimal::parse(&digits)?),
                };
                let power = chars.get(i).and_then(|c| self.power(*c)).filter(|p| *p <= 3);
                i += usize::from(power.is_some());
                let Some(pair) = scaled(basic, power) else { break };
                medium = Some(medium.unwrap_or_default().plus(pair));
            }
            let power = chars.get(i).and_then(|c| self.power(*c)).filter(|p| *p > 3);
            i += usize::from(power.is_some());
            let Some(pair) = scaled(medium, power) else { break };
            sum = Some(sum.unwrap_or_default().plus(pair));
        }
        sum
    }
}

/// `n × 10^power`; either may be missing.
fn scaled(n: Option<Decimal>, power: Option<u32>) -> Option<Decimal> {
    match (n, power) {
        (None, None) => None,
        (Some(n), None) => Some(n),
        (n, Some(p)) => Some(
            n.unwrap_or(Decimal {
                whole: vec![1],
                part: Vec::new(),
            })
            .times_ten(p),
        ),
    }
}

/// `kuromoji_number` / `nori_number`: adjacent tokens that write a number become one token in plain digits.
pub fn numbers(n: &Numerals, toks: Vec<Token>) -> Vec<Token> {
    let mut last: i64 = -1;
    let incs: Vec<u32> = toks
        .iter()
        .map(|t| {
            let inc = (t.pos as i64 - last).max(0) as u32;
            last = t.pos as i64;
            inc
        })
        .collect();
    let mut out: Vec<Token> = Vec::with_capacity(toks.len());
    let mut pos: i64 = -1;
    let mut push = |mut t: Token, inc: u32| {
        pos += inc as i64;
        t.pos = pos.max(0) as u32;
        out.push(t);
    };
    // (kept over a composition that was given up, as in Lucene)
    let mut numeral = String::new();
    let mut fall_through = 0u32;
    let mut i = 0;
    while i < toks.len() {
        let t = &toks[i];
        if t.keyword {
            push(t.clone(), incs[i]);
            i += 1;
            continue;
        }
        if fall_through > 0 {
            fall_through -= 1;
            push(t.clone(), incs[i]);
            i += 1;
            continue;
        }
        if incs[i] == 0 {
            fall_through = t.len as u32 - 1;
            push(t.clone(), 0);
            i += 1;
            continue;
        }
        if !n.numeral(&t.term) {
            push(t.clone(), incs[i]);
            i += 1;
            continue;
        }
        let mut j = i;
        let stacked = loop {
            j += 1;
            if j < toks.len() && incs[j] == 0 {
                break true;
            }
            numeral.push_str(&toks[j - 1].term);
            let goes_on = toks
                .get(j)
                .is_some_and(|t| n.numeral(&t.term) || t.term.chars().all(|c| matches!(c, '.' | '．' | ',' | '，')));
            if !goes_on {
                break false;
            }
        };
        if stacked {
            // the token that follows is another way to read this place: the first token stays as it is
            fall_through = toks[j].len as u32 - 1;
            push(t.clone(), incs[i]);
            push(toks[j].clone(), 0);
            i = j + 1;
            continue;
        }
        // the number takes the attributes of the token after it (of its last token at the end of the text)
        let of = j.min(toks.len() - 1);
        let mut number = toks[of].clone();
        number.term = n.normalize(&std::mem::take(&mut numeral));
        number.start = t.start;
        number.end = toks[j - 1].end;
        push(number, incs[of]);
        if let Some(next) = toks.get(j) {
            push(next.clone(), incs[j]);
        }
        i = j + 1;
    }
    out
}

// ------------------------------------------------------------------ completion

/// The ways to type a word given in katakana (`KatakanaRomanizer`).
fn keystrokes(reading: &str) -> Vec<String> {
    static MAP: LazyLock<(HashMap<&'static str, Vec<&'static str>>, usize)> = LazyLock::new(|| {
        let map: HashMap<&str, Vec<&str>> = include_str!("../data/kuromoji/romaji_map.txt")
            .lines()
            .filter(|l| !l.starts_with('#'))
            .filter_map(|l| {
                let mut f = l.trim().split(',');
                let kana = f.next()?;
                let latin: Vec<&str> = f.filter(|s| !s.is_empty()).collect();
                (!latin.is_empty()).then_some((kana, latin))
            })
            .collect();
        let longest = map.keys().map(|k| k.chars().count()).max().unwrap_or(0);
        (map, longest)
    });
    let (map, longest) = &*MAP;
    let bounds: Vec<usize> = reading.char_indices().map(|(i, _)| i).chain([reading.len()]).collect();
    let count = bounds.len() - 1;
    let mut out: Vec<String> = Vec::new();
    let mut i = 0;
    let mut full = false;
    while i < count {
        let found = (1..=(*longest).min(count - i))
            .rev()
            .find_map(|n| map.get(&reading[bounds[i]..bounds[i + n]]).map(|l| (n, l)));
        let Some((n, latin)) = found else { break };
        // (once the list is full only the first spelling of a syllable counts)
        full |= out.len() >= MAX_SPELLINGS
            || out
                .first()
                .is_some_and(|w| w.len() * out.len() * latin.len() > MAX_SPELLED);
        if out.is_empty() {
            out = latin.iter().map(|l| l.to_string()).collect();
        } else if full || latin.len() == 1 {
            out.iter_mut().for_each(|w| w.push_str(latin[0]));
            // (a long word: fewer spellings of it)
            let most = (MAX_SPELLED / out[0].len().max(1)).max(1);
            full |= out.len() > most;
            out.truncate(most);
        } else {
            let made = out.first().map_or(0, |w| w.len() + 4) + std::mem::size_of::<String>();
            crate::analysis::charge(latin.len() * out.len() * made);
            out = latin
                .iter()
                .flat_map(|l| out.iter().map(move |before| format!("{before}{l}")))
                .collect();
        }
        i += n;
        // (every syllable with two spellings doubles the list: what Lucene gives out of bounds is cut off)
        if out.len() > MAX_SPELLINGS {
            out.truncate(MAX_SPELLINGS);
        }
    }
    let rest = &reading[bounds[i]..];
    if let Some(w) = out.first() {
        // (what no syllable is known for goes to every spelling)
        out.truncate((MAX_SPELLED / (w.len() + rest.len()).max(1)).max(1));
    }
    for o in &mut out {
        o.push_str(rest);
    }
    out
}

/// More spellings of one word than this are not given.
const MAX_SPELLINGS: usize = 4096;
/// The bytes of all spellings of a word.
const MAX_SPELLED: usize = 1 << 20;

/// `kuromoji_completion`: words with the ways to type them; `query` joins the letters typed last to the word.
pub fn completion(query: bool, toks: Vec<Token>) -> Vec<Token> {
    struct Pending {
        surface: String,
        reading: String,
        start: usize,
        end: usize,
    }
    let kana = |s: &str| s.chars().all(|c| ('\u{3040}'..='\u{30FF}').contains(&c));
    let latin = |s: &str| s.chars().all(|c| matches!(c, 'a'..='z' | 'ａ'..='ｚ'));
    let mut out: Vec<Token> = Vec::new();
    let mut pos = 0u32;
    let mut give = |p: Pending| {
        let reads = !p.reading.is_empty()
            && p.reading
                .chars()
                .all(|c| ('\u{30A0}'..='\u{30FF}').contains(&c) || c.is_ascii_lowercase());
        let typed = if reads { keystrokes(&p.reading) } else { Vec::new() };
        out.push(Token::word(p.surface, pos, p.start, p.end));
        out.extend(typed.into_iter().map(|w| Token::word(w, pos, p.start, p.end)));
        pos += 1;
    };
    let mut pending: Option<Pending> = None;
    for t in toks {
        let reading = match t.attr.filter(|a| a.korean_tag.is_none()).and_then(|a| a.reading) {
            Some(r) => {
                crate::analysis::charge(r.len());
                r.to_string()
            }
            None if kana(&t.term) => t
                .term
                .chars()
                .map(|c| match c {
                    '\u{3041}'..='\u{3096}' | '\u{309D}' | '\u{309E}' => char::from_u32(c as u32 + 0x60).unwrap_or(c),
                    c => c,
                })
                .collect(),
            // (a word without a reading: what Lucene's character buffer makes of a null)
            None => "null".into(),
        };
        if let Some(p) = pending.as_mut().filter(|_| query) {
            if !latin(&p.surface) && latin(&t.term) {
                p.surface.push_str(&t.term);
                p.reading.push_str(&t.term);
                p.end = t.end as usize;
                if let Some(p) = pending.take() {
                    give(p);
                }
                continue;
            }
            if kana(&p.surface) && kana(&t.term) {
                p.surface.push_str(&t.term);
                p.reading.push_str(&reading);
                p.end = t.end as usize;
                continue;
            }
        }
        if let Some(p) = pending.take() {
            give(p);
        }
        pending = Some(Pending {
            surface: t.term,
            reading,
            start: t.start as usize,
            end: t.end as usize,
        });
    }
    if let Some(p) = pending {
        give(p);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_in_words_become_digits() {
        for (text, digits) in [
            ("〇〇七", "7"),
            ("一〇〇〇", "1000"),
            ("三千2百２十三", "3223"),
            ("3.2千", "3200"),
            ("１．２万３４５．６７", "12345.67"),
            ("4,647.100", "4647.1"),
            ("15,7", "157"),
            ("0.00", "0"),
            ("1.2.3", "1.2.3"),
            ("九千九百九十九万一", "99990001"),
            ("億", "100000000"),
        ] {
            assert_eq!(JAPANESE.normalize(text), digits, "{text}");
        }
        assert_eq!(KOREAN.normalize("삼천2백"), "3200");
        assert_eq!(KOREAN.normalize("영영칠"), "7");
    }

    #[test]
    fn katakana_in_latin_letters() {
        assert_eq!(romanize("トウキョウ"), "tōkyō");
        assert_eq!(romanize("abc"), "abc");
        let typed = keystrokes("シンブン");
        assert!(typed.iter().any(|t| t == "shinbun"), "{typed:?}");
    }
}

#[test]
fn spellings_of_a_long_word_are_bounded() {
    let short = keystrokes("シシ");
    assert!(
        short.contains(&"shishi".to_string()) && short.contains(&"sisi".to_string()),
        "{short:?}"
    );
    let t = std::time::Instant::now();
    let l = keystrokes(&"シ".repeat(10_000));
    let bytes = l.iter().map(String::len).sum::<usize>();
    assert!(
        !l.is_empty() && bytes <= 2 << 20,
        "{} spellings, {bytes} bytes",
        l.len()
    );
    assert!(t.elapsed().as_secs() < 20, "{:?}", t.elapsed());
}
