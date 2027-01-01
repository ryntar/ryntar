//! The `smartcn` tokenizer: Chinese word segmentation as Lucene's `HMMChineseTokenizer` does it.
//!
//! A sentence becomes a graph of every dictionary word found in it (and every single character); adjacent
//! words are linked with a cost from the bigram dictionary; the cheapest path from the start to the end of
//! the sentence is the segmentation. The dictionaries are those of Lucene's analysis-smartcn module
//! (`coredict.mem`, `bigramdict.mem`), repacked.
use crate::analysis::Token;
use std::collections::HashMap;
use std::io::Read;

static CORE: &[u8] = include_bytes!("../data/smartcn/coredict.bin.gz");
static BIGRAM: &[u8] = include_bytes!("../data/smartcn/bigramdict.bin.gz");

/// `Utility.MAX_FREQUENCE`
const MAX_FREQUENCY: f64 = 2_159_997.0;
/// `WordDictionary` only knows characters of GB2312; the others have no entries by construction.
struct Dicts {
    /// words as UTF-16 units, ascending, with their frequencies
    words: Vec<(Box<[u16]>, u32)>,
    /// hash of `word1@word2` → frequency of the pair
    pairs: HashMap<i64, u32>,
}

fn dicts() -> &'static Dicts {
    static D: rdb_common::sync::LazyLock<Dicts> = rdb_common::sync::LazyLock::new(|| {
        let unpack = |gz: &[u8]| {
            let mut out = Vec::new();
            let _ = flate2::read::GzDecoder::new(gz).read_to_end(&mut out);
            out
        };
        let core = unpack(CORE);
        let mut words = Vec::with_capacity(90_000);
        let mut i = 0;
        while i < core.len() {
            let n = core[i] as usize;
            i += 1;
            let units: Vec<u16> = (0..n)
                .map(|k| u16::from_le_bytes([core[i + 2 * k], core[i + 2 * k + 1]]))
                .collect();
            i += 2 * n;
            let freq = u32::from_le_bytes([core[i], core[i + 1], core[i + 2], core[i + 3]]);
            i += 4;
            words.push((units.into_boxed_slice(), freq));
        }
        let bigram = unpack(BIGRAM);
        let n = u32::from_le_bytes([bigram[0], bigram[1], bigram[2], bigram[3]]) as usize;
        let mut pairs = HashMap::with_capacity(n);
        for k in 0..n {
            let at = 4 + k * 12;
            let mut h = [0u8; 8];
            h.copy_from_slice(&bigram[at..at + 8]);
            let f = u32::from_le_bytes([bigram[at + 8], bigram[at + 9], bigram[at + 10], bigram[at + 11]]);
            pairs.insert(i64::from_le_bytes(h), f);
        }
        Dicts { words, pairs }
    });
    static THERE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    crate::memgov::once(&D, &THERE, 16 << 20, "<dictionary>")
}

impl Dicts {
    fn frequency(&self, word: &[u16]) -> u32 {
        match self.words.binary_search_by(|w| w.0.as_ref().cmp(word)) {
            Ok(i) => self.words[i].1,
            Err(_) => 0,
        }
    }

    /// Whether the word exists (with any frequency).
    fn has(&self, word: &[u16]) -> bool {
        self.words.binary_search_by(|w| w.0.as_ref().cmp(word)).is_ok()
    }

    /// Whether some word starts with these characters.
    fn has_prefix(&self, prefix: &[u16]) -> bool {
        let i = self.words.partition_point(|w| w.0.as_ref() < prefix);
        self.words.get(i).is_some_and(|w| w.0.starts_with(prefix))
    }

    /// `AbstractDictionary.hash1(char[])`: FNV-1 over the low, then the high byte of every unit.
    fn pair_frequency(&self, a: &[u16], b: &[u16]) -> u32 {
        const PRIME: i64 = 1_099_511_628_211;
        let mut h: i64 = -3_750_763_034_362_895_579;
        for &u in a.iter().chain(std::iter::once(&(b'@' as u16))).chain(b) {
            h = (h ^ (u & 0xFF) as i64).wrapping_mul(PRIME);
            h = (h ^ (u >> 8) as i64).wrapping_mul(PRIME);
        }
        self.pairs.get(&h).copied().unwrap_or(0)
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum CharType {
    Delimiter,
    Letter,
    Digit,
    Hanzi,
    SpaceLike,
    FullwidthLetter,
    FullwidthDigit,
    Other,
    Surrogate,
}

/// `Utility.getCharType`
fn char_type(u: u16) -> CharType {
    match u {
        0xD800..=0xDFFF => CharType::Surrogate,
        0x4E00..=0x9FA5 => CharType::Hanzi,
        0x41..=0x5A | 0x61..=0x7A => CharType::Letter,
        0x30..=0x39 => CharType::Digit,
        0x20 | 0x09 | 0x0D | 0x0A | 0x3000 => CharType::SpaceLike,
        33..=187 | 0x2010..=0x2642 | 0x3001..=0x301E => CharType::Delimiter,
        0xFF21..=0xFF3A | 0xFF41..=0xFF5A => CharType::FullwidthLetter,
        0xFF10..=0xFF19 => CharType::FullwidthDigit,
        0xFE30..=0xFF63 => CharType::Delimiter,
        _ => CharType::Other,
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum WordType {
    SentenceBegin,
    SentenceEnd,
    ChineseWord,
    Str,
    Number,
    Delimiter,
    FullwidthStr,
    FullwidthNumber,
}

struct Seg {
    /// the characters the bigram dictionary knows the token by
    chars: Vec<u16>,
    start: usize,
    end: usize,
    ty: WordType,
    weight: u32,
}

fn units(s: &str) -> Vec<u16> {
    s.encode_utf16().collect()
}

/// `HHMMSegmenter.createSegGraph`: every candidate token of a sentence, grouped by start offset (the
/// begin-of-sentence token comes first, the end-of-sentence token last).
fn seg_graph(sentence: &[u16], d: &Dicts) -> Vec<Seg> {
    let n = sentence.len();
    let types: Vec<CharType> = sentence.iter().map(|u| char_type(*u)).collect();
    let (string, number) = (units("未##串"), units("未##数"));
    let mut out = Vec::new();
    let begin = units("始##始");
    out.push(Seg {
        weight: d.frequency(&begin),
        chars: begin,
        start: usize::MAX,
        end: 0,
        ty: WordType::SentenceBegin,
    });
    let mut i = 0;
    while i < n {
        match types[i] {
            CharType::SpaceLike => i += 1,
            CharType::Hanzi => {
                // the character by itself, then every dictionary word that starts here (a word may span
                // spaces)
                let mut word = vec![sentence[i]];
                out.push(Seg {
                    weight: d.frequency(&word),
                    chars: word.clone(),
                    start: i,
                    end: i + 1,
                    ty: WordType::ChineseWord,
                });
                let mut j = i + 1;
                let mut found = d.has_prefix(&word);
                while j <= n && found {
                    if word.len() > 1 && d.has(&word) {
                        out.push(Seg {
                            weight: d.frequency(&word),
                            chars: word.clone(),
                            start: i,
                            end: j,
                            ty: WordType::ChineseWord,
                        });
                    }
                    while j < n && types[j] == CharType::SpaceLike {
                        j += 1;
                    }
                    if j < n && types[j] == CharType::Hanzi {
                        word.push(sentence[j]);
                        found = d.has_prefix(&word);
                        j += 1;
                    } else {
                        break;
                    }
                }
                i += 1;
            }
            CharType::Letter | CharType::FullwidthLetter => {
                let mut full = types[i] == CharType::FullwidthLetter;
                let mut j = i + 1;
                while j < n && matches!(types[j], CharType::Letter | CharType::FullwidthLetter) {
                    full |= types[j] == CharType::FullwidthLetter;
                    j += 1;
                }
                out.push(Seg {
                    weight: d.frequency(&string),
                    chars: string.clone(),
                    start: i,
                    end: j,
                    ty: if full { WordType::FullwidthStr } else { WordType::Str },
                });
                i = j;
            }
            CharType::Digit | CharType::FullwidthDigit => {
                let mut full = types[i] == CharType::FullwidthDigit;
                let mut j = i + 1;
                while j < n && matches!(types[j], CharType::Digit | CharType::FullwidthDigit) {
                    full |= types[j] == CharType::FullwidthDigit;
                    j += 1;
                }
                out.push(Seg {
                    weight: d.frequency(&number),
                    chars: number.clone(),
                    start: i,
                    end: j,
                    ty: if full {
                        WordType::FullwidthNumber
                    } else {
                        WordType::Number
                    },
                });
                i = j;
            }
            CharType::Delimiter => {
                out.push(Seg {
                    weight: MAX_FREQUENCY as u32,
                    chars: vec![sentence[i]],
                    start: i,
                    end: i + 1,
                    ty: WordType::Delimiter,
                });
                i += 1;
            }
            CharType::Surrogate
                if (0xD800..0xDC00).contains(&sentence[i])
                    && sentence.get(i + 1).is_some_and(|l| (0xDC00..0xE000).contains(l)) =>
            {
                // a character outside the basic plane is a word of its own
                out.push(Seg {
                    weight: 0,
                    chars: sentence[i..i + 2].to_vec(),
                    start: i,
                    end: i + 2,
                    ty: WordType::ChineseWord,
                });
                i += 2;
            }
            CharType::Other | CharType::Surrogate => {
                // a character the dictionary has nothing for is an unknown string of its own
                out.push(Seg {
                    weight: d.frequency(&string),
                    chars: string.clone(),
                    start: i,
                    end: i + 1,
                    ty: WordType::Str,
                });
                i += 1;
            }
        }
    }
    let end = units("末##末");
    out.push(Seg {
        weight: d.frequency(&end),
        chars: end,
        start: n,
        end: n + 1,
        ty: WordType::SentenceEnd,
    });
    out
}

/// `BiSegGraph`: the cheapest chain of tokens from the beginning to the end of the sentence.
fn best_path(tokens: &[Seg], sentence_len: usize, d: &Dicts) -> Vec<usize> {
    const SMOOTH: f64 = 0.1;
    let tiny = 1.0 / MAX_FREQUENCY;
    // tokens are in start order: the first token index of every start offset
    let mut first_at: Vec<Option<usize>> = vec![None; sentence_len + 2];
    for (i, t) in tokens.iter().enumerate().skip(1) {
        if first_at[t.start].is_none() {
            first_at[t.start] = Some(i);
        }
    }
    let n = tokens.len();
    let mut cost = vec![f64::MAX; n];
    let mut from = vec![usize::MAX; n];
    cost[0] = 0.0;
    for i in 0..n {
        if cost[i] == f64::MAX {
            continue;
        }
        let t1 = &tokens[i];
        // the tokens that start where this one ends, or at the first start after it
        let mut next = t1.end;
        let mut group = None;
        while next <= sentence_len {
            if let Some(k) = first_at[next] {
                group = Some(k);
                break;
            }
            next += 1;
        }
        let Some(k0) = group else { continue };
        let one = t1.weight as f64;
        let mut k = k0;
        while k < n && tokens[k].start == next {
            let pair = d.pair_frequency(&t1.chars, &tokens[k].chars) as f64;
            // -log{a·P(w1) + (1 − a)·P(w2 | w1)}
            let weight = -(SMOOTH * (1.0 + one) / MAX_FREQUENCY
                + (1.0 - SMOOTH) * ((1.0 - tiny) * pair / (1.0 + one) + tiny))
                .ln();
            // the first cheapest predecessor wins
            if cost[i] + weight < cost[k] {
                cost[k] = cost[i] + weight;
                from[k] = i;
            }
            k += 1;
        }
    }
    let mut path = Vec::new();
    let mut at = n - 1;
    while at != usize::MAX && at != 0 {
        path.push(at);
        at = from[at];
    }
    path.reverse();
    // the end-of-sentence token is not a word
    path.pop();
    path
}

/// Whether a sentence ends at this character (terminators of UAX #29, as the JDK sentence iterator sees them).
fn is_terminator(u: u16) -> bool {
    matches!(
        u,
        0x21 | 0x3F | 0x3002 | 0xFF01 | 0xFF1F | 0x2026 | 0x203C | 0x2047..=0x2049 | 0xFF61
    )
}

/// Splits a chunk into sentences: after a terminator (with the closing punctuation and spaces that follow it)
/// and after a full stop that is followed by space and not by a lowercase letter. A line break alone does not
/// end a sentence (a word may span it, like any other space).
fn sentences(text: &[u16]) -> Vec<(usize, usize)> {
    let n = text.len();
    let mut out = Vec::new();
    let mut start = 0;
    let mut i = 0;
    let is_close = |u: u16| {
        matches!(
            u,
            0x22 | 0x27 | 0x29 | 0x5D | 0x7D | 0x201D | 0x2019 | 0x300D | 0x300F | 0xFF09 | 0x3011 | 0x300B
        )
    };
    let is_space = |u: u16| matches!(u, 0x20 | 0x09 | 0xA0 | 0x3000);
    while i < n {
        let u = text[i];
        let mut end = None;
        if is_terminator(u) || u == 0x2E {
            let mut j = i + 1;
            while j < n && (is_terminator(text[j]) || text[j] == 0x2E) {
                j += 1;
            }
            while j < n && is_close(text[j]) {
                j += 1;
            }
            let spaces_from = j;
            while j < n && is_space(text[j]) {
                j += 1;
            }
            let full_stop = u == 0x2E;
            let next = text.get(j).copied();
            let lower = next.is_some_and(|c| char::from_u32(c as u32).is_some_and(|c| c.is_lowercase()));
            let digit_or_letter_right_after =
                spaces_from == j && next.is_some_and(|c| matches!(char_type(c), CharType::Letter | CharType::Digit));
            if !(full_stop && (lower || digit_or_letter_right_after)) {
                end = Some(j);
            } else {
                i = j;
                continue;
            }
        }
        match end {
            Some(e) => {
                out.push((start, e));
                start = e;
                i = e;
            }
            None => i += 1,
        }
    }
    if start < n {
        out.push((start, n));
    }
    out
}

/// Tokens of `text`, appended to `out`. A punctuation mark is the token `,`.
pub fn tokenize(text: &str, out: &mut Vec<Token>) {
    let d = dicts();
    let all: Vec<u16> = text.encode_utf16().collect();
    // byte offset of every UTF-16 unit (and of the end)
    let mut byte_of = Vec::with_capacity(all.len() + 1);
    for (b, c) in text.char_indices() {
        for _ in 0..c.len_utf16() {
            byte_of.push(b);
        }
    }
    byte_of.push(text.len());
    let mut pos = 0u32;
    // Lucene reads the text in buffers of 1024 characters and cuts a full buffer at its last line break
    // (or nowhere, if it has none): the pieces are segmented independently
    const BUFFER: usize = 1024;
    let mut chunk_start = 0;
    while chunk_start < all.len() {
        let mut chunk_end = (chunk_start + BUFFER).min(all.len());
        if chunk_end - chunk_start == BUFFER {
            if let Some(k) = (chunk_start..chunk_end)
                .rev()
                .find(|k| matches!(all[*k], 0x0D | 0x0A | 0x85 | 0x2028 | 0x2029))
            {
                chunk_end = k + 1;
            }
        }
        let chunk = &all[chunk_start..chunk_end];
        for (s, e) in sentences(chunk) {
            let sentence = &chunk[s..e];
            let graph = seg_graph(sentence, d);
            for idx in best_path(&graph, sentence.len(), d) {
                let t = &graph[idx];
                let (a, b) = (chunk_start + s + t.start, chunk_start + s + t.end);
                let term: Option<String> = match t.ty {
                    // every punctuation mark is the same token (the analyzer's stop list drops it)
                    WordType::Delimiter => Some(",".to_string()),
                    WordType::ChineseWord => Some(String::from_utf16_lossy(&t.chars)),
                    WordType::Str | WordType::Number => Some(
                        String::from_utf16_lossy(&all[a..b])
                            .chars()
                            .map(|c| {
                                if c.is_ascii_uppercase() {
                                    c.to_ascii_lowercase()
                                } else {
                                    c
                                }
                            })
                            .collect(),
                    ),
                    WordType::FullwidthStr | WordType::FullwidthNumber => Some(
                        all[a..b]
                            .iter()
                            .map(|&u| {
                                // full-width forms to ASCII, then lowercase
                                let u = if u >= 0xFF10 { u - 0xFEE0 } else { u };
                                let c = char::from_u32(u as u32).unwrap_or('\u{FFFD}');
                                if c.is_ascii_uppercase() {
                                    c.to_ascii_lowercase()
                                } else {
                                    c
                                }
                            })
                            .collect(),
                    ),
                    WordType::SentenceBegin | WordType::SentenceEnd => continue,
                };
                if let Some(term) = term {
                    out.push(Token::word(term, pos, byte_of[a], byte_of[b]));
                }
                pos += 1;
            }
        }
        chunk_start = chunk_end;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn terms(s: &str) -> Vec<String> {
        let mut out = Vec::new();
        tokenize(s, &mut out);
        out.into_iter().map(|t| t.term).collect()
    }

    #[test]
    fn dictionary_words_and_other_text() {
        assert_eq!(terms("糖尿病控制血液"), vec!["糖尿病", "控制", "血液"]);
        assert_eq!(terms("我是中国人"), vec!["我", "是", "中国", "人"]);
        // letters and digits form runs; full-width forms become ASCII; a punctuation mark is the token `,`
        let mut out = Vec::new();
        tokenize("医院 ABC１２３，ｄｅｆ", &mut out);
        assert_eq!(
            out.iter().map(|t| (t.term.as_str(), t.pos)).collect::<Vec<_>>(),
            vec![("医院", 0), ("abc", 1), ("123", 2), (",", 3), ("def", 4)]
        );
        assert_eq!((out[0].start, out[0].end), (0, 6));
        assert!(terms("").is_empty());
    }
}
