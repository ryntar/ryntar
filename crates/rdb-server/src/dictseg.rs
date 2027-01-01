//! Dictionary word segmentation as ICU does it (`dictbe.cpp`): the break engines behind the ICU tokenizer of
//! Elasticsearch, over the ICU dictionaries compiled into the binary.
//!
//! - Chinese / Japanese: the cheapest path through the dictionary words of `cjdict` (word costs are negative
//!   log probabilities), with a cost table for runs of katakana the dictionary does not have.
//! - Thai: greedy longest match with a look-ahead of three words over `thaidict`, resynchronizing over
//!   text that is not in the dictionary.
use icu_provider::prelude::*;
use icu_segmenter::provider::{Baked, DictionaryBreakData, SegmenterDictionaryAutoV2, SegmenterDictionaryExtendedV2};

/// Words of at most this many characters are looked up (ICU `kMaxWordSize` / `POSSIBLE_WORD_LIST_MAX`).
const MAX_WORD: usize = 20;

pub struct Dict {
    data: &'static DictionaryBreakData<'static>,
}

fn load<M>(name: &'static str) -> Option<Dict>
where
    M: DataMarker<DataStruct = DictionaryBreakData<'static>>,
    Baked: DataProvider<M>,
{
    let attrs = DataMarkerAttributes::try_from_str(name).ok()?;
    let response = Baked
        .load(DataRequest {
            id: DataIdentifierBorrowed::for_marker_attributes(attrs),
            metadata: {
                let mut m = DataRequestMetadata::default();
                m.silent = true;
                m.attributes_prefix_match = true;
                m
            },
        })
        .ok()?;
    response.payload.get_static().map(|data| Dict { data })
}

pub fn cj() -> Option<&'static Dict> {
    static D: rdb_common::sync::LazyLock<Option<Dict>> =
        rdb_common::sync::LazyLock::new(|| load::<SegmenterDictionaryAutoV2>("cjdict"));
    D.as_ref()
}

pub fn thai() -> Option<&'static Dict> {
    static D: rdb_common::sync::LazyLock<Option<Dict>> =
        rdb_common::sync::LazyLock::new(|| load::<SegmenterDictionaryExtendedV2>("thaidict"));
    D.as_ref()
}

impl Dict {
    /// Dictionary words that start `text`: (length in characters, value), shortest first; and the length of the
    /// longest prefix of `text` that begins some dictionary word.
    pub fn matches(&self, text: &[char], out: &mut Vec<(usize, i32)>) -> usize {
        out.clear();
        let mut prefix = 0;
        match self.data {
            DictionaryBreakData::Char16Trie(trie) => {
                let mut cursor = trie.cursor();
                for (i, c) in text.iter().take(MAX_WORD).enumerate() {
                    cursor.step32(*c as u32);
                    let value = cursor.value();
                    if value.is_none() && cursor.is_empty() {
                        break;
                    }
                    prefix = i + 1;
                    if let Some(v) = value {
                        out.push((i + 1, v));
                    }
                    if cursor.is_empty() {
                        break;
                    }
                }
            }
            DictionaryBreakData::ZeroTrie { alphabet, trie } => {
                let mut cursor = trie.cursor();
                for (i, c) in text.iter().take(MAX_WORD).enumerate() {
                    cursor.step(alphabet.position32(*c as u32).map(|p| p as u8).unwrap_or(0xFF));
                    let value = cursor.take_value();
                    if value.is_none() && cursor.is_empty() {
                        break;
                    }
                    prefix = i + 1;
                    if let Some(v) = value {
                        out.push((i + 1, v as i32));
                    }
                    if cursor.is_empty() {
                        break;
                    }
                }
            }
        }
        prefix
    }
}

fn is_katakana(c: char) -> bool {
    let v = c as u32;
    (0x30A1..=0x30FE).contains(&v) && v != 0x30FB || (0xFF66..=0xFF9F).contains(&v)
}

fn is_hangul(c: char) -> bool {
    matches!(c as u32, 0xAC00..=0xD7A3)
}

/// Cost of a run of katakana taken as one word, by its length (ICU `getKatakanaCost`).
fn katakana_cost(len: usize) -> u32 {
    const COST: [u32; 9] = [8192, 984, 408, 240, 204, 252, 300, 372, 480];
    COST.get(len).copied().unwrap_or(8192)
}

/// Break positions (in characters, ascending, the end included) of a run of Chinese / Japanese text.
pub fn cj_breaks(text: &[char]) -> Vec<usize> {
    let n = text.len();
    let Some(dict) = cj() else { return vec![n] };
    const UNREACHED: u64 = u64::MAX;
    /// cost of a character the dictionary does not have as a word of its own
    const MAX_SNLP: u32 = 255;
    let mut best = vec![UNREACHED; n + 1];
    let mut prev = vec![usize::MAX; n + 1];
    best[0] = 0;
    let mut words = Vec::new();
    let mut prev_katakana = false;
    for i in 0..n {
        let katakana = is_katakana(text[i]);
        if best[i] == UNREACHED {
            prev_katakana = katakana;
            continue;
        }
        dict.matches(&text[i..], &mut words);
        // a character that is no word by itself may still stand alone, at the highest cost (Korean
        // syllables are left together)
        if words.first().is_none_or(|w| w.0 != 1) && !is_hangul(text[i]) {
            words.push((1, MAX_SNLP as i32));
        }
        for &(len, value) in &words {
            let cost = best[i].saturating_add(value.max(0) as u64);
            if cost < best[i + len] {
                best[i + len] = cost;
                prev[i + len] = i;
            }
        }
        // a run of katakana is a candidate word whatever the dictionary says
        if !prev_katakana && katakana {
            let mut j = i + 1;
            while j < n && j - i < MAX_WORD && is_katakana(text[j]) {
                j += 1;
            }
            if j - i < MAX_WORD {
                let cost = best[i].saturating_add(u64::from(katakana_cost(j - i)));
                if cost < best[j] {
                    best[j] = cost;
                    prev[j] = i;
                }
            }
        }
        prev_katakana = katakana;
    }
    if best[n] == UNREACHED {
        return vec![n];
    }
    let mut out = Vec::new();
    let mut i = n;
    while i > 0 && i != usize::MAX {
        out.push(i);
        i = prev[i];
    }
    out.reverse();
    out
}

// ---------------------------------------------------------------------------------------------------------
// Thai

const THAI_PAIYANNOI: char = '\u{0E2F}';
const THAI_MAIYAMOK: char = '\u{0E46}';
/// a word shorter than this may be joined with text that is not in the dictionary
const ROOT_COMBINE_THRESHOLD: usize = 3;
/// ... unless that text shares at least this many characters with a dictionary word
const PREFIX_COMBINE_THRESHOLD: usize = 3;
/// ranges shorter than this are left whole
const MIN_WORD_SPAN: usize = 4;

/// Characters the Thai engine handles: `[[:Thai:]&[:LineBreak=SA:]]`.
pub fn is_thai_word_char(c: char) -> bool {
    matches!(c as u32, 0x0E01..=0x0E3A | 0x0E40..=0x0E4E)
}
fn thai_mark(c: char) -> bool {
    matches!(c as u32, 0x0E31 | 0x0E34..=0x0E3A | 0x0E47..=0x0E4E)
}
fn thai_end(c: char) -> bool {
    is_thai_word_char(c) && !matches!(c as u32, 0x0E31 | 0x0E40..=0x0E44)
}
fn thai_begin(c: char) -> bool {
    matches!(c as u32, 0x0E01..=0x0E2E | 0x0E40..=0x0E44)
}
fn thai_suffix(c: char) -> bool {
    c == THAI_PAIYANNOI || c == THAI_MAIYAMOK
}

/// The dictionary words that start at one position, longest tried first (ICU `PossibleWord`).
struct Possible {
    offset: usize,
    lens: Vec<usize>,
    prefix: usize,
    current: usize,
    mark: usize,
}

impl Possible {
    fn new() -> Possible {
        Possible {
            offset: usize::MAX,
            lens: Vec::new(),
            prefix: 0,
            current: 0,
            mark: 0,
        }
    }

    /// Looks the words at `pos` up and moves `pos` past the longest one. Returns their number.
    fn candidates(&mut self, text: &[char], dict: &Dict, pos: &mut usize) -> usize {
        let start = *pos;
        if start != self.offset {
            self.offset = start;
            let mut found = Vec::new();
            self.prefix = dict.matches(&text[start..], &mut found);
            self.lens = found.into_iter().map(|w| w.0).collect();
        }
        let count = self.lens.len();
        if count > 0 {
            *pos = start + self.lens[count - 1];
            self.current = count - 1;
        } else {
            self.current = 0;
        }
        self.mark = self.current;
        count
    }

    fn accept_marked(&self, pos: &mut usize) -> usize {
        *pos = self.offset + self.lens[self.mark];
        self.lens[self.mark]
    }

    /// Falls back to the next shorter word; `false` when there is none.
    fn back_up(&mut self, pos: &mut usize) -> bool {
        if self.current > 0 {
            self.current -= 1;
            *pos = self.offset + self.lens[self.current];
            true
        } else {
            false
        }
    }

    fn mark_current(&mut self) {
        self.mark = self.current;
    }
}

/// Break positions (in characters, ascending, the end included) of a run of Thai text.
pub fn thai_breaks(text: &[char]) -> Vec<usize> {
    let n = text.len();
    let Some(dict) = thai().filter(|_| n >= MIN_WORD_SPAN) else {
        return vec![n];
    };
    let mut words = [Possible::new(), Possible::new(), Possible::new()];
    let mut found = 0usize;
    let mut breaks = Vec::new();
    let mut pos = 0usize;
    while pos < n {
        let current = pos;
        let mut len = 0usize;
        let candidates = words[found % 3].candidates(text, dict, &mut pos);
        if candidates == 1 {
            len = words[found % 3].accept_marked(&mut pos);
            found += 1;
        } else if candidates > 1 {
            // prefer the word that is followed by two more dictionary words, then by one
            'best: {
                if pos >= n {
                    break 'best;
                }
                loop {
                    if words[(found + 1) % 3].candidates(text, dict, &mut pos) > 0 {
                        words[found % 3].mark_current();
                        if pos >= n {
                            break 'best;
                        }
                        loop {
                            if words[(found + 2) % 3].candidates(text, dict, &mut pos) > 0 {
                                words[found % 3].mark_current();
                                break 'best;
                            }
                            if !words[(found + 1) % 3].back_up(&mut pos) {
                                break;
                            }
                        }
                    }
                    if !words[found % 3].back_up(&mut pos) {
                        break;
                    }
                }
            }
            len = words[found % 3].accept_marked(&mut pos);
            found += 1;
        }
        // text that is not in the dictionary joins the word just found (if that one is short), up to a
        // plausible word boundary
        if pos < n && len < ROOT_COMBINE_THRESHOLD {
            if words[found % 3].candidates(text, dict, &mut pos) == 0
                && (len == 0 || words[found % 3].prefix < PREFIX_COMBINE_THRESHOLD)
            {
                let mut remaining = n - (current + len);
                let mut chars = 0usize;
                loop {
                    let pc = text[pos];
                    pos += 1;
                    chars += 1;
                    remaining -= 1;
                    if remaining == 0 {
                        break;
                    }
                    let uc = text[pos];
                    if thai_end(pc) && thai_begin(uc) {
                        let any = words[(found + 1) % 3].candidates(text, dict, &mut pos);
                        pos = current + len + chars;
                        if any > 0 {
                            break;
                        }
                    }
                }
                if len == 0 {
                    found += 1;
                }
                len += chars;
            } else {
                pos = current + len;
            }
        }
        // never stop before a combining mark
        while pos < n && thai_mark(text[pos]) {
            pos += 1;
            len += 1;
        }
        // the repetition and abbreviation signs belong to the word before them
        if pos < n && len > 0 {
            if words[found % 3].candidates(text, dict, &mut pos) == 0 && thai_suffix(text[pos]) {
                let mut uc = Some(text[pos]);
                if uc == Some(THAI_PAIYANNOI) && !thai_suffix(text[pos - 1]) {
                    pos += 1;
                    len += 1;
                    uc = text.get(pos).copied();
                }
                if uc == Some(THAI_MAIYAMOK) && text[pos - 1] != THAI_MAIYAMOK {
                    pos += 1;
                    len += 1;
                }
            } else {
                pos = current + len;
            }
        }
        if len > 0 {
            breaks.push(current + len);
        } else {
            // cannot happen (the resynchronization always consumes a character); never loop forever
            pos = current + 1;
            breaks.push(pos);
        }
    }
    if breaks.last() != Some(&n) {
        breaks.push(n);
    }
    breaks
}

/// Word ranges (bytes) of a run of text that the dictionaries segment: Chinese / Japanese, or Thai; other
/// Southeast Asian scripts go to the generic dictionary segmenter.
pub fn words(run: &str) -> Vec<(usize, usize)> {
    // (the characters with their places, without them, and the words)
    crate::memgov::made(18 * run.len(), "<dictionary>");
    let chars: Vec<(usize, char)> = run.char_indices().collect();
    let byte_at = |i: usize| chars.get(i).map_or(run.len(), |c| c.0);
    let text: Vec<char> = chars.iter().map(|c| c.1).collect();
    let mut out = Vec::new();
    if text.iter().any(|c| is_thai_word_char(*c)) {
        // maximal stretches of Thai letters go to the Thai engine; what lies between them stands alone
        let mut i = 0;
        while i < text.len() {
            let thai = is_thai_word_char(text[i]);
            let mut j = i + 1;
            while j < text.len() && is_thai_word_char(text[j]) == thai {
                j += 1;
            }
            if thai {
                let mut start = i;
                for b in thai_breaks(&text[i..j]) {
                    out.push((byte_at(start), byte_at(i + b)));
                    start = i + b;
                }
            } else {
                let (a, b) = (byte_at(i), byte_at(j));
                out.extend(
                    crate::analysis::dictionary_words(&run[a..b])
                        .into_iter()
                        .map(|(x, y)| (a + x, a + y)),
                );
            }
            i = j;
        }
        return out;
    }
    let cj = text
        .first()
        .is_some_and(|c| matches!(*c as u32, 0x2E80..=0x9FFF | 0xF900..=0xFAFF | 0xFF66..=0xFF9F | 0x20000..=0x2FA1F));
    if !cj {
        return crate::analysis::dictionary_words(run);
    }
    let mut start = 0;
    for b in cj_breaks(&text) {
        out.push((byte_at(start), byte_at(b)));
        start = b;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cut(s: &str) -> Vec<&str> {
        words(s).into_iter().map(|(a, b)| &s[a..b]).collect()
    }

    /// Expected results are what Elasticsearch 9.5.7 answers for `icu_tokenizer` on the same text.
    #[test]
    fn segments_like_the_icu_tokenizer() {
        assert_eq!(
            cut("ネットワークセンター接種"),
            vec!["ネットワーク", "センター", "接種"]
        );
        assert_eq!(cut("循環器"), vec!["循環", "器"]);
        assert_eq!(cut("糖尿病控制血液"), vec!["糖尿病", "控制", "血液"]);
        assert_eq!(cut("ผู้ให้บริการ"), vec!["ผู้", "ให้", "บริการ"]);
        // a range shorter than four characters is one word
        assert_eq!(cut("ยา"), vec!["ยา"]);
    }
}
