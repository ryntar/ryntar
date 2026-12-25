//! The `thai` tokenizer: Lucene's `ThaiTokenizer`, which cuts text with the break iterators of the Java runtime.
//!
//! Sentences come from the rule-based sentence iterator; inside a sentence the Thai word iterator finds word
//! boundaries by rules, and a run of Thai letters is divided further by dictionary: the longest words that cover
//! the run, backing up to shorter ones when the rest cannot be covered. The rule tables and the dictionary are
//! the runtime's own files (`data/jdk`, see `THIRD-PARTY.md`), read here in their original format.
use crate::analysis::Token;
use unicode_general_category::{get_general_category, GeneralCategory as G};

static SENTENCE_RULES: &[u8] = include_bytes!("../data/jdk/SentenceBreakIteratorData");
static WORD_RULES: &[u8] = include_bytes!("../data/jdk/WordBreakIteratorData_th");
static DICTIONARY: &[u8] = include_bytes!("../data/jdk/thai_dict");

/// The tokenizer reads the text in pieces of this many UTF-16 units (`SegmentingTokenizerBase.BUFFERMAX`).
const BUFFER: usize = 1024;
/// What the character iterator returns past the end of the text.
const DONE: u32 = 0xFFFF;
/// The category of characters the rules do not look at.
const IGNORE: i8 = -1;

struct Reader<'a> {
    b: &'a [u8],
    i: usize,
}

impl Reader<'_> {
    fn i32(&mut self) -> i32 {
        let v = i32::from_be_bytes([
            self.b[self.i],
            self.b[self.i + 1],
            self.b[self.i + 2],
            self.b[self.i + 3],
        ]);
        self.i += 4;
        v
    }
    fn len(&mut self) -> usize {
        self.i32().max(0) as usize
    }
    fn i16s(&mut self, n: usize) -> Vec<i16> {
        let v = self.b[self.i..self.i + n * 2]
            .chunks_exact(2)
            .map(|c| i16::from_be_bytes([c[0], c[1]]))
            .collect();
        self.i += n * 2;
        v
    }
    fn i32s(&mut self, n: usize) -> Vec<i32> {
        (0..n).map(|_| self.i32()).collect()
    }
    fn i8s(&mut self, n: usize) -> Vec<i8> {
        let v = self.b[self.i..self.i + n].iter().map(|b| *b as i8).collect();
        self.i += n;
        v
    }
}

/// A value per character: a two-level table for the basic plane (`CompactByteArray`) and ranges for the rest
/// (`SupplementaryCharacterData`: entries of `first code point << 8 | value`, ascending).
struct CharMap {
    index: Vec<i16>,
    values: Vec<i8>,
    ranges: Vec<i32>,
}

impl CharMap {
    #[inline]
    fn get(&self, c: u32) -> i8 {
        if c < 0x10000 {
            let block = self.index[(c >> 7) as usize] as u16 as usize;
            return self.values[block + (c & 0x7F) as usize];
        }
        let (mut i, mut j) = (0usize, self.ranges.len().saturating_sub(1));
        while i < j {
            let k = (i + j) / 2;
            if (c as i32) < self.ranges[k] >> 8 {
                if j == k {
                    break;
                }
                j = k;
            } else if (c as i32) >= self.ranges[k + 1] >> 8 {
                if i == k {
                    break;
                }
                i = k;
            } else {
                return self.ranges[k] as i8;
            }
        }
        IGNORE
    }
}

/// The tables of a rule-based break iterator (`RuleBasedBreakIterator`): a state machine over character
/// categories.
struct Rules {
    categories: usize,
    states: Vec<i16>,
    end: Vec<bool>,
    lookahead: Vec<bool>,
    category: CharMap,
    /// categories whose characters the dictionary divides
    in_dictionary: Vec<bool>,
}

impl Rules {
    fn read(file: &[u8]) -> Rules {
        // label (7 bytes), version, length of the data
        let mut r = Reader { b: file, i: 12 };
        let (states, backwards, ends, lookaheads) = (r.len(), r.len(), r.len(), r.len());
        let (basic, other, additional) = (r.len(), r.len(), r.len());
        r.i += 8; // checksum
        let states = r.i16s(states);
        r.i += backwards * 2;
        let end: Vec<bool> = r.i8s(ends).into_iter().map(|b| b == 1).collect();
        let lookahead = r.i8s(lookaheads).into_iter().map(|b| b == 1).collect();
        let index = r.i16s(512);
        let values = r.i8s(basic);
        let ranges = r.i32s(other);
        let in_dictionary = r.i8s(additional).into_iter().map(|b| b == 1).collect();
        Rules {
            categories: states.len() / end.len().max(1),
            states,
            end,
            lookahead,
            category: CharMap { index, values, ranges },
            in_dictionary,
        }
    }

    /// The boundary after `from` (which is before the end of `text`), and how many of the characters looked
    /// at on the way belong to the dictionary.
    fn next(&self, text: &[u16], from: usize) -> (usize, usize) {
        let (_, width) = code_point(text, from);
        let mut result = from + width;
        let mut lookahead_result = 0;
        let mut state = 1usize;
        let mut dictionary = 0;
        let mut at = from;
        while at < text.len() && state != 0 {
            let (c, width) = code_point(text, at);
            let category = self.category.get(c);
            if category != IGNORE {
                if self.in_dictionary.get(category as usize) == Some(&true) {
                    dictionary += 1;
                }
                state = self.states[state * self.categories + category as usize] as usize;
            }
            if self.lookahead[state] {
                if self.end[state] {
                    result = lookahead_result;
                } else {
                    lookahead_result = at + width;
                }
            } else if self.end[state] {
                result = at + width;
            }
            at += width;
        }
        // nothing after the lookahead position: that satisfies whatever was looked for
        if at >= text.len() && lookahead_result == text.len() {
            result = lookahead_result;
        }
        (result, dictionary)
    }
}

/// The word list as a state machine (`BreakDictionary`): a trie whose rows are states and whose columns are
/// characters; column 0 leads to -1 from the states where a word may end, and state 0 is "no such word".
struct Dictionary {
    column: CharMap,
    columns: usize,
    row_index: Vec<i16>,
    /// per row: the only populated column (negated), or the start of its bitmap in `populated`
    flags_index: Vec<i16>,
    populated: Vec<i32>,
    row_shift: Vec<i8>,
    table: Vec<i16>,
}

impl Dictionary {
    fn read(file: &[u8]) -> Dictionary {
        // version, length of the data
        let mut r = Reader { b: file, i: 8 };
        let n = r.len();
        let index = r.i16s(n);
        let n = r.len();
        let values = r.i8s(n);
        let columns = r.len();
        let _column_groups = r.len();
        let n = r.len();
        let row_index = r.i16s(n);
        let n = r.len();
        let flags_index = r.i16s(n);
        let n = r.len();
        let populated = r.i32s(n);
        let n = r.len();
        let row_shift = r.i8s(n);
        let n = r.len();
        let table = r.i16s(n);
        let n = r.len();
        let ranges = r.i32s(n);
        Dictionary {
            column: CharMap { index, values, ranges },
            columns,
            row_index,
            flags_index,
            populated,
            row_shift,
            table,
        }
    }

    #[inline]
    fn next_state(&self, row: i16, column: i32) -> i16 {
        let row = row as usize;
        let flags = self.flags_index[row];
        let populated = if flags < 0 {
            column == -(flags as i32)
        } else {
            self.populated[flags as usize + (column >> 5) as usize] & (1 << (column & 0x1F)) != 0
        };
        if !populated {
            return 0;
        }
        self.table[self.row_index[row] as usize * self.columns + (column + self.row_shift[row] as i32) as usize]
    }

    #[inline]
    fn next_state_for(&self, row: i16, c: u32) -> i16 {
        self.next_state(row, self.column.get(c) as i32)
    }
}

struct Data {
    sentence: Rules,
    word: Rules,
    dictionary: Dictionary,
}

fn data() -> &'static Data {
    static D: cdb_common::sync::LazyLock<Data> = cdb_common::sync::LazyLock::new(|| Data {
        sentence: Rules::read(SENTENCE_RULES),
        word: Rules::read(WORD_RULES),
        dictionary: Dictionary::read(DICTIONARY),
    });
    &D
}

/// The code point at `at` and its width in units; a surrogate without its pair is a character of its own.
#[inline]
fn code_point(text: &[u16], at: usize) -> (u32, usize) {
    let u = text[at] as u32;
    if (0xD800..0xDC00).contains(&u) {
        if let Some(&low) = text.get(at + 1) {
            if (0xDC00..0xE000).contains(&low) {
                return (0x10000 + ((u - 0xD800) << 10) + (low as u32 - 0xDC00), 2);
            }
        }
    }
    (u, 1)
}

/// The character iterator of the runtime: a position in the text, with `DONE` read past its end.
struct Cursor<'a> {
    text: &'a [u16],
    at: usize,
}

impl Cursor<'_> {
    fn current(&self) -> u32 {
        if self.at >= self.text.len() {
            return DONE;
        }
        code_point(self.text, self.at).0
    }
    /// The next character. Stepping off the last character reads `DONE` and leaves the position on that
    /// character (`RuleBasedBreakIterator.getNext`) — which is what makes the last word of a text differ
    /// from the same word followed by anything.
    fn advance(&mut self) -> u32 {
        if self.at >= self.text.len() {
            return DONE;
        }
        let next = self.at + code_point(self.text, self.at).1;
        if next >= self.text.len() {
            return DONE;
        }
        self.at = next;
        self.current()
    }
}

/// Divides `start..end` of `text` (a stretch between two rule boundaries that holds dictionary characters)
/// into words: the boundaries after `start`, the last being `end`. `DictionaryBasedBreakIterator
/// .divideUpDictionaryRange`.
fn divide(d: &Data, text: &[u16], start: usize, end: usize, out: &mut Vec<usize>) {
    let in_dictionary = |c: u32| {
        let category = d.word.category.get(c);
        category != IGNORE && d.word.in_dictionary.get(category as usize) == Some(&true)
    };
    let mut cursor = Cursor { text, at: start };
    // the stretch may begin with characters that are not in the dictionary (kept with the first word)
    let mut c = cursor.current();
    while !in_dictionary(c) && cursor.at < text.len() {
        c = cursor.advance();
    }
    // `current` is the list of boundaries that stands if the rest is covered; `possible` the other places a
    // word could have ended. When no word goes on from where we are, the last possible boundary becomes
    // current and the walk restarts after it; `wrong` remembers the boundaries that already led nowhere.
    let mut current: Vec<usize> = Vec::new();
    let mut possible: Vec<usize> = Vec::new();
    let mut wrong: Vec<usize> = Vec::new();
    let mut state: i16 = 0;
    // for text the dictionary cannot cover: the furthest point reached and the boundaries that got there.
    // Once those boundaries are taken as current, the two lists are one and the same (until a further point
    // is reached): `best_is_current`.
    let mut farthest = cursor.at;
    let mut best: Option<Vec<usize>> = None;
    let mut best_is_current = false;
    c = cursor.current();
    loop {
        // a word may end before this character
        if d.dictionary.next_state(state, 0) == -1 {
            possible.push(cursor.at);
        }
        state = d.dictionary.next_state_for(state, c);
        if state == -1 {
            // a character outside the dictionary: the whole stretch is covered
            current.push(cursor.at);
            break;
        } else if state == 0 || cursor.at >= end {
            if cursor.at > farthest {
                farthest = cursor.at;
                best = Some(current.clone());
                best_is_current = false;
            }
            while possible.last().is_some_and(|p| wrong.contains(p)) {
                possible.pop();
            }
            match possible.pop() {
                None => {
                    // every combination is used up: the boundaries that got furthest stand, and the walk
                    // starts over after the character that fits no word
                    if best.is_some() || best_is_current {
                        if let Some(b) = best.take() {
                            current = b;
                            best_is_current = true;
                        }
                        if farthest < end {
                            cursor.at = (farthest + 1).min(text.len());
                        } else {
                            break;
                        }
                    } else {
                        if current.last() != Some(&cursor.at) && cursor.at != start {
                            current.push(cursor.at);
                        }
                        cursor.advance();
                        current.push(cursor.at);
                    }
                }
                Some(boundary) => {
                    while current.last().is_some_and(|last| boundary < *last) {
                        wrong.extend(current.pop());
                    }
                    current.push(boundary);
                    cursor.at = boundary;
                }
            }
            c = cursor.current();
            if cursor.at >= end {
                break;
            }
        } else {
            c = cursor.advance();
        }
    }
    // the last boundary is the end of the stretch (which may end with characters outside the dictionary)
    current.pop();
    current.push(end);
    out.extend(current);
}

fn is_letter_or_digit(c: u32) -> bool {
    char::from_u32(c).is_some_and(|c| {
        matches!(
            get_general_category(c),
            G::UppercaseLetter
                | G::LowercaseLetter
                | G::TitlecaseLetter
                | G::ModifierLetter
                | G::OtherLetter
                | G::DecimalNumber
        )
    })
}

/// A line end: the tokenizer cuts its buffer after the last one when the text is longer than the buffer.
fn is_safe_end(u: u16) -> bool {
    matches!(u, 0x0D | 0x0A | 0x85 | 0x2028 | 0x2029)
}

/// Tokens of `text`: the words that start with a letter or a digit.
pub fn tokenize(text: &str, out: &mut Vec<Token>) {
    let d = data();
    let mut all: Vec<u16> = Vec::with_capacity(text.len());
    let mut byte_of = Vec::with_capacity(text.len() + 1);
    let mut units = [0u16; 2];
    for (b, c) in text.char_indices() {
        for &u in c.encode_utf16(&mut units).iter() {
            all.push(u);
            byte_of.push(b);
        }
    }
    byte_of.push(text.len());
    let mut pos = 0u32;
    let mut offset = 0;
    let mut boundaries = Vec::new();
    while offset < all.len() {
        // one buffer: the rest of the text, or a full buffer up to its last line end
        let rest = &all[offset..];
        let piece = if rest.len() >= BUFFER {
            let full = &rest[..BUFFER];
            full.iter().rposition(|u| is_safe_end(*u)).map_or(full, |i| &full[..=i])
        } else {
            rest
        };
        let mut sentence_start = 0;
        while sentence_start < piece.len() {
            let (sentence_end, _) = d.sentence.next(piece, sentence_start);
            let sentence = &piece[sentence_start..sentence_end];
            boundaries.clear();
            let mut at = 0;
            while at < sentence.len() {
                let (end, dictionary) = d.word.next(sentence, at);
                if dictionary > 1 && end - at > 1 {
                    divide(d, sentence, at, end, &mut boundaries);
                } else {
                    boundaries.push(end);
                }
                at = end;
            }
            let mut start = 0;
            for &end in &boundaries {
                // a boundary list of the dictionary may repeat a position
                if end > start && is_letter_or_digit(code_point(sentence, start).0) {
                    let (from, to) = (offset + sentence_start + start, offset + sentence_start + end);
                    out.push(Token::word(
                        String::from_utf16_lossy(&all[from..to]),
                        pos,
                        byte_of[from],
                        byte_of[to],
                    ));
                    pos += 1;
                }
                start = end.max(start);
            }
            sentence_start = sentence_end;
        }
        offset += piece.len();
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
    fn thai_words_by_dictionary() {
        assert_eq!(
            terms("การที่ได้ต้องแสดงว่างานดี"),
            ["การ", "ที่", "ได้", "ต้อง", "แสดง", "ว่า", "งาน", "ดี"]
        );
        assert_eq!(terms("เด็ก เบาหวาน"), ["เด็ก", "เบาหวาน"]);
    }

    #[test]
    fn other_scripts_by_rules() {
        assert_eq!(terms("Hello, world 123 ครับ"), ["Hello", "world", "123", "ครับ"]);
    }
}
