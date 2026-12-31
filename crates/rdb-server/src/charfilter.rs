//! Character filters: the text is changed before the tokenizer sees it, and the offsets of the tokens are
//! corrected back to the source.
//!
//! Ported from Apache Lucene 10 (Apache License 2.0; see THIRD-PARTY.md): `MappingCharFilter`,
//! `BaseCharFilter`, `JapaneseIterationMarkCharFilter`.
use crate::error::{EsError, EsResult};
use rdb_common::sync::Arc;
use std::collections::HashMap;

const ILLEGAL: &str = "illegal_argument_exception";

#[derive(Clone, Debug)]
pub enum CharFilter {
    Mapping(Arc<Mapping>),
    /// `kuromoji_iteration_mark`
    IterationMark {
        kanji: bool,
        kana: bool,
    },
}

/// A filtered text and, for every byte offset of it (and its end), the byte offset in the source.
pub struct Filtered {
    pub text: String,
    pub source: Vec<usize>,
}

impl CharFilter {
    /// How many rules it has.
    pub fn rules(&self) -> usize {
        match self {
            CharFilter::Mapping(m) => m.rules.len(),
            CharFilter::IterationMark { .. } => 0,
        }
    }

    /// The most units a rule puts in the place of one.
    pub fn growth(&self) -> usize {
        match self {
            CharFilter::Mapping(m) => m.rules.values().map(Vec::len).max().unwrap_or(1).max(1),
            CharFilter::IterationMark { .. } => 1,
        }
    }

    /// What it counts for a unit of the text at worst: the longest rule may go on from each.
    pub fn steps(&self) -> usize {
        match self {
            CharFilter::Mapping(m) => 8 * m.rules.keys().map(Vec::len).max().unwrap_or(0),
            CharFilter::IterationMark { .. } => 0,
        }
    }

    pub fn apply(&self, text: &str) -> Filtered {
        match self {
            CharFilter::Mapping(m) => m.apply(text),
            CharFilter::IterationMark { kanji, kana } => iteration_marks(text, *kanji, *kana),
        }
    }
}

/// `filters` one after another (there is at least one).
pub fn apply_all(filters: &[CharFilter], text: &str) -> Filtered {
    let mut all: Option<Filtered> = None;
    for f in filters {
        crate::analysis::charge(all.as_ref().map_or(0, |a| a.text.len() * 8));
        all = Some(match all {
            None => f.apply(text),
            Some(before) => {
                let mut next = f.apply(&before.text);
                for s in &mut next.source {
                    *s = before.source[*s];
                }
                next
            }
        });
    }
    all.unwrap_or_else(|| Filtered {
        text: text.to_string(),
        source: (0..=text.len()).collect(),
    })
}

/// The rules of a `mapping` filter: UTF-16 units to be replaced, by their first unit, and what by.
#[derive(Debug, Default)]
pub struct Mapping {
    rules: HashMap<Vec<u16>, Vec<u16>>,
    /// the rules as a tree: from a node (0 is the root) by a unit to the next one
    next: HashMap<(u32, u16), u32>,
    /// by node: whether a rule ends there
    ends: Vec<bool>,
}

impl Mapping {
    /// Rules `left => right`.
    pub fn parse(rules: &[String]) -> EsResult<Mapping> {
        Mapping::read(rules).map_err(|(typ, why)| EsError::new(if typ == ILLEGAL { 400 } else { 500 }, typ, why))
    }

    /// The error: its type and reason, as Elasticsearch gives them.
    fn read(rules: &[String]) -> Result<Mapping, (&'static str, String)> {
        const RUNTIME: &str = "runtime_exception";
        let mut map = Mapping::default();
        for rule in rules {
            let (left, right) = crate::tokengraph::split_rule(rule)
                .ok_or_else(|| (RUNTIME, format!("Invalid Mapping Rule : [{rule}]")))?;
            let [left, right] = [left, right].map(|x| x.trim_matches(|c: char| c <= ' '));
            // (the rule, a node of the tree for each unit of it)
            crate::analysis::charge(160 + 4 * rule.len() + 40 * left.len());
            let left = crate::tokengraph::unescape_units(left).map_err(|e| (RUNTIME, e))?;
            let right = crate::tokengraph::unescape_units(right).map_err(|e| (RUNTIME, e))?;
            if left.is_empty() {
                return Err((ILLEGAL, "cannot match the empty string".into()));
            }
            if map.rules.contains_key(&left) {
                return Err((
                    ILLEGAL,
                    format!("match \"{}\" was already added", String::from_utf16_lossy(&left)),
                ));
            }
            if map.ends.is_empty() {
                map.ends.push(false);
            }
            let mut at = 0;
            for u in &left {
                let new = map.ends.len() as u32;
                at = *map.next.entry((at, *u)).or_insert(new);
                if at == new {
                    map.ends.push(false);
                }
            }
            map.ends[at as usize] = true;
            map.rules.insert(left, right);
        }
        Ok(map)
    }

    fn apply(&self, text: &str) -> Filtered {
        // (its units, the units of the result, the offsets between them)
        crate::analysis::charge(text.len() * 20);
        let units: Vec<u16> = text.encode_utf16().collect();
        let mut out: Vec<u16> = Vec::with_capacity(units.len());
        // (offset in the result, what is to be added to the offsets from there on)
        let mut shifts: Vec<(i64, i64)> = Vec::new();
        let mut add = |at: i64, shift: i64| match shifts.last_mut() {
            Some(last) if last.0 == at => last.1 = shift,
            _ => shifts.push((at, shift)),
        };
        let mut shift = 0i64;
        let mut i = 0;
        while i < units.len() {
            // the longest rule from here
            let (mut at, mut longest) = (0, 0);
            for (k, u) in units[i..].iter().enumerate() {
                crate::analysis::work(8);
                let Some(n) = self.next.get(&(at, *u)) else { break };
                at = *n;
                if self.ends[at as usize] {
                    longest = k + 1;
                }
            }
            let found = (longest > 0)
                .then(|| self.rules.get(&units[i..i + longest]).map(|r| (longest, r)))
                .flatten();
            let Some((n, replacement)) = found else {
                out.push(units[i]);
                i += 1;
                continue;
            };
            i += n;
            // (per unit: itself, up to three bytes of text with an offset each, a shift)
            crate::analysis::charge(replacement.len() * 48);
            out.extend_from_slice(replacement);
            let diff = n as i64 - replacement.len() as i64;
            if diff > 0 {
                add(i as i64 - diff - shift, shift + diff);
            } else {
                for k in 0..-diff {
                    add(i as i64 - shift + k, shift - k - 1);
                }
            }
            shift += diff;
        }
        // offsets: bytes of the result → units of the result → units of the source → bytes of the source
        let mut byte_of = Vec::with_capacity(units.len() + 1);
        for (i, c) in text.char_indices() {
            for _ in 0..c.len_utf16() {
                byte_of.push(i);
            }
        }
        byte_of.push(text.len());
        let text = String::from_utf16_lossy(&out);
        let mut source = Vec::with_capacity(text.len() + 1);
        let (mut unit, mut next, mut now) = (0i64, 0usize, 0i64);
        let mut corrected = |unit: i64| {
            while next < shifts.len() && shifts[next].0 <= unit {
                now = shifts[next].1;
                next += 1;
            }
            byte_of[(unit + now).clamp(0, units.len() as i64) as usize]
        };
        for c in text.chars() {
            let at = corrected(unit);
            source.resize(source.len() + c.len_utf8(), at);
            unit += c.len_utf16() as i64;
        }
        source.push(corrected(unit));
        Filtered { text, source }
    }
}

/// The voiced form of a kana (as hiragana), if it is one of those that have one, or is one itself.
fn voiced(c: char) -> Option<char> {
    const PAIRS: &str = "かがきぎくぐけげこごさざしじすずせぜそぞただちぢつづてでとど";
    let mut it = PAIRS.chars();
    while let (Some(a), Some(b)) = (it.next(), it.next()) {
        if c == a || c == b {
            return Some(b);
        }
    }
    match c {
        'は' | 'ば' => Some('ば'),
        'ひ' | 'び' => Some('び'),
        'ふ' | 'ぶ' => Some('ぶ'),
        'へ' | 'べ' => Some('べ'),
        'ほ' | 'ぼ' => Some('ぼ'),
        // (the table of Lucene gives the others back as they are, which makes them voiced to it: a mark after
        // バナナ repeats the letter before `ナ`)
        'っ' | 'な' | 'に' | 'ぬ' | 'ね' | 'の' | 'ぱ' | 'ぴ' | 'ぷ' | 'ぺ' | 'ぽ' => Some(c),
        _ => None,
    }
}

/// `JapaneseIterationMarkCharFilter`: a mark that repeats the character before it is replaced by that character;
/// a run of marks repeats as many characters.
fn iteration_marks(text: &str, kanji: bool, kana: bool) -> Filtered {
    let units: Vec<u16> = text.encode_utf16().collect();
    let is_mark = |u: u16| match u {
        0x3005 => kanji,
        0x309D | 0x309E | 0x30FD | 0x30FE => kana,
        _ => false,
    };
    let mut out = units.clone();
    // the run of marks at hand: how far back its characters are, and where it ends
    let (mut span, mut span_end) = (0usize, 0usize);
    for (i, u) in units.iter().copied().enumerate() {
        if (0xD800..0xE000).contains(&u) || u == 0x3002 {
            // a surrogate, the end of a sentence: nothing before it is repeated
            span_end = i + 1;
        }
        if !is_mark(u) {
            continue;
        }
        if i >= span_end {
            if i == span_end {
                // nothing to repeat
                span_end += 1;
                continue;
            }
            let marks = units[i..].iter().take_while(|u| is_mark(**u)).count();
            span = if i < marks + span_end { i - span_end } else { marks };
            span_end = i + span;
        }
        let repeated = units[i - span];
        let shift = if matches!(u, 0x30FD | 0x30FE) { 0x60 } else { 0 };
        let of = |u: u16| {
            char::from_u32((u as u32).wrapping_sub(shift))
                .and_then(voiced)
                .map(|v| v as u16 + shift as u16)
        };
        out[i] = match (u, of(repeated)) {
            (0x309D | 0x30FD, Some(v)) if v == repeated => repeated - 1,
            (0x309E | 0x30FE, Some(v)) => v,
            _ => repeated,
        };
    }
    // units keep their places, but a character may take another number of bytes
    let mut byte_of = Vec::with_capacity(units.len() + 1);
    for (i, c) in text.char_indices() {
        for _ in 0..c.len_utf16() {
            byte_of.push(i);
        }
    }
    byte_of.push(text.len());
    let text = String::from_utf16_lossy(&out);
    let mut source = Vec::with_capacity(text.len() + 1);
    let mut unit = 0;
    for c in text.chars() {
        source.resize(source.len() + c.len_utf8(), byte_of[unit]);
        unit += c.len_utf16();
    }
    source.push(byte_of[unit]);
    Filtered { text, source }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mapping(rules: &[&str]) -> Mapping {
        Mapping::parse(&rules.iter().map(|r| r.to_string()).collect::<Vec<_>>()).unwrap()
    }

    #[test]
    fn mapping_replaces_the_longest_match_and_corrects_offsets() {
        let m = mapping(&["& => and", "ph => f", "phi => φ", r"A => \\"]);
        let f = m.apply("phil & phone A");
        assert_eq!(f.text, "φl and fone \\");
        // the `l` after the replaced `phi`, the end of the text
        assert_eq!(f.source[2], 3);
        assert_eq!(*f.source.last().unwrap(), 14);
        assert_eq!(mapping(&["x =>"]).apply("axb").text, "ab");
        assert_eq!(
            Mapping::parse(&["abc".into()]).unwrap_err().reason,
            "Invalid Mapping Rule : [abc]"
        );
        assert!(Mapping::parse(&[r"a => \u12".into()]).is_err());
    }

    #[test]
    fn iteration_marks_repeat_the_characters_before_them() {
        for (text, normal) in [
            ("時々", "時時"),
            ("馬鹿々々しい", "馬鹿馬鹿しい"),
            ("ところゞゝゝ", "ところどころ"),
            ("こゝ。々", "ここ。々"),
            ("々", "々"),
            ("がゝ", "がか"),
            ("サヾナミ", "サザナミ"),
        ] {
            assert_eq!(iteration_marks(text, true, true).text, normal, "{text}");
        }
        assert_eq!(iteration_marks("時々", false, true).text, "時々");
    }
}
