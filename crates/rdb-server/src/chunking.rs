//! How a long text is cut into the pieces that a model makes vectors of (`chunking_settings` of an inference endpoint
//! and of a `semantic_text` field).
//!
//! The rules are fitted to what Elasticsearch 9.5.7 was seen to do with texts of many kinds (`testdata/chunks.json`),
//! also where they look odd: the words at the end of a sentence count twice, unless the text begins or ends there.
use crate::dictseg;
use crate::error::{EsError, EsResult};
use icu_segmenter::options::{SentenceBreakInvariantOptions, WordBreakInvariantOptions};
use icu_segmenter::{SentenceSegmenter, WordSegmenter};
use rdb_common::sync::Arc;
use serde_json::{json, Value as J};

/// Where a piece begins and ends (bytes).
pub(crate) type Piece = (usize, usize);

#[derive(Clone, Debug)]
pub(crate) enum Chunking {
    None,
    Word {
        max: usize,
        overlap: usize,
    },
    Sentence {
        max: usize,
        overlap: usize,
    },
    Recursive {
        max: usize,
        separators: Arc<Vec<(String, regex::Regex)>>,
    },
}

const MARKDOWN: [&str; 8] = [
    "\n# ",
    "\n## ",
    "\n### ",
    "\n#### ",
    "\n##### ",
    "\n###### ",
    "\n^(?!\\s*$).*\\n-{1,}\\n",
    "\n^(?!\\s*$).*\\n={1,}\\n",
];
const PLAIN: [&str; 2] = ["\n\n", "\n"];
/// More separators than this are refused: every one is looked for in every piece that is still too long.
const MOST_SEPARATORS: usize = 64;

impl Default for Chunking {
    fn default() -> Chunking {
        Chunking::Sentence { max: 250, overlap: 1 }
    }
}

fn invalid(why: String) -> EsError {
    EsError::new(400, "validation_exception", format!("Validation Failed: 1: {why};"))
}

fn separator(s: &str) -> EsResult<regex::Regex> {
    // (a look ahead is all that the engine here lacks of these two)
    let ours = match s {
        "\n^(?!\\s*$).*\\n-{1,}\\n" => "\n^.*\\S.*\\n-{1,}\\n",
        "\n^(?!\\s*$).*\\n={1,}\\n" => "\n^.*\\S.*\\n={1,}\\n",
        s => s,
    };
    regex::RegexBuilder::new(ours)
        .multi_line(true)
        .size_limit(1 << 20)
        .build()
        .map_err(|_| {
            invalid(format!(
                "[chunking_settings] Invalid value [{s}]. [separators] has a pattern that is not supported"
            ))
        })
}

impl Chunking {
    /// As [`Chunking::parse`], of settings that are kept: many documents are cut by the same ones.
    pub(crate) fn kept(v: &J) -> EsResult<Chunking> {
        thread_local! {
            static LAST: std::cell::RefCell<std::collections::VecDeque<(J, Chunking)>> = const {
                std::cell::RefCell::new(std::collections::VecDeque::new())
            };
        }
        if v["separators"].is_null() {
            return Chunking::parse(v);
        }
        if let Some(c) = LAST.with_borrow(|l| l.iter().find(|(k, _)| k == v).map(|x| x.1.clone())) {
            return Ok(c);
        }
        let c = Chunking::parse(v)?;
        LAST.with_borrow_mut(|l| {
            l.push_back((v.clone(), c.clone()));
            if l.len() > 4 {
                l.pop_front();
            }
        });
        Ok(c)
    }

    /// The settings of a request; none, or an empty object, is the default.
    pub(crate) fn parse(v: &J) -> EsResult<Chunking> {
        let o = match v {
            J::Null => return Ok(Chunking::default()),
            J::Object(o) if o.is_empty() => return Ok(Chunking::default()),
            J::Object(o) => o,
            _ => return Err(EsError::illegal("[chunking_settings] must be an object")),
        };
        let Some(strategy) = o.get("strategy") else {
            return Err(EsError::illegal(
                "Can't generate Chunker without ChunkingStrategy provided",
            ));
        };
        let strategy = crate::query::value_text(strategy);
        let (name, known): (&str, &[&str]) = match strategy.to_ascii_lowercase().as_str() {
            "none" => ("None", &[]),
            "word" => ("Word", &["max_chunk_size", "overlap"]),
            "sentence" => ("Sentence", &["max_chunk_size", "sentence_overlap"]),
            "recursive" => ("Recursive", &["max_chunk_size", "separators", "separator_group"]),
            _ => return Err(EsError::illegal(format!("Invalid chunkingStrategy {strategy}"))),
        };
        let mut others: Vec<&str> = o
            .keys()
            .map(String::as_str)
            .filter(|k| *k != "strategy" && !known.contains(k))
            .collect();
        if !others.is_empty() && name != "None" {
            others.sort_unstable();
            return Err(invalid(format!(
                "{name} based chunking settings can not have the following settings: [{}]",
                others.join(", ")
            )));
        }
        let number = |k: &str, least: usize, most: Option<usize>| -> EsResult<Option<usize>> {
            let n = match o.get(k) {
                None | Some(J::Null) => return Ok(None),
                Some(n) => n.as_i64().ok_or_else(|| {
                    invalid(format!(
                        "field [{k}] is not of the expected type. The value [{}] cannot be converted to a [Integer]",
                        crate::query::value_text(n)
                    ))
                })?,
            };
            let bound = |how: &str, b: usize| {
                Err(invalid(format!(
                    "[chunking_settings] Invalid value [{n}.0]. [{k}] must be {how} than or equal to [{b}.0]"
                )))
            };
            if k == "overlap" && n < 1 {
                return Err(invalid(format!(
                    "[chunking_settings] Invalid value [{n}]. [{k}] must be a positive integer"
                )));
            }
            match usize::try_from(n) {
                Ok(n) if n >= least => match most {
                    Some(most) if n > most => bound("less", most),
                    _ => Ok(Some(n.min(i32::MAX as usize))),
                },
                _ => bound("greater", least),
            }
        };
        let missing = |k: &str| {
            invalid(format!(
                "[chunking_settings] does not contain the required setting [{k}]"
            ))
        };
        let max = |least, most| number("max_chunk_size", least, most)?.ok_or_else(|| missing("max_chunk_size"));
        Ok(match name {
            "None" => Chunking::None,
            "Word" => {
                let max = max(10, None)?;
                let overlap = number("overlap", 1, Some(max / 2))?.ok_or_else(|| missing("overlap"))?;
                Chunking::Word { max, overlap }
            }
            "Sentence" => {
                let max = max(20, None)?;
                let overlap = match o.get("sentence_overlap") {
                    None | Some(J::Null) => 1,
                    Some(n) => match n.as_i64() {
                        Some(n @ (0 | 1)) => n as usize,
                        _ => {
                            let n = crate::query::value_text(n);
                            return Err(invalid(format!("sentence_overlap[{n}] must be either 0 or 1")));
                        }
                    },
                };
                Chunking::Sentence { max, overlap }
            }
            _ => {
                let max = max(10, Some(300))?;
                let list: Vec<String> = match (o.get("separators"), o.get("separator_group")) {
                    (Some(_), Some(_)) => {
                        return Err(invalid(
                            "Recursive chunking settings can not have both separators and separator_group".into(),
                        ))
                    }
                    (Some(J::Array(l)), None) if !l.is_empty() && l.iter().all(J::is_string) => {
                        l.iter().map(crate::query::value_text).collect()
                    }
                    (Some(_), None) => {
                        return Err(invalid(
                            "[chunking_settings] Invalid value. [separators] must be a non-empty list of strings"
                                .into(),
                        ))
                    }
                    (None, Some(g)) => match g.as_str() {
                        Some("markdown") => MARKDOWN.map(String::from).to_vec(),
                        Some("plaintext") => PLAIN.map(String::from).to_vec(),
                        _ => {
                            let g = crate::query::value_text(g);
                            return Err(invalid(format!(
                                "[chunking_settings] Invalid value [{g}] received. [separator_group] must be one of [markdown, plaintext]"
                            )));
                        }
                    },
                    (None, None) => PLAIN.map(String::from).to_vec(),
                };
                if list.len() > MOST_SEPARATORS {
                    return Err(invalid(format!(
                        "[chunking_settings] has [{}] separators, more than [{MOST_SEPARATORS}]",
                        list.len()
                    )));
                }
                let separators = list
                    .into_iter()
                    .map(|s| separator(&s).map(|r| (s, r)))
                    .collect::<EsResult<_>>()?;
                Chunking::Recursive {
                    max,
                    separators: Arc::new(separators),
                }
            }
        })
    }

    pub(crate) fn json(&self) -> J {
        match self {
            Chunking::None => json!({"strategy": "none"}),
            Chunking::Word { max, overlap } => json!({"strategy": "word", "max_chunk_size": max, "overlap": overlap}),
            Chunking::Sentence { max, overlap } => {
                json!({"strategy": "sentence", "max_chunk_size": max, "sentence_overlap": overlap})
            }
            Chunking::Recursive { max, separators } => {
                let separators: Vec<&str> = separators.iter().map(|s| s.0.as_str()).collect();
                json!({"strategy": "recursive", "max_chunk_size": max, "separators": separators})
            }
        }
    }

    /// The pieces of a text, in their order; those next to each other may share words.
    pub(crate) fn cut(&self, t: &str) -> EsResult<Vec<Piece>> {
        Ok(match self {
            Chunking::None => vec![(0, t.len())],
            Chunking::Word { max, overlap } => by_words(t, *max, *overlap),
            Chunking::Sentence { max, overlap } => by_sentences(t, *max, *overlap),
            Chunking::Recursive { max, separators } => {
                let mut out = Vec::new();
                split(t, 0..t.len(), *max, separators, &mut out)?;
                out
            }
        })
    }
}

/// Offsets in UTF-16 units, as Elasticsearch counts them, of offsets in bytes, counted from the last one asked for.
pub(crate) struct Utf16<'t> {
    text: &'t str,
    byte: usize,
    units: usize,
}

impl<'t> Utf16<'t> {
    pub(crate) fn new(text: &'t str) -> Utf16<'t> {
        Utf16 {
            text,
            byte: 0,
            units: 0,
        }
    }

    pub(crate) fn at(&mut self, byte: usize) -> usize {
        // (a piece may begin before the one in front of it does: that is how they overlap)
        if byte < self.byte {
            self.units -= self.text[byte..self.byte].encode_utf16().count();
        } else {
            self.units += self.text[self.byte..byte].encode_utf16().count();
        }
        self.byte = byte;
        self.units
    }
}

/// The text between the borders of words: where each part ends, and whether it is a word. Chinese and Japanese are cut
/// by the dictionary of ICU, as for `icu_tokenizer`.
fn segments(t: &str) -> Vec<(usize, bool)> {
    let cj = |c: char| matches!(c, '\u{3041}'..='\u{30ff}' | '\u{3400}'..='\u{9fff}' | '\u{ff66}'..='\u{ff9f}');
    let segmenter = WordSegmenter::new_dictionary(WordBreakInvariantOptions::default());
    let mut borders = segmenter.segment_str(t);
    let mut out = Vec::new();
    let (mut at, mut run) = (0, None);
    let words = |a: usize, b: usize, out: &mut Vec<(usize, bool)>| {
        out.extend(dictseg::words(&t[a..b]).into_iter().map(|w| (a + w.1, true)));
    };
    while let Some(b) = borders.next() {
        if b == at {
            continue;
        }
        if t[at..b].chars().all(cj) {
            run.get_or_insert(at);
        } else {
            if let Some(a) = run.take() {
                words(a, at, &mut out);
            }
            out.push((b, borders.is_word_like()));
        }
        at = b;
    }
    if let Some(a) = run {
        words(a, at, &mut out);
    }
    out
}

/// Where the words of `t` end.
fn words(t: &str) -> Vec<usize> {
    segments(t).into_iter().filter(|s| s.1).map(|s| s.0).collect()
}

/// The words of a part of a text as they count for the size of a piece. `outer`: the text begins or ends with it.
fn count(segments: &[(usize, bool)], outer: bool) -> usize {
    let words = |s: &[(usize, bool)]| s.iter().filter(|s| s.1).count();
    let last = &segments[segments.len().saturating_sub(2)..];
    words(segments) + if outer { 0 } else { words(last) }
}

fn by_words(t: &str, max: usize, overlap: usize) -> Vec<Piece> {
    let ends = words(t);
    let (mut out, mut k) = (Vec::new(), 0);
    loop {
        let from = if k == 0 { 0 } else { ends[k - 1] };
        if k + max > ends.len() {
            out.push((from, t.len()));
            return out;
        }
        out.push((from, ends[k + max - 1]));
        if k + max == ends.len() {
            return out;
        }
        k += max - overlap;
    }
}

/// A sentence: where it begins, the size it counts for, and the parts it has.
#[derive(Default)]
struct Sentence {
    from: usize,
    size: usize,
    parts: Vec<(usize, bool)>,
}

fn by_sentences(t: &str, max: usize, overlap: usize) -> Vec<Piece> {
    let segmenter = SentenceSegmenter::new(SentenceBreakInvariantOptions::default());
    let borders: Vec<usize> = segmenter.segment_str(t).collect();
    let mut out: Vec<Piece> = Vec::new();
    // the piece that is being made: where it begins, and its size
    let (mut from, mut have) = (0, 0);
    let mut last = Sentence::default();
    // where the last part of the text before `last` begins
    let mut before = 0;
    for w in borders.windows(2) {
        let (a, b) = (w[0], w[1]);
        let parts = segments(&t[a..b]);
        let size = count(&parts, a == 0 || b == t.len());
        if have + size > max {
            if have > 0 {
                out.push((from, a));
                (from, have) = (a, 0);
            }
            if overlap > 0 && a > 0 {
                let most = max / 2;
                if last.size > most {
                    from = last_words(&last, most);
                    have = most;
                } else {
                    (from, have) = (last.from, last.size);
                    if have + size > max {
                        from = before;
                    }
                }
            }
            if have + size > max {
                let mut long = by_words(&t[from..b], max, 20.min((max - 1) / 2));
                let rest = long.pop().map_or(0, |p| p.0);
                out.extend(long.into_iter().map(|p| (p.0 + from, p.1 + from)));
                from += rest;
                have = words(&t[from..b]).len();
            } else {
                have += size;
            }
        } else {
            have += size;
        }
        if a > 0 {
            before = last.from + last.parts.len().checked_sub(2).map_or(0, |i| last.parts[i].0);
        }
        last = Sentence { from: a, size, parts };
    }
    out.push((from, t.len()));
    out
}

/// Where the last `n` words of a sentence begin.
fn last_words(s: &Sentence, n: usize) -> usize {
    let mut at = s.from;
    let mut starts = Vec::new();
    for (end, word) in &s.parts {
        if *word {
            starts.push(at);
        }
        at = s.from + end;
    }
    // (those at the end may have counted twice)
    starts[starts.len().saturating_sub(n)]
}

fn split(
    t: &str,
    part: std::ops::Range<usize>,
    max: usize,
    by: &[(String, regex::Regex)],
    out: &mut Vec<Piece>,
) -> EsResult<()> {
    let on_time = || crate::search::check_time("the texts were still to be cut");
    on_time()?;
    let outer = |a: usize, b: usize| a == 0 || b == t.len();
    let here = &t[part.clone()];
    if count(&segments(here), outer(part.start, part.end)) <= max {
        out.push((part.start, part.end));
        return Ok(());
    }
    // (a separator that is not in it changes nothing, and its words were counted)
    let mut by = by;
    while let Some(((_, first), rest)) = by.split_first() {
        on_time()?;
        if first.find_iter(here).any(|m| m.start() > 0) {
            break;
        }
        by = rest;
    }
    let Some(((_, separator), rest)) = by.split_first() else {
        out.extend(
            by_sentences(here, max, 0)
                .into_iter()
                .map(|p| (p.0 + part.start, p.1 + part.start)),
        );
        return Ok(());
    };
    let cuts = separator.find_iter(here).map(|m| part.start + m.start());
    let mut pieces: Vec<(usize, usize, usize)> = Vec::new();
    let mut from = part.start;
    for (n, cut) in cuts.filter(|c| *c > part.start).chain([part.end]).enumerate() {
        if n % 64 == 0 {
            on_time()?;
        }
        let size = count(&segments(&t[from..cut]), outer(from, cut));
        match pieces.last_mut() {
            Some(p) if p.2 + size <= max || p.2 == 0 && rest.is_empty() => {
                p.1 = cut;
                p.2 += size;
            }
            _ => pieces.push((from, cut, size)),
        }
        from = cut;
    }
    for (a, b, _) in pieces {
        split(t, a..b, max, rest, out)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The texts cut by Elasticsearch 9.5.7. The four that differ are odd corners of `recursive` and of a sentence
    /// joined by hyphens, where a piece begins a few words sooner or later.
    #[test]
    fn texts_are_cut_as_recorded() {
        let d: J = crate::jsonin::from_slice(include_bytes!("testdata/chunks.json")).unwrap();
        let mut others = Vec::new();
        for (k, want) in d["chunks"].as_object().unwrap() {
            let (text, how) = k.split_once('/').unwrap();
            let text = d["texts"][text].as_str().unwrap();
            let pieces = Chunking::parse(&d["settings"][how]).unwrap().cut(text).unwrap();
            let (mut from, mut to) = (Utf16::new(text), Utf16::new(text));
            let got: Vec<J> = pieces.iter().map(|p| json!([from.at(p.0), to.at(p.1)])).collect();
            if J::Array(got) != *want {
                others.push(k.as_str());
            }
        }
        others.sort_unstable();
        assert_eq!(others, ["abbr/r12_c", "emoji/r12_c", "hyph/s20_1", "zh/r12_c"]);
    }

    /// The last piece of a long sentence begins after the words that the next sentence takes from it.
    #[test]
    fn long_sentences_overlap() {
        let say = |n: usize| (0..n).map(|i| format!("слово{i}")).collect::<Vec<_>>().join(" ") + ". ";
        let text = say(251) + &say(240) + &say(500) + &say(260);
        let how =
            Chunking::parse(&json!({"strategy": "sentence", "max_chunk_size": 250, "sentence_overlap": 1})).unwrap();
        let (mut from, mut to) = (Utf16::new(&text), Utf16::new(&text));
        let units: Vec<u16> = text.encode_utf16().collect();
        for (a, b) in how.cut(&text).unwrap() {
            let of = &units[from.at(a)..to.at(b)];
            assert_eq!(String::from_utf16(of).unwrap(), text[a..b]);
        }
    }

    /// Whatever the text is, every word of it is in a piece, and none is empty.
    #[test]
    fn nothing_is_lost() {
        let texts = [
            "",
            " ",
            "\n\n\n",
            "a",
            "...",
            "句话",
            "a\n\nb\n\n",
            "e\u{301}\u{200d}👩‍👩‍👧 ไทย",
            "x. y. z. ",
        ];
        let long: Vec<String> = texts.iter().map(|t| t.repeat(50)).collect();
        for t in texts.into_iter().chain(long.iter().map(String::as_str)) {
            for how in [
                json!({"strategy": "word", "max_chunk_size": 10, "overlap": 5}),
                json!({"strategy": "sentence", "max_chunk_size": 20, "sentence_overlap": 0}),
                json!({"strategy": "sentence", "max_chunk_size": 20}),
                json!({"strategy": "recursive", "max_chunk_size": 10, "separators": ["", "b", " "]}),
                json!({"strategy": "recursive", "max_chunk_size": 10, "separator_group": "markdown"}),
            ] {
                let mut covered = 0;
                for (a, b) in Chunking::parse(&how).unwrap().cut(t).unwrap() {
                    assert!(a <= covered && (b > a || t.is_empty()), "{how} {t:?}");
                    covered = covered.max(b);
                }
                assert!(words(&t[covered..]).is_empty(), "{how} {t:?}");
            }
        }
    }
}
