//! Text analysis: tokenizers and filters that reproduce Lucene/Elasticsearch behavior where possible
//! without dictionaries. Analyzers are built from the built-in ones and from the index's `index.analysis`.
use crate::error::{EsError, EsResult};
use serde_json::Value as J;
use std::collections::HashMap;
use std::sync::Arc;
use unicode_normalization::UnicodeNormalization;
use unicode_segmentation::UnicodeSegmentation;

#[derive(Clone, Debug, PartialEq)]
pub struct Token {
    pub term: String,
    pub pos: u32,
    /// Byte offsets in the source text (for highlighting).
    pub start: usize,
    pub end: usize,
}

#[derive(Clone, Debug)]
pub enum Tokenizer {
    Standard {
        max_len: usize,
    },
    /// ICU tokenizer: UAX#29 rules (dictionary-based segmentation of Thai and CJK is not reproduced).
    Icu,
    Keyword,
    Whitespace,
    /// edge_ngram: sequences of characters of the allowed classes → prefixes of length min..=max.
    EdgeNgram {
        min: usize,
        max: usize,
        classes: Vec<String>,
    },
}

#[derive(Clone, Debug)]
pub enum Filter {
    Lowercase,
    TurkishLowercase,
    /// NFKC + case folding (icu_normalizer, nfkc_cf).
    IcuNormalizer,
    /// icu_folding: case and diacritics folding.
    IcuFolding,
    AsciiFolding,
    Stop(Arc<std::collections::HashSet<String>>),
    Porter,
    Snowball(rust_stemmers::Algorithm),
    GermanNormalization,
    GermanLightStem,
    SpanishLightStem,
    ArabicNormalization,
    ArabicStem,
    HindiNormalization,
    HindiStem,
    IndicNormalization,
    DecimalDigit,
    Apostrophe,
    EnglishPossessive,
    EdgeNgram {
        min: usize,
        max: usize,
    },
    #[allow(dead_code)]
    Shingle {
        size: usize,
    },
    /// synonym_graph / synonym: groups of equivalent word sequences.
    Synonyms(Arc<Synonyms>),
}

#[derive(Debug, Default)]
pub struct Synonyms {
    /// word sequence → group number
    pub index: HashMap<Vec<String>, usize>,
    pub groups: Vec<Vec<Vec<String>>>,
    pub max_len: usize,
}

#[derive(Clone, Debug)]
pub struct Analyzer {
    pub name: String,
    pub tokenizer: Tokenizer,
    pub filters: Vec<Filter>,
    /// Analyzer whose result is known not to match ES (dictionary tokenizers).
    pub approximate: bool,
}

/// Southeast Asian scripts (Line_Break = SA): StandardTokenizer joins them into a single token.
fn is_sa(c: char) -> bool {
    matches!(c as u32, 0x0E00..=0x0E7F | 0x0E80..=0x0EFF | 0x1000..=0x109F | 0x1780..=0x17FF | 0x19E0..=0x19FF | 0xAA60..=0xAA7F | 0xA9E0..=0xA9FF)
}
fn is_ideo(c: char) -> bool {
    matches!(c as u32, 0x3400..=0x4DBF | 0x4E00..=0x9FFF | 0xF900..=0xFAFF | 0x20000..=0x2FA1F | 0x3005 | 0x3007 | 0x3021..=0x3029)
}
fn is_hiragana(c: char) -> bool {
    matches!(c as u32, 0x3040..=0x309F)
}
fn is_emoji(c: char) -> bool {
    matches!(c as u32, 0x1F000..=0x1FAFF | 0x2600..=0x27BF | 0x2300..=0x23FF | 0x2B00..=0x2BFF)
}

/// Lucene-compatible lowercasing: simple per-character mapping (`Character.toLowerCase`).
pub fn lower_char(c: char) -> char {
    if c == '\u{130}' {
        return 'i';
    }
    let mut it = c.to_lowercase();
    match (it.next(), it.next()) {
        (Some(l), None) => l,
        _ => c,
    }
}
pub fn lower(s: &str) -> String {
    s.chars().map(lower_char).collect()
}

fn standard_tokens(text: &str, max_len: usize, out: &mut Vec<Token>) {
    let mut pos = 0u32;
    let mut push = |s: usize, e: usize, out: &mut Vec<Token>| {
        let t = &text[s..e];
        // tokens longer than max_token_length are split into chunks (as in Lucene)
        if t.chars().count() <= max_len {
            out.push(Token {
                term: t.to_string(),
                pos,
                start: s,
                end: e,
            });
            pos += 1;
        } else {
            let mut cs = s;
            let mut n = 0;
            for (i, _) in t.char_indices() {
                if n == max_len {
                    out.push(Token {
                        term: text[cs..s + i].to_string(),
                        pos,
                        start: cs,
                        end: s + i,
                    });
                    pos += 1;
                    cs = s + i;
                    n = 0;
                }
                n += 1;
            }
            out.push(Token {
                term: text[cs..e].to_string(),
                pos,
                start: cs,
                end: e,
            });
            pos += 1;
        }
    };
    let mut sa_start: Option<(usize, usize)> = None;
    for (off, seg) in text.split_word_bound_indices() {
        let first = seg.chars().next().unwrap_or(' ');
        let end = off + seg.len();
        // joining Southeast Asian scripts (including attached marks)
        if seg.chars().any(is_sa) && seg.chars().all(|c| is_sa(c) || unicode_mark(c)) {
            sa_start = Some(match sa_start {
                Some((s, _)) => (s, end),
                None => (off, end),
            });
            continue;
        }
        if let Some((s, e)) = sa_start.take() {
            push(s, e, out);
        }
        let wordy = seg.chars().any(|c| c.is_alphanumeric()) || is_emoji(first);
        if !wordy {
            continue;
        }
        // ideographs and hiragana — one character each
        if seg.chars().all(|c| is_ideo(c) || is_hiragana(c)) && seg.chars().count() > 1 {
            for (i, c) in seg.char_indices() {
                push(off + i, off + i + c.len_utf8(), out);
            }
            continue;
        }
        push(off, end, out);
    }
    if let Some((s, e)) = sa_start {
        push(s, e, out);
    }
}

fn unicode_mark(c: char) -> bool {
    // diacritical marks (Mn/Mc) of the main blocks
    matches!(c as u32, 0x0300..=0x036F | 0x0E31 | 0x0E34..=0x0E3A | 0x0E47..=0x0E4E | 0x0900..=0x0903 | 0x093A..=0x094F | 0x0951..=0x0957 | 0x0962..=0x0963)
}

fn char_class_ok(c: char, classes: &[String]) -> bool {
    if classes.is_empty() {
        return true;
    }
    classes.iter().any(|k| match k.as_str() {
        // as Character.isLetter / Character.isDigit in Java: by Unicode general category
        "letter" => {
            use unicode_general_category::{get_general_category as gc, GeneralCategory as G};
            matches!(
                gc(c),
                G::UppercaseLetter | G::LowercaseLetter | G::TitlecaseLetter | G::ModifierLetter | G::OtherLetter
            )
        }
        "digit" => {
            unicode_general_category::get_general_category(c)
                == unicode_general_category::GeneralCategory::DecimalNumber
        }
        "whitespace" => c.is_whitespace(),
        "punctuation" => c.is_ascii_punctuation() || (!c.is_alphanumeric() && !c.is_whitespace() && !is_emoji(c)),
        "symbol" => is_emoji(c) || "$+<=>^`|~".contains(c),
        _ => false,
    })
}

impl Tokenizer {
    pub fn tokenize(&self, text: &str, out: &mut Vec<Token>) {
        match self {
            Tokenizer::Standard { max_len } => standard_tokens(text, *max_len, out),
            Tokenizer::Icu => standard_tokens(text, 255, out),
            Tokenizer::Keyword => {
                out.push(Token {
                    term: text.to_string(),
                    pos: 0,
                    start: 0,
                    end: text.len(),
                });
            }
            Tokenizer::Whitespace => {
                let mut pos = 0;
                let mut start = None;
                for (i, c) in text.char_indices().chain(std::iter::once((text.len(), ' '))) {
                    match (c.is_whitespace(), start) {
                        (false, None) => start = Some(i),
                        (true, Some(s)) => {
                            out.push(Token {
                                term: text[s..i].to_string(),
                                pos,
                                start: s,
                                end: i,
                            });
                            pos += 1;
                            start = None;
                        }
                        _ => {}
                    }
                }
            }
            Tokenizer::EdgeNgram { min, max, classes } => {
                let mut pos = 0u32;
                let mut run: Vec<(usize, char)> = Vec::new();
                let flush = |run: &mut Vec<(usize, char)>, pos: &mut u32, out: &mut Vec<Token>| {
                    if run.is_empty() {
                        return;
                    }
                    for len in (*min).max(1)..=(*max).min(run.len()) {
                        let s = run[0].0;
                        let e = run[len - 1].0 + run[len - 1].1.len_utf8();
                        out.push(Token {
                            term: text[s..e].to_string(),
                            pos: *pos,
                            start: s,
                            end: e,
                        });
                        *pos += 1;
                    }
                    run.clear();
                };
                for (i, c) in text.char_indices() {
                    if char_class_ok(c, classes) {
                        run.push((i, c));
                    } else {
                        flush(&mut run, &mut pos, out);
                    }
                }
                flush(&mut run, &mut pos, out);
            }
        }
    }
}

/// ICU folding (UTR #30, as `icu_folding` in ES): NFKC + case + diacritics removal and letter substitutions.
/// The rule set was checked against ES 9.5.7 via _analyze on Latin, Cyrillic, kana, Arabic, Hebrew, Thai and Indic scripts.
fn icu_fold(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.nfkd() {
        let u = c as u32;
        let drop = matches!(u,
            0x0300..=0x036F            // combining Latin diacritics
            | 0x3099 | 0x309A | 0x30FC // kana voicing marks, prolonged sound mark
            | 0x064B..=0x0655 | 0x0670 // Arabic vowel marks, hamza and madda
            | 0x0640                   // tatweel
            | 0x0591..=0x05BD | 0x05BF | 0x05C1 | 0x05C2 | 0x05C4 | 0x05C5 | 0x05C7 // Hebrew vowel points
            | 0x0E47..=0x0E4C          // Thai tone marks and thanthakhat
        ) || ((0x0900..=0x0DFF).contains(&u) && matches!(u & 0x7F, 0x3C | 0x4D)); // nukta and virama of Indic scripts
        if drop {
            continue;
        }
        match c {
            'ı' => out.push('i'),
            'ø' | 'Ø' => out.push('o'),
            'ł' | 'Ł' => out.push('l'),
            'đ' | 'Đ' | 'ð' | 'Ð' => out.push('d'),
            'ħ' | 'Ħ' => out.push('h'),
            'ŋ' | 'Ŋ' => out.push('n'),
            'þ' | 'Þ' => out.push_str("th"),
            'æ' | 'Æ' => out.push_str("ae"),
            'œ' | 'Œ' => out.push_str("oe"),
            'ß' | 'ẞ' => out.push_str("ss"),
            'ة' => out.push('ه'),
            'ى' => out.push('ي'),
            c => out.extend(c.to_lowercase()),
        }
    }
    out.nfkc().collect()
}

fn fold_diacritics(s: &str) -> String {
    s.nfkd()
        .filter(|c| !matches!(*c as u32, 0x0300..=0x036F))
        .collect::<String>()
}

impl Filter {
    /// Apply the filter to the token stream.
    fn apply(&self, toks: Vec<Token>) -> Vec<Token> {
        let map = |toks: Vec<Token>, f: &dyn Fn(&str) -> String| -> Vec<Token> {
            toks.into_iter()
                .map(|mut t| {
                    t.term = f(&t.term);
                    t
                })
                .filter(|t| !t.term.is_empty())
                .collect()
        };
        match self {
            Filter::Lowercase => map(toks, &lower),
            Filter::TurkishLowercase => map(toks, &|s| {
                s.chars()
                    .map(|c| match c {
                        'I' => 'ı',
                        '\u{130}' => 'i',
                        c => lower_char(c),
                    })
                    .collect()
            }),
            Filter::IcuNormalizer => map(toks, &|s| {
                s.nfkc()
                    .flat_map(|c| c.to_lowercase())
                    .collect::<String>()
                    .replace('ß', "ss")
                    .nfkc()
                    .collect()
            }),
            Filter::IcuFolding => map(toks, &icu_fold),
            Filter::AsciiFolding => map(toks, &|s| fold_diacritics(s).nfc().collect()),
            Filter::Stop(words) => toks.into_iter().filter(|t| !words.contains(&t.term)).collect(),
            Filter::Porter => map(toks, &crate::stem::porter),
            Filter::Snowball(alg) => {
                let st = rust_stemmers::Stemmer::create(*alg);
                map(toks, &|s| st.stem(s).into_owned())
            }
            Filter::GermanNormalization => map(toks, &crate::stem::german_normalize),
            Filter::GermanLightStem => map(toks, &crate::stem::german_light),
            Filter::SpanishLightStem => map(toks, &crate::stem::spanish_light),
            Filter::ArabicNormalization => map(toks, &crate::stem::arabic_normalize),
            Filter::ArabicStem => map(toks, &crate::stem::arabic_stem),
            Filter::HindiNormalization => map(toks, &crate::stem::hindi_normalize),
            Filter::HindiStem => map(toks, &crate::stem::hindi_stem),
            Filter::IndicNormalization => map(toks, &|s| s.nfc().collect()),
            Filter::DecimalDigit => map(toks, &|s| {
                s.chars()
                    .map(|c| {
                        if c.is_numeric() && !c.is_ascii_digit() {
                            c.to_digit(10).and_then(|d| char::from_digit(d, 10)).unwrap_or(c)
                        } else {
                            c
                        }
                    })
                    .collect()
            }),
            Filter::Apostrophe => map(toks, &|s| match s.find(['\'', '\u{2019}']) {
                Some(i) => s[..i].to_string(),
                None => s.to_string(),
            }),
            Filter::EnglishPossessive => map(toks, &|s| {
                for suf in ["'s", "'S", "\u{2019}s", "\u{2019}S"] {
                    if let Some(p) = s.strip_suffix(suf) {
                        return p.to_string();
                    }
                }
                s.to_string()
            }),
            Filter::EdgeNgram { min, max } => {
                let mut out = Vec::new();
                for t in toks {
                    let chars: Vec<(usize, char)> = t.term.char_indices().collect();
                    for len in (*min).max(1)..=(*max).min(chars.len()) {
                        let e = chars[len - 1].0 + chars[len - 1].1.len_utf8();
                        out.push(Token {
                            term: t.term[..e].to_string(),
                            pos: t.pos,
                            start: t.start,
                            end: t.end,
                        });
                    }
                }
                out
            }
            Filter::Shingle { size } => {
                let mut out = Vec::new();
                for w in toks.windows(*size) {
                    let term = w.iter().map(|t| t.term.as_str()).collect::<Vec<_>>().join(" ");
                    out.push(Token {
                        term,
                        pos: w[0].pos,
                        start: w[0].start,
                        end: w[size - 1].end,
                    });
                }
                out
            }
            Filter::Synonyms(syn) => apply_synonyms(syn, toks),
        }
    }
}

/// Synonyms: each matched sequence is replaced by all variants of the group at the same position.
/// Multi-word variants get consecutive positions (like the synonym_graph graph, simplified).
fn apply_synonyms(syn: &Synonyms, toks: Vec<Token>) -> Vec<Token> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        let mut matched = None;
        for len in (1..=syn.max_len.min(toks.len() - i)).rev() {
            let key: Vec<String> = toks[i..i + len].iter().map(|t| t.term.clone()).collect();
            if let Some(g) = syn.index.get(&key) {
                matched = Some((len, *g));
                break;
            }
        }
        match matched {
            Some((len, g)) => {
                let base = toks[i].pos;
                let (s, e) = (toks[i].start, toks[i + len - 1].end);
                for variant in &syn.groups[g] {
                    for (k, w) in variant.iter().enumerate() {
                        out.push(Token {
                            term: w.clone(),
                            pos: base + k as u32,
                            start: s,
                            end: e,
                        });
                    }
                }
                i += len;
            }
            None => {
                out.push(toks[i].clone());
                i += 1;
            }
        }
    }
    out
}

impl Analyzer {
    pub fn analyze(&self, text: &str) -> Vec<Token> {
        let mut toks = Vec::new();
        self.tokenizer.tokenize(text, &mut toks);
        for f in &self.filters {
            toks = f.apply(toks);
        }
        toks
    }
    /// Terms only (for queries).
    pub fn terms(&self, text: &str) -> Vec<String> {
        self.analyze(text).into_iter().map(|t| t.term).collect()
    }
}

fn std_analyzer(name: &str, filters: Vec<Filter>) -> Analyzer {
    Analyzer {
        name: name.into(),
        tokenizer: Tokenizer::Standard { max_len: 255 },
        filters,
        approximate: false,
    }
}

/// Built-in analyzer by name.
pub fn builtin(name: &str) -> Option<Analyzer> {
    use rust_stemmers::Algorithm as A;
    let empty = || Filter::Stop(Arc::new(Default::default()));
    Some(match name {
        "standard" | "default" => std_analyzer(name, vec![Filter::Lowercase]),
        "simple" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Standard { max_len: 255 },
            filters: vec![Filter::Lowercase],
            approximate: true,
        },
        // the `simple` analyzer followed by the English stop words
        "stop" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Standard { max_len: 255 },
            filters: vec![Filter::Lowercase, Filter::Stop(Arc::new(crate::stem::english_stop()))],
            approximate: true,
        },
        "whitespace" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Whitespace,
            filters: vec![],
            approximate: false,
        },
        "keyword" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Keyword,
            filters: vec![],
            approximate: false,
        },
        "english" => std_analyzer(
            name,
            vec![
                Filter::EnglishPossessive,
                Filter::Lowercase,
                Filter::Stop(Arc::new(crate::stem::english_stop())),
                Filter::Porter,
            ],
        ),
        "russian" => std_analyzer(name, vec![Filter::Lowercase, empty(), Filter::Snowball(A::Russian)]),
        "german" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                empty(),
                Filter::GermanNormalization,
                Filter::GermanLightStem,
            ],
        ),
        "spanish" => std_analyzer(name, vec![Filter::Lowercase, empty(), Filter::SpanishLightStem]),
        "turkish" => std_analyzer(
            name,
            vec![
                Filter::Apostrophe,
                Filter::TurkishLowercase,
                empty(),
                Filter::Snowball(A::Turkish),
            ],
        ),
        "arabic" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                Filter::DecimalDigit,
                empty(),
                Filter::ArabicNormalization,
                Filter::ArabicStem,
            ],
        ),
        "hindi" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                Filter::DecimalDigit,
                Filter::IndicNormalization,
                Filter::HindiNormalization,
                empty(),
                Filter::HindiStem,
            ],
        ),
        // ES: icu_normalizer (char filter) + icu_tokenizer + icu_folding
        "icu_analyzer" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Icu,
            filters: vec![Filter::IcuFolding],
            approximate: false,
        },
        // dictionary analyzers (Thai, Chinese, Japanese, Korean) are not reproduced: approximation
        "thai" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Standard { max_len: 255 },
            filters: vec![Filter::Lowercase, Filter::DecimalDigit],
            approximate: true,
        },
        "smartcn" | "kuromoji" | "nori" | "cjk" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Standard { max_len: 255 },
            filters: vec![Filter::Lowercase],
            approximate: true,
        },
        _ => return None,
    })
}

fn parse_filter(name: &str, defs: &J) -> EsResult<Vec<Filter>> {
    if let Some(d) = defs.get(name) {
        let t = d.get("type").and_then(|x| x.as_str()).unwrap_or("");
        return Ok(match t {
            "synonym" | "synonym_graph" => {
                let mut syn = Synonyms::default();
                let lines: Vec<String> = d
                    .get("synonyms")
                    .and_then(|x| x.as_array())
                    .map(|a| a.iter().filter_map(|s| s.as_str().map(String::from)).collect())
                    .unwrap_or_default();
                let std = builtin("standard").ok_or_else(|| EsError::illegal("no standard analyzer"))?;
                for l in lines {
                    if l.contains("=>") {
                        return Err(EsError::unsupported("explicit synonym mappings (=>)"));
                    }
                    let variants: Vec<Vec<String>> = l
                        .split(',')
                        .map(|v| std.terms(v.trim()))
                        .filter(|v| !v.is_empty())
                        .collect();
                    let g = syn.groups.len();
                    for v in &variants {
                        syn.max_len = syn.max_len.max(v.len());
                        syn.index.insert(v.clone(), g);
                    }
                    syn.groups.push(variants);
                }
                vec![Filter::Synonyms(Arc::new(syn))]
            }
            "edge_ngram" | "edgeNGram" => {
                let (min, max) = gram_bounds(d)?;
                vec![Filter::EdgeNgram { min, max }]
            }
            "lowercase" => vec![Filter::Lowercase],
            "stop" => vec![Filter::Stop(Arc::new(
                d.get("stopwords")
                    .and_then(|x| x.as_array())
                    .map(|a| a.iter().filter_map(|s| s.as_str().map(String::from)).collect())
                    .unwrap_or_default(),
            ))],
            other => return Err(EsError::unsupported(format!("token filter type [{other}]"))),
        });
    }
    Ok(match name {
        "lowercase" => vec![Filter::Lowercase],
        "icu_folding" => vec![Filter::IcuFolding],
        "icu_normalizer" => vec![Filter::IcuNormalizer],
        "asciifolding" => vec![Filter::AsciiFolding],
        "porter_stem" => vec![Filter::Porter],
        other => return Err(EsError::unsupported(format!("token filter [{other}]"))),
    })
}

/// `min_gram` / `max_gram` of an edge_ngram tokenizer or filter (defaults 1 and 2), validated like Lucene's
/// `EdgeNGramTokenFilter`: 1 <= min_gram <= max_gram.
fn gram_bounds(d: &J) -> EsResult<(usize, usize)> {
    let get = |name: &str, default: i64| -> EsResult<i64> {
        match d.get(name) {
            None | Some(J::Null) => Ok(default),
            Some(J::Number(n)) if n.as_i64().is_some() => Ok(n.as_i64().unwrap_or(default)),
            Some(J::String(s)) => s
                .trim()
                .parse()
                .map_err(|_| EsError::illegal(format!("Failed to parse value [{s}] for setting [{name}]"))),
            Some(other) => Err(EsError::illegal(format!(
                "Failed to parse value [{other}] for setting [{name}]"
            ))),
        }
    };
    let (min, max) = (get("min_gram", 1)?, get("max_gram", 2)?);
    if min < 1 {
        return Err(EsError::illegal("minGram must be greater than zero"));
    }
    if min > max {
        return Err(EsError::illegal("minGram must not be greater than maxGram"));
    }
    Ok((min as usize, max as usize))
}

fn parse_tokenizer(name: &str, defs: &J) -> EsResult<Tokenizer> {
    if let Some(d) = defs.get(name) {
        let t = d.get("type").and_then(|x| x.as_str()).unwrap_or("");
        return Ok(match t {
            "edge_ngram" | "edgeNGram" => Tokenizer::EdgeNgram {
                min: gram_bounds(d)?.0,
                max: gram_bounds(d)?.1,
                classes: d
                    .get("token_chars")
                    .and_then(|x| x.as_array())
                    .map(|a| a.iter().filter_map(|s| s.as_str().map(String::from)).collect())
                    .unwrap_or_default(),
            },
            "standard" => Tokenizer::Standard {
                max_len: d.get("max_token_length").and_then(|x| x.as_u64()).unwrap_or(255) as usize,
            },
            "keyword" => Tokenizer::Keyword,
            "whitespace" => Tokenizer::Whitespace,
            "icu_tokenizer" => Tokenizer::Icu,
            other => return Err(EsError::unsupported(format!("tokenizer type [{other}]"))),
        });
    }
    Ok(match name {
        "standard" => Tokenizer::Standard { max_len: 255 },
        "keyword" => Tokenizer::Keyword,
        "whitespace" => Tokenizer::Whitespace,
        "icu_tokenizer" => Tokenizer::Icu,
        other => return Err(EsError::unsupported(format!("tokenizer [{other}]"))),
    })
}

/// Index analyzers: built-in + from `index.analysis`.
#[derive(Clone, Debug, Default)]
pub struct Registry {
    custom: HashMap<String, Arc<Analyzer>>,
}

impl Registry {
    pub fn from_settings(analysis: &J) -> EsResult<Registry> {
        let mut reg = Registry::default();
        let empty = J::Object(Default::default());
        let tok_defs = analysis.get("tokenizer").unwrap_or(&empty);
        let filt_defs = analysis.get("filter").unwrap_or(&empty);
        if let Some(an) = analysis.get("analyzer").and_then(|x| x.as_object()) {
            for (name, d) in an {
                let t = d.get("type").and_then(|x| x.as_str()).unwrap_or("custom");
                let a = if t == "custom" {
                    let tok = parse_tokenizer(
                        d.get("tokenizer").and_then(|x| x.as_str()).unwrap_or("standard"),
                        tok_defs,
                    )?;
                    let mut filters = Vec::new();
                    for f in d.get("filter").and_then(|x| x.as_array()).into_iter().flatten() {
                        if let Some(fname) = f.as_str() {
                            filters.extend(parse_filter(fname, filt_defs)?);
                        }
                    }
                    Analyzer {
                        name: name.clone(),
                        tokenizer: tok,
                        filters,
                        approximate: false,
                    }
                } else {
                    let mut b = builtin(t)
                        .ok_or_else(|| EsError::illegal(format!("Unknown analyzer type [{t}] for [{name}]")))?;
                    b.name = name.clone();
                    b
                };
                reg.custom.insert(name.clone(), Arc::new(a));
            }
        }
        Ok(reg)
    }

    pub fn get(&self, name: &str) -> EsResult<Arc<Analyzer>> {
        if let Some(a) = self.custom.get(name) {
            return Ok(a.clone());
        }
        builtin(name)
            .map(Arc::new)
            .ok_or_else(|| EsError::illegal(format!("failed to find analyzer [{name}]")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn standard_tokenizer_basics() {
        let a = builtin("standard").unwrap();
        assert_eq!(
            a.terms("O'Brien & Sons <clinic> \"quoted\""),
            vec!["o'brien", "sons", "clinic", "quoted"]
        );
        assert_eq!(
            a.terms("Клиника 医院 İstanbul 4029.41 group_row"),
            vec!["клиника", "医", "院", "istanbul", "4029.41", "group_row"]
        );
        assert_eq!(a.terms("คลินิกสุขภาพ test"), vec!["คลินิกสุขภาพ", "test"]);
        let e = Tokenizer::EdgeNgram {
            min: 1,
            max: 3,
            classes: vec!["letter".into(), "digit".into()],
        };
        let mut t = Vec::new();
        e.tokenize("ab cd", &mut t);
        assert_eq!(
            t.iter().map(|x| x.term.as_str()).collect::<Vec<_>>(),
            vec!["a", "ab", "c", "cd"]
        );
        assert_eq!(t[2].pos, 2);
    }

    #[test]
    fn edge_ngram_bounds_are_validated() {
        let ok = serde_json::json!({"type": "edge_ngram", "min_gram": 2, "max_gram": "5"});
        assert_eq!(gram_bounds(&ok).unwrap(), (2, 5));
        assert_eq!(gram_bounds(&serde_json::json!({})).unwrap(), (1, 2));
        for bad in [
            serde_json::json!({"min_gram": 0}),
            serde_json::json!({"min_gram": -1}),
            serde_json::json!({"min_gram": 3, "max_gram": 2}),
            serde_json::json!({"min_gram": 1.5}),
            serde_json::json!({"max_gram": "x"}),
        ] {
            let e = gram_bounds(&bad).unwrap_err();
            assert_eq!((e.status, e.typ.as_str()), (400, "illegal_argument_exception"), "{bad}");
        }
        let defs = serde_json::json!({"t": {"type": "edge_ngram", "min_gram": 0, "max_gram": 3}});
        assert!(parse_tokenizer("t", &defs).is_err());
    }

    /// A definition stored before the validation existed (min_gram = 0) must not panic at analysis time.
    #[test]
    fn edge_ngram_with_zero_min_does_not_panic() {
        let e = Tokenizer::EdgeNgram {
            min: 0,
            max: 2,
            classes: vec!["letter".into()],
        };
        let mut t = Vec::new();
        e.tokenize("ab", &mut t);
        assert_eq!(t.iter().map(|x| x.term.as_str()).collect::<Vec<_>>(), vec!["a", "ab"]);
        let f = Filter::EdgeNgram { min: 0, max: 2 };
        let out = f.apply(vec![Token {
            term: "xy".into(),
            pos: 0,
            start: 0,
            end: 2,
        }]);
        assert_eq!(out.iter().map(|x| x.term.as_str()).collect::<Vec<_>>(), vec!["x", "xy"]);
    }
}
