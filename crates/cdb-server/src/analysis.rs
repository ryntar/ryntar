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
    /// The standard tokenizer after `PersianCharFilter`: a zero-width non-joiner separates words
    StandardZwnj,
    /// ICU tokenizer: UAX#29 rules, with Chinese / Japanese and Southeast Asian text cut by dictionary.
    /// `nfkc` — the text is normalized (NFKC) before it is cut, as the `icu_normalizer` character filter of
    /// `icu_analyzer` does: the dictionary then sees the normalized spelling.
    Icu {
        nfkc: bool,
    },
    /// `smartcn_tokenizer`: Chinese words by dictionary and bigram statistics (see `smartcn`)
    SmartCn,
    /// `kuromoji_tokenizer`: Japanese morphological analysis (see `kuromoji`), with the filters that need the
    /// dictionary entry of a word folded in.
    Kuromoji(crate::kuromoji::Options),
    /// `thai`: words by the rules and the Thai dictionary of the Java runtime (see `thai`)
    Thai,
    /// `nori_tokenizer`: Korean morphological analysis (see `nori`), with the filters that need the
    /// dictionary entry of a word folded in.
    Nori(crate::nori::Options),
    Keyword,
    Whitespace,
    /// `letter`: runs of letters (Lucene's `LetterTokenizer`), cut at `max_len` UTF-16 units
    Letter {
        max_len: usize,
    },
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
    Snowball(crate::snowball::Lang),
    GermanNormalization,
    GermanLightStem,
    SpanishLightStem,
    FrenchLightStem,
    ItalianLightStem,
    PortugueseLightStem,
    Stem(fn(&str) -> String),
    /// `elision`: the articles (lowercase) whose apostrophe form is dropped
    Elision(Arc<std::collections::HashSet<String>>),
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
    /// `shingle`: word n-grams of `min..=max` tokens (`unigrams` — the single tokens too)
    Shingle(Arc<ShingleOpts>),
    /// synonym_graph / synonym: groups of equivalent word sequences.
    Synonyms(Arc<Synonyms>),
    /// `cjk_width`: full-width ASCII to ASCII, half-width katakana to full-width
    CjkWidth,
    /// `cjk_bigram`: runs of adjacent Han, Hiragana, Katakana and Hangul become overlapping bigrams
    CjkBigram,
    /// `kuromoji_stemmer`: the final prolonged sound mark of a katakana word of this length or more is dropped
    KatakanaStem(usize),
    /// `hiragana_uppercase` / `katakana_uppercase` (`true`): small kana become full-size
    KanaUppercase(bool),
    /// A filter that reads what the dictionary says of a word (part of speech, base form, reading). It is
    /// folded into the tokenizer when the analyzer is built, and does nothing after a tokenizer without a
    /// dictionary — as in the reference, where such a token has no attributes.
    Dictionary(DictionaryStep),
}

#[derive(Clone, Debug)]
pub enum DictionaryStep {
    /// `kuromoji_baseform`
    JapaneseBaseForm,
    /// `kuromoji_part_of_speech`: the tags to drop (`None` — the default list)
    JapaneseStopTags(Option<Vec<String>>),
    /// `nori_part_of_speech`: the tags to drop, as a mask
    KoreanStopTags(u64),
    /// `nori_readingform`
    KoreanReading,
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

/// Southeast Asian scripts (Line_Break = Complex_Context): written without spaces between words.
fn is_sa(c: char) -> bool {
    use icu_properties::props::LineBreak;
    (c as u32) >= 0x0E00 && icu_properties::CodePointMapData::<LineBreak>::new().get(c) == LineBreak::ComplexContext
}
/// Ideographs: Han and the other ideographic scripts (Tangut, Nushu, Khitan).
fn is_ideo(c: char) -> bool {
    use icu_properties::props::Ideographic;
    (c as u32) >= 0x2E80 && icu_properties::CodePointSetData::new::<Ideographic>().contains(c)
}
fn is_hiragana(c: char) -> bool {
    use icu_properties::props::Script;
    (c as u32) >= 0x3040 && icu_properties::CodePointMapData::<Script>::new().get(c) == Script::Hiragana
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

/// Characters NFKC_Casefold removes (Default_Ignorable_Code_Point).
fn default_ignorable(c: char) -> bool {
    matches!(c as u32,
        0x00AD | 0x034F | 0x061C | 0x115F | 0x1160 | 0x17B4 | 0x17B5 | 0x180B..=0x180F | 0x200B..=0x200F
        | 0x202A..=0x202E | 0x2060..=0x206F | 0x3164 | 0xFE00..=0xFE0F | 0xFEFF | 0xFFA0 | 0xFFF0..=0xFFF8
        | 0x1BCA0..=0x1BCA3 | 0x1D173..=0x1D17A | 0xE0000..=0xE0FFF)
}

/// NFKC_Casefold of a text (the `icu_normalizer` character filter), and for every byte offset of the result
/// (and its end) the byte offset in the source it corresponds to: the start of the source character whose
/// normalized form begins at or contains that offset.
fn nfkc_casefold(text: &str) -> (String, Vec<usize>) {
    let mut norm = String::with_capacity(text.len());
    let mut source: Vec<usize> = Vec::with_capacity(text.len() + 1);
    // a base character is normalized together with the combining marks that follow it
    let chars: Vec<(usize, char)> = text.char_indices().collect();
    let mut i = 0;
    while i < chars.len() {
        let mut j = i + 1;
        while j < chars.len() && unicode_normalization::char::canonical_combining_class(chars[j].1) != 0 {
            j += 1;
        }
        let start = chars[i].0;
        let end = chars.get(j).map_or(text.len(), |c| c.0);
        let before = norm.len();
        for c in text[start..end].nfkc() {
            if default_ignorable(c) {
                continue;
            }
            for l in c.to_lowercase() {
                // lowercasing may leave a compatibility form behind
                norm.extend(std::iter::once(l).nfkc());
            }
        }
        source.resize(norm.len(), start);
        debug_assert!(norm.len() >= before);
        i = j;
    }
    source.push(text.len());
    (norm, source)
}

/// The ASCII digit of a decimal digit of any script.
fn ascii_digit(c: char) -> Option<char> {
    use unicode_general_category::{get_general_category as gc, GeneralCategory as G};
    if c.is_ascii() || gc(c) != G::DecimalNumber {
        return None;
    }
    // digits of a script are contiguous, zero first (in runs of ten)
    let mut zero = c as u32;
    while zero > 0 && char::from_u32(zero - 1).is_some_and(|p| gc(p) == G::DecimalNumber) {
        zero -= 1;
    }
    char::from_digit((c as u32 - zero) % 10, 10)
}

fn is_katakana(c: char) -> bool {
    matches!(c as u32, 0x30A0..=0x30FF | 0x31F0..=0x31FF | 0xFF66..=0xFF9F)
}

/// Whether a character makes the piece of text it is in a word for the ICU tokenizer: a letter, a digit or
/// katakana by the Unicode word break classes (ideographs, hiragana and Southeast Asian scripts go to the
/// dictionaries before this is asked).
fn icu_word_char(c: char) -> bool {
    use icu_properties::props::WordBreak as W;
    if c.is_ascii() {
        return c.is_ascii_alphanumeric();
    }
    let class = icu_properties::CodePointMapData::<W>::new().get(c);
    class == W::ALetter || class == W::HebrewLetter || class == W::Numeric || class == W::Katakana
}

/// Whether a piece of text that starts with this character is an emoji token for the ICU tokenizer (flags
/// and their halves included).
fn icu_emoji(c: char) -> bool {
    use icu_properties::props::{Emoji, ExtendedPictographic};
    if c.is_ascii() {
        return false;
    }
    icu_properties::CodePointSetData::new::<ExtendedPictographic>().contains(c)
        || icu_properties::CodePointSetData::new::<Emoji>().contains(c)
}

/// The ICU tokenizer: Unicode word boundaries, with runs of Chinese / Japanese text and of Southeast Asian
/// scripts cut into words by dictionary.
fn icu_tokens(text: &str, max_len: usize, out: &mut Vec<Token>) {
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
    // a run of Chinese / Japanese text being gathered for the dictionary
    let mut cj: Option<(usize, usize)> = None;
    let cut = |s: usize, e: usize, out: &mut Vec<Token>, push: &mut dyn FnMut(usize, usize, &mut Vec<Token>)| {
        for (a, b) in crate::dictseg::words(&text[s..e]) {
            push(s + a, s + b, out);
        }
    };
    for (off, seg) in text.split_word_bound_indices() {
        let first = seg.chars().next().unwrap_or(' ');
        let end = off + seg.len();
        let is_cj = seg
            .chars()
            .all(|c| is_ideo(c) || is_hiragana(c) || is_katakana(c) || unicode_mark(c));
        if is_cj {
            cj = Some(match cj {
                Some((s, _)) => (s, end),
                None => (off, end),
            });
            continue;
        }
        if let Some((s, e)) = cj.take() {
            cut(s, e, out, &mut push);
        }
        // joining Southeast Asian scripts (including attached marks)
        if seg.chars().any(is_sa) && seg.chars().all(|c| is_sa(c) || unicode_mark(c)) {
            sa_start = Some(match sa_start {
                Some((s, _)) => (s, end),
                None => (off, end),
            });
            continue;
        }
        if let Some((s, e)) = sa_start.take() {
            cut(s, e, out, &mut push);
        }
        let wordy = seg.chars().any(icu_word_char) || icu_emoji(first);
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
    if let Some((s, e)) = cj {
        cut(s, e, out, &mut push);
    }
    if let Some((s, e)) = sa_start {
        cut(s, e, out, &mut push);
    }
}

fn unicode_mark(c: char) -> bool {
    // diacritical marks (Mn/Mc) of the main blocks
    matches!(c as u32, 0x0300..=0x036F | 0x0E31 | 0x0E34..=0x0E3A | 0x0E47..=0x0E4E | 0x0900..=0x0903 | 0x093A..=0x094F | 0x0951..=0x0957 | 0x0962..=0x0963)
}

/// `Character.isLetter`: the general categories of letters.
fn is_letter(c: char) -> bool {
    use unicode_general_category::{get_general_category as gc, GeneralCategory as G};
    if c.is_ascii() {
        return c.is_ascii_alphabetic();
    }
    matches!(
        gc(c),
        G::UppercaseLetter | G::LowercaseLetter | G::TitlecaseLetter | G::ModifierLetter | G::OtherLetter
    )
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
            Tokenizer::Standard { max_len } => crate::uax29::tokenize(text, *max_len, out),
            // (U+2000 is a space of the same length in UTF-8 and UTF-16, so offsets stay)
            Tokenizer::StandardZwnj => crate::uax29::tokenize(&text.replace('\u{200c}', "\u{2000}"), 255, out),
            Tokenizer::Icu { nfkc: false } => icu_tokens(text, 255, out),
            Tokenizer::Icu { nfkc: true } => {
                // the character filter of icu_analyzer: tokens are cut from the normalized text and carry
                // the offsets of the source characters they came from
                let (norm, source) = nfkc_casefold(text);
                let first = out.len();
                icu_tokens(&norm, 255, out);
                for t in &mut out[first..] {
                    t.start = source[t.start];
                    t.end = source[t.end];
                }
            }
            Tokenizer::SmartCn => crate::smartcn::tokenize(text, out),
            Tokenizer::Thai => crate::thai::tokenize(text, out),
            Tokenizer::Kuromoji(options) => crate::kuromoji::tokenize(text, options, out),
            Tokenizer::Nori(options) => crate::nori::tokenize(text, options, out),
            Tokenizer::Letter { max_len } => {
                let mut pos = 0;
                // start of the current token and its length in UTF-16 units
                let mut start: Option<usize> = None;
                let mut units = 0;
                let mut emit = |s: usize, e: usize, out: &mut Vec<Token>| {
                    out.push(Token {
                        term: text[s..e].to_string(),
                        pos,
                        start: s,
                        end: e,
                    });
                    pos += 1;
                };
                for (i, c) in text.char_indices() {
                    if is_letter(c) {
                        let s = *start.get_or_insert(i);
                        units += c.len_utf16();
                        // the token is cut once it has reached the limit (a pair may take it one over)
                        if units >= *max_len {
                            emit(s, i + c.len_utf8(), out);
                            start = None;
                            units = 0;
                        }
                    } else if let Some(s) = start.take() {
                        emit(s, i, out);
                        units = 0;
                    }
                }
                if let Some(s) = start {
                    emit(s, text.len(), out);
                }
            }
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
            // fraction slash
            '\u{2044}' => out.push('/'),
            'ة' => out.push('ه'),
            'ى' => out.push('ي'),
            c => match ascii_digit(c) {
                Some(d) => out.push(d),
                None => out.extend(c.to_lowercase()),
            },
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
            // (ASCII terms in place: the common case allocates nothing)
            Filter::Lowercase => toks
                .into_iter()
                .map(|mut t| {
                    if t.term.is_ascii() {
                        t.term.make_ascii_lowercase();
                    } else {
                        t.term = lower(&t.term);
                    }
                    t
                })
                .filter(|t| !t.term.is_empty())
                .collect(),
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
            Filter::CjkWidth => map(toks, &crate::kuromoji::cjk_width),
            Filter::CjkBigram => cjk_bigram(toks),
            Filter::KatakanaStem(minimum) => map(toks, &|s| crate::kuromoji::katakana_stem(s, *minimum)),
            Filter::KanaUppercase(katakana) => map(toks, &|s| crate::kuromoji::kana_uppercase(s, *katakana)),
            Filter::Dictionary(_) => toks,
            Filter::AsciiFolding => map(toks, &|s| fold_diacritics(s).nfc().collect()),
            Filter::Stop(words) => toks.into_iter().filter(|t| !words.contains(&t.term)).collect(),
            Filter::Porter => map(toks, &crate::stem::porter),
            // a stemmer may leave an empty term, and Lucene keeps it
            Filter::Snowball(lang) => toks
                .into_iter()
                .map(|mut t| {
                    t.term = crate::snowball::stem(*lang, &t.term);
                    t
                })
                .collect(),
            Filter::GermanNormalization => map(toks, &crate::stem::german_normalize),
            Filter::GermanLightStem => map(toks, &crate::stem::german_light),
            Filter::SpanishLightStem => map(toks, &crate::stem::spanish_light),
            Filter::FrenchLightStem => map(toks, &crate::langstem::french_light),
            Filter::ItalianLightStem => map(toks, &crate::langstem::italian_light),
            Filter::PortugueseLightStem => map(toks, &crate::langstem::portuguese_light),
            // a stemmer may leave an empty term, and Lucene keeps it
            Filter::Stem(f) => toks
                .into_iter()
                .map(|mut t| {
                    t.term = f(&t.term);
                    t
                })
                .collect(),
            Filter::Elision(articles) => map(toks, &|w| crate::langstem::elide(w, articles)),
            Filter::ArabicNormalization => map(toks, &crate::stem::arabic_normalize),
            Filter::ArabicStem => map(toks, &crate::stem::arabic_stem),
            Filter::HindiNormalization => map(toks, &crate::stem::hindi_normalize),
            Filter::HindiStem => map(toks, &crate::stem::hindi_stem),
            Filter::IndicNormalization => map(toks, &crate::langstem::indic_norm),
            Filter::DecimalDigit => map(toks, &|s| s.chars().map(|c| ascii_digit(c).unwrap_or(c)).collect()),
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
            Filter::Shingle(o) => shingles(o, toks),
            Filter::Synonyms(syn) => apply_synonyms(syn, toks),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ShingleOpts {
    pub min: usize,
    pub max: usize,
    pub unigrams: bool,
    pub unigrams_if_none: bool,
    pub sep: String,
    pub filler: String,
}

/// Lucene's `ShingleFilter`: at every position the token itself (if `unigrams`), then the shingles of
/// `min..=max` tokens starting there; a position left empty (a removed stop word) is the filler token.
fn shingles(o: &ShingleOpts, toks: Vec<Token>) -> Vec<Token> {
    // one slot per position, with fillers in the gaps
    let mut slots: Vec<Token> = Vec::with_capacity(toks.len());
    for t in toks {
        let from = slots.last().map_or(0, |l| l.pos + 1);
        {
            for p in from..t.pos {
                slots.push(Token {
                    term: o.filler.clone(),
                    pos: p,
                    start: t.start,
                    end: t.start,
                });
            }
        }
        if slots.last().is_some_and(|l| l.pos == t.pos) {
            // (stacked tokens: the first one takes part)
            continue;
        }
        slots.push(t);
    }
    let mut out = Vec::new();
    let mut any = false;
    for i in 0..slots.len() {
        if o.unigrams && slots[i].term != o.filler {
            out.push(slots[i].clone());
        }
        for n in o.min.max(2)..=o.max {
            if i + n > slots.len() {
                break;
            }
            let w = &slots[i..i + n];
            if w.iter().all(|t| t.term == o.filler) {
                continue;
            }
            any = true;
            out.push(Token {
                term: w.iter().map(|t| t.term.as_str()).collect::<Vec<_>>().join(&o.sep),
                pos: w[0].pos,
                start: w[0].start,
                end: w[n - 1].end,
            });
        }
    }
    if !any && !o.unigrams && o.unigrams_if_none {
        return slots.into_iter().filter(|t| t.term != o.filler).collect();
    }
    out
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

/// Whether a token is one Lucene's `CJKBigramFilter` cuts: Han, Hiragana, Katakana or Hangul.
fn cjk_token(t: &str) -> bool {
    !t.is_empty()
        && t.chars().all(|c| {
            is_ideo(c)
                || is_hiragana(c)
                || is_katakana(c)
                || ('\u{AC00}'..='\u{D7AF}').contains(&c)
                || ('\u{1100}'..='\u{11FF}').contains(&c)
                || ('\u{3130}'..='\u{318F}').contains(&c)
        })
}

/// Lucene's `CJKBigramFilter` (no unigrams): the characters of adjacent CJK tokens form overlapping bigrams;
/// a lone character stays a unigram. Positions follow the increments, as Lucene counts them.
fn cjk_bigram(toks: Vec<Token>) -> Vec<Token> {
    // (term, position increment, start, end)
    let mut out: Vec<(String, u32, usize, usize)> = Vec::new();
    let mut prev_pos: i64 = -1;
    let mut i = 0;
    while i < toks.len() {
        let inc = (toks[i].pos as i64 - prev_pos).max(0) as u32;
        if !cjk_token(&toks[i].term) {
            prev_pos = toks[i].pos as i64;
            out.push((toks[i].term.clone(), inc, toks[i].start, toks[i].end));
            i += 1;
            continue;
        }
        // a run of adjacent CJK tokens, as characters with their offsets
        let mut chars: Vec<(char, usize, usize)> = Vec::new();
        let mut j = i;
        while j < toks.len() && cjk_token(&toks[j].term) && (j == i || toks[j].start == toks[j - 1].end) {
            let t = &toks[j];
            let n = t.term.chars().count();
            let same_len = t.end - t.start == t.term.len();
            let mut at = t.start;
            for (k, c) in t.term.chars().enumerate() {
                // (offsets per character when the token covers its text as is; else the token's own)
                let (s, e) = if same_len {
                    (at, at + c.len_utf8())
                } else {
                    (
                        if k == 0 { t.start } else { t.end },
                        if k + 1 == n { t.end } else { t.start },
                    )
                };
                at += c.len_utf8();
                chars.push((c, s, e));
            }
            prev_pos = t.pos as i64;
            j += 1;
        }
        if chars.len() == 1 {
            out.push((chars[0].0.to_string(), inc, chars[0].1, chars[0].2));
        } else {
            for (k, w) in chars.windows(2).enumerate() {
                out.push((
                    format!("{}{}", w[0].0, w[1].0),
                    if k == 0 { inc } else { 1 },
                    w[0].1,
                    w[1].2,
                ));
            }
        }
        i = j;
    }
    let mut pos: i64 = -1;
    out.into_iter()
        .map(|(term, inc, start, end)| {
            pos += inc as i64;
            Token {
                term,
                pos: pos.max(0) as u32,
                start,
                end,
            }
        })
        .collect()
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
    use crate::snowball::Lang as A;
    Some(match name {
        "standard" | "default" => std_analyzer(name, vec![Filter::Lowercase]),
        "simple" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Letter { max_len: 255 },
            filters: vec![Filter::Lowercase],
            approximate: false,
        },
        // the `simple` analyzer followed by the English stop words
        "stop" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Letter { max_len: 255 },
            filters: vec![Filter::Lowercase, Filter::Stop(Arc::new(crate::stem::english_stop()))],
            approximate: false,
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
        "russian" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Russian),
                Filter::Snowball(A::Russian),
            ],
        ),
        "german" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::German),
                Filter::GermanNormalization,
                Filter::GermanLightStem,
            ],
        ),
        "spanish" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Spanish),
                Filter::SpanishLightStem,
            ],
        ),
        "danish" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Danish),
                Filter::Snowball(A::Danish),
            ],
        ),
        "finnish" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Finnish),
                Filter::Snowball(A::Finnish),
            ],
        ),
        "hungarian" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Hungarian),
                Filter::Snowball(A::Hungarian),
            ],
        ),
        "norwegian" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Norwegian),
                Filter::Snowball(A::Norwegian),
            ],
        ),
        "swedish" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Swedish),
                Filter::Snowball(A::Swedish),
            ],
        ),
        "romanian" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Romanian),
                Filter::Snowball(A::Romanian),
            ],
        ),
        "dutch" => std_analyzer(
            name,
            vec![Filter::Lowercase, stop_words(Language::Dutch), Filter::Stem(dutch_stem)],
        ),
        "greek" => std_analyzer(
            name,
            vec![
                Filter::Stem(greek_lowercase),
                stop_words(Language::Greek),
                Filter::Stem(crate::greekstem::greek_stem),
            ],
        ),
        "brazilian" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Brazilian),
                Filter::Stem(crate::brstem::brazilian_stem),
            ],
        ),
        "catalan" => std_analyzer(
            name,
            vec![
                elision("d l m n s t"),
                Filter::Lowercase,
                stop_words(Language::Catalan),
                Filter::Snowball(A::Catalan),
            ],
        ),
        "armenian" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Armenian),
                Filter::Snowball(A::Armenian),
            ],
        ),
        "basque" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Basque),
                Filter::Snowball(A::Basque),
            ],
        ),
        "estonian" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Estonian),
                Filter::Snowball(A::Estonian),
            ],
        ),
        "lithuanian" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Lithuanian),
                Filter::Snowball(A::Lithuanian),
            ],
        ),
        "serbian" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Serbian),
                Filter::Snowball(A::Serbian),
                Filter::Stem(serbian_normalize),
            ],
        ),
        "irish" => std_analyzer(
            name,
            vec![
                // the hyphenation prefixes `h`, `n`, `t` standing alone, in either case
                Filter::Stop(Arc::new(["h", "n", "t", "H", "N", "T"].map(String::from).into())),
                elision("d m b"),
                Filter::Stem(irish_lowercase),
                stop_words(Language::Irish),
                Filter::Snowball(A::Irish),
            ],
        ),
        "french" => std_analyzer(
            name,
            vec![
                elision(FRENCH_ARTICLES),
                Filter::Lowercase,
                stop_words(Language::French),
                Filter::FrenchLightStem,
            ],
        ),
        "italian" => std_analyzer(
            name,
            vec![
                elision(ITALIAN_ARTICLES),
                Filter::Lowercase,
                stop_words(Language::Italian),
                Filter::ItalianLightStem,
            ],
        ),
        "bulgarian" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Bulgarian),
                Filter::Stem(crate::langstem::bulgarian),
            ],
        ),
        "czech" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Czech),
                Filter::Stem(crate::langstem::czech),
            ],
        ),
        "latvian" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Latvian),
                Filter::Stem(crate::langstem::latvian),
            ],
        ),
        "indonesian" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Indonesian),
                Filter::Stem(crate::langstem::indonesian),
            ],
        ),
        "galician" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Galician),
                Filter::Stem(crate::langstem::galician),
            ],
        ),
        "sorani" => std_analyzer(
            name,
            vec![
                Filter::Stem(crate::langstem::sorani_norm),
                Filter::Lowercase,
                Filter::DecimalDigit,
                stop_words(Language::Sorani),
                Filter::Stem(crate::langstem::sorani),
            ],
        ),
        "persian" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::StandardZwnj,
            filters: vec![
                Filter::Lowercase,
                Filter::DecimalDigit,
                Filter::ArabicNormalization,
                Filter::Stem(crate::langstem::persian_norm),
                stop_words(Language::Persian),
                Filter::Stem(crate::langstem::persian),
            ],
            approximate: false,
        },
        "bengali" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                Filter::DecimalDigit,
                Filter::IndicNormalization,
                Filter::Stem(crate::langstem::bengali_norm),
                stop_words(Language::Bengali),
                Filter::Stem(crate::langstem::bengali),
            ],
        ),
        "portuguese" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                stop_words(Language::Portuguese),
                Filter::PortugueseLightStem,
            ],
        ),
        "turkish" => std_analyzer(
            name,
            vec![
                Filter::Apostrophe,
                Filter::TurkishLowercase,
                stop_words(Language::Turkish),
                Filter::Snowball(A::Turkish),
            ],
        ),
        "arabic" => std_analyzer(
            name,
            vec![
                Filter::Lowercase,
                Filter::DecimalDigit,
                stop_words(Language::Arabic),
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
                stop_words(Language::Hindi),
                Filter::HindiStem,
            ],
        ),
        // ES: icu_normalizer (char filter) + icu_tokenizer + icu_folding
        "icu_analyzer" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Icu { nfkc: true },
            filters: vec![Filter::IcuFolding],
            approximate: false,
        },
        // dictionary analyzers (Thai, Chinese, Japanese, Korean) are not reproduced: approximation
        "thai" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Thai,
            filters: vec![
                Filter::Lowercase,
                Filter::DecimalDigit,
                Filter::Stop(Arc::new(THAI_STOP.split_whitespace().map(String::from).collect())),
            ],
            approximate: false,
        },
        // HMMChineseTokenizer, Porter stemming of the Latin words, then the punctuation stop list
        "smartcn" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::SmartCn,
            filters: vec![
                Filter::Porter,
                Filter::Stop(Arc::new(SMARTCN_STOP.split(' ').map(String::from).collect())),
            ],
            approximate: false,
        },
        // JapaneseTokenizer (search mode) → base forms → part-of-speech stop tags → width → stop words →
        // katakana stemming → lowercase
        "kuromoji" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Kuromoji(crate::kuromoji::Options::analyzer()),
            filters: vec![
                Filter::CjkWidth,
                Filter::Stop(Arc::new(
                    crate::kuromoji::STOP_WORDS
                        .lines()
                        .map(str::trim)
                        .filter(|l| !l.is_empty() && !l.starts_with('#'))
                        .map(String::from)
                        .collect(),
                )),
                Filter::KatakanaStem(4),
                Filter::Lowercase,
            ],
            approximate: false,
        },
        "nori" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Nori(crate::nori::Options {
                stop: crate::nori::tag_mask(crate::nori::DEFAULT_STOP_TAGS).unwrap_or(0),
                reading: true,
                ..crate::nori::Options::TOKENIZER
            }),
            filters: vec![Filter::Lowercase],
            approximate: false,
        },
        "cjk" => std_analyzer(
            name,
            vec![
                Filter::CjkWidth,
                Filter::Lowercase,
                Filter::CjkBigram,
                stop_words(Language::Cjk),
            ],
        ),
        _ => return None,
    })
}

/// Stop "words" of the `smartcn` analyzer: punctuation (Lucene `cn/smart/stopwords.txt`).
const SMARTCN_STOP: &str = ", . ` - _ = ? ' | \" ( ) { } [ ] < > * # & ^ $ @ ! ~ : ; + / \\ 《 》 — － ， 。 、 ： ； ！ · ？ “ ” ） （ 【 】 ［ ］ ● \u{3000}";

/// Stop words of the `thai` analyzer (Lucene `th/stopwords.txt`).
const THAI_STOP: &str = "ไว้ ไม่ ไป ได้ ให้ ใน โดย แห่ง แล้ว และ แรก แบบ แต่ เอง เห็น เลย เริ่ม เรา เมื่อ เพื่อ เพราะ เป็นการ เป็น เปิดเผย เปิด เนื่องจาก เดียวกัน เดียว เช่น เฉพาะ เคย เข้า เขา อีก อาจ อะไร ออก อย่าง อยู่ อยาก หาก หลาย หลังจาก หลัง หรือ หนึ่ง ส่วน ส่ง สุด สําหรับ ว่า วัน ลง ร่วม ราย รับ ระหว่าง รวม ยัง มี มาก มา พร้อม พบ ผ่าน ผล บาง น่า นี้ นํา นั้น นัก นอกจาก ทุก ที่สุด ที่ ทําให้ ทํา ทาง ทั้งนี้ ทั้ง ถ้า ถูก ถึง ต้อง ต่างๆ ต่าง ต่อ ตาม ตั้งแต่ ตั้ง ด้าน ด้วย ดัง ซึ่ง ช่วง จึง จาก จัด จะ คือ ความ ครั้ง คง ขึ้น ของ ขอ ขณะ ก่อน ก็ การ กับ กัน กว่า กล่าว";

/// A list of strings from a setting given as an array (or absent).
fn string_list(d: &J, name: &str) -> Option<Vec<String>> {
    d.get(name)
        .and_then(|x| x.as_array())
        .map(|a| a.iter().filter_map(|s| s.as_str().map(String::from)).collect())
}

/// A token filter given by name (one defined in the index settings, or a type used with its defaults) or as
/// an inline definition.
fn parse_filter(spec: &J, defs: &J) -> EsResult<Vec<Filter>> {
    let empty = J::Object(Default::default());
    let (t, d) = match spec {
        J::String(name) => match defs.get(name) {
            Some(d) => (d.get("type").and_then(|x| x.as_str()).unwrap_or(""), d),
            None => (name.as_str(), &empty),
        },
        J::Object(_) => (spec.get("type").and_then(|x| x.as_str()).unwrap_or(""), spec),
        _ => return Err(EsError::illegal("a token filter is a name or a definition")),
    };
    Ok(match t {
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
        "shingle" => {
            let int = |k: &str, def: usize| -> EsResult<usize> {
                match d.get(k) {
                    None | Some(J::Null) => Ok(def),
                    Some(J::Number(n)) if n.as_u64().is_some() => Ok(n.as_u64().unwrap_or(0) as usize),
                    Some(J::String(s)) => s
                        .trim()
                        .parse()
                        .map_err(|_| EsError::illegal(format!("Failed to parse value [{s}] for setting [{k}]"))),
                    Some(other) => Err(EsError::illegal(format!(
                        "Failed to parse value [{other}] for setting [{k}]"
                    ))),
                }
            };
            let flag = |k: &str, def: bool| match d.get(k) {
                Some(J::Bool(b)) => *b,
                Some(J::String(s)) => s == "true",
                _ => def,
            };
            let (min, max) = (int("min_shingle_size", 2)?, int("max_shingle_size", 2)?);
            let unigrams = flag("output_unigrams", true);
            if max < 2 {
                return Err(EsError::illegal("Max shingle size must be >= 2"));
            }
            if min < 2 {
                return Err(EsError::illegal("Min shingle size must be >= 2"));
            }
            if min > max {
                return Err(EsError::illegal("Min shingle size must be <= max shingle size"));
            }
            let diff = max - min + usize::from(unigrams);
            if diff > 3 {
                return Err(EsError::illegal(format!(
                    "In Shingle TokenFilter the difference between max_shingle_size and min_shingle_size (and +1 if outputting unigrams) must be less than or equal to: [3] but was [{diff}]. This limit can be set by changing the [index.max_shingle_diff] index level setting."
                )));
            }
            let text = |k: &str, def: &str| d.get(k).and_then(|x| x.as_str()).unwrap_or(def).to_string();
            vec![Filter::Shingle(Arc::new(ShingleOpts {
                min,
                max,
                unigrams,
                unigrams_if_none: flag("output_unigrams_if_no_shingles", false),
                sep: text("token_separator", " "),
                filler: text("filler_token", "_"),
            }))]
        }
        "lowercase" => vec![Filter::Lowercase],
        "stemmer" => {
            let language = d
                .get("language")
                .or_else(|| d.get("name"))
                .and_then(|x| x.as_str())
                .unwrap_or("english");
            vec![match stemmer_filter(language) {
                Some(f) => f,
                None if ES_STEMMERS.contains(&language) => {
                    return Err(EsError::unsupported(format!("stemmer language [{language}]")))
                }
                None => return Err(invalid_stemmer(language)),
            }]
        }
        "snowball" => {
            let language = d.get("language").and_then(|x| x.as_str()).unwrap_or("English");
            let lang = match language {
                "Porter" => Some(crate::snowball::Lang::Porter),
                "English" => Some(crate::snowball::Lang::English),
                "German2" => Some(crate::snowball::Lang::German),
                other => match stemmer_filter(&other.to_lowercase()) {
                    Some(Filter::Snowball(l)) => Some(l),
                    _ => None,
                },
            };
            vec![Filter::Snowball(lang.ok_or_else(|| invalid_stemmer(language))?)]
        }
        "stop" => {
            // a list of words, or the name of a predefined list (the English one by default)
            let named = |name: &str| -> EsResult<std::collections::HashSet<String>> {
                match name {
                    "_english_" => Ok(crate::stem::english_stop()),
                    "_none_" => Ok(Default::default()),
                    other => Err(EsError::unsupported(format!("stop word list [{other}]"))),
                }
            };
            let words = match d.get("stopwords") {
                None | Some(J::Null) => named("_english_")?,
                Some(J::String(name)) => named(name)?,
                Some(_) => {
                    let mut words = std::collections::HashSet::new();
                    for w in string_list(d, "stopwords").unwrap_or_default() {
                        if w.starts_with('_') && w.ends_with('_') && w.len() > 2 {
                            words.extend(named(&w)?);
                        } else {
                            words.insert(w);
                        }
                    }
                    words
                }
            };
            vec![Filter::Stop(Arc::new(words))]
        }
        "icu_folding" => vec![Filter::IcuFolding],
        "icu_normalizer" => vec![Filter::IcuNormalizer],
        "asciifolding" => vec![Filter::AsciiFolding],
        "porter_stem" => vec![Filter::Porter],
        "decimal_digit" => vec![Filter::DecimalDigit],
        "cjk_width" => vec![Filter::CjkWidth],
        "cjk_bigram" => {
            if d.as_object().is_some_and(|o| o.keys().any(|k| k != "type")) {
                return Err(EsError::unsupported("options of the [cjk_bigram] token filter"));
            }
            vec![Filter::CjkBigram]
        }
        "elision" => {
            if d.get("articles_case").and_then(|x| x.as_bool()) == Some(true) || d.get("articles_path").is_some() {
                return Err(EsError::unsupported(
                    "[articles_case] / [articles_path] of the [elision] token filter",
                ));
            }
            match d.get("articles").and_then(|x| x.as_array()) {
                Some(a) => vec![Filter::Elision(Arc::new(
                    a.iter().filter_map(|x| x.as_str().map(|s| s.to_lowercase())).collect(),
                ))],
                None => vec![elision(FRENCH_ARTICLES)],
            }
        }
        "kuromoji_baseform" => vec![Filter::Dictionary(DictionaryStep::JapaneseBaseForm)],
        "kuromoji_part_of_speech" => vec![Filter::Dictionary(DictionaryStep::JapaneseStopTags(string_list(
            d, "stoptags",
        )))],
        "kuromoji_stemmer" => vec![Filter::KatakanaStem(
            d.get("minimum_length").and_then(|x| x.as_u64()).unwrap_or(4) as usize,
        )],
        "ja_stop" => vec![Filter::Stop(Arc::new(match string_list(d, "stopwords") {
            Some(words) if !words.iter().any(|w| w == "_japanese_") => words.into_iter().collect(),
            listed => listed
                .unwrap_or_default()
                .into_iter()
                .filter(|w| w != "_japanese_")
                .chain(japanese_stop_words())
                .collect(),
        }))],
        "hiragana_uppercase" => vec![Filter::KanaUppercase(false)],
        "katakana_uppercase" => vec![Filter::KanaUppercase(true)],
        "nori_part_of_speech" => {
            let tags = string_list(d, "stoptags");
            let mask = match &tags {
                Some(tags) => crate::nori::tag_mask(tags.iter().map(String::as_str)),
                None => crate::nori::tag_mask(crate::nori::DEFAULT_STOP_TAGS),
            };
            let mask = mask.ok_or_else(|| EsError::illegal("unknown part of speech tag in [stoptags]"))?;
            vec![Filter::Dictionary(DictionaryStep::KoreanStopTags(mask))]
        }
        "nori_readingform" => vec![Filter::Dictionary(DictionaryStep::KoreanReading)],
        "smartcn_stop" => vec![Filter::Stop(Arc::new(match string_list(d, "stopwords") {
            Some(words) if !words.iter().any(|w| w == "_smartcn_") => words.into_iter().collect(),
            listed => listed
                .unwrap_or_default()
                .into_iter()
                .filter(|w| w != "_smartcn_")
                .chain(SMARTCN_STOP.split_whitespace().map(String::from))
                .collect(),
        }))],
        other => return Err(EsError::unsupported(format!("token filter [{other}]"))),
    })
}

/// The stop words of the `kuromoji` analyzer and of `ja_stop`.
fn japanese_stop_words() -> impl Iterator<Item = String> {
    crate::kuromoji::STOP_WORDS
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .map(String::from)
}

/// Moves the filters that read dictionary attributes into the tokenizer that provides them.
fn fold_dictionary_steps(tokenizer: &mut Tokenizer, filters: Vec<Filter>) -> Vec<Filter> {
    let mut rest = Vec::with_capacity(filters.len());
    for f in filters {
        match (f, &mut *tokenizer) {
            (Filter::Dictionary(DictionaryStep::JapaneseBaseForm), Tokenizer::Kuromoji(o)) => o.base_form = true,
            (Filter::Dictionary(DictionaryStep::JapaneseStopTags(tags)), Tokenizer::Kuromoji(o)) => {
                o.stop = Some(crate::kuromoji::stop_tags(tags.as_deref()))
            }
            (Filter::Dictionary(DictionaryStep::KoreanStopTags(mask)), Tokenizer::Nori(o)) => o.stop |= mask,
            (Filter::Dictionary(DictionaryStep::KoreanReading), Tokenizer::Nori(o)) => o.reading = true,
            (Filter::Dictionary(_), _) => {}
            (other, _) => rest.push(other),
        }
    }
    rest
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

/// Settings this server does not implement must not be silently ignored.
fn reject_settings(d: &J, what: &str, names: &[&str]) -> EsResult<()> {
    match names.iter().find(|n| d.get(**n).is_some_and(|v| !v.is_null())) {
        Some(n) => Err(EsError::unsupported(format!("setting [{n}] of {what}"))),
        None => Ok(()),
    }
}

fn flag(d: &J, name: &str, default: bool) -> bool {
    match d.get(name) {
        Some(J::Bool(b)) => *b,
        Some(J::String(s)) => s == "true",
        _ => default,
    }
}

/// A tokenizer given by name (one defined in the index settings, or a type used with its defaults) or as an
/// inline definition.
fn parse_tokenizer(spec: &J, defs: &J) -> EsResult<Tokenizer> {
    let empty = J::Object(Default::default());
    let (t, d) = match spec {
        J::String(name) => match defs.get(name) {
            Some(d) => (d.get("type").and_then(|x| x.as_str()).unwrap_or(""), d),
            None => (name.as_str(), &empty),
        },
        J::Object(_) => (spec.get("type").and_then(|x| x.as_str()).unwrap_or(""), spec),
        _ => return Err(EsError::illegal("a tokenizer is a name or a definition")),
    };
    Ok(match t {
        "edge_ngram" | "edgeNGram" => Tokenizer::EdgeNgram {
            min: gram_bounds(d)?.0,
            max: gram_bounds(d)?.1,
            classes: string_list(d, "token_chars").unwrap_or_default(),
        },
        "standard" => Tokenizer::Standard {
            max_len: match d
                .get("max_token_length")
                .filter(|x| !x.is_null())
                .map(|x| x.as_i64().or_else(|| x.as_str()?.trim().parse().ok()))
            {
                None => 255,
                Some(Some(n)) if (1..=1_048_576).contains(&n) => n as usize,
                Some(Some(n)) if n > 0 => {
                    return Err(EsError::illegal(format!(
                        "maxTokenLength may not exceed 1048576, got {n}"
                    )))
                }
                Some(Some(n)) => {
                    return Err(EsError::illegal(format!(
                        "maxTokenLength must be greater than 0, got {n}"
                    )))
                }
                Some(None) => return Err(EsError::illegal("Failed to parse value for setting [max_token_length]")),
            },
        },
        "keyword" => Tokenizer::Keyword,
        "whitespace" => Tokenizer::Whitespace,
        "letter" => Tokenizer::Letter { max_len: 255 },
        "icu_tokenizer" => Tokenizer::Icu { nfkc: false },
        "thai" => Tokenizer::Thai,
        "smartcn_tokenizer" => Tokenizer::SmartCn,
        "kuromoji_tokenizer" => {
            reject_settings(
                d,
                "kuromoji_tokenizer",
                &["user_dictionary", "nbest_cost", "nbest_examples"],
            )?;
            let user = match string_list(d, "user_dictionary_rules") {
                Some(rules) => Some(std::sync::Arc::new(crate::kuromoji::UserDict::parse(&rules).map_err(
                    |e| {
                        // (ES checks duplicates itself; Lucene's parse errors are runtime ones)
                        if e.starts_with("Found duplicate") {
                            EsError::illegal(e)
                        } else {
                            EsError::new(500, "runtime_exception", e)
                        }
                    },
                )?)),
                None => None,
            };
            let mode = match d.get("mode").and_then(|x| x.as_str()).unwrap_or("search") {
                "normal" => crate::kuromoji::Mode::Normal,
                "search" => crate::kuromoji::Mode::Search,
                "extended" => crate::kuromoji::Mode::Extended,
                other => return Err(EsError::illegal(format!("unknown kuromoji mode [{other}]"))),
            };
            Tokenizer::Kuromoji(crate::kuromoji::Options {
                mode,
                discard_punctuation: flag(d, "discard_punctuation", true),
                discard_compound: flag(d, "discard_compound_token", false),
                user,
                ..crate::kuromoji::Options::tokenizer()
            })
        }
        "nori_tokenizer" => {
            reject_settings(d, "nori_tokenizer", &["user_dictionary"])?;
            let user = match string_list(d, "user_dictionary_rules") {
                Some(rules) => Some(std::sync::Arc::new(
                    crate::nori::UserDict::parse(&rules).map_err(EsError::illegal)?,
                )),
                None => None,
            };
            let mode = match d.get("decompound_mode").and_then(|x| x.as_str()).unwrap_or("discard") {
                "none" => crate::nori::Decompound::None,
                "discard" => crate::nori::Decompound::Discard,
                "mixed" => crate::nori::Decompound::Mixed,
                other => return Err(EsError::illegal(format!("unknown decompound_mode [{other}]"))),
            };
            Tokenizer::Nori(crate::nori::Options {
                mode,
                discard_punctuation: flag(d, "discard_punctuation", true),
                user,
                ..crate::nori::Options::TOKENIZER
            })
        }
        other => return Err(EsError::unsupported(format!("tokenizer [{other}]"))),
    })
}

const FRENCH_ARTICLES: &str = "l m t qu n s j d c jusqu quoiqu lorsqu puisqu";
const ITALIAN_ARTICLES: &str = "c l all dall dell nell sull coll pell gl agl dagl degl negl sugl un m t s v d";

/// The `stemmer` languages Elasticsearch knows; those missing from `stemmer_filter` are refused as unsupported.
const ES_STEMMERS: [&str; 22] = [
    "dutch_kp",
    "kp",
    "lovins",
    "light_english",
    "minimal_english",
    "light_finnish",
    "minimal_french",
    "minimal_galician",
    "minimal_german",
    "light_hungarian",
    "light_norwegian",
    "minimal_norwegian",
    "light_nynorsk",
    "minimal_nynorsk",
    "minimal_portuguese",
    "portuguese_rslp",
    "light_russian",
    "spanish_plural",
    "light_swedish",
    "kstem",
    "minimal_arabic",
    "english_minimal",
];

/// Elasticsearch's error for a stemmer it has no class for: it looks for the Snowball class of that name.
fn invalid_stemmer(language: &str) -> EsError {
    let mut cap = language.chars();
    let class: String = cap
        .next()
        .map(|c| c.to_uppercase().chain(cap).collect())
        .unwrap_or_default();
    let mut e = EsError::illegal(format!("Invalid stemmer class specified: {class}"));
    e.extra.push((
        "caused_by".into(),
        serde_json::json!({"type": "class_not_found_exception", "reason": format!("org.tartarus.snowball.ext.{class}Stemmer")}),
    ));
    e
}

/// The filter of a `stemmer` token filter's `language`, as Elasticsearch's `StemmerTokenFilterFactory` picks it.
fn stemmer_filter(language: &str) -> Option<Filter> {
    use crate::snowball::Lang as A;
    Some(match language {
        "english" | "porter" => Filter::Porter,
        "porter2" => Filter::Snowball(A::English),
        "possessive_english" => Filter::EnglishPossessive,
        "arabic" => Filter::ArabicStem,
        "german2" => Filter::Snowball(A::German),
        "armenian" => Filter::Snowball(A::Armenian),
        "basque" => Filter::Snowball(A::Basque),
        "bengali" => Filter::Stem(crate::langstem::bengali),
        "brazilian" => Filter::Stem(crate::brstem::brazilian_stem),
        "bulgarian" => Filter::Stem(crate::langstem::bulgarian),
        "catalan" => Filter::Snowball(A::Catalan),
        "czech" => Filter::Stem(crate::langstem::czech),
        "danish" => Filter::Snowball(A::Danish),
        "dutch" => Filter::Snowball(A::Dutch),
        "estonian" => Filter::Snowball(A::Estonian),
        "finnish" => Filter::Snowball(A::Finnish),
        "french" => Filter::Snowball(A::French),
        "light_french" => Filter::FrenchLightStem,
        "galician" => Filter::Stem(crate::langstem::galician),
        "german" => Filter::Snowball(A::German),
        "light_german" => Filter::GermanLightStem,
        "greek" => Filter::Stem(crate::greekstem::greek_stem),
        "hindi" => Filter::HindiStem,
        "hungarian" => Filter::Snowball(A::Hungarian),
        "indonesian" => Filter::Stem(crate::langstem::indonesian),
        "irish" => Filter::Snowball(A::Irish),
        "italian" => Filter::Snowball(A::Italian),
        "light_italian" => Filter::ItalianLightStem,
        "latvian" => Filter::Stem(crate::langstem::latvian),
        "lithuanian" => Filter::Snowball(A::Lithuanian),
        "norwegian" => Filter::Snowball(A::Norwegian),
        "persian" => Filter::Stem(crate::langstem::persian),
        "portuguese" => Filter::Snowball(A::Portuguese),
        "light_portuguese" => Filter::PortugueseLightStem,
        "romanian" => Filter::Snowball(A::Romanian),
        "russian" => Filter::Snowball(A::Russian),
        "serbian" => Filter::Snowball(A::Serbian),
        "sorani" => Filter::Stem(crate::langstem::sorani),
        "spanish" => Filter::Snowball(A::Spanish),
        "light_spanish" => Filter::SpanishLightStem,
        "swedish" => Filter::Snowball(A::Swedish),
        "turkish" => Filter::Snowball(A::Turkish),
        _ => return None,
    })
}

/// The `dutch` analyzer's stemming: Lucene's `DutchAnalyzer` puts a `StemmerOverrideFilter` with four words
/// before the Snowball stemmer.
fn dutch_stem(w: &str) -> String {
    match w {
        "fiets" | "bromfiets" => w.to_string(),
        "ei" => "eier".into(),
        "kind" => "kinder".into(),
        _ => crate::snowball::stem(crate::snowball::Lang::Dutch, w),
    }
}

/// Lucene's `IrishLowerCaseFilter`: `n` or `t` before an upper-case vowel gets a hyphen (`nAthair` → `n-athair`),
/// then every character is lower-cased on its own.
fn irish_lowercase(w: &str) -> String {
    let chars: Vec<char> = w.chars().collect();
    let mut out = String::with_capacity(w.len() + 1);
    let mut start = 0;
    if chars.len() > 1
        && matches!(chars[0], 'n' | 't')
        && matches!(chars[1], 'A' | 'E' | 'I' | 'O' | 'U' | 'Á' | 'É' | 'Í' | 'Ó' | 'Ú')
    {
        out.push(chars[0]);
        out.push('-');
        start = 1;
    }
    for c in &chars[start..] {
        out.push(java_lower(*c));
    }
    out
}

/// `Character.toLowerCase` of one code point: the simple mapping, one character to one.
fn java_lower(c: char) -> char {
    let mut l = c.to_lowercase();
    match (l.next(), l.next()) {
        (Some(x), None) => x,
        _ if c == '\u{130}' => 'i',
        _ => c,
    }
}

/// Lucene's `GreekLowerCaseFilter`: one sigma, no tonos or dialytika.
fn greek_lowercase(w: &str) -> String {
    w.chars()
        .map(|c| match c {
            '\u{3C2}' => '\u{3C3}',
            '\u{386}' | '\u{3AC}' => '\u{3B1}',
            '\u{388}' | '\u{3AD}' => '\u{3B5}',
            '\u{389}' | '\u{3AE}' => '\u{3B7}',
            '\u{38A}' | '\u{3AA}' | '\u{3AF}' | '\u{3CA}' | '\u{390}' => '\u{3B9}',
            '\u{38E}' | '\u{3AB}' | '\u{3CD}' | '\u{3CB}' | '\u{3B0}' => '\u{3C5}',
            '\u{38C}' | '\u{3CC}' => '\u{3BF}',
            '\u{38F}' | '\u{3CE}' => '\u{3C9}',
            '\u{3A2}' => '\u{3C2}',
            c => java_lower(c),
        })
        .collect()
}

/// Lucene's `SerbianNormalizationFilter`: Cyrillic and Latin Serbian written in plain Latin letters.
fn serbian_normalize(w: &str) -> String {
    let mut out = String::with_capacity(w.len());
    for c in w.chars() {
        match c {
            'а' => out.push('a'),
            'б' => out.push('b'),
            'в' => out.push('v'),
            'г' => out.push('g'),
            'д' => out.push('d'),
            'ђ' | 'đ' => out.push_str("dj"),
            'е' => out.push('e'),
            'ж' | 'з' | 'ž' => out.push('z'),
            'и' => out.push('i'),
            'ј' => out.push('j'),
            'к' => out.push('k'),
            'л' => out.push('l'),
            'љ' => out.push_str("lj"),
            'м' => out.push('m'),
            'н' => out.push('n'),
            'њ' => out.push_str("nj"),
            'о' => out.push('o'),
            'п' => out.push('p'),
            'р' => out.push('r'),
            'с' => out.push('s'),
            'т' => out.push('t'),
            'ћ' | 'ц' | 'ч' | 'č' | 'ć' => out.push('c'),
            'у' => out.push('u'),
            'ф' => out.push('f'),
            'х' => out.push('h'),
            'џ' => out.push_str("dz"),
            'ш' | 'š' => out.push('s'),
            c => out.push(c),
        }
    }
    out
}

fn elision(articles: &str) -> Filter {
    Filter::Elision(Arc::new(articles.split_whitespace().map(String::from).collect()))
}

/// A language whose default stop words are a list of Lucene's (`data/stopwords`).
#[derive(Clone, Copy)]
#[allow(dead_code)] // (languages whose analyzers are still to come)
enum Language {
    Russian,
    German,
    Spanish,
    Turkish,
    Arabic,
    Hindi,
    Danish,
    Dutch,
    Finnish,
    French,
    Hungarian,
    Italian,
    Norwegian,
    Portuguese,
    Swedish,
    Irish,
    Romanian,
    Greek,
    Bulgarian,
    Czech,
    Latvian,
    Indonesian,
    Persian,
    Sorani,
    Galician,
    Bengali,
    Catalan,
    Basque,
    Armenian,
    Estonian,
    Cjk,
    Brazilian,
    Lithuanian,
    Serbian,
}

/// The stop filter of a language analyzer with the language's default list.
fn stop_words(language: Language) -> Filter {
    // the Snowball lists hold several words on a line and comments after `|`; the others one word on a line
    // and comment lines that start with `#`
    let (list, snowball) = match language {
        Language::Russian => (include_str!("../data/stopwords/russian.txt"), true),
        Language::German => (include_str!("../data/stopwords/german.txt"), true),
        Language::Spanish => (include_str!("../data/stopwords/spanish.txt"), true),
        Language::Turkish => (include_str!("../data/stopwords/turkish.txt"), false),
        Language::Arabic => (include_str!("../data/stopwords/arabic.txt"), false),
        Language::Hindi => (include_str!("../data/stopwords/hindi.txt"), false),
        Language::Danish => (include_str!("../data/stopwords/danish.txt"), true),
        Language::Dutch => (include_str!("../data/stopwords/dutch.txt"), true),
        Language::Finnish => (include_str!("../data/stopwords/finnish.txt"), true),
        Language::French => (include_str!("../data/stopwords/french.txt"), true),
        Language::Hungarian => (include_str!("../data/stopwords/hungarian.txt"), true),
        Language::Italian => (include_str!("../data/stopwords/italian.txt"), true),
        Language::Norwegian => (include_str!("../data/stopwords/norwegian.txt"), true),
        Language::Portuguese => (include_str!("../data/stopwords/portuguese.txt"), true),
        Language::Swedish => (include_str!("../data/stopwords/swedish.txt"), true),
        Language::Irish => (include_str!("../data/stopwords/irish.txt"), true),
        Language::Romanian => (include_str!("../data/stopwords/romanian.txt"), false),
        Language::Greek => (include_str!("../data/stopwords/greek.txt"), false),
        Language::Bulgarian => (include_str!("../data/stopwords/bulgarian.txt"), false),
        Language::Czech => (include_str!("../data/stopwords/czech.txt"), false),
        Language::Latvian => (include_str!("../data/stopwords/latvian.txt"), false),
        Language::Indonesian => (include_str!("../data/stopwords/indonesian.txt"), false),
        Language::Persian => (include_str!("../data/stopwords/persian.txt"), false),
        Language::Sorani => (include_str!("../data/stopwords/sorani.txt"), false),
        Language::Galician => (include_str!("../data/stopwords/galician.txt"), false),
        Language::Bengali => (include_str!("../data/stopwords/bengali.txt"), false),
        Language::Catalan => (include_str!("../data/stopwords/catalan.txt"), false),
        Language::Basque => (include_str!("../data/stopwords/basque.txt"), false),
        Language::Armenian => (include_str!("../data/stopwords/armenian.txt"), false),
        Language::Estonian => (include_str!("../data/stopwords/estonian.txt"), false),
        Language::Cjk => (include_str!("../data/stopwords/cjk.txt"), false),
        Language::Brazilian => (include_str!("../data/stopwords/brazilian.txt"), false),
        Language::Lithuanian => (include_str!("../data/stopwords/lithuanian.txt"), false),
        Language::Serbian => (include_str!("../data/stopwords/serbian.txt"), false),
    };
    let words = list
        .lines()
        .filter(|line| snowball || !line.starts_with('#'))
        .map(|line| {
            if snowball {
                line.split('|').next().unwrap_or("")
            } else {
                line
            }
        })
        .flat_map(str::split_whitespace)
        .map(String::from)
        .collect();
    Filter::Stop(Arc::new(words))
}

/// A built-in analyzer, built once: building one is not free (stop word sets, filter chains), and queries ask
/// for the analyzer of a field every time they run.
pub fn shared(name: &str) -> Option<Arc<Analyzer>> {
    static BUILT: std::sync::LazyLock<std::sync::RwLock<HashMap<String, Arc<Analyzer>>>> =
        std::sync::LazyLock::new(Default::default);
    if let Some(a) = BUILT.read().unwrap_or_else(|e| e.into_inner()).get(name) {
        return Some(a.clone());
    }
    let built = Arc::new(builtin(name)?);
    let mut all = BUILT.write().unwrap_or_else(|e| e.into_inner());
    Some(all.entry(name.to_string()).or_insert(built).clone())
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
                    let standard = J::String("standard".into());
                    let mut tok = parse_tokenizer(d.get("tokenizer").unwrap_or(&standard), tok_defs)?;
                    let mut filters = Vec::new();
                    for f in d.get("filter").and_then(|x| x.as_array()).into_iter().flatten() {
                        filters.extend(parse_filter(f, filt_defs)?);
                    }
                    let filters = fold_dictionary_steps(&mut tok, filters);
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
        shared(name).ok_or_else(|| EsError::illegal(format!("failed to find analyzer [{name}]")))
    }
}

/// Word-like segments of a run of Chinese / Japanese or Southeast Asian text, cut by the ICU dictionaries
/// (the same data the ICU tokenizer of Elasticsearch uses): byte ranges relative to `run`.
pub fn dictionary_words(run: &str) -> Vec<(usize, usize)> {
    use icu_segmenter::options::WordBreakInvariantOptions;
    use icu_segmenter::WordSegmenter;
    static SEGMENTER: std::sync::LazyLock<icu_segmenter::WordSegmenterBorrowed<'static>> =
        std::sync::LazyLock::new(|| WordSegmenter::new_dictionary(WordBreakInvariantOptions::default()));
    let mut out = Vec::new();
    let mut prev = 0usize;
    let mut it = SEGMENTER.segment_str(run);
    while let Some(b) = it.next() {
        if b > prev && it.word_type().is_word_like() {
            out.push((prev, b));
        }
        prev = b;
    }
    out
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
        assert!(parse_tokenizer(&serde_json::json!("t"), &defs).is_err());
    }

    /// Filters that read dictionary attributes become options of the tokenizer that provides them; after
    /// another tokenizer they do nothing.
    #[test]
    fn dictionary_filters_fold_into_their_tokenizer() {
        let settings = serde_json::json!({
            "tokenizer": {"ko": {"type": "nori_tokenizer", "decompound_mode": "none"}},
            "filter": {"pos": {"type": "nori_part_of_speech", "stoptags": ["JKB"]}},
            "analyzer": {
                "korean": {"tokenizer": "ko", "filter": ["pos", "nori_readingform", "lowercase"]},
                "japanese": {"tokenizer": "kuromoji_tokenizer", "filter": ["kuromoji_baseform", {"type": "kuromoji_stemmer", "minimum_length": 3}]},
                "plain": {"tokenizer": "standard", "filter": ["nori_readingform", "kuromoji_baseform"]},
            }
        });
        let reg = Registry::from_settings(&settings).unwrap();
        let korean = reg.get("korean").unwrap();
        match &korean.tokenizer {
            Tokenizer::Nori(o) => {
                assert_eq!(o.mode, crate::nori::Decompound::None);
                assert_eq!(Some(o.stop), crate::nori::tag_mask(["JKB"]));
                assert!(o.reading);
            }
            other => panic!("{other:?}"),
        }
        assert!(matches!(korean.filters.as_slice(), [Filter::Lowercase]));
        let japanese = reg.get("japanese").unwrap();
        assert!(matches!(&japanese.tokenizer, Tokenizer::Kuromoji(o) if o.base_form && o.stop.is_none()));
        assert!(matches!(japanese.filters.as_slice(), [Filter::KatakanaStem(3)]));
        assert_eq!(
            japanese.terms("サーバーに行きました"),
            vec!["サーバ", "に", "行く", "ます", "た"]
        );
        assert!(reg.get("plain").unwrap().filters.is_empty());
        // options that are not implemented are refused, not ignored
        let bad = serde_json::json!({"analyzer": {"a": {"tokenizer": {"type": "nori_tokenizer", "user_dictionary": "x.txt"}}}});
        assert!(Registry::from_settings(&bad).is_err());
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
