//! Text analysis: tokenizers and filters that reproduce Lucene/Elasticsearch behavior where possible
//! without dictionaries. Analyzers are built from the built-in ones and from the index's `index.analysis`.
use crate::analysis_files::Files;
use crate::charfilter::CharFilter;
use crate::error::{EsError, EsResult};
use crate::tokengraph::{Decompounder, SynonymMap, WordDelimiter};
use rdb_common::sync::Arc;
use serde_json::Value as J;
use std::collections::HashMap;
use unicode_normalization::UnicodeNormalization;
use unicode_segmentation::UnicodeSegmentation;

#[derive(Clone, Debug, PartialEq)]
pub struct Token {
    pub term: String,
    pub pos: u32,
    /// Byte offsets in the source text (for highlighting).
    pub start: u32,
    pub end: u32,
    /// Position length: the token ends where the tokens of position `pos + len` start (1 but in a graph).
    pub len: u16,
    pub kind: Kind,
    /// Stemmers leave the term as it is.
    pub keyword: bool,
    /// Of the last token of a text: how many positions after it a filter emptied (`u8::MAX`: that many or more).
    pub after: u8,
    /// What a dictionary tokenizer says of the word, when a filter of the chain asks for it.
    pub attr: Option<Box<DictAttr>>,
}

thread_local! {
    /// Bytes the analysis under way on this thread may still make (see [`within`]).
    static LEFT: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
    /// Steps (bytes compared or hashed, places looked at) it may still take.
    static STEPS: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
    /// Bytes made since the memory of the process was looked at.
    static UNSEEN: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Bytes the text at hand has made so far, as [`look`] saw them.
    static SO_FAR: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Bytes one filter of the analysis under way may have in its hands: see [`next_pass`].
    static PASS: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
    /// See [`alone`].
    static TURN: std::cell::RefCell<Turn> = const { std::cell::RefCell::new(Turn::Free) };
}

/// Analysis of texts that no error may end (see [`alone`]): how many looks at the memory it has had, or its turn.
enum Turn {
    Free,
    Asked(usize),
    Taken {
        _turn: rdb_common::sync::MutexGuard<'static, ()>,
    },
}

/// What [`charge`] unwinds with.
struct TooMuch;

/// Takes `n` off what is left; ends the analysis when there is less.
#[inline]
fn take(of: &'static std::thread::LocalKey<std::cell::Cell<usize>>, n: usize) {
    of.with(|l| {
        let left = l.get();
        if left == usize::MAX {
            return;
        }
        if n > left {
            // (unwinds without the panic hook, up to `within`)
            std::panic::resume_unwind(Box::new(TooMuch));
        }
        l.set(left - n);
    })
}

/// Counts `bytes` a tokenizer or filter is about to make, its working memory included; ends the analysis when
/// [`within`] set a limit and it is reached. To be called BEFORE the memory is taken: one piece may be larger than all
/// there is.
#[inline]
pub(crate) fn charge(bytes: usize) {
    const LOOK: usize = 1 << 20;
    // (every analysis is counted, also one that is not expected to grow: that is only an estimate)
    UNSEEN.with(|u| {
        let n = u.get().saturating_add(bytes);
        u.set(if n < LOOK { n } else { 0 });
        if n >= LOOK {
            look(bytes);
        }
    });
    take(&LEFT, bytes)
}

/// Another megabyte was made: the request ends when memory is short. Work that must not end waits for its turn
/// instead once a single text has made much.
#[cold]
fn look(bytes: usize) {
    // (as many megabytes as leave room for a dozen texts side by side)
    let many = (crate::memgov::GOV.ceiling() >> 26).max(16);
    static ONE: rdb_common::sync::Mutex<()> = rdb_common::sync::Mutex::new(());
    let so_far = SO_FAR.get().saturating_add(bytes.max(1 << 20));
    SO_FAR.set(so_far);
    // (lists of tokens and texts grow by being copied into one twice as large, and the next filter makes them anew:
    // there has to be room for as much again as there is)
    if !crate::memgov::is_acknowledged() {
        crate::memgov::take(so_far, "analyzer");
    }
    TURN.with_borrow_mut(|t| match t {
        Turn::Asked(n) if *n < many => *n += (bytes >> 20).max(1),
        Turn::Asked(_) => {
            *t = Turn::Taken {
                _turn: ONE.lock().unwrap_or_else(|p| p.into_inner()),
            }
        }
        Turn::Free | Turn::Taken { .. } => {}
    });
}

/// Analyzes one text of a document that is stored already, for the index of its segment: no error may end that. Of
/// the texts that make more than some megabytes only one is worked on at a time, in the whole process.
pub(crate) fn alone<T>(f: impl FnOnce() -> T) -> T {
    struct End;
    impl Drop for End {
        fn drop(&mut self) {
            TURN.set(Turn::Free);
        }
    }
    let _end = End;
    TURN.set(Turn::Asked(0));
    UNSEEN.set(0);
    SO_FAR.set(0);
    crate::memgov::acknowledged(f)
}

/// Counts steps of a loop that may be longer than the text and what is made of it.
#[inline]
pub(crate) fn work(steps: usize) {
    crate::util::paced(steps);
    take(&STEPS, steps)
}

/// Ends the analysis when `bytes` are more than is left, for a piece that is counted once it is made.
#[inline]
fn fits(bytes: usize) {
    if bytes > LEFT.with(|l| l.get()) {
        charge(bytes);
    }
}

/// The next filter goes over `toks`: what the ones before it made besides is freed again. So the limit of a text is for
/// what a filter holds at a time, its input and its output, and a long chain that makes nothing is not refused.
fn next_pass(toks: &[Token], in_place: bool) {
    UNSEEN.set(0);
    SO_FAR.set(0);
    crate::util::paced(1 + toks.len());
    if LEFT.get() == usize::MAX {
        return;
    }
    let held = toks.iter().map(|t| std::mem::size_of::<Token>() + t.term.len()).sum();
    if PASS.get() != usize::MAX {
        LEFT.set(PASS.get());
    }
    charge(held);
    // (the filter may copy it)
    if !in_place {
        charge(held);
    }
}

/// Runs an analysis that may make `bytes` of text and tokens, and take 32 steps for each; `None`: it was about to
/// go over. Filters of a request multiply: twelve small ones make 10^12 characters of one.
pub(crate) fn within<T>(bytes: usize, f: impl FnOnce() -> T) -> Option<T> {
    within_steps(bytes, bytes.saturating_mul(32), f)
}

/// The limits of before, set again at the end.
struct Limits(usize, usize);

impl Limits {
    fn set(bytes: usize, steps: usize) -> Limits {
        Limits(LEFT.with(|l| l.replace(bytes)), STEPS.with(|l| l.replace(steps)))
    }
}

impl Drop for Limits {
    fn drop(&mut self) {
        LEFT.with(|l| l.set(self.0));
        STEPS.with(|l| l.set(self.1));
    }
}

/// [`within`] with a number of steps of its own.
fn within_steps<T>(bytes: usize, steps: usize, f: impl FnOnce() -> T) -> Option<T> {
    let _back = Limits::set(bytes, steps);
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(v) => Some(v),
        Err(e) if e.is::<TooMuch>() => None,
        Err(e) => std::panic::resume_unwind(e),
    }
}

impl Token {
    #[inline]
    pub fn word(term: String, pos: u32, start: usize, end: usize) -> Token {
        charge(std::mem::size_of::<Token>() + term.len());
        Token {
            term,
            pos,
            start: start as u32,
            end: end as u32,
            len: 1,
            kind: Kind::Word,
            keyword: false,
            after: 0,
            attr: None,
        }
    }
}

/// The type of a token, as `_analyze` shows it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Word,
    Synonym,
    Shingle,
    /// one character left over by `cjk_bigram`, and two joined by it
    Single,
    Double,
    /// the types of the `standard` and `icu_tokenizer` tokenizers
    Alphanum,
    Num,
    SoutheastAsian,
    Ideographic,
    Hiragana,
    Katakana,
    Hangul,
    Emoji,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Kind::Word => "word",
            Kind::Synonym => "SYNONYM",
            Kind::Shingle => "shingle",
            Kind::Single => "<SINGLE>",
            Kind::Double => "<DOUBLE>",
            Kind::Alphanum => "<ALPHANUM>",
            Kind::Num => "<NUM>",
            Kind::SoutheastAsian => "<SOUTHEAST_ASIAN>",
            Kind::Ideographic => "<IDEOGRAPHIC>",
            Kind::Hiragana => "<HIRAGANA>",
            Kind::Katakana => "<KATAKANA>",
            Kind::Hangul => "<HANGUL>",
            Kind::Emoji => "<EMOJI>",
        }
    }
}

/// Whether a token filter may be part of a normalizer: it changes characters one by one.
pub fn normalizes(filter: &str) -> bool {
    matches!(
        filter,
        "lowercase" | "asciifolding" | "cjk_width" | "decimal_digit" | "elision" | "icu_folding" | "icu_normalizer"
    )
}

/// Names of Elasticsearch that this server does not have (a request with one of them is refused as not supported).
const MISSING: [(&str, &str); 3] = [
    (
        "tokenizer",
        "PathHierarchy char_group classic edgeNGram edge_ngram icu_tokenizer lowercase nGram ngram path_hierarchy \
         pattern simple_pattern simple_pattern_split uax_url_email",
    ),
    (
        "filter",
        "apostrophe arabic_normalization arabic_stem bengali_normalization brazilian_stem classic common_grams \
         condition czech_stem delimited_payload delimited_payload_filter dutch_stem fingerprint french_stem \
         german_normalization german_stem hindi_normalization hunspell hyphenation_decompounder icu_collation \
         icu_transform indic_normalization keep_types keyword_repeat length limit min_hash multiplexer nGram ngram \
         pattern_capture pattern_replace persian_normalization persian_stem phonetic predicate_token_filter \
         remove_duplicates reverse russian_stem scandinavian_folding scandinavian_normalization \
         serbian_normalization sorani_normalization trim truncate type_as_synonym unique uppercase",
    ),
    ("char_filter", "html_strip pattern_replace icu_normalizer"),
];

/// The error for a name in an `_analyze` request that is none of Elasticsearch's (`e` is what making the analyzer
/// gave).
pub fn unknown_global(e: &EsError) -> Option<EsError> {
    let rest = e.reason.strip_prefix("not supported by this server: ")?;
    let (what, name) = rest.strip_suffix(']')?.split_once(" [")?;
    let kind = match what {
        "tokenizer" => "tokenizer",
        "token filter" => "filter",
        "character filter" => "char_filter",
        _ => return None,
    };
    let known = MISSING.iter().find(|(k, _)| *k == kind)?.1;
    if known.split_whitespace().any(|k| k == name) {
        return None;
    }
    Some(EsError::illegal(format!("failed to find global {kind} under [{name}]")))
}

/// The entry of a word in the dictionary of `kuromoji_tokenizer` or `nori_tokenizer`.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct DictAttr {
    /// the Japanese part of speech: its number, or as a user dictionary spells it
    pub japanese_pos: u16,
    pub user_pos: Option<Arc<str>>,
    /// the base form of an inflected Japanese word
    pub base: Option<Box<str>>,
    pub reading: Option<Arc<str>>,
    /// the Korean part of speech (`None` — a Japanese word)
    pub korean_tag: Option<u8>,
}

impl DictAttr {
    pub fn japanese_reading(&self) -> Option<&str> {
        self.reading.as_deref().filter(|_| self.korean_tag.is_none())
    }
    fn korean_reading(&self) -> Option<&str> {
        self.reading.as_deref().filter(|_| self.korean_tag.is_some())
    }
}

/// The version of the analysis of new indices. Indices made before versions existed (0) keep what they were
/// indexed with: synonyms as groups cut by the standard analyzer, character filters and the options of the
/// built-in analyzer types not looked at, filters that read dictionary attributes applied before all others. Those of
/// version 1 fold letters and split at spaces by rules of their own, and leave the options of `edge_ngram`,
/// `lowercase`, `whitespace` and the ICU filters out. Those before version 3 lose the words a filter makes empty, cut the
/// words of every tokenizer in `cjk_bigram` and keep the dot after a Turkish `I`; quotes and spaces in the words of a user
/// dictionary of `kuromoji_tokenizer` are not read as in Lucene.
pub const VERSION: u32 = 3;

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
        /// of version 1
        old: bool,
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
    /// `whitespace` of version 1
    OldWhitespace,
    /// `whitespace`: runs between the spaces of Java, cut at `max_len` UTF-16 units
    Whitespace {
        max_len: usize,
    },
    /// `letter`: runs of letters (Lucene's `LetterTokenizer`), cut at `max_len` UTF-16 units
    Letter {
        max_len: usize,
    },
    /// edge_ngram: sequences of characters of the allowed classes → prefixes of length min..=max.
    EdgeNgram {
        min: usize,
        max: usize,
        classes: Classes,
    },
}

/// `token_chars`
#[derive(Clone, Debug)]
pub enum Classes {
    /// of version 1
    Old(Vec<String>),
    Of(Arc<crate::folding::Classes>),
}

#[derive(Clone, Debug)]
pub enum Filter {
    Lowercase,
    TurkishLowercase,
    /// `lowercase` with `language: greek`: without accents, one small sigma
    GreekLowercase,
    /// `lowercase` with `language: irish`: a prefixed n or t gets a hyphen
    IrishLowercase,
    /// `icu_normalizer` of version 1
    IcuNormalizer,
    /// `icu_folding` of version 1
    IcuFolding,
    /// `asciifolding` of version 1
    AsciiFolding,
    /// `icu_normalizer`
    IcuForm(crate::folding::Form),
    /// `icu_folding`
    IcuFold,
    /// `asciifolding`; `both`: with `preserve_original`
    Ascii {
        both: bool,
    },
    Stop(Arc<std::collections::HashSet<String>>),
    Porter,
    /// `kstem`
    Krovetz,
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
        /// `side: back`: the ends of words
        back: bool,
        /// `preserve_original`: a word that is none of its n-grams stays, too
        original: bool,
    },
    /// `shingle`: word n-grams of `min..=max` tokens (`unigrams` — the single tokens too)
    Shingle(Arc<ShingleOpts>),
    /// synonym_graph / synonym of indices of version 0: groups of equivalent word sequences.
    Synonyms(Arc<Synonyms>),
    /// `synonym` and `synonym_graph`
    SynonymFlat(Arc<SynonymMap>),
    SynonymGraph(Arc<SynonymMap>),
    FlattenGraph,
    WordDelimiter(Arc<WordDelimiter>),
    WordDelimiterGraph(Arc<WordDelimiter>),
    /// `dictionary_decompounder`
    Decompound(Decompounder),
    /// `keyword_marker`: stemmers leave these words alone
    KeywordMarker(WordSet),
    /// `stemmer_override`: words with their stems
    StemOverride(Arc<HashMap<String, Arc<str>>>),
    /// `keep`
    Keep(WordSet),
    /// `stop` with `ignore_case`
    StopSet(WordSet),
    /// `elision` with a list that has a case of its own
    ElisionSet(WordSet),
    /// `asciifolding` with `preserve_original`
    AsciiFoldingBoth,
    /// `kuromoji_readingform` (`true`: in Latin letters)
    JapaneseReading(bool),
    /// `kuromoji_number` / `nori_number`
    Numbers(&'static crate::cjkfilters::Numerals),
    /// `kuromoji_completion` (`true`: the `query` mode)
    JapaneseCompletion(bool),
    /// `cjk_width`: full-width ASCII to ASCII, half-width katakana to full-width
    CjkWidth,
    /// `cjk_bigram`: runs of adjacent Han, Hiragana, Katakana and Hangul become overlapping bigrams
    CjkBigram,
    /// `kuromoji_stemmer`: the final prolonged sound mark of a katakana word of this length or more is dropped
    KatakanaStem(usize),
    /// `hiragana_uppercase` / `katakana_uppercase` (`true`): small kana become full-size
    KanaUppercase(bool),
    /// A filter that reads what the dictionary says of a word (part of speech, base form, reading). It is
    /// folded into the tokenizer when it comes right after it, reads the attributes of the tokens elsewhere,
    /// and does nothing after a tokenizer without a dictionary.
    Dictionary(DictionaryStep),
}

#[derive(Clone, Debug)]
pub enum DictionaryStep {
    /// `kuromoji_baseform`
    JapaneseBaseForm,
    /// `kuromoji_part_of_speech`: the tags to drop (`None` — the default list)
    JapaneseStopTags(Option<Arc<std::collections::HashSet<String>>>),
    /// `nori_part_of_speech`: the tags to drop, as a mask
    KoreanStopTags(u64),
    /// `nori_readingform`
    KoreanReading,
}

/// Words of a setting, compared as they are or in lower case.
#[derive(Clone, Debug, Default)]
pub struct WordSet {
    words: Arc<std::collections::HashSet<String>>,
    ignore_case: bool,
}

impl WordSet {
    pub(crate) fn new(words: impl IntoIterator<Item = String>, ignore_case: bool) -> WordSet {
        let words = words.into_iter();
        let words: std::collections::HashSet<String> = match ignore_case {
            true => words.map(|w| lower(&w)).collect(),
            false => words.collect(),
        };
        WordSet {
            words: Arc::new(words),
            ignore_case,
        }
    }
    pub fn iter(&self) -> impl Iterator<Item = &str> {
        self.words.iter().map(String::as_str)
    }
    pub fn contains(&self, w: &str) -> bool {
        match self.ignore_case {
            true => self.words.contains(&lower(w)),
            false => self.words.contains(w),
        }
    }
}

#[derive(Debug, Default)]
pub struct Synonyms {
    /// word sequence → group number
    index: HashMap<Vec<String>, usize>,
    pub groups: Vec<Vec<Vec<String>>>,
    /// first word of a sequence → the lengths of those that begin with it, the longest first
    lens: HashMap<String, Vec<usize>>,
}

impl Synonyms {
    fn put(&mut self, words: Vec<String>, group: usize) {
        if let Some(first) = words.first() {
            let lens = self.lens.entry(first.clone()).or_default();
            if let Err(at) = lens.binary_search_by(|l| words.len().cmp(l)) {
                lens.insert(at, words.len());
            }
        }
        self.index.insert(words, group);
    }

    /// The longest sequence `words` begins with: its length and its group.
    pub fn at_start(&self, words: &[String]) -> Option<(usize, usize)> {
        self.lens
            .get(words.first()?)?
            .iter()
            .find_map(|&len| Some((len, *self.index.get(words.get(..len)?)?)))
    }
}

#[derive(Clone, Debug)]
pub struct Analyzer {
    pub name: String,
    pub char_filters: Vec<CharFilter>,
    pub tokenizer: Tokenizer,
    pub filters: Vec<Filter>,
    /// Analyzer whose result is known not to match ES (dictionary tokenizers).
    pub approximate: bool,
    /// Several tokens may share a position or span more than one: queries are built from the token graph.
    pub graph: bool,
    /// The filters that may only run at search time (`updateable`): not an analyzer to index with.
    pub search_only: Vec<String>,
    /// About how many times as much as the text it may make at worst (see [`Analyzer::check`]).
    pub growth: usize,
    /// `position_increment_gap`
    pub gap: Option<u32>,
    /// of an index made before version 3
    pub old: bool,
}

/// A `position_increment_gap`.
pub fn position_gap(v: &J) -> Option<u32> {
    let n = v.as_i64().or_else(|| v.as_str()?.trim().parse().ok())?;
    u32::try_from(n).ok().filter(|n| *n <= i32::MAX as u32)
}

/// What the analysis of one text may make: a quarter of the memory there is, at most 1 GB.
fn most_made() -> usize {
    match crate::memgov::GOV.ceiling() {
        0 => 1 << 30,
        c => (c / 4).clamp(64 << 20, 1 << 30),
    }
}

/// The same when a segment is built from a text that was accepted, perhaps by a copy with more memory: what any copy
/// accepts, and less only where the whole process has less.
fn most_built() -> usize {
    match crate::memgov::GOV.ceiling() {
        0 => 1 << 30,
        c => c.clamp(64 << 20, 1 << 30),
    }
}

/// A text of an analyzer that does not grow needs no limit up to here: a token takes 72 bytes for two of the text at the
/// most, and a filter has two lists of them.
pub fn unchecked() -> usize {
    most_made() / 72
}

fn too_much() -> EsError {
    EsError::illegal("the char filters, tokenizer and token filters of the analyzer make too much of the text")
}

/// See [`Analyzer::growth`]: filters after one another multiply. Every kind says what it may do: one that was left
/// out here had no limit at all.
fn growth(a: &Analyzer) -> usize {
    grown(a, |_| false, false)
}

/// Whether the analyzer makes more tokens of a text than it has words. The others that may grow write a character with
/// several: few characters are of that kind.
pub(crate) fn multiplies(a: &Analyzer) -> bool {
    let widens = |f: &Filter| {
        matches!(
            f,
            Filter::AsciiFolding
                | Filter::Ascii { both: false }
                | Filter::IcuFold
                | Filter::IcuForm(_)
                | Filter::IcuNormalizer
                | Filter::IcuFolding
                | Filter::CjkWidth
                | Filter::JapaneseReading(_)
        )
    };
    let widening = match &a.tokenizer {
        Tokenizer::Icu { .. } => true,
        Tokenizer::Kuromoji(o) => o.user.is_none(),
        _ => false,
    };
    grown(a, widens, widening) > 1
}

/// [`growth`] without the filters `but`, and the tokenizer if `no_tokenizer`.
fn grown(a: &Analyzer, but: impl Fn(&Filter) -> bool, no_tokenizer: bool) -> usize {
    let tokenizer = match &a.tokenizer {
        Tokenizer::EdgeNgram { min, max, .. } => max.saturating_sub(*min) + 1,
        Tokenizer::Kuromoji(o) => o.user.as_ref().map_or(3, |u| 3 + u.longest_reading()),
        Tokenizer::Icu { nfkc: true, .. } => NORMALIZED,
        Tokenizer::Standard { .. }
        | Tokenizer::StandardZwnj
        | Tokenizer::Icu { nfkc: false, .. }
        | Tokenizer::SmartCn
        | Tokenizer::Thai
        | Tokenizer::Nori(_)
        | Tokenizer::Keyword
        | Tokenizer::OldWhitespace
        | Tokenizer::Whitespace { .. }
        | Tokenizer::Letter { .. } => 1,
    };
    let tokenizer = if no_tokenizer { 1 } else { tokenizer };
    let filters = a.filters.iter().filter(|f| !but(f)).map(|f| match f {
        Filter::EdgeNgram { min, max, original, .. } => max.saturating_sub(*min) + 1 + usize::from(*original),
        Filter::Shingle(o) => (o.max.saturating_sub(o.min) + 2)
            .saturating_mul(o.max.max(1))
            .saturating_mul(1 + o.sep.len().max(o.filler.len())),
        Filter::Synonyms(s) => {
            let words = |g: &Vec<Vec<String>>| g.iter().flatten().map(|w| 1 + w.len()).sum::<usize>();
            1 + s.groups.iter().map(words).max().unwrap_or(0)
        }
        Filter::SynonymFlat(m) | Filter::SynonymGraph(m) => 1 + m.widest,
        Filter::WordDelimiter(_) | Filter::WordDelimiterGraph(_) => 3,
        // (a word of 36 bytes has 4,096 spellings)
        Filter::JapaneseCompletion(_) => 10_000,
        Filter::Decompound(_) => 10,
        Filter::AsciiFoldingBoth | Filter::Ascii { both: true } => 5,
        Filter::AsciiFolding | Filter::Ascii { both: false } => 4,
        Filter::StemOverride(stems) => 1 + stems.values().map(|s| s.len()).max().unwrap_or(0),
        Filter::IcuNormalizer | Filter::IcuFolding | Filter::IcuFold | Filter::IcuForm(_) => NORMALIZED,
        // (a hyphen)
        Filter::IrishLowercase => 2,
        // (the nodes of the graph)
        Filter::FlattenGraph => 4,
        Filter::JapaneseReading(_) | Filter::CjkWidth => 3,
        Filter::Lowercase
        | Filter::TurkishLowercase
        | Filter::GreekLowercase
        | Filter::Stop(_)
        | Filter::Porter
        | Filter::Krovetz
        | Filter::Snowball(_)
        | Filter::GermanNormalization
        | Filter::GermanLightStem
        | Filter::SpanishLightStem
        | Filter::FrenchLightStem
        | Filter::ItalianLightStem
        | Filter::PortugueseLightStem
        | Filter::Stem(_)
        | Filter::Elision(_)
        | Filter::ArabicNormalization
        | Filter::ArabicStem
        | Filter::HindiNormalization
        | Filter::HindiStem
        | Filter::IndicNormalization
        | Filter::DecimalDigit
        | Filter::Apostrophe
        | Filter::EnglishPossessive
        | Filter::KeywordMarker(_)
        | Filter::Keep(_)
        | Filter::StopSet(_)
        | Filter::ElisionSet(_)
        | Filter::Numbers(_)
        | Filter::CjkBigram
        | Filter::KatakanaStem(_)
        | Filter::KanaUppercase(_)
        | Filter::Dictionary(_) => 1,
    });
    let chars = a.char_filters.iter().map(|f| f.growth());
    // (each step is a pass over the text, with a copy of it)
    let passes = 1 + (a.filters.len() + a.char_filters.len()) / 16;
    filters
        .chain(chars)
        .fold(tokenizer, usize::saturating_mul)
        .saturating_mul(passes)
}

/// A character may become this many times as long in a compatibility normalization.
const NORMALIZED: usize = 12;

/// Southeast Asian scripts (Line_Break = Complex_Context): written without spaces between words.
fn is_sa(c: char) -> bool {
    use icu_properties::props::LineBreak;
    (c as u32) >= 0x0E00 && icu_properties::CodePointMapData::<LineBreak>::new().get(c) == LineBreak::ComplexContext
}
/// Ideographs: Han and the other ideographic scripts (Tangut, Nushu, Khitan).
fn is_ideo(c: char) -> bool {
    use icu_properties::props::Ideographic;
    // (the marks that repeat an ideograph are of the script Han without being ideographs themselves)
    matches!(c, '\u{3005}' | '\u{303B}')
        || (c as u32) >= 0x2E80 && icu_properties::CodePointSetData::new::<Ideographic>().contains(c)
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
pub(crate) fn default_ignorable(c: char) -> bool {
    matches!(c as u32,
        0x00AD | 0x034F | 0x061C | 0x115F | 0x1160 | 0x17B4 | 0x17B5 | 0x180B..=0x180F | 0x200B..=0x200F
        | 0x202A..=0x202E | 0x2060..=0x206F | 0x3164 | 0xFE00..=0xFE0F | 0xFEFF | 0xFFA0 | 0xFFF0..=0xFFF8
        | 0x1BCA0..=0x1BCA3 | 0x1D173..=0x1D17A | 0xE0000..=0xE0FFF)
}

/// NFKC_Casefold of a text (the `icu_normalizer` character filter), and for every byte offset of the result
/// (and its end) the byte offset in the source it corresponds to: the start of the source character whose
/// normalized form begins at or contains that offset.
fn nfkc_casefold(text: &str, old: bool) -> (String, Vec<u32>) {
    let mut norm = String::with_capacity(text.len());
    let mut source: Vec<u32> = Vec::with_capacity(text.len() + 1);
    // a base character is normalized together with the combining marks that follow it
    let mut chars = text.char_indices().peekable();
    while let Some((start, _)) = chars.next() {
        while chars
            .next_if(|c| {
                // (the voiced marks of halfwidth katakana become combining ones)
                unicode_normalization::char::canonical_combining_class(c.1) != 0
                    || matches!(c.1, '\u{ff9e}' | '\u{ff9f}')
            })
            .is_some()
        {}
        let end = chars.peek().map_or(text.len(), |c| c.0);
        let before = norm.len();
        for c in text[start..end].nfkc() {
            if default_ignorable(c) {
                continue;
            }
            // lowercasing may leave a compatibility form behind
            match old {
                true => c.to_lowercase().for_each(|l| norm.extend(std::iter::once(l).nfkc())),
                false => crate::folding::fold_case(c, |l| norm.extend(std::iter::once(l).nfkc())),
            }
        }
        // (one character may become eighteen; a list that grows is there twice)
        charge((norm.len() - before) * 10);
        source.resize(norm.len(), start as u32);
    }
    source.push(text.len() as u32);
    (norm, source)
}

/// The ASCII digit of a decimal digit of any script.
pub(crate) fn ascii_digit(c: char) -> Option<char> {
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
            out.push(Token::word(t.to_string(), pos, s, e));
            pos += 1;
        } else {
            let mut cs = s;
            let mut n = 0;
            for (i, _) in t.char_indices() {
                if n == max_len {
                    out.push(Token::word(text[cs..s + i].to_string(), pos, cs, s + i));
                    pos += 1;
                    cs = s + i;
                    n = 0;
                }
                n += 1;
            }
            out.push(Token::word(text[cs..e].to_string(), pos, cs, e));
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
            // (the words before it come first)
            if let Some((s, e)) = sa_start.take() {
                cut(s, e, out, &mut push);
            }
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
    matches!(c as u32, 0x0300..=0x036F | 0x0E31 | 0x0E34..=0x0E3A | 0x0E47..=0x0E4E | 0x0900..=0x0903 | 0x093A..=0x094F | 0x0951..=0x0957 | 0x0962..=0x0963 | 0x3099..=0x309A)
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

/// `CharTokenizer` of Lucene: the runs of characters that are `part` of a word, cut at `max_len` UTF-16 units.
fn runs(text: &str, max_len: usize, part: impl Fn(char) -> bool, out: &mut Vec<Token>) {
    let mut pos = 0;
    // start of the current token and its length in UTF-16 units
    let mut start: Option<usize> = None;
    let mut units = 0;
    let mut emit = |s: usize, e: usize, out: &mut Vec<Token>| {
        out.push(Token::word(text[s..e].to_string(), pos, s, e));
        pos += 1;
    };
    for (i, c) in text.char_indices() {
        if part(c) {
            let s = *start.get_or_insert(i);
            units += c.len_utf16();
            // the token is cut once it has reached the limit (a pair may take it one over)
            if units >= max_len {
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

impl Tokenizer {
    pub fn tokenize(&self, text: &str, out: &mut Vec<Token>) {
        match self {
            Tokenizer::Standard { max_len } => crate::uax29::tokenize(text, *max_len, out),
            // (U+2000 is a space of the same length in UTF-8 and UTF-16, so offsets stay)
            Tokenizer::StandardZwnj => crate::uax29::tokenize(&text.replace('\u{200c}', "\u{2000}"), 255, out),
            Tokenizer::Icu { nfkc: false, .. } => icu_tokens(text, 255, out),
            Tokenizer::Icu { nfkc: true, old } => {
                // the character filter of icu_analyzer: tokens are cut from the normalized text and carry
                // the offsets of the source characters they came from
                let (norm, source) = nfkc_casefold(text, *old);
                let first = out.len();
                icu_tokens(&norm, 255, out);
                for t in &mut out[first..] {
                    t.start = source[t.start as usize];
                    t.end = source[t.end as usize];
                }
            }
            Tokenizer::SmartCn => crate::smartcn::tokenize(text, out),
            Tokenizer::Thai => crate::thai::tokenize(text, out),
            Tokenizer::Kuromoji(options) => crate::kuromoji::tokenize(text, options, out),
            Tokenizer::Nori(options) => crate::nori::tokenize(text, options, out),
            Tokenizer::Letter { max_len } => runs(text, *max_len, is_letter, out),
            Tokenizer::Whitespace { max_len } => runs(text, *max_len, |c| !crate::folding::is_space(c), out),
            Tokenizer::Keyword => {
                out.push(Token::word(text.to_string(), 0, 0, text.len()));
            }
            Tokenizer::OldWhitespace => {
                let mut pos = 0;
                let mut start = None;
                for (i, c) in text.char_indices().chain(std::iter::once((text.len(), ' '))) {
                    match (c.is_whitespace(), start) {
                        (false, None) => start = Some(i),
                        (true, Some(s)) => {
                            out.push(Token::word(text[s..i].to_string(), pos, s, i));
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
                        out.push(Token::word(text[s..e].to_string(), *pos, s, e));
                        *pos += 1;
                    }
                    run.clear();
                };
                let ok = |c: char| match classes {
                    Classes::Old(names) => char_class_ok(c, names),
                    Classes::Of(of) => of.has(c),
                };
                for (i, c) in text.char_indices() {
                    if ok(c) {
                        // (nothing is made of what is longer)
                        if run.len() < *max {
                            run.push((i, c));
                        }
                    } else {
                        flush(&mut run, &mut pos, out);
                    }
                }
                flush(&mut run, &mut pos, out);
            }
        }
    }
}

/// `GreekLowerCaseFilter`: small letters without tonos and dialytika, and one sigma.
fn greek_lower(c: char) -> char {
    match c {
        'ς' => 'σ',
        'Ά' | 'ά' => 'α',
        'Έ' | 'έ' => 'ε',
        'Ή' | 'ή' => 'η',
        'Ί' | 'Ϊ' | 'ί' | 'ϊ' | 'ΐ' => 'ι',
        'Ύ' | 'Ϋ' | 'ύ' | 'ϋ' | 'ΰ' => 'υ',
        'Ό' | 'ό' => 'ο',
        'Ώ' | 'ώ' => 'ω',
        c => lower_char(c),
    }
}

/// `IrishLowerCaseFilter`: `nAthair` is `n-athair`.
fn irish_lower(s: &str) -> String {
    let mut chars = s.chars();
    let prefixed = matches!(chars.next(), Some('n' | 't'))
        && matches!(
            chars.next(),
            Some('A' | 'E' | 'I' | 'O' | 'U' | 'Á' | 'É' | 'Í' | 'Ó' | 'Ú')
        );
    match prefixed {
        true => format!("{}-{}", &s[..1], lower(&s[1..])),
        false => lower(s),
    }
}

/// The folding of `icu_folding` in indices of version 1 (UTR #30, as `icu_folding` in ES): NFKC + case + diacritics removal and letter substitutions.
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

/// The lowercase of Turkish: an `I` with a dot above among the marks that follow it is an `i`, and the dot goes.
fn turkish_lower(s: &str) -> String {
    use unicode_general_category::{get_general_category as category, GeneralCategory};
    const DOT: char = '\u{307}';
    let mut out = String::with_capacity(s.len() + 1);
    let mut rest = s;
    while let Some(c) = rest.chars().next() {
        rest = &rest[c.len_utf8()..];
        match c {
            'I' => {
                let marks = rest
                    .find(|c| category(c) != GeneralCategory::NonspacingMark)
                    .unwrap_or(rest.len());
                let (marks, behind) = rest.split_at(marks);
                out.push(if marks.contains(DOT) { 'i' } else { 'ı' });
                out.extend(marks.chars().filter(|c| *c != DOT).map(lower_char));
                rest = behind;
            }
            '\u{130}' => out.push('i'),
            c => out.push(lower_char(c)),
        }
    }
    out
}

impl Filter {
    /// Whether the filter may give several tokens at one position, or tokens that span positions.
    fn stacks(&self) -> bool {
        match self {
            Filter::SynonymFlat(map) | Filter::SynonymGraph(map) => !map.is_empty(),
            Filter::WordDelimiter(_)
            | Filter::WordDelimiterGraph(_)
            | Filter::Decompound(_)
            | Filter::AsciiFoldingBoth
            | Filter::Ascii { both: true }
            | Filter::JapaneseCompletion(_)
            | Filter::EdgeNgram { .. } => true,
            Filter::Shingle(o) => o.unigrams || o.min != o.max,
            _ => false,
        }
    }

    /// Whether the filter changes the tokens where they are, or moves them: there are never two lists of them.
    fn in_place(&self) -> bool {
        matches!(
            self,
            Filter::Lowercase
                | Filter::TurkishLowercase
                | Filter::GreekLowercase
                | Filter::IrishLowercase
                | Filter::IcuFold
                | Filter::IcuForm(_)
                | Filter::Ascii { both: false }
                | Filter::IcuNormalizer
                | Filter::IcuFolding
                | Filter::CjkWidth
                | Filter::KatakanaStem(_)
                | Filter::KanaUppercase(_)
                | Filter::Dictionary(_)
                | Filter::AsciiFolding
                | Filter::Stop(_)
                | Filter::StopSet(_)
                | Filter::Keep(_)
                | Filter::Porter
                | Filter::Krovetz
                | Filter::Snowball(_)
                | Filter::Stem(_)
                | Filter::StemOverride(_)
                | Filter::KeywordMarker(_)
                | Filter::GermanNormalization
                | Filter::GermanLightStem
                | Filter::SpanishLightStem
                | Filter::FrenchLightStem
                | Filter::ItalianLightStem
                | Filter::PortugueseLightStem
                | Filter::Elision(_)
                | Filter::ElisionSet(_)
                | Filter::ArabicNormalization
                | Filter::ArabicStem
                | Filter::HindiNormalization
                | Filter::HindiStem
                | Filter::IndicNormalization
                | Filter::DecimalDigit
                | Filter::Apostrophe
                | Filter::EnglishPossessive
        )
    }

    /// Whether the filter takes words out of the text and leaves their positions empty.
    fn drops(&self) -> bool {
        matches!(
            self,
            Filter::Stop(_)
                | Filter::StopSet(_)
                | Filter::Keep(_)
                | Filter::Dictionary(DictionaryStep::JapaneseStopTags(_) | DictionaryStep::KoreanStopTags(_))
        )
    }

    /// Apply the filter to the token stream.
    /// `old`: as in the indices before version 3, which lose the words that become empty.
    fn apply(&self, toks: Vec<Token>, text: &str, old: bool) -> Vec<Token> {
        // (in place: the tokens are not moved unless one is dropped)
        let map = |mut toks: Vec<Token>, f: &dyn Fn(&str) -> String| -> Vec<Token> {
            toks.retain_mut(|t| {
                let new = f(&t.term);
                // (a letter may become a dozen)
                charge(new.len().saturating_sub(t.term.len()));
                t.term = new;
                !old || !t.term.is_empty()
            });
            toks
        };
        // a stemmer: words marked as keywords stay as they are
        let stem = |mut toks: Vec<Token>, f: &dyn Fn(&str) -> String| -> Vec<Token> {
            toks.retain_mut(|t| {
                if !t.keyword {
                    t.term = f(&t.term);
                }
                !old || !t.term.is_empty()
            });
            toks
        };
        match self {
            // (ASCII terms in place: the common case allocates nothing)
            Filter::Lowercase => {
                let mut toks = toks;
                toks.retain_mut(|t| {
                    if t.term.is_ascii() {
                        t.term.make_ascii_lowercase();
                    } else {
                        t.term = lower(&t.term);
                    }
                    !old || !t.term.is_empty()
                });
                toks
            }
            Filter::TurkishLowercase if !old => map(toks, &turkish_lower),
            Filter::TurkishLowercase => map(toks, &|s| {
                s.chars()
                    .map(|c| match c {
                        'I' => 'ı',
                        '\u{130}' => 'i',
                        c => lower_char(c),
                    })
                    .collect()
            }),
            Filter::GreekLowercase => map(toks, &|s| s.chars().map(greek_lower).collect()),
            Filter::IrishLowercase => map(toks, &irish_lower),
            Filter::IcuFold => map(toks, &crate::folding::icu),
            Filter::IcuForm(form) => map(toks, &|s| crate::folding::normalized(s, *form)),
            Filter::Ascii { both: false } => {
                let mut toks = toks;
                for t in toks.iter_mut().filter(|t| !t.term.is_ascii()) {
                    let new = crate::folding::ascii(&t.term);
                    charge(new.len().saturating_sub(t.term.len()));
                    t.term = new;
                }
                toks
            }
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
            Filter::CjkBigram => cjk_bigram(toks, text, old),
            Filter::KatakanaStem(minimum) => stem(toks, &|s| crate::kuromoji::katakana_stem(s, *minimum)),
            Filter::KanaUppercase(katakana) => map(toks, &|s| crate::kuromoji::kana_uppercase(s, *katakana)),
            Filter::Dictionary(step) => step.apply(toks),
            Filter::AsciiFolding => {
                let mut toks = toks;
                toks.retain_mut(|t| {
                    // (ASCII folds to itself)
                    if !t.term.is_ascii() {
                        let new: String = fold_diacritics(&t.term).nfc().collect();
                        charge(new.len().saturating_sub(t.term.len()));
                        t.term = new;
                    }
                    !old || !t.term.is_empty()
                });
                toks
            }
            Filter::Stop(words) => {
                let mut toks = toks;
                toks.retain(|t| !words.contains(&t.term));
                toks
            }
            Filter::Porter => stem(toks, &crate::stem::porter),
            Filter::Krovetz => stem(toks, &|w| crate::kstem::stem(w).unwrap_or_else(|| w.to_string())),
            // a stemmer may leave an empty term, and Lucene keeps it
            Filter::Snowball(lang) => toks
                .into_iter()
                .map(|mut t| {
                    if !t.keyword {
                        // (its rules go over a long word again and again)
                        if t.term.len() > 64 {
                            work(8 * t.term.len());
                        }
                        t.term = crate::snowball::stem(*lang, &t.term);
                    }
                    t
                })
                .collect(),
            Filter::GermanNormalization => map(toks, &crate::stem::german_normalize),
            Filter::GermanLightStem => stem(toks, &crate::stem::german_light),
            Filter::SpanishLightStem => stem(toks, &crate::stem::spanish_light),
            Filter::FrenchLightStem => stem(toks, &crate::langstem::french_light),
            Filter::ItalianLightStem => stem(toks, &crate::langstem::italian_light),
            Filter::PortugueseLightStem => stem(toks, &crate::langstem::portuguese_light),
            // a stemmer may leave an empty term, and Lucene keeps it
            Filter::Stem(f) => toks
                .into_iter()
                .map(|mut t| {
                    if !t.keyword {
                        t.term = f(&t.term);
                    }
                    t
                })
                .collect(),
            Filter::Elision(articles) => map(toks, &|w| crate::langstem::elide(w, articles)),
            Filter::ArabicNormalization => map(toks, &crate::stem::arabic_normalize),
            Filter::ArabicStem => stem(toks, &crate::stem::arabic_stem),
            Filter::HindiNormalization => stem(toks, &crate::stem::hindi_normalize),
            Filter::HindiStem => stem(toks, &crate::stem::hindi_stem),
            Filter::IndicNormalization => map(toks, &crate::langstem::indic_norm),
            Filter::DecimalDigit => map(toks, &|s| s.chars().map(|c| ascii_digit(c).unwrap_or(c)).collect()),
            Filter::Apostrophe => map(toks, &|s| match s.find(['\'', '\u{2019}']) {
                Some(i) => s[..i].to_string(),
                None => s.to_string(),
            }),
            Filter::EnglishPossessive => map(toks, &|s| {
                for suf in ["'s", "'S", "\u{2019}s", "\u{2019}S", "\u{ff07}s", "\u{ff07}S"] {
                    if let Some(p) = s.strip_suffix(suf) {
                        return p.to_string();
                    }
                }
                s.to_string()
            }),
            Filter::EdgeNgram {
                min,
                max,
                back,
                original,
            } => {
                let mut out = Vec::new();
                for t in toks {
                    // where the characters begin, and the end
                    charge(std::mem::size_of::<usize>() * t.term.len());
                    let at: Vec<usize> = t.term.char_indices().map(|c| c.0).chain([t.term.len()]).collect();
                    let n = at.len() - 1;
                    for len in (*min).max(1)..=(*max).min(n) {
                        let gram = match back {
                            true => &t.term[at[n - len]..],
                            false => &t.term[..at[len]],
                        };
                        charge(std::mem::size_of::<Token>() + gram.len());
                        out.push(Token {
                            term: gram.to_string(),
                            attr: None,
                            ..t
                        });
                    }
                    if *original && !(*min..=*max).contains(&n) {
                        out.push(t);
                    }
                }
                out
            }
            Filter::Shingle(o) => shingles(o, toks, 0, 0),
            Filter::Synonyms(syn) => apply_synonyms(syn, toks),
            Filter::SynonymFlat(map) if map.is_empty() => toks,
            Filter::SynonymGraph(map) if map.is_empty() => toks,
            Filter::SynonymFlat(map) => crate::tokengraph::synonyms_flat(map, toks),
            Filter::SynonymGraph(map) => crate::tokengraph::synonyms_graph(map, toks),
            Filter::FlattenGraph => crate::tokengraph::flatten(toks),
            Filter::WordDelimiter(o) => crate::tokengraph::word_delimiter(o, toks, text),
            Filter::WordDelimiterGraph(o) => crate::tokengraph::word_delimiter_graph(o, toks, text),
            Filter::Decompound(o) => crate::tokengraph::decompound(o, toks),
            Filter::KeywordMarker(words) => toks
                .into_iter()
                .map(|mut t| {
                    t.keyword |= words.contains(&t.term);
                    t
                })
                .collect(),
            Filter::StemOverride(stems) => toks
                .into_iter()
                .map(|mut t| {
                    if let Some(stem) = stems.get(&t.term).filter(|_| !t.keyword) {
                        charge(stem.len());
                        t.term = stem.to_string();
                        t.keyword = true;
                    }
                    t
                })
                .collect(),
            Filter::Keep(words) => toks.into_iter().filter(|t| words.contains(&t.term)).collect(),
            Filter::StopSet(words) => toks.into_iter().filter(|t| !words.contains(&t.term)).collect(),
            Filter::ElisionSet(articles) => toks
                .into_iter()
                .map(|mut t| {
                    if let Some(i) = t.term.find(['\'', '\u{2019}']) {
                        if articles.contains(&t.term[..i]) {
                            let c = t.term[i..].chars().next().map_or(1, char::len_utf8);
                            t.term.drain(..i + c);
                        }
                    }
                    t
                })
                .collect(),
            Filter::AsciiFoldingBoth | Filter::Ascii { both: true } => {
                let mut out = Vec::with_capacity(toks.len());
                for t in toks {
                    let folded: String = match self {
                        Filter::AsciiFoldingBoth => fold_diacritics(&t.term).nfc().collect(),
                        _ => crate::folding::ascii(&t.term),
                    };
                    if folded != t.term {
                        charge(std::mem::size_of::<Token>() + folded.len());
                        out.push(Token {
                            term: folded,
                            ..t.clone()
                        });
                    }
                    out.push(t);
                }
                out
            }
            Filter::JapaneseReading(romaji) => crate::cjkfilters::reading_form(*romaji, toks),
            Filter::Numbers(numerals) => crate::cjkfilters::numbers(numerals, toks),
            Filter::JapaneseCompletion(query) => crate::cjkfilters::completion(*query, toks),
        }
    }
}

impl DictionaryStep {
    /// The filter over tokens that carry their attributes.
    fn apply(&self, mut toks: Vec<Token>) -> Vec<Token> {
        match self {
            DictionaryStep::JapaneseBaseForm => {
                for t in toks.iter_mut().filter(|t| !t.keyword) {
                    if let Some(base) = t.attr.as_mut().and_then(|a| a.base.take()) {
                        t.term = base.into_string();
                    }
                }
            }
            DictionaryStep::JapaneseStopTags(tags) => {
                let stop = crate::kuromoji::stop_tags(tags.as_deref());
                toks.retain(|t| match t.attr.as_deref() {
                    Some(DictAttr {
                        user_pos: Some(pos), ..
                    }) => !crate::kuromoji::is_stop_tag(tags.as_deref(), pos),
                    Some(a) if a.korean_tag.is_none() => stop.get(a.japanese_pos as usize) != Some(&true),
                    _ => true,
                });
            }
            DictionaryStep::KoreanStopTags(mask) => toks.retain(|t| {
                t.attr
                    .as_deref()
                    .and_then(|a| a.korean_tag)
                    .is_none_or(|tag| mask & (1 << tag) == 0)
            }),
            DictionaryStep::KoreanReading => {
                for t in &mut toks {
                    if let Some(reading) = t.attr.as_deref().and_then(DictAttr::korean_reading) {
                        charge(reading.len());
                        t.term = reading.to_string();
                    }
                }
            }
        }
        toks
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
/// `after`: how many positions were emptied after the last token, whose fillers end where the text does (`text_end`).
fn shingles(o: &ShingleOpts, toks: Vec<Token>, after: u32, text_end: usize) -> Vec<Token> {
    // one slot per position, with fillers in the gaps (a word may be the same as the filler: they are told apart); no
    // shingle reaches over more than `max - 1` of them
    struct Slot {
        t: Token,
        filler: bool,
    }
    let widest = (o.max - 1) as u32;
    let gap = |slots: &mut Vec<Slot>, positions: std::ops::Range<u32>, at: usize| {
        for pos in positions.take(widest as usize) {
            charge(std::mem::size_of::<Slot>() + o.filler.len());
            slots.push(Slot {
                t: Token::word(o.filler.clone(), pos, at, at),
                filler: true,
            });
        }
    };
    let mut slots: Vec<Slot> = Vec::with_capacity(toks.len());
    let mut next = 0;
    for t in toks {
        // (stacked tokens stand one after another, as for Lucene's filter)
        gap(&mut slots, next..t.pos, t.start as usize);
        next = next.max(t.pos + 1);
        slots.push(Slot { t, filler: false });
    }
    gap(&mut slots, next..next.saturating_add(after), text_end);
    let mut out = Vec::new();
    let mut any = false;
    // (every place of a word or a filler that gives something is a position)
    let mut pos = 0;
    for i in 0..slots.len() {
        let before = out.len();
        if o.unigrams && !slots[i].filler {
            out.push(Token {
                pos,
                ..slots[i].t.clone()
            });
        }
        for n in o.min.max(2)..=o.max {
            if n > slots.len() - i {
                break;
            }
            let w = &slots[i..i + n];
            work(n);
            if w.iter().all(|s| s.filler) {
                continue;
            }
            any = true;
            // (the separator is there n - 1 times)
            fits(w.iter().map(|s| 16 + s.t.term.len()).sum::<usize>() + (n - 1).saturating_mul(o.sep.len()));
            let mut t = Token::word(
                w.iter().map(|s| s.t.term.as_str()).collect::<Vec<_>>().join(&o.sep),
                pos,
                w[0].t.start as usize,
                w[n - 1].t.end as usize,
            );
            t.kind = Kind::Shingle;
            // (counted in the sizes given at a position, the single word being the first)
            t.len = (n + 1 - if o.unigrams { 1 } else { o.min.max(2) }) as u16;
            out.push(t);
        }
        pos += (out.len() > before) as u32;
    }
    if !any && !o.unigrams && o.unigrams_if_none {
        return slots.into_iter().filter(|s| !s.filler).map(|s| s.t).collect();
    }
    out
}

/// Synonyms: each matched sequence is replaced by all variants of the group at the same position.
/// Multi-word variants get consecutive positions (like the synonym_graph graph, simplified).
fn apply_synonyms(syn: &Synonyms, toks: Vec<Token>) -> Vec<Token> {
    let mut out = Vec::new();
    let mut i = 0;
    charge(toks.iter().map(|t| 24 + t.term.len()).sum());
    let terms: Vec<String> = toks.iter().map(|t| t.term.clone()).collect();
    while i < toks.len() {
        match syn.at_start(&terms[i..]) {
            Some((len, g)) => {
                let base = toks[i].pos;
                let (s, e) = (toks[i].start, toks[i + len - 1].end);
                for variant in &syn.groups[g] {
                    for (k, w) in variant.iter().enumerate() {
                        charge(std::mem::size_of::<Token>() + w.len());
                        out.push(Token::word(w.clone(), base + k as u32, s as usize, e as usize));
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
    /// The tokens of a text. Where the filters may make far more than the text of it, there is a limit: over it the
    /// request ends with an error.
    pub fn analyze(&self, text: &str) -> Vec<Token> {
        if !self.may_grow(text) {
            return self.analyze_all(text);
        }
        // (a text that was accepted has no limit any more)
        if crate::memgov::is_acknowledged() {
            return match TURN.with_borrow(|t| matches!(t, Turn::Free)) {
                true => alone(|| self.analyze_all(text)),
                false => self.analyze_all(text),
            };
        }
        match self.limited(text, most_made()) {
            Some(toks) => toks,
            None => crate::memgov::raise(too_much()),
        }
    }

    /// The tokens of a text of a stored document, for the index of its segment. It was [checked](Analyzer::check) when
    /// it came, unless the field was added to the mapping later: `None` when there is too much of it then.
    /// `f` takes them within the [turn](alone) of the text: they are what takes the memory.
    pub fn analyze_stored<R>(&self, text: &str, f: impl FnOnce(Option<Vec<Token>>) -> R) -> R {
        alone(|| {
            f(if self.may_grow(text) {
                self.limited(text, most_built())
            } else {
                Some(self.analyze_all(text))
            })
        })
    }

    /// The tokens of a text that another copy has accepted: as many as there. Unlike those of a stored one they may be
    /// refused for want of memory, and the copy is made anew then.
    pub fn analyze_accepted(&self, text: &str) -> Vec<Token> {
        self.analyze_all(text)
    }

    /// [`Analyzer::analyze`] without a limit of its own.
    fn analyze_all(&self, text: &str) -> Vec<Token> {
        self.filtered(self.tokens(text), text)
    }

    /// The tokens, unless a filter holds more than about `most` on the way to them.
    fn limited(&self, text: &str, most: usize) -> Option<Vec<Token>> {
        struct Back(usize);
        impl Drop for Back {
            fn drop(&mut self) {
                PASS.set(self.0);
            }
        }
        let most = match multiplies(self) {
            true => most,
            // (as many tokens as a chain that does not grow at all, each a little longer: what fits into the memory of
            // the process may come in, as with that)
            false => most.max(text.len().saturating_mul(160)),
        };
        let _back = Back(PASS.replace(most));
        // (the steps are some seconds, and more only for a text that is itself long)
        let steps = (1usize << 32).max(text.len().saturating_mul(512));
        within_steps(most, steps, || self.analyze_all(text))
    }

    /// Whether the text may make so much that a limit is needed ([`within`] of the caller goes first).
    fn may_grow(&self, text: &str) -> bool {
        // (also of a chain that makes no more than the text: a long text of short words takes a multiple of its size as
        // tokens, and once a document is accepted nothing of it can be refused)
        let much = text.len().saturating_mul(self.growth) > unchecked();
        much && LEFT.get() == usize::MAX
    }

    /// Whether an index reads the text through [`crate::uax29::scan`], word by word, without a list of tokens.
    pub fn streams(&self) -> bool {
        matches!(
            (&self.char_filters[..], &self.tokenizer, &self.filters[..]),
            ([], Tokenizer::Standard { .. }, [] | [Filter::Lowercase])
        )
    }

    /// An error when the analysis of `text` makes too much.
    pub fn check(&self, text: &str) -> EsResult<()> {
        if self.may_grow(text) && self.limited(text, most_made()).is_none() {
            return Err(too_much());
        }
        Ok(())
    }
    /// Whether the chain may give several tokens at one position, or tokens that span positions.
    fn makes_graphs(&self) -> bool {
        // (the synonyms of version 0 are found again in the text of a query, see `ShardCtx::query_graph`)
        if matches!(self.filters.last(), Some(Filter::Synonyms(_))) {
            return false;
        }
        self.filters.iter().any(Filter::stacks)
            || match &self.tokenizer {
                Tokenizer::Kuromoji(o) => o.mode != crate::kuromoji::Mode::Normal && !o.discard_compound,
                Tokenizer::Nori(o) => o.mode == crate::nori::Decompound::Mixed,
                _ => false,
            }
    }
    /// The tokens with the types their tokenizer gives them (only `_analyze` shows them).
    pub fn analyze_typed(&self, text: &str) -> Vec<Token> {
        let mut toks = self.tokens(text);
        match self.tokenizer {
            Tokenizer::Standard { .. } | Tokenizer::StandardZwnj => {
                toks.iter_mut().for_each(|t| t.kind = crate::uax29::kind(&t.term));
            }
            Tokenizer::Icu { .. } => toks.iter_mut().for_each(|t| {
                t.kind = match crate::uax29::kind(&t.term) {
                    Kind::Hiragana | Kind::Katakana => Kind::Ideographic,
                    Kind::SoutheastAsian => Kind::Alphanum,
                    _ if t.term.chars().all(|c| is_ideo(c) || is_hiragana(c) || is_katakana(c)) => Kind::Ideographic,
                    k => k,
                }
            }),
            _ => {}
        }
        self.filtered(toks, text)
    }
    fn filtered(&self, mut toks: Vec<Token>, text: &str) -> Vec<Token> {
        // the positions of the words dropped at the end of the text, which no token shows
        let mut after = 0u32;
        let past = |toks: &[Token]| toks.last().map_or(0, |t| t.pos + 1);
        for f in &self.filters {
            next_pass(&toks, f.in_place());
            if let Filter::Shingle(o) = f {
                toks = shingles(o, toks, std::mem::take(&mut after), text.len());
                continue;
            }
            if matches!(f, Filter::CjkBigram) && !self.old && !self.tokenizer.tells_scripts() {
                continue;
            }
            let was = past(&toks);
            toks = f.apply(toks, text, self.old);
            if f.drops() {
                after += was.saturating_sub(past(&toks));
            }
        }
        if let Some(t) = toks.last_mut() {
            t.after = after.min(u8::MAX as u32) as u8;
        }
        toks
    }
    /// The tokens before the token filters, their offsets in the source text.
    pub fn tokens(&self, text: &str) -> Vec<Token> {
        UNSEEN.set(0);
        SO_FAR.set(0);
        // (the units of the text, and where each is in it)
        let units = !self.char_filters.is_empty()
            || matches!(
                self.tokenizer,
                Tokenizer::Icu { .. }
                    | Tokenizer::Kuromoji(_)
                    | Tokenizer::Nori(_)
                    | Tokenizer::SmartCn
                    | Tokenizer::Thai
            );
        charge(if units { text.len().saturating_mul(16) } else { 0 });
        let mut toks = Vec::new();
        if self.char_filters.is_empty() {
            self.tokenizer.tokenize(text, &mut toks);
            return toks;
        }
        let filtered = crate::charfilter::apply_all(&self.char_filters, text);
        self.tokenizer.tokenize(&filtered.text, &mut toks);
        for t in &mut toks {
            t.start = filtered.source[t.start as usize] as u32;
            t.end = (filtered.source[t.end as usize] as u32).max(t.start);
        }
        toks
    }
    /// How many positions these tokens of a text take, with those a filter emptied (`holes`) or without.
    pub fn positions(&self, text: &str, toks: &[Token], holes: bool) -> usize {
        match toks.last() {
            Some(t) if holes => t.pos as usize + 1 + t.after as usize,
            Some(_) => 1 + toks.windows(2).filter(|w| w[0].pos != w[1].pos).count(),
            None if holes => self.tokens(text).last().map_or(0, |t| t.pos as usize + 1),
            None => 0,
        }
    }
    /// How far a value of a field moves the next one, beside the gap between them: by its positions, also those a filter
    /// emptied at its end, and by none when it has no token. (Indices made before version 3 count one more than the last
    /// token, also without any.)
    pub fn moves_on(&self, text: &str, toks: &[Token]) -> u32 {
        if self.old {
            return toks.iter().map(|t| t.pos).max().unwrap_or(0) + 1;
        }
        self.positions(text, toks, true) as u32
    }
    /// Whether a term of more than `most` bytes may come of the text: the tokenizers cut at spaces and at their longest
    /// token, and the filters make a term little longer.
    pub fn may_exceed(&self, text: &str, most: usize) -> bool {
        // (a unit of UTF-16 is three bytes at the most, and a filter may write a few characters for one)
        let short = |units: usize| units.saturating_mul(12) <= most;
        let cut = match &self.tokenizer {
            Tokenizer::Standard { max_len } | Tokenizer::Whitespace { max_len } | Tokenizer::Letter { max_len } => {
                short(*max_len)
            }
            Tokenizer::StandardZwnj | Tokenizer::Icu { .. } => true,
            Tokenizer::EdgeNgram { max, .. } => short(*max),
            _ => false,
        };
        if cut || text.len() <= most / 4 {
            return false;
        }
        matches!(self.tokenizer, Tokenizer::Keyword)
            || !self.char_filters.is_empty()
            || text.split(char::is_whitespace).any(|w| w.len() > most / 4)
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

impl Tokenizer {
    /// Whether the types of its tokens say what script they are of, by which Lucene's `CJKBigramFilter` goes.
    fn tells_scripts(&self) -> bool {
        matches!(
            self,
            Tokenizer::Standard { .. } | Tokenizer::StandardZwnj | Tokenizer::Icu { .. }
        )
    }
}

/// Lucene's `CJKBigramFilter` (no unigrams): the characters of adjacent CJK tokens form overlapping bigrams;
/// a lone character stays a unigram. Positions follow the increments, as Lucene counts them.
/// A synonym is of no script, unless the index is an `old` one.
fn cjk_bigram(toks: Vec<Token>, text: &str, old: bool) -> Vec<Token> {
    let cjk_token = |t: &Token| (old || t.kind != Kind::Synonym) && cjk_token(&t.term);
    // (term, position increment, start, end, type)
    let mut out: Vec<(String, u32, usize, usize, Kind)> = Vec::new();
    let mut prev_pos: i64 = -1;
    let mut i = 0;
    while i < toks.len() {
        let inc = (toks[i].pos as i64 - prev_pos).max(0) as u32;
        if !cjk_token(&toks[i]) {
            prev_pos = toks[i].pos as i64;
            out.push((
                toks[i].term.clone(),
                inc,
                toks[i].start as usize,
                toks[i].end as usize,
                toks[i].kind,
            ));
            i += 1;
            continue;
        }
        // a run of adjacent CJK tokens, as characters with their offsets
        let mut chars: Vec<(char, usize, usize)> = Vec::new();
        let mut j = i;
        while j < toks.len() && cjk_token(&toks[j]) && (j == i || toks[j].start == toks[j - 1].end) {
            let t = &toks[j];
            let n = t.term.chars().count();
            // (as long as its text, in the units of Java: a char filter may have made it of something else, and the
            // characters of the source may take other numbers of bytes)
            let of = text.get(t.start as usize..t.end as usize).unwrap_or("");
            let same_len = of.chars().count() == n && of.encode_utf16().count() == t.term.encode_utf16().count();
            let mut at = t.start;
            for c in t.term.chars() {
                let bytes = if same_len {
                    of[(at - t.start) as usize..].chars().next().map_or(0, char::len_utf8)
                } else {
                    0
                };
                // (offsets per character when the token covers its text as is; else the token's own)
                let (s, e) = match same_len {
                    true => (at, at + bytes as u32),
                    false => (t.start, t.end),
                };
                at += bytes as u32;
                chars.push((c, s as usize, e as usize));
            }
            // (per character: itself, and its bigram twice, as a tuple and as a token)
            charge(n * 160);
            prev_pos = t.pos as i64;
            j += 1;
        }
        if chars.len() == 1 {
            out.push((chars[0].0.to_string(), inc, chars[0].1, chars[0].2, Kind::Single));
        } else {
            for (k, w) in chars.windows(2).enumerate() {
                out.push((
                    format!("{}{}", w[0].0, w[1].0),
                    if k == 0 { inc } else { 1 },
                    w[0].1,
                    w[1].2,
                    Kind::Double,
                ));
            }
        }
        i = j;
    }
    let mut pos: i64 = -1;
    out.into_iter()
        .map(|(term, inc, start, end, kind)| {
            pos += inc as i64;
            let mut t = Token::word(term, pos.max(0) as u32, start, end);
            t.kind = kind;
            t
        })
        .collect()
}

fn std_analyzer(name: &str, filters: Vec<Filter>) -> Analyzer {
    Analyzer {
        name: name.into(),
        tokenizer: Tokenizer::Standard { max_len: 255 },
        filters,
        approximate: false,
        char_filters: vec![],
        graph: false,
        search_only: vec![],
        growth: 1,
        gap: None,
        old: false,
    }
}

/// Built-in analyzer by name.
pub fn builtin(name: &str) -> Option<Analyzer> {
    let mut a = builtin_chain(name)?;
    a.graph = a.makes_graphs();
    a.growth = growth(&a);
    Some(a)
}

fn builtin_chain(name: &str) -> Option<Analyzer> {
    use crate::snowball::Lang as A;
    Some(match name {
        "standard" | "default" => std_analyzer(name, vec![Filter::Lowercase]),
        "simple" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Letter { max_len: 255 },
            filters: vec![Filter::Lowercase],
            approximate: false,
            char_filters: vec![],
            graph: false,
            search_only: vec![],
            growth: 1,
            gap: None,
            old: false,
        },
        // the `simple` analyzer followed by the English stop words
        "stop" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Letter { max_len: 255 },
            filters: vec![Filter::Lowercase, Filter::Stop(Arc::new(crate::stem::english_stop()))],
            approximate: false,
            char_filters: vec![],
            graph: false,
            search_only: vec![],
            growth: 1,
            gap: None,
            old: false,
        },
        "whitespace" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Whitespace { max_len: 255 },
            filters: vec![],
            approximate: false,
            char_filters: vec![],
            graph: false,
            search_only: vec![],
            growth: 1,
            gap: None,
            old: false,
        },
        "keyword" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Keyword,
            filters: vec![],
            approximate: false,
            char_filters: vec![],
            graph: false,
            search_only: vec![],
            growth: 1,
            gap: None,
            old: false,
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
            char_filters: vec![],
            graph: false,
            search_only: vec![],
            growth: 1,
            gap: None,
            old: false,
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
            tokenizer: Tokenizer::Icu { nfkc: true, old: false },
            filters: vec![Filter::IcuFold],
            approximate: false,
            char_filters: vec![],
            graph: false,
            search_only: vec![],
            growth: 1,
            gap: None,
            old: false,
        },
        "thai" => Analyzer {
            name: name.into(),
            tokenizer: Tokenizer::Thai,
            filters: vec![
                Filter::Lowercase,
                Filter::DecimalDigit,
                Filter::Stop(Arc::new(THAI_STOP.split_whitespace().map(String::from).collect())),
            ],
            approximate: false,
            char_filters: vec![],
            graph: false,
            search_only: vec![],
            growth: 1,
            gap: None,
            old: false,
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
            char_filters: vec![],
            graph: false,
            search_only: vec![],
            growth: 1,
            gap: None,
            old: false,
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
            char_filters: vec![],
            graph: false,
            search_only: vec![],
            growth: 1,
            gap: None,
            old: false,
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
            char_filters: vec![],
            graph: false,
            search_only: vec![],
            growth: 1,
            gap: None,
            old: false,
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

/// What the analysis settings of an index are read with.
#[derive(Clone, Copy)]
struct Cx<'a> {
    version: u32,
    files: &'a Files,
    parts: &'a Parts,
}

/// The character filters and tokenizers the settings define by name, read once however many times analyzers name
/// them: a name of a few bytes stands for rules of any size.
#[derive(Default)]
struct Parts {
    char_filters: std::cell::RefCell<HashMap<String, CharFilter>>,
    tokenizers: std::cell::RefCell<HashMap<String, Tokenizer>>,
    filters: std::cell::RefCell<HashMap<String, Step>>,
}

/// What `read` makes of the definition called `name`: the one made before, if there is one.
fn once<T: Clone>(
    made: &std::cell::RefCell<HashMap<String, T>>,
    name: &str,
    read: impl FnOnce() -> EsResult<T>,
) -> EsResult<T> {
    if let Some(x) = made.borrow().get(name) {
        return Ok(x.clone());
    }
    let x = read()?;
    made.borrow_mut().insert(name.to_string(), x.clone());
    Ok(x)
}

/// `Strings.hasText`.
fn has_text(s: &str) -> bool {
    s.chars().any(|c| !c.is_whitespace())
}

/// `String.trim`.
fn java_trim(s: &str) -> &str {
    s.trim_matches(|c| c <= ' ')
}

impl Cx<'_> {
    /// A list of a setting: an array, or words separated by commas.
    fn list(&self, d: &J, name: &str) -> Option<Vec<String>> {
        let text = |v: &J| match v {
            J::String(s) => Some(s.clone()),
            J::Null => None,
            v => Some(v.to_string()),
        };
        match d.get(name) {
            _ if self.version == 0 => string_list(d, name),
            None | Some(J::Null | J::Object(_)) => None,
            Some(J::Array(a)) => Some(a.iter().filter_map(text).collect()),
            Some(v) => Some(
                text(v)?
                    .split(',')
                    .map(|w| java_trim(w).to_string())
                    .filter(|w| !w.is_empty())
                    .collect(),
            ),
        }
    }

    /// The text of the file a setting names.
    fn file(&self, d: &J, setting: &str) -> EsResult<Option<&str>> {
        match d.get(setting).and_then(|p| p.as_str()) {
            None => Ok(None),
            Some(path) => match self.files.of(d, path) {
                Some(text) => Ok(Some(text)),
                None => Err(EsError::illegal(format!("IOException while reading {setting}: {path}"))),
            },
        }
    }

    /// `Analysis.getWordList`: the lines of the file `NAME_path` names (no comments), else the setting itself.
    fn words(&self, d: &J, name: &str) -> EsResult<Option<Vec<String>>> {
        Ok(match self.file(d, &format!("{name}_path"))? {
            Some(text) => Some(
                text.lines()
                    .filter(|l| has_text(l) && !l.starts_with('#'))
                    .map(|l| java_trim(l).to_string())
                    .collect(),
            ),
            None => self.list(d, name),
        })
    }

    /// `Analysis.getWordSet`.
    fn word_set(&self, d: &J, name: &str) -> EsResult<Option<WordSet>> {
        let ignore_case = flag(d, &format!("{name}_case"), false);
        Ok(self.words(d, name)?.map(|w| WordSet::new(w, ignore_case)))
    }

    /// `Analysis.parseWords` for stop words: words and names of lists (`_english_`), or a file.
    fn stop_list(
        &self,
        d: &J,
        named: &dyn Fn(&str) -> Option<std::collections::HashSet<String>>,
    ) -> EsResult<Option<std::collections::HashSet<String>>> {
        if d.get("stopwords").and_then(|x| x.as_str()) == Some("_none_") {
            return Ok(Some(Default::default()));
        }
        let Some(words) = self.list(d, "stopwords") else {
            return Ok(self.words(d, "stopwords")?.map(|w| w.into_iter().collect()));
        };
        let mut out = std::collections::HashSet::new();
        // (a list is made of the text of a file: once for a name, however often that comes)
        let mut seen = std::collections::HashSet::new();
        for w in words {
            if !seen.insert(w.clone()) {
                continue;
            }
            // (Elasticsearch has no list of this name: it is a word like others)
            let list = match w.as_str() {
                "_cjk_" if self.version > 0 => None,
                name => named(name),
            };
            match list {
                Some(list) => {
                    work(64 * list.len());
                    crate::util::in_time();
                    out.extend(list)
                }
                None => {
                    out.insert(w);
                }
            }
        }
        Ok(Some(out))
    }

    /// The rules of a user dictionary: those of the file, or those of the settings. Words come once.
    fn user_rules(&self, d: &J, word_of: &dyn Fn(&str) -> String) -> EsResult<Option<Vec<String>>> {
        let present = |name: &str| d.get(name).is_some_and(|v| !v.is_null());
        if present("user_dictionary") && present("user_dictionary_rules") {
            return Err(EsError::illegal(
                "It is not allowed to use [user_dictionary] in conjunction with [user_dictionary_rules]",
            ));
        }
        let rules = match self.file(d, "user_dictionary")? {
            Some(text) => Some(
                text.lines()
                    .filter(|l| has_text(l))
                    .map(|l| java_trim(l).to_string())
                    .collect(),
            ),
            None => self.list(d, "user_dictionary_rules"),
        };
        if self.version == 0 || !flag(d, "lenient", false) {
            return Ok(rules);
        }
        let mut seen = std::collections::HashSet::new();
        Ok(rules.map(|r: Vec<String>| {
            r.into_iter()
                .filter(|l| l.starts_with('#') || seen.insert(word_of(l)))
                .collect()
        }))
    }
}

/// The stop words of a list Elasticsearch names (`_german_`).
fn named_stop_words(name: &str) -> Option<std::collections::HashSet<String>> {
    use Language as L;
    let language = match name {
        "_none_" => return Some(Default::default()),
        "_english_" => return Some(crate::stem::english_stop()),
        "_thai_" => return Some(THAI_STOP.split_whitespace().map(String::from).collect()),
        "_arabic_" => L::Arabic,
        "_armenian_" => L::Armenian,
        "_basque_" => L::Basque,
        "_bengali_" => L::Bengali,
        "_brazilian_" => L::Brazilian,
        "_bulgarian_" => L::Bulgarian,
        "_catalan_" => L::Catalan,
        "_cjk_" => L::Cjk,
        "_czech_" => L::Czech,
        "_danish_" => L::Danish,
        "_dutch_" => L::Dutch,
        "_estonian_" => L::Estonian,
        "_finnish_" => L::Finnish,
        "_french_" => L::French,
        "_galician_" => L::Galician,
        "_german_" => L::German,
        "_greek_" => L::Greek,
        "_hindi_" => L::Hindi,
        "_hungarian_" => L::Hungarian,
        "_indonesian_" => L::Indonesian,
        "_irish_" => L::Irish,
        "_italian_" => L::Italian,
        "_latvian_" => L::Latvian,
        "_lithuanian_" => L::Lithuanian,
        "_norwegian_" => L::Norwegian,
        "_persian_" => L::Persian,
        "_portuguese_" => L::Portuguese,
        "_romanian_" => L::Romanian,
        "_russian_" => L::Russian,
        "_serbian_" => L::Serbian,
        "_sorani_" => L::Sorani,
        "_spanish_" => L::Spanish,
        "_swedish_" => L::Swedish,
        "_turkish_" => L::Turkish,
        _ => return None,
    };
    match stop_words(language) {
        Filter::Stop(words) => Some((*words).clone()),
        _ => None,
    }
}

/// A stop filter; with `ignore_case` words are compared in lower case.
fn stop_filter(words: std::collections::HashSet<String>, ignore_case: bool) -> Filter {
    match ignore_case {
        true => Filter::StopSet(WordSet::new(words, true)),
        false => Filter::Stop(Arc::new(words)),
    }
}

/// How a synonym filter reads its rules through a filter that stands before it.
#[derive(Clone)]
enum ForSynonyms {
    /// through the filter itself
    Same,
    /// as if the filter were not there
    Skipped,
    Instead(Filter),
    Refused,
}

/// A token filter of a chain.
#[derive(Clone)]
struct Step {
    name: String,
    filters: Vec<Filter>,
    synonyms: ForSynonyms,
    search_only: bool,
}

/// The chain before a filter.
struct Before<'a> {
    char_filters: &'a [CharFilter],
    tokenizer: &'a Tokenizer,
    steps: &'a [Step],
}

impl Before<'_> {
    /// The analyzer the rules of a synonym filter are read with.
    fn for_synonyms(&self) -> EsResult<Analyzer> {
        // (a chain of its own for each filter of synonyms: with many of them that is a square)
        let rules = |f: &Filter| match f {
            Filter::Synonyms(s) => s.groups.len(),
            Filter::StemOverride(stems) => stems.len(),
            _ => 0,
        };
        let filters = self.steps.iter().flat_map(|s| &s.filters);
        let chars = self.char_filters.iter().map(CharFilter::rules);
        let all: usize = filters.map(|f| 1 + rules(f)).chain(chars.map(|n| 1 + n)).sum();
        work(16 * (all + self.steps.len()));
        crate::util::in_time();
        let mut filters = Vec::new();
        for s in self.steps {
            match &s.synonyms {
                ForSynonyms::Same => filters.extend(s.filters.iter().cloned()),
                ForSynonyms::Skipped => {}
                ForSynonyms::Instead(f) => filters.push(f.clone()),
                ForSynonyms::Refused => {
                    return Err(EsError::illegal(format!(
                        "Token filter [{}] cannot be used to parse synonyms",
                        s.name
                    )))
                }
            }
        }
        Ok(assemble(
            "synonyms",
            self.char_filters.to_vec(),
            self.tokenizer.clone(),
            filters,
        ))
    }
}

/// `synonym` / `synonym_graph`.
fn synonym_step(graph: bool, name: &str, d: &J, cx: Cx, before: &Before) -> EsResult<Filter> {
    let present = |k: &str| d.get(k).is_some_and(|v| !v.is_null());
    let updateable = flag(d, "updateable", false);
    let (rules, origin) = if let Some(names) = crate::analysis_files::set_names(d) {
        if !updateable {
            return Err(EsError::illegal(
                "Can't apply [synonyms_set]! Loading synonyms from index is supported only for search time synonyms!",
            ));
        }
        let texts = names.iter().filter_map(|n| cx.files.set(n)).filter(|t| !t.is_empty());
        (
            texts.collect::<Vec<_>>().join("\n"),
            format!("[{}] synonyms_sets in .synonyms index", names.join(", ")),
        )
    } else if let Some(text) = cx.file(d, "synonyms_path")? {
        // (the file, also where the settings have synonyms of their own)
        let path = d.get("synonyms_path").and_then(|x| x.as_str()).unwrap_or("");
        (text.to_string(), path.to_string())
    } else if present("synonyms") {
        (
            cx.list(d, "synonyms").unwrap_or_default().join("\n"),
            format!("'{name}' analyzer settings"),
        )
    } else {
        return Err(EsError::illegal(
            "synonym requires either `synonyms`, `synonyms_set` or `synonyms_path` to be configured",
        ));
    };
    let chain = before.for_synonyms()?;
    let wordnet = d
        .get("format")
        .and_then(|x| x.as_str())
        .is_some_and(|f| f.eq_ignore_ascii_case("wordnet"));
    let map = crate::synonyms::parse(
        &rules,
        wordnet,
        flag(d, "expand", true),
        flag(d, "lenient", updateable),
        &|s| chain.analyze(s),
        &origin,
    )?;
    let map = Arc::new(map);
    Ok(match graph {
        true => Filter::SynonymGraph(map),
        false => Filter::SynonymFlat(map),
    })
}

/// A runtime exception of a filter factory.
fn runtime(reason: impl Into<String>) -> EsError {
    EsError::new(500, "runtime_exception", reason)
}

/// `word_delimiter` / `word_delimiter_graph`.
fn word_delimiter_options(d: &J, cx: Cx) -> EsResult<Arc<WordDelimiter>> {
    let mut o = WordDelimiter {
        generate_words: flag(d, "generate_word_parts", true),
        generate_numbers: flag(d, "generate_number_parts", true),
        catenate_words: flag(d, "catenate_words", false),
        catenate_numbers: flag(d, "catenate_numbers", false),
        catenate_all: flag(d, "catenate_all", false),
        preserve_original: flag(d, "preserve_original", false),
        split_on_case: flag(d, "split_on_case_change", true),
        split_on_numerics: flag(d, "split_on_numerics", true),
        possessive: flag(d, "stem_english_possessive", true),
        ignore_keywords: flag(d, "ignore_keywords", false),
        adjust_offsets: flag(d, "adjust_offsets", true),
        protected: cx.word_set(d, "protected_words")?,
        ..WordDelimiter::default()
    };
    if let Some(rules) = cx.words(d, "type_table")? {
        o.types = crate::tokengraph::parse_types(&rules).map_err(runtime)?;
    }
    Ok(Arc::new(o))
}

/// `stemmer_override`: rules `a, b => stem`.
fn stem_overrides(rules: &[String]) -> EsResult<HashMap<String, Arc<str>>> {
    let mut out = HashMap::new();
    for rule in rules {
        let invalid = || runtime(format!("Invalid Keyword override Rule:{rule}"));
        let sides: Vec<&str> = rule.split("=>").collect();
        let [words, stem] = sides[..] else {
            return Err(invalid());
        };
        let stem = java_trim(stem);
        if stem.is_empty() || stem.contains(',') {
            return Err(invalid());
        }
        // (one for all of its words)
        let stem: Arc<str> = stem.into();
        for w in words.split(',') {
            let w = java_trim(w);
            if w.is_empty() {
                return Err(invalid());
            }
            charge(w.len() + 64);
            // (the first rule of a word holds)
            out.entry(w.to_string()).or_insert_with(|| stem.clone());
        }
    }
    Ok(out)
}

/// A whole number of a setting.
fn int(d: &J, name: &str, default: usize) -> EsResult<usize> {
    match d.get(name) {
        None | Some(J::Null) => Ok(default),
        Some(v) => v
            .as_u64()
            .or_else(|| v.as_str()?.trim().parse().ok())
            .map(|n| n as usize)
            .ok_or_else(|| {
                let shown = v.as_str().map_or_else(|| v.to_string(), String::from);
                EsError::illegal(format!("Failed to parse value [{shown}] for setting [{name}]"))
            }),
    }
}

/// A token filter of an analyzer of version 1 or later, given as [`parse_filter`] takes it.
fn filter_step(spec: &J, defs: &J, cx: Cx, before: &Before) -> EsResult<Step> {
    let read = || read_filter_step(spec, defs, cx, before);
    match spec {
        // (synonyms are read with what stands before them, all others are the same in every chain)
        J::String(name)
            if defs
                .get(name)
                .and_then(|d| d["type"].as_str())
                .is_some_and(|t| !matches!(t, "synonym" | "synonym_graph")) =>
        {
            once(&cx.parts.filters, name, read)
        }
        _ => read(),
    }
}

fn read_filter_step(spec: &J, defs: &J, cx: Cx, before: &Before) -> EsResult<Step> {
    let empty = J::Object(Default::default());
    let (name, t, d) = match spec {
        J::String(name) => match defs.get(name) {
            Some(d) => (name.clone(), d.get("type").and_then(|x| x.as_str()).unwrap_or(""), d),
            None => (name.clone(), name.as_str(), &empty),
        },
        J::Object(_) => {
            let t = spec.get("type").and_then(|x| x.as_str()).unwrap_or("");
            (format!("__anonymous__{t}"), t, spec)
        }
        _ => return Err(EsError::illegal("a token filter is a name or a definition")),
    };
    let mut synonyms = ForSynonyms::Same;
    let mut search_only = false;
    let one = match t {
        "synonym" | "synonym_graph" => {
            synonyms = ForSynonyms::Skipped;
            search_only = flag(d, "updateable", false);
            synonym_step(t == "synonym_graph", &name, d, cx, before)?
        }
        "flatten_graph" => Filter::FlattenGraph,
        "word_delimiter" => {
            synonyms = ForSynonyms::Refused;
            Filter::WordDelimiter(word_delimiter_options(d, cx)?)
        }
        "word_delimiter_graph" => {
            synonyms = ForSynonyms::Refused;
            Filter::WordDelimiterGraph(word_delimiter_options(d, cx)?)
        }
        "dictionary_decompounder" => {
            synonyms = ForSynonyms::Skipped;
            let words = cx.word_set(d, "word_list")?.ok_or_else(|| {
                EsError::illegal(format!(
                    "word_list must be provided for [{name}], either as a path to a file, or directly"
                ))
            })?;
            Filter::Decompound(Decompounder::new(
                &words,
                int(d, "min_word_size", 5)?,
                int(d, "min_subword_size", 2)?.max(1),
                int(d, "max_subword_size", 15)?,
            ))
        }
        "keyword_marker" => {
            let present = |k: &str| d.get(k).is_some_and(|v| !v.is_null());
            search_only = flag(d, "updateable", false);
            if present("keywords_pattern") {
                if present("keywords") || present("keywords_path") {
                    return Err(EsError::illegal(
                        "cannot specify both `keywords_pattern` and `keywords` or `keywords_path`",
                    ));
                }
                // (a Java regular expression)
                return Err(EsError::unsupported(
                    "[keywords_pattern] of the [keyword_marker] token filter",
                ));
            }
            let words = cx.words(d, "keywords")?.ok_or_else(|| {
                EsError::illegal(
                    "keyword filter requires either `keywords`, `keywords_path`, or `keywords_pattern` to be configured",
                )
            })?;
            let ignore_case = flag(d, "ignore_case", false) || flag(d, "keywords_case", false);
            Filter::KeywordMarker(WordSet::new(words, ignore_case))
        }
        "stemmer_override" => {
            let rules = cx.words(d, "rules")?.ok_or_else(|| {
                EsError::illegal("stemmer override filter requires either `rules` or `rules_path` to be configured")
            })?;
            Filter::StemOverride(Arc::new(stem_overrides(&rules)?))
        }
        "keep" => {
            let present = |k: &str| d.get(k).is_some_and(|v| !v.is_null());
            if present("keep_words") == present("keep_words_path") {
                return Err(EsError::illegal(
                    "keep requires either `keep_words` or `keep_words_path` to be configured",
                ));
            }
            no_position_increments(d)?;
            Filter::Keep(cx.word_set(d, "keep_words")?.unwrap_or_default())
        }
        "stop" => {
            no_position_increments(d)?;
            keeps_trailing(d, "stop")?;
            let words = cx.stop_list(d, &named_stop_words)?;
            stop_filter(
                words.unwrap_or_else(crate::stem::english_stop),
                flag(d, "ignore_case", false),
            )
        }
        "ja_stop" => {
            keeps_trailing(d, "ja_stop")?;
            let named = |w: &str| (w == "_japanese_").then(|| japanese_stop_words().collect());
            let words = cx.stop_list(d, &named)?;
            stop_filter(
                words.unwrap_or_else(|| japanese_stop_words().collect()),
                flag(d, "ignore_case", false),
            )
        }
        "smartcn_stop" => {
            keeps_trailing(d, "smartcn_stop")?;
            let list = || SMARTCN_STOP.split(' ').map(String::from).collect();
            let named = |w: &str| (w == "_smartcn_").then(list);
            let words = cx.stop_list(d, &named)?;
            stop_filter(words.unwrap_or_else(list), flag(d, "ignore_case", false))
        }
        "elision" => match cx.word_set(d, "articles")? {
            Some(articles) => Filter::ElisionSet(articles),
            // the filter used by its name; a definition has to list the articles
            None if std::ptr::eq(d, &empty) => elision(FRENCH_ARTICLES),
            None => {
                return Err(EsError::illegal(
                    "elision filter requires [articles] or [articles_path] setting",
                ))
            }
        },
        "asciifolding" if cx.version > 1 => {
            let both = strict_flag(d, "preserve_original")?;
            if both {
                synonyms = ForSynonyms::Instead(Filter::Ascii { both: false });
            }
            Filter::Ascii { both }
        }
        "lowercase" if cx.version > 1 => match d.get("language").filter(|l| !l.is_null()) {
            None => Filter::Lowercase,
            Some(l) => match l.as_str().map(str::to_lowercase).as_deref() {
                Some("greek") => Filter::GreekLowercase,
                Some("irish") => Filter::IrishLowercase,
                Some("turkish") => Filter::TurkishLowercase,
                _ => {
                    let l = l.as_str().map_or_else(|| l.to_string(), str::to_lowercase);
                    return Err(EsError::illegal(format!("language [{l}] not support for lower case")));
                }
            },
        },
        "icu_folding" if cx.version > 1 => {
            reject_settings(d, "the [icu_folding] token filter", &["unicode_set_filter"])?;
            Filter::IcuFold
        }
        "icu_normalizer" if cx.version > 1 => {
            let what = "the [icu_normalizer] token filter";
            reject_settings(d, what, &["unicode_set_filter"])?;
            // (`mode` changes nothing in Elasticsearch either)
            use crate::folding::Form;
            Filter::IcuForm(match d.get("name").and_then(|n| n.as_str()).unwrap_or("nfkc_cf") {
                "nfkc_cf" => Form::NfkcCf,
                "nfkc" => Form::Nfkc,
                "nfc" => Form::Nfc,
                other => return Err(EsError::unsupported(format!("[name: {other}] of {what}"))),
            })
        }
        "edge_ngram" | "edgeNGram" if cx.version > 1 => {
            synonyms = ForSynonyms::Refused;
            let (min, max) = gram_bounds(d)?;
            let back = match d.get("side").and_then(|s| s.as_str()) {
                None | Some("front") => false,
                Some("back") => true,
                Some(other) => return Err(EsError::illegal(format!("invalid side: {other}"))),
            };
            Filter::EdgeNgram {
                min,
                max,
                back,
                original: strict_flag(d, "preserve_original")?,
            }
        }
        "asciifolding" if flag(d, "preserve_original", false) => {
            synonyms = ForSynonyms::Instead(Filter::AsciiFolding);
            Filter::AsciiFoldingBoth
        }
        "kuromoji_part_of_speech" => Filter::Dictionary(DictionaryStep::JapaneseStopTags(
            cx.words(d, "stoptags")?.map(|t| Arc::new(t.into_iter().collect())),
        )),
        "nori_part_of_speech" => Filter::Dictionary(DictionaryStep::KoreanStopTags(korean_stop_tags(d, cx)?)),
        // (`name` was not read before)
        "snowball" if cx.version > 2 => {
            let given = d.get("language").filter(|v| !v.is_null()).or_else(|| d.get("name"));
            let given = given.filter(|v| !v.is_null()).map(crate::mapping::json_word);
            Filter::Snowball(snowball_class(given.as_deref().unwrap_or("English"))?)
        }
        "kuromoji_stemmer" if cx.version > 2 => match int(d, "minimum_length", 4)? {
            0 => return Err(EsError::illegal("minimumKatakanaLength must be >=1")),
            n => Filter::KatakanaStem(n),
        },
        "kuromoji_readingform" => Filter::JapaneseReading(flag(d, "use_romaji", false)),
        "kuromoji_number" => Filter::Numbers(&crate::cjkfilters::JAPANESE),
        "nori_number" => Filter::Numbers(&crate::cjkfilters::KOREAN),
        "kuromoji_completion" => Filter::JapaneseCompletion(
            d.get("mode")
                .and_then(|x| x.as_str())
                .is_some_and(|m| m.eq_ignore_ascii_case("query")),
        ),
        _ => {
            if matches!(t, "edge_ngram" | "edgeNGram" | "shingle") {
                synonyms = ForSynonyms::Refused;
            }
            return Ok(Step {
                filters: parse_filter(spec, defs)?,
                name,
                synonyms,
                search_only,
            });
        }
    };
    Ok(Step {
        name,
        filters: vec![one],
        synonyms,
        search_only,
    })
}

/// A switch that is off unless the settings say `true`; anything else but `false` is an error.
fn strict_flag(d: &J, name: &str) -> EsResult<bool> {
    let shown = match d.get(name) {
        None | Some(J::Null) => return Ok(false),
        Some(J::String(s)) => s.clone(),
        Some(v) => v.to_string(),
    };
    match shown.as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(EsError::illegal(format!(
            "Failed to parse value [{shown}] as only [true] or [false] are allowed."
        ))),
    }
}

fn no_position_increments(d: &J) -> EsResult<()> {
    match d.get("enable_position_increments") {
        Some(v) if !v.is_null() => Err(EsError::illegal(
            "enable_position_increments is not supported anymore. Please fix your analysis chain",
        )),
        _ => Ok(()),
    }
}

/// `remove_trailing: false` (a stop word the user may still be typing) is not implemented.
fn keeps_trailing(d: &J, what: &str) -> EsResult<()> {
    match flag(d, "remove_trailing", true) {
        true => Ok(()),
        false => Err(EsError::unsupported(format!(
            "[remove_trailing: false] of the [{what}] token filter"
        ))),
    }
}

fn korean_stop_tags(d: &J, cx: Cx) -> EsResult<u64> {
    let tags = cx.words(d, "stoptags")?;
    let Some(tags) = tags else {
        return Ok(crate::nori::tag_mask(crate::nori::DEFAULT_STOP_TAGS).unwrap_or(0));
    };
    let mut mask = 0;
    for tag in &tags {
        mask |= crate::nori::tag_mask([tag.as_str()]).ok_or_else(|| {
            EsError::illegal(format!(
                "No enum constant org.apache.lucene.analysis.ko.POS.Tag.{}",
                tag.to_uppercase()
            ))
        })?;
    }
    Ok(mask)
}

/// A character filter, given as a token filter is.
fn parse_char_filter(spec: &J, defs: &J, cx: Cx) -> EsResult<CharFilter> {
    match spec {
        J::String(name) => once(&cx.parts.char_filters, name, || read_char_filter(spec, defs, cx)),
        _ => read_char_filter(spec, defs, cx),
    }
}

fn read_char_filter(spec: &J, defs: &J, cx: Cx) -> EsResult<CharFilter> {
    let empty = J::Object(Default::default());
    let (t, d) = match spec {
        J::String(name) => match defs.get(name) {
            Some(d) => (d.get("type").and_then(|x| x.as_str()).unwrap_or(""), d),
            None => (name.as_str(), &empty),
        },
        J::Object(_) => (spec.get("type").and_then(|x| x.as_str()).unwrap_or(""), spec),
        _ => return Err(EsError::illegal("a character filter is a name or a definition")),
    };
    Ok(match t {
        "mapping" => {
            let rules = cx.words(d, "mappings")?.ok_or_else(|| {
                EsError::illegal("mapping requires either `mappings` or `mappings_path` to be configured")
            })?;
            CharFilter::Mapping(Arc::new(crate::charfilter::Mapping::parse(&rules)?))
        }
        "kuromoji_iteration_mark" => CharFilter::IterationMark {
            kanji: flag(d, "normalize_kanji", true),
            kana: flag(d, "normalize_kana", true),
        },
        other => return Err(EsError::unsupported(format!("character filter [{other}]"))),
    })
}

/// Puts an analyzer together: the filters that read dictionary attributes go into the tokenizer when nothing
/// stands between, and the tokenizer gives out the attributes when a filter further on reads them.
fn assemble(name: &str, char_filters: Vec<CharFilter>, mut tokenizer: Tokenizer, filters: Vec<Filter>) -> Analyzer {
    let mut rest: Vec<Filter> = Vec::with_capacity(filters.len());
    for f in filters {
        match (&f, &mut tokenizer) {
            _ if !rest.is_empty() => {}
            (Filter::Dictionary(DictionaryStep::JapaneseBaseForm), Tokenizer::Kuromoji(o)) => {
                o.base_form = true;
                continue;
            }
            // (the words of a user dictionary have parts of speech of their own)
            (Filter::Dictionary(DictionaryStep::JapaneseStopTags(tags)), Tokenizer::Kuromoji(o))
                if o.stop.is_none() && o.user.is_none() =>
            {
                o.stop = Some(crate::kuromoji::stop_tags(tags.as_deref()));
                continue;
            }
            (Filter::Dictionary(DictionaryStep::KoreanStopTags(mask)), Tokenizer::Nori(o)) => {
                o.stop |= mask;
                continue;
            }
            (Filter::Dictionary(DictionaryStep::KoreanReading), Tokenizer::Nori(o)) => {
                o.reading = true;
                continue;
            }
            (Filter::Dictionary(_), Tokenizer::Kuromoji(_) | Tokenizer::Nori(_)) => {}
            (Filter::Dictionary(_), _) => continue,
            _ => {}
        }
        rest.push(f);
    }
    let reads = rest.iter().any(|f| {
        matches!(
            f,
            Filter::Dictionary(_) | Filter::JapaneseReading(_) | Filter::JapaneseCompletion(_)
        )
    });
    match &mut tokenizer {
        Tokenizer::Kuromoji(o) => o.attributes = reads,
        Tokenizer::Nori(o) => o.attributes = reads,
        _ => {}
    }
    let mut a = Analyzer {
        growth: 1,
        gap: None,
        old: false,
        name: name.to_string(),
        char_filters,
        tokenizer,
        filters: rest,
        approximate: false,
        graph: false,
        search_only: Vec::new(),
    };
    a.graph = a.makes_graphs();
    a.growth = growth(&a);
    a
}

/// A built-in analyzer as indices of version 1 have it.
fn of_version_1(mut a: Analyzer) -> Analyzer {
    match &mut a.tokenizer {
        Tokenizer::Icu { old, .. } => *old = true,
        t @ Tokenizer::Whitespace { .. } => *t = Tokenizer::OldWhitespace,
        _ => {}
    }
    for f in &mut a.filters {
        if matches!(f, Filter::IcuFold) {
            *f = Filter::IcuFolding;
        }
    }
    a
}

/// A built-in analyzer with options of its own (`{"type": "german", "stopwords": […]}`).
fn configured(name: &str, t: &str, d: &J, cx: Cx) -> EsResult<Analyzer> {
    let mut a = builtin(t).ok_or_else(|| EsError::illegal(format!("Unknown analyzer type [{t}] for [{name}]")))?;
    a.name = name.to_string();
    if cx.version < 2 {
        a = of_version_1(a);
    }
    a.old = cx.version < 3;
    if cx.version == 0 {
        return Ok(a);
    }
    // the analyzers that take no stop words
    let fixed = matches!(
        t,
        "simple" | "whitespace" | "keyword" | "nori" | "smartcn" | "icu_analyzer"
    );
    let japanese = |w: &str| (w == "_japanese_").then(|| japanese_stop_words().collect());
    let stop = match t {
        _ if fixed => None,
        "kuromoji" => cx.stop_list(d, &japanese)?,
        _ => cx.stop_list(d, &named_stop_words)?,
    };
    if let Some(words) = stop {
        let filter = stop_filter(words, flag(d, "stopwords_case", false));
        match a.filters.iter().rposition(|f| matches!(f, Filter::Stop(_))) {
            Some(i) => a.filters[i] = filter,
            None => a.filters.push(filter),
        }
    }
    if !fixed && cx.words(d, "stem_exclusion")?.is_some_and(|w| !w.is_empty()) {
        return Err(EsError::unsupported(format!(
            "setting [stem_exclusion] of the [{t}] analyzer"
        )));
    }
    match t {
        "standard" if d.get("max_token_length").is_some() => {
            a.tokenizer = tokenizer_of("standard", d, cx)?;
        }
        "kuromoji" => {
            if let (Tokenizer::Kuromoji(o), Tokenizer::Kuromoji(own)) =
                (&mut a.tokenizer, tokenizer_of("kuromoji_tokenizer", d, cx)?)
            {
                (o.mode, o.user) = (own.mode, own.user);
                if o.user.is_some() {
                    // (its words have parts of speech of their own)
                    o.stop = None;
                    o.attributes = true;
                    a.filters
                        .insert(0, Filter::Dictionary(DictionaryStep::JapaneseStopTags(None)));
                }
            }
        }
        "nori" => {
            if let (Tokenizer::Nori(o), Tokenizer::Nori(own)) =
                (&mut a.tokenizer, tokenizer_of("nori_tokenizer", d, cx)?)
            {
                (o.mode, o.user, o.stop) = (own.mode, own.user, korean_stop_tags(d, cx)?);
            }
        }
        _ => {}
    }
    a.graph = a.makes_graphs();
    Ok(a)
}

/// A token filter given by name (one defined in the index settings, or a type used with its defaults) or as
/// an inline definition. The filters of version 0; later versions come here for those that did not change.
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
            // the groups of one word only: they grow with its next line
            let mut own = std::collections::HashMap::<usize, std::collections::HashSet<Vec<String>>>::new();
            let size = |words: &[Vec<String>]| {
                let bytes = |w: &Vec<String>| 48 + w.iter().map(|w| 48 + w.len()).sum::<usize>();
                words.iter().map(bytes).sum::<usize>()
            };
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
                syn.groups.push(variants.clone());
                for v in variants {
                    match syn.index.get(&v).copied() {
                        // (a word of several lines stands for the words of all of them)
                        Some(old) if own.contains_key(&old) => {
                            work(syn.groups[g].len());
                            if let Some(have) = own.get_mut(&old) {
                                for w in syn.groups[g].clone() {
                                    if have.insert(w.clone()) {
                                        syn.groups[old].push(w);
                                    }
                                }
                            }
                        }
                        Some(old) if old != g => {
                            // (the list and the set of it)
                            charge(2 * (size(&syn.groups[old]) + size(&syn.groups[g])));
                            work(syn.groups[old].len() + syn.groups[g].len());
                            let mut all = syn.groups[old].clone();
                            let mut have: std::collections::HashSet<_> = all.iter().cloned().collect();
                            all.extend(syn.groups[g].iter().filter(|w| have.insert((*w).clone())).cloned());
                            own.insert(syn.groups.len(), have);
                            syn.put(v, syn.groups.len());
                            syn.groups.push(all);
                        }
                        Some(_) => {}
                        None => {
                            syn.put(v, g);
                        }
                    }
                }
            }
            vec![Filter::Synonyms(Arc::new(syn))]
        }
        "edge_ngram" | "edgeNGram" => {
            let (min, max) = gram_bounds(d)?;
            vec![Filter::EdgeNgram {
                min,
                max,
                back: false,
                original: false,
            }]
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
            // (how far they are apart is looked at when the filter is defined: `check_shingles`)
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
            vec![match stemmer_filter(&language.to_lowercase()) {
                Some(f) => f,
                None if ES_STEMMERS.contains(&language.to_lowercase().as_str()) => {
                    return Err(EsError::unsupported(format!("stemmer language [{language}]")))
                }
                None => return Err(invalid_stemmer(language)),
            }]
        }
        "snowball" => {
            let language = d.get("language").and_then(|x| x.as_str()).unwrap_or("English");
            vec![Filter::Snowball(snowball_class(language)?)]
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
        "kstem" => vec![Filter::Krovetz],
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
        "kuromoji_part_of_speech" => vec![Filter::Dictionary(DictionaryStep::JapaneseStopTags(
            string_list(d, "stoptags").map(|t| Arc::new(t.into_iter().collect())),
        ))],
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

/// The default of `index.max_shingle_diff`.
pub(crate) const MAX_SHINGLE_DIFF: usize = 3;

/// Refuses a `shingle` filter that makes more sizes than `most`.
pub(crate) fn check_shingles(d: &J, most: usize) -> EsResult<()> {
    let size = |k: &str| {
        let n = d
            .get(k)
            .and_then(|v| v.as_u64().or_else(|| v.as_str()?.trim().parse().ok()));
        n.unwrap_or(2) as usize
    };
    let sizes = size("max_shingle_size").saturating_sub(size("min_shingle_size"));
    let diff = sizes.saturating_add(usize::from(flag(d, "output_unigrams", true)));
    if diff <= most {
        return Ok(());
    }
    Err(EsError::illegal(format!(
        "In Shingle TokenFilter the difference between max_shingle_size and min_shingle_size (and +1 if outputting unigrams) must be less than or equal to: [{most}] but was [{diff}]. This limit can be set by changing the [index.max_shingle_diff] index level setting."
    )))
}

/// Refuses a definition with a switch that is neither `true` nor `false`.
pub(crate) fn check_flags(d: &J) -> EsResult<()> {
    const FLAGS: [&str; 26] = [
        "adjust_offsets",
        "articles_case",
        "catenate_all",
        "catenate_numbers",
        "catenate_words",
        "discard_compound_token",
        "discard_punctuation",
        "expand",
        "generate_number_parts",
        "generate_word_parts",
        "ignore_case",
        "ignore_keywords",
        "keywords_case",
        "lenient",
        "normalize_kana",
        "normalize_kanji",
        "output_unigrams",
        "output_unigrams_if_no_shingles",
        "preserve_original",
        "remove_trailing",
        "split_on_case_change",
        "split_on_numerics",
        "stem_english_possessive",
        "stopwords_case",
        "updateable",
        "use_romaji",
    ];
    for (k, v) in d.as_object().into_iter().flatten() {
        let fits = match v {
            J::Bool(_) | J::Null => true,
            J::String(s) => s == "true" || s == "false",
            _ => false,
        };
        if !fits && FLAGS.contains(&k.as_str()) {
            let shown = v.as_str().map_or_else(|| v.to_string(), String::from);
            return Err(EsError::illegal(format!(
                "Failed to parse value [{shown}] as only [true] or [false] are allowed."
            )));
        }
    }
    Ok(())
}

/// What a request must not define, though an index that has it is opened.
/// `shingles`: the setting `index.max_shingle_diff`, if it is given.
pub(crate) fn check_new(analysis: &J, shingles: Option<usize>) -> EsResult<()> {
    for (kind, defs) in analysis.as_object().into_iter().flatten() {
        for (name, d) in defs.as_object().into_iter().flatten() {
            if kind == "analyzer" && d.get("tokenizer").is_none() {
                match d.get("type").map(|t| t.as_str()) {
                    None => {
                        return Err(EsError::illegal(format!(
                            "analyzer [{name}] must specify either an analyzer type, or a tokenizer"
                        )))
                    }
                    Some(Some("custom")) => {
                        return Err(EsError::illegal(format!(
                            "Custom Analyzer [{name}] must be configured with a tokenizer"
                        )))
                    }
                    _ => {}
                }
            }
            let is = |k: &str, usual: &str| {
                d.get(k)
                    .is_none_or(|v| v.is_null() || crate::mapping::json_word(v).eq_ignore_ascii_case(usual))
            };
            match (kind.as_str(), d.get("type").and_then(|t| t.as_str()).unwrap_or("")) {
                ("analyzer", t @ "icu_analyzer") => {
                    let other = [("method", "nfkc_cf"), ("mode", "compose")];
                    let other: Vec<&str> = other.iter().filter(|(k, u)| !is(k, u)).map(|x| x.0).collect();
                    reject_settings(d, t, &other)?;
                }
                ("tokenizer", t @ "icu_tokenizer") => reject_settings(d, t, &["rule_files"])?,
                ("filter", t @ ("dictionary_decompounder" | "hyphenation_decompounder"))
                    if !is("only_longest_match", "false") =>
                {
                    reject_settings(d, t, &["only_longest_match"])?
                }
                ("filter", "shingle") => check_shingles(d, shingles.unwrap_or(MAX_SHINGLE_DIFF))?,
                _ => {}
            }
            check_flags(d)?;
            for (k, v) in d.as_object().into_iter().flatten() {
                let size = k == "min_shingle_size" || k == "max_shingle_size";
                if size
                    && v.as_u64()
                        .or_else(|| v.as_str()?.parse().ok())
                        .is_some_and(|n| n > i32::MAX as u64)
                {
                    let shown = v.as_str().map_or_else(|| v.to_string(), String::from);
                    return Err(EsError::new(
                        500,
                        "settings_exception",
                        format!("Failed to parse int setting [{k}] with value [{shown}]"),
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Refuses the definitions that Elasticsearch does not take, also where no analyzer names them.
pub(crate) fn check_definitions(analysis: &J) -> EsResult<()> {
    // (these say what is wrong with them only when they are used)
    const LATE: [&str; 7] = [
        "edge_ngram",
        "edgeNGram",
        "lowercase",
        "shingle",
        "snowball",
        "synonym",
        "synonym_graph",
    ];
    let (files, parts) = (Files::default(), Parts::default());
    let cx = Cx {
        version: VERSION,
        files: &files,
        parts: &parts,
    };
    let before = Before {
        char_filters: &[],
        tokenizer: &Tokenizer::Keyword,
        steps: &[],
    };
    let empty = J::Object(Default::default());
    for kind in ["char_filter", "tokenizer", "filter"] {
        let defs = analysis.get(kind).unwrap_or(&empty);
        for (name, d) in defs.as_object().into_iter().flatten() {
            let Some(t) = d.get("type").filter(|t| !t.is_null()).map(crate::mapping::json_word) else {
                continue;
            };
            let unknown = || EsError::illegal(format!("Unknown {kind} type [{t}] for [{name}]"));
            if !d["type"].is_string() {
                return Err(unknown());
            }
            let given = |k: &str| d.get(k).is_some_and(|v| !v.is_null());
            if kind == "filter"
                && t.starts_with("synonym")
                && !["synonyms", "synonyms_set", "synonyms_path"].iter().any(|k| given(k))
            {
                return Err(EsError::illegal(format!(
                    "{t} requires either `synonyms`, `synonyms_set` or `synonyms_path` to be configured"
                )));
            }
            // (files are read with the analyzers)
            if kind == "filter" && LATE.contains(&t.as_str())
                || d.as_object().is_some_and(|o| o.keys().any(|k| k.ends_with("_path")))
            {
                continue;
            }
            crate::memgov::check_search("analyzer")?;
            let spec = J::String(name.clone());
            let read = || match kind {
                "char_filter" => parse_char_filter(&spec, defs, cx).map(drop),
                "tokenizer" => read_tokenizer(&spec, defs, cx).map(drop),
                _ => read_filter_step(&spec, defs, cx, &before).map(drop),
            };
            // (what it makes is not kept)
            const MADE: usize = 256 << 20;
            let Some(Err(e)) = within_steps(MADE, 1 << 30, read) else {
                continue;
            };
            if unknown_global(&e).is_some() {
                return Err(unknown());
            }
            // (what only this server does not have harms nobody while nothing uses it)
            let late = kind == "tokenizer" && e.reason.starts_with("minGram");
            if !late && !e.reason.starts_with("not supported by this server") {
                return Err(e);
            }
        }
    }
    Ok(())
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
fn parse_tokenizer(spec: &J, defs: &J, cx: Cx) -> EsResult<Tokenizer> {
    match spec {
        J::String(name) => once(&cx.parts.tokenizers, name, || read_tokenizer(spec, defs, cx)),
        _ => read_tokenizer(spec, defs, cx),
    }
}

fn read_tokenizer(spec: &J, defs: &J, cx: Cx) -> EsResult<Tokenizer> {
    let empty = J::Object(Default::default());
    let (t, d) = match spec {
        J::String(name) => match defs.get(name) {
            Some(d) => (d.get("type").and_then(|x| x.as_str()).unwrap_or(""), d),
            None => (name.as_str(), &empty),
        },
        J::Object(_) => (spec.get("type").and_then(|x| x.as_str()).unwrap_or(""), spec),
        _ => return Err(EsError::illegal("a tokenizer is a name or a definition")),
    };
    tokenizer_of(t, d, cx)
}

/// The tokenizer of type `t` with the options of `d`.
fn tokenizer_of(t: &str, d: &J, cx: Cx) -> EsResult<Tokenizer> {
    Ok(match t {
        "edge_ngram" | "edgeNGram" => Tokenizer::EdgeNgram {
            min: gram_bounds(d)?.0,
            max: gram_bounds(d)?.1,
            classes: match cx.version {
                0 | 1 => Classes::Old(string_list(d, "token_chars").unwrap_or_default()),
                _ => {
                    let names = cx.list(d, "token_chars").unwrap_or_default();
                    let custom = d.get("custom_token_chars").and_then(|c| c.as_str());
                    let classes = crate::folding::Classes::new(&names, custom).map_err(EsError::illegal)?;
                    Classes::Of(Arc::new(classes))
                }
            },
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
                Some(None) => {
                    return Err(EsError::illegal(format!(
                        "Failed to parse int setting [max_token_length] with value [{}]",
                        crate::mapping::json_word(&d["max_token_length"])
                    )))
                }
            },
        },
        "keyword" => Tokenizer::Keyword,
        "whitespace" if cx.version < 2 => Tokenizer::OldWhitespace,
        "whitespace" => {
            let n = match d.get("max_token_length").filter(|x| !x.is_null()) {
                None => 255,
                Some(x) => x.as_i64().or_else(|| x.as_str()?.trim().parse().ok()).ok_or_else(|| {
                    EsError::illegal(format!(
                        "Failed to parse int setting [max_token_length] with value [{}]",
                        x.as_str().map_or_else(|| x.to_string(), String::from)
                    ))
                })?,
            };
            if !(1..=1_048_576).contains(&n) {
                return Err(EsError::illegal(format!(
                    "maxTokenLen must be greater than 0 and less than 1048576 passed: {n}"
                )));
            }
            Tokenizer::Whitespace { max_len: n as usize }
        }
        "letter" => Tokenizer::Letter { max_len: 255 },
        "icu_tokenizer" => Tokenizer::Icu {
            nfkc: false,
            old: false,
        },
        "thai" => Tokenizer::Thai,
        "smartcn_tokenizer" => Tokenizer::SmartCn,
        "kuromoji_tokenizer" => {
            reject_settings(d, "kuromoji_tokenizer", &["nbest_cost", "nbest_examples"])?;
            let version = cx.version;
            let user = match cx.user_rules(d, &|l| crate::kuromoji::word_of_rule(l, version))? {
                Some(rules) if rules.is_empty() => None,
                Some(rules) => Some(rdb_common::sync::Arc::new(
                    crate::kuromoji::UserDict::parse(&rules, version).map_err(|e| {
                        // (ES checks duplicates itself; Lucene's parse errors are runtime ones)
                        if e.starts_with("Found duplicate") {
                            EsError::illegal(e)
                        } else if e.starts_with("Index ") {
                            EsError::new(500, "array_index_out_of_bounds_exception", e)
                        } else {
                            EsError::new(500, "runtime_exception", e)
                        }
                    })?,
                )),
                None => None,
            };
            let mode = d.get("mode").and_then(|x| x.as_str()).unwrap_or("search");
            let mode = match mode.to_ascii_lowercase().as_str() {
                "normal" => crate::kuromoji::Mode::Normal,
                "search" => crate::kuromoji::Mode::Search,
                "extended" => crate::kuromoji::Mode::Extended,
                other => {
                    return Err(EsError::illegal(format!(
                        "No enum constant org.apache.lucene.analysis.ja.JapaneseTokenizer.Mode.{}",
                        other.to_uppercase()
                    )))
                }
            };
            Tokenizer::Kuromoji(crate::kuromoji::Options {
                mode,
                discard_punctuation: flag(d, "discard_punctuation", true),
                discard_compound: flag(d, "discard_compound_token", false),
                user,
                symbol_ngrams: cx.version > 0,
                ..crate::kuromoji::Options::tokenizer()
            })
        }
        "nori_tokenizer" => {
            let word = |l: &str| l.split_whitespace().next().unwrap_or("").to_string();
            let user = match cx.user_rules(d, &word)? {
                Some(rules) if rules.is_empty() => None,
                Some(rules) => Some(rdb_common::sync::Arc::new(
                    crate::nori::UserDict::parse(&rules).map_err(EsError::illegal)?,
                )),
                None => None,
            };
            let mode = d.get("decompound_mode").and_then(|x| x.as_str()).unwrap_or("discard");
            let mode = match mode.to_ascii_lowercase().as_str() {
                "none" => crate::nori::Decompound::None,
                "discard" => crate::nori::Decompound::Discard,
                "mixed" => crate::nori::Decompound::Mixed,
                other => {
                    return Err(EsError::illegal(format!(
                        "No enum constant org.apache.lucene.analysis.ko.KoreanTokenizer.DecompoundMode.{}",
                        other.to_uppercase()
                    )))
                }
            };
            Tokenizer::Nori(crate::nori::Options {
                mode,
                discard_punctuation: flag(d, "discard_punctuation", true),
                user,
                user_punctuation: cx.version < 3,
                ..crate::nori::Options::TOKENIZER
            })
        }
        other => return Err(EsError::unsupported(format!("tokenizer [{other}]"))),
    })
}

const FRENCH_ARTICLES: &str = "l m t qu n s j d c jusqu quoiqu lorsqu puisqu";
const ITALIAN_ARTICLES: &str = "c l all dall dell nell sull coll pell gl agl dagl degl negl sugl un m t s v d";

/// The `stemmer` languages Elasticsearch knows; those missing from `stemmer_filter` are refused as unsupported.
const ES_STEMMERS: [&str; 21] = [
    "dutch_kp",
    "kp",
    "lovins",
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

/// The stemmer of a class of Snowball, whose first letter may be a small one.
fn snowball_class(language: &str) -> EsResult<crate::snowball::Lang> {
    use crate::snowball::Lang as A;
    let mut letters = language.chars();
    let first = letters.next().map(|c| c.to_uppercase().collect::<String>());
    let class = first.unwrap_or_default() + letters.as_str();
    Ok(match class.as_str() {
        "Armenian" => A::Armenian,
        "Basque" => A::Basque,
        "Catalan" => A::Catalan,
        "Danish" => A::Danish,
        "Dutch" => A::Dutch,
        "English" => A::English,
        "Estonian" => A::Estonian,
        "Finnish" => A::Finnish,
        "French" => A::French,
        "German" | "German2" => A::German,
        "Hungarian" => A::Hungarian,
        "Irish" => A::Irish,
        "Italian" => A::Italian,
        "Lithuanian" => A::Lithuanian,
        "Norwegian" => A::Norwegian,
        "Porter" => A::Porter,
        "Portuguese" => A::Portuguese,
        "Romanian" => A::Romanian,
        "Russian" => A::Russian,
        "Serbian" => A::Serbian,
        "Spanish" => A::Spanish,
        "Swedish" => A::Swedish,
        "Turkish" => A::Turkish,
        "Arabic" | "Greek" | "Hindi" | "Indonesian" | "Nepali" | "Tamil" | "Yiddish" => {
            return Err(EsError::unsupported(format!("snowball language [{language}]")))
        }
        _ => return Err(invalid_stemmer(language)),
    })
}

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
        "light_english" | "kstem" => Filter::Krovetz,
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
    shared_of(name, false)
}

/// [`shared`]; `old`: as the indices before version 3 have it.
fn shared_of(name: &str, old: bool) -> Option<Arc<Analyzer>> {
    type Built = rdb_common::sync::RwLock<HashMap<String, Arc<Analyzer>>>;
    static BUILT: [rdb_common::sync::LazyLock<Built>; 2] = [
        rdb_common::sync::LazyLock::new(Default::default),
        rdb_common::sync::LazyLock::new(Default::default),
    ];
    let of = &BUILT[old as usize];
    if let Some(a) = of.read().unwrap_or_else(|e| e.into_inner()).get(name) {
        return Some(a.clone());
    }
    let built = Arc::new(Analyzer { old, ..builtin(name)? });
    let mut all = of.write().unwrap_or_else(|e| e.into_inner());
    Some(all.entry(name.to_string()).or_insert(built).clone())
}

/// An analyzer of type `custom`.
fn custom(name: &str, d: &J, analysis: &J, cx: Cx) -> EsResult<Analyzer> {
    let empty = J::Object(Default::default());
    let defs = |kind: &str| analysis.get(kind).unwrap_or(&empty);
    // (new settings must name one: `check_new`)
    let standard = J::String("standard".into());
    // (a request that defines an analyzer has a limit of what is made for it. The parts that the settings of the index
    // define were made for the index, too, and do not count; a filter does when something before it is of the request:
    // synonyms are read with all that stands before them)
    let mut of_settings = true;
    let mut free = |part: &J, kind: &str| {
        of_settings &= part.is_string();
        let known = part.as_str().is_some_and(|n| defs(kind).get(n).is_some());
        (of_settings && known).then(|| Limits::set(usize::MAX, usize::MAX))
    };
    let named = d.get("tokenizer").unwrap_or(&standard);
    let mut tokenizer = {
        let _free = free(named, "tokenizer");
        parse_tokenizer(named, defs("tokenizer"), cx)?
    };
    // a list, or one name
    let listed = |key: &str| -> Vec<J> {
        match d.get(key) {
            Some(J::Array(a)) => a.clone(),
            Some(J::String(s)) if cx.version > 0 => s
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(J::from)
                .collect(),
            _ => Vec::new(),
        }
    };
    if cx.version == 0 {
        let mut filters = Vec::new();
        for f in listed("filter") {
            filters.extend(parse_filter(&f, defs("filter"))?);
        }
        let filters = fold_dictionary_steps(&mut tokenizer, filters);
        return Ok(Analyzer {
            name: name.to_string(),
            char_filters: vec![],
            tokenizer,
            filters,
            approximate: false,
            graph: false,
            search_only: vec![],
            growth: 1,
            gap: None,
            old: true,
        });
    }
    let char_filters = listed("char_filter")
        .iter()
        .map(|f| {
            crate::memgov::check_search("analyzer")?;
            let _free = free(f, "char_filter");
            parse_char_filter(f, defs("char_filter"), cx)
        })
        .collect::<EsResult<Vec<_>>>()?;
    let mut steps: Vec<Step> = Vec::new();
    for f in listed("filter") {
        // (a name of ten bytes makes a set of some kilobytes)
        crate::memgov::check_search("analyzer")?;
        let before = Before {
            char_filters: &char_filters,
            tokenizer: &tokenizer,
            steps: &steps,
        };
        let _free = free(&f, "filter");
        let step = filter_step(&f, defs("filter"), cx, &before)?;
        steps.push(step);
    }
    let search_only = steps.iter().filter(|s| s.search_only).map(|s| s.name.clone()).collect();
    let filters = steps.into_iter().flat_map(|s| s.filters).collect();
    // (indices of before did not read it)
    let gap = d.get("position_increment_gap").filter(|_| cx.version > 1);
    let gap = match gap {
        None => None,
        Some(v) => Some(position_gap(v).ok_or_else(|| {
            EsError::illegal(format!(
                "invalid value for [position_increment_gap] of the analyzer [{name}]: [{v}]"
            ))
        })?),
    };
    Ok(Analyzer {
        search_only,
        gap,
        old: cx.version < 3,
        ..assemble(name, char_filters, tokenizer, filters)
    })
}

/// Index analyzers: built-in + from `index.analysis`.
#[derive(Debug, Default)]
pub struct Registry {
    custom: rdb_common::sync::RwLock<HashMap<String, Arc<Analyzer>>>,
    /// whether one of them may make far more than the text (see [`Analyzer::check`])
    grows: std::sync::atomic::AtomicBool,
    /// how many times the analyzers were replaced
    generation: std::sync::atomic::AtomicU64,
    version: u32,
}

/// The words of a text, as the analyzer `standard` cuts it.
pub(crate) fn standard_words(text: &str) -> Vec<String> {
    static ALL: rdb_common::sync::LazyLock<Option<Registry>> =
        rdb_common::sync::LazyLock::new(|| Registry::new(&J::Null, VERSION, &Files::default()).ok());
    let analyzer = ALL.as_ref().and_then(|r| r.get("standard").ok());
    let words = analyzer.map(|a| a.analyze(text)).unwrap_or_default();
    words.into_iter().map(|t| t.term).collect()
}

impl Registry {
    /// `position_increment_gap` of a text field: how many positions are left between two of its values.
    pub fn gap(&self, f: &crate::mapping::FieldDef) -> u32 {
        use crate::mapping::FType;
        let usual = crate::text::POSITION_GAP;
        if self.version < 2 {
            return usual;
        }
        if let Some(n) = f.extra.get("position_increment_gap").and_then(position_gap) {
            return n;
        }
        match &f.ty {
            FType::Text { analyzer, .. } | FType::SearchAsYouType { analyzer } => {
                self.get(analyzer).ok().and_then(|a| a.gap).unwrap_or(usual)
            }
            _ => usual,
        }
    }

    /// The analyzers of an index: `version` is the [`VERSION`] it was made with, `files` what its settings name.
    pub fn new(analysis: &J, version: u32, files: &Files) -> EsResult<Registry> {
        /// What reading the rules may make in all: large dictionaries fit, and filters that multiply end.
        const MADE: usize = 4 << 30;
        UNSEEN.set(0);
        SO_FAR.set(0);
        // (the limit of a caller goes first; an index that is there has none)
        if crate::memgov::is_acknowledged() || LEFT.with(|l| l.get()) != usize::MAX {
            return Registry::read(analysis, version, files);
        }
        within_steps(MADE, 1 << 32, || Registry::read(analysis, version, files)).unwrap_or_else(|| {
            Err(EsError::illegal(
                "the rules of the char filters, tokenizers and token filters of the analyzers make too much",
            ))
        })
    }

    fn read(analysis: &J, version: u32, files: &Files) -> EsResult<Registry> {
        let mut analyzers = HashMap::new();
        let mut grows = false;
        let parts = Parts::default();
        let cx = Cx {
            version,
            files,
            parts: &parts,
        };
        let all = analysis.get("analyzer").and_then(|x| x.as_object());
        for (name, d) in all.into_iter().flatten() {
            crate::memgov::check_search("analyzer")?;
            let a = match d.get("type").and_then(|x| x.as_str()).unwrap_or("custom") {
                "custom" => custom(name, d, analysis, cx)?,
                t => configured(name, t, d, cx)?,
            };
            let a = Analyzer {
                growth: growth(&a),
                ..a
            };
            grows |= a.growth > 1;
            analyzers.insert(name.clone(), Arc::new(a));
        }
        if version < 2 {
            for name in ["whitespace", "icu_analyzer"] {
                if let (Some(a), false) = (builtin(name), analyzers.contains_key(name)) {
                    let a = of_version_1(a);
                    analyzers.insert(name.into(), Arc::new(Analyzer { old: true, ..a }));
                }
            }
        }
        Ok(Registry {
            custom: rdb_common::sync::RwLock::new(analyzers),
            grows: grows.into(),
            generation: Default::default(),
            version,
        })
    }

    /// Puts the analyzers of `new` in the place of these.
    pub fn replace(&self, new: Registry) {
        self.grows.store(new.grows(), std::sync::atomic::Ordering::Release);
        let new = new.custom.into_inner().unwrap_or_else(|e| e.into_inner());
        *self.custom.write().unwrap_or_else(|e| e.into_inner()) = new;
        self.generation.fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    pub fn grows(&self) -> bool {
        self.grows.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Changes when the analyzers do: answers kept from before are not answers any more.
    pub fn generation(&self) -> u64 {
        self.generation.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Analyzers that name no files.
    #[cfg(test)]
    pub fn from_settings(analysis: &J) -> EsResult<Registry> {
        Registry::new(analysis, VERSION, &Files::default())
    }

    /// The analyzer a field is indexed with: not one with filters that may only run at search time.
    pub fn get_for_index(&self, name: &str) -> EsResult<Arc<Analyzer>> {
        let a = self.get(name)?;
        if !a.search_only.is_empty() {
            return Err(EsError::new(
                400,
                "mapper_exception",
                format!(
                    "analyzer [{name}] contains filters [{}] that are not allowed to run in index time mode.",
                    a.search_only.join(", ")
                ),
            ));
        }
        Ok(a)
    }

    /// The analyzers with filters that take new words when they are reloaded.
    pub fn reloadable(&self) -> Vec<String> {
        let custom = self.custom.read().unwrap_or_else(|e| e.into_inner());
        let mut names: Vec<String> = custom
            .iter()
            .filter(|(_, a)| !a.search_only.is_empty())
            .map(|(n, _)| n.clone())
            .collect();
        names.sort();
        names
    }

    pub fn get(&self, name: &str) -> EsResult<Arc<Analyzer>> {
        if let Some(a) = self.custom.read().unwrap_or_else(|e| e.into_inner()).get(name) {
            return Ok(a.clone());
        }
        shared_of(name, self.version < 3).ok_or_else(|| EsError::illegal(format!("failed to find analyzer [{name}]")))
    }
}

/// Word-like segments of a run of Chinese / Japanese or Southeast Asian text, cut by the ICU dictionaries
/// (the same data the ICU tokenizer of Elasticsearch uses): byte ranges relative to `run`.
pub fn dictionary_words(run: &str) -> Vec<(usize, usize)> {
    use icu_segmenter::options::WordBreakInvariantOptions;
    use icu_segmenter::WordSegmenter;
    static SEGMENTER: rdb_common::sync::LazyLock<icu_segmenter::WordSegmenterBorrowed<'static>> =
        rdb_common::sync::LazyLock::new(|| WordSegmenter::new_dictionary(WordBreakInvariantOptions::default()));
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
            classes: Classes::Old(vec!["letter".into(), "digit".into()]),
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
        let files = Files::default();
        let parts = Parts::default();
        let cx = Cx {
            version: VERSION,
            files: &files,
            parts: &parts,
        };
        assert!(parse_tokenizer(&serde_json::json!("t"), &defs, cx).is_err());
    }

    /// The work of `flatten_graph` grows with the variants of a word, not with their square.
    #[test]
    fn flattening_many_variants_is_linear() {
        let steps = |n: usize| {
            let variants: Vec<String> = (0..n).map(|i| format!("x{i} y")).collect();
            let reg = Registry::from_settings(&serde_json::json!({
                "filter": {"s": {"type": "synonym_graph", "synonyms": [format!("a => {}", variants.join(", "))]}},
                "analyzer": {
                    "f": {"tokenizer": "standard", "filter": ["s", "flatten_graph"]},
                    "g": {"tokenizer": "standard", "filter": ["s"]}
                }
            }))
            .unwrap();
            let of = |name: &str| {
                let an = reg.get(name).unwrap();
                let fits = |steps: usize| within_steps(1 << 30, steps, || an.analyze_all("a a a")).is_some();
                let (mut lo, mut hi) = (0usize, 1 << 32);
                while lo < hi {
                    let m = (lo + hi) / 2;
                    if fits(m) {
                        hi = m;
                    } else {
                        lo = m + 1;
                    }
                }
                lo
            };
            of("f") - of("g")
        };
        let (few, many) = (steps(100), steps(400));
        assert!(few > 0 && many < few * 8, "{few} {many}");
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
        let bad =
            serde_json::json!({"analyzer": {"a": {"tokenizer": {"type": "kuromoji_tokenizer", "nbest_cost": 2000}}}});
        assert!(Registry::from_settings(&bad).is_err());
    }

    /// A definition stored before the validation existed (min_gram = 0) must not panic at analysis time.
    #[test]
    fn edge_ngram_with_zero_min_does_not_panic() {
        let e = Tokenizer::EdgeNgram {
            min: 0,
            max: 2,
            classes: Classes::Old(vec!["letter".into()]),
        };
        let mut t = Vec::new();
        e.tokenize("ab", &mut t);
        assert_eq!(t.iter().map(|x| x.term.as_str()).collect::<Vec<_>>(), vec!["a", "ab"]);
        let f = Filter::EdgeNgram {
            min: 0,
            max: 2,
            back: false,
            original: false,
        };
        let out = f.apply(vec![Token::word("xy".into(), 0, 0, 2)], "xy", false);
        assert_eq!(out.iter().map(|x| x.term.as_str()).collect::<Vec<_>>(), vec!["x", "xy"]);
    }

    /// `term:position[+length]@start-end` of every token.
    fn shown(a: &Analyzer, text: &str) -> String {
        a.analyze(text)
            .iter()
            .map(|t| {
                let len = if t.len > 1 {
                    format!("+{}", t.len)
                } else {
                    String::new()
                };
                format!("{}:{}{len}@{}-{}", t.term, t.pos, t.start, t.end)
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// The analyzer of tokenizer `whitespace` (or the one given) and one filter.
    fn chain(filters: J, files: &[(&str, &str)]) -> EsResult<Analyzer> {
        let mut d = serde_json::json!({"tokenizer": "whitespace", "filter": filters});
        if let Some(J::Object(o)) = filters.get(0).filter(|f| f.get("tokenizer").is_some()) {
            d = J::Object(o.clone());
        }
        let reg = Registry::new(
            &serde_json::json!({"analyzer": {"a": d}}),
            VERSION,
            &Files::made_of(files),
        )?;
        Ok((*reg.get("a")?).clone())
    }

    #[test]
    fn synonym_graphs_and_their_flattening() {
        let rules =
            serde_json::json!({"type": "synonym_graph", "synonyms": ["dns, domain name system", "a b => c d e, f"]});
        let graph = chain(serde_json::json!([rules]), &[]).unwrap();
        assert_eq!(
            shown(&graph, "domain name system is fragile"),
            "dns:0+3@0-18 domain:0@0-6 name:1@7-11 system:2@12-18 is:3@19-21 fragile:4@22-29"
        );
        assert_eq!(
            shown(&graph, "dns is"),
            "domain:0@0-3 dns:0+3@0-3 name:1@0-3 system:2@0-3 is:3@4-6"
        );
        assert_eq!(
            shown(&graph, "x a b y"),
            "x:0@0-1 c:1@2-5 f:1+3@2-5 d:2@2-5 e:3@2-5 y:4@6-7"
        );
        let flat = chain(serde_json::json!([rules, "flatten_graph"]), &[]).unwrap();
        assert_eq!(
            shown(&flat, "dns is"),
            "domain:0@0-3 dns:0+3@0-3 name:1@0-3 system:2@0-3 is:3@4-6"
        );
        let plain = serde_json::json!({"type": "synonym", "synonyms": ["dns, domain name system"]});
        let plain = chain(serde_json::json!([plain]), &[]).unwrap();
        assert_eq!(
            shown(&plain, "dns is down"),
            "dns:0@0-3 domain:0@0-3 is:1@4-6 name:1@4-6 down:2@7-11 system:2@7-11"
        );
    }

    #[test]
    fn synonym_rules_are_read_with_the_chain_before_them() {
        let after = |f: J| {
            chain(
                serde_json::json!([f, {"type": "synonym", "synonyms": ["Foo, Bar"]}]),
                &[],
            )
        };
        let a = after(serde_json::json!("lowercase")).unwrap();
        assert_eq!(a.terms("FOO"), vec!["foo", "bar"]);
        let e = after(serde_json::json!({"type": "word_delimiter_graph"})).unwrap_err();
        assert_eq!(
            e.reason,
            "Token filter [__anonymous__word_delimiter_graph] cannot be used to parse synonyms"
        );
        let e = after(serde_json::json!({"type": "stop", "stopwords": ["Foo"]})).unwrap_err();
        assert_eq!(
            e.reason,
            "failed to build synonyms from ['__anonymous__synonym' analyzer settings]"
        );
        // filters that may only run at search time are known by name
        let f = serde_json::json!([{"type": "synonym_graph", "synonyms_path": "s.txt", "updateable": true}]);
        let a = chain(f, &[("s.txt", "# a list\ni-pod, ipod => ipod")]).unwrap();
        assert_eq!(a.search_only, vec!["__anonymous__synonym_graph"]);
        assert_eq!(a.terms("i-pod"), vec!["ipod"]);
    }

    #[test]
    fn word_delimiters() {
        let wd = |t: &str, mut o: J, text: &str| {
            o["type"] = t.into();
            shown(&chain(serde_json::json!([o]), &[]).unwrap(), text)
        };
        let none = serde_json::json!({});
        assert_eq!(
            wd(
                "word_delimiter_graph",
                none.clone(),
                "Neil's-Super-Duper-XL500--42+AutoCoder"
            ),
            "Neil:0@0-4 Super:1@7-12 Duper:2@13-18 XL:3@19-21 500:4@21-24 42:5@26-28 Auto:6@29-33 Coder:7@33-38"
        );
        let all = serde_json::json!({"catenate_all": true});
        assert_eq!(
            wd("word_delimiter_graph", all.clone(), "super-duper-xl-500"),
            "superduperxl500:0+4@0-18 super:0@0-5 duper:1@6-11 xl:2@12-14 500:3@15-18"
        );
        assert_eq!(
            wd("word_delimiter", all, "super-duper-xl-500"),
            "super:0@0-5 superduperxl500:0@0-18 duper:1@6-11 xl:2@12-14 500:3@15-18"
        );
        let both = serde_json::json!({"preserve_original": true, "catenate_words": true});
        assert_eq!(
            wd("word_delimiter_graph", both.clone(), "wi-fi x"),
            "wi-fi:0+2@0-5 wifi:0+2@0-5 wi:0@0-2 fi:1@3-5 x:2@6-7"
        );
        assert_eq!(
            wd("word_delimiter", both, "wi-fi x"),
            "wi-fi:0@0-5 wi:0@0-2 wifi:0@0-5 fi:1@3-5 x:2@6-7"
        );
        // a token of delimiters leaves a hole
        assert_eq!(wd("word_delimiter_graph", none, "a -- b"), "a:0@0-1 b:2@5-6");
        let table = serde_json::json!({"type_table": ["- => ALPHA", "\\u002B => ALPHA"]});
        assert_eq!(wd("word_delimiter_graph", table, "wi-fi+x/y"), "wi-fi+x:0@0-7 y:1@8-9");
    }

    #[test]
    fn lists_from_files_and_filters_of_words() {
        let files: &[(&str, &str)] = &[
            ("stop.txt", "# words\n\n the \nof"),
            ("map.txt", "ph => f\n:) => _happy_"),
            ("stem.txt", "running, runs => run"),
            ("words.txt", "Donau\ndampf\nschiff"),
            ("ko.txt", "# 주석\n세종시 세종 시\n"),
        ];
        let one = |f: J, text: &str| shown(&chain(serde_json::json!([f]), files).unwrap(), text);
        assert_eq!(
            one(
                serde_json::json!({"type": "stop", "stopwords_path": "stop.txt"}),
                "end of the day"
            ),
            "end:0@0-3 day:3@11-14"
        );
        assert_eq!(
            one(
                serde_json::json!({"type": "stop", "stopwords": "the,_french_", "ignore_case": true}),
                "The avec x"
            ),
            "x:2@9-10"
        );
        let over = serde_json::json!([{"type": "stemmer_override", "rules_path": "stem.txt"}, "porter_stem"]);
        assert_eq!(
            chain(over, files).unwrap().terms("running jumping"),
            vec!["run", "jump"]
        );
        let marked = serde_json::json!([{"type": "keyword_marker", "keywords": ["jumping"]}, "porter_stem"]);
        assert_eq!(
            chain(marked, files).unwrap().terms("running jumping"),
            vec!["run", "jumping"]
        );
        assert_eq!(
            one(
                serde_json::json!({"type": "dictionary_decompounder", "word_list_path": "words.txt"}),
                "Donaudampfschiff"
            ),
            "Donaudampfschiff:0@0-16 Donau:0@0-16 dampf:0@0-16 schiff:0@0-16"
        );
        assert_eq!(
            one(serde_json::json!({"type": "keep", "keep_words": ["b"]}), "a b c"),
            "b:1@2-3"
        );
        let mapped = serde_json::json!([{"tokenizer": "standard", "char_filter": [{"type": "mapping", "mappings_path": "map.txt"}]}]);
        assert_eq!(
            shown(&chain(mapped, files).unwrap(), "phil :) x"),
            "fil:0@0-4 _happy_:1@5-7 x:2@8-9"
        );
        let korean = serde_json::json!([{"tokenizer": {"type": "nori_tokenizer", "user_dictionary": "ko.txt", "decompound_mode": "mixed"}}]);
        assert_eq!(
            shown(&chain(korean, files).unwrap(), "세종시"),
            "세종시:0+2@0-9 세종:0@0-6 시:1@6-9"
        );
        for missing in [
            serde_json::json!({"type": "stop", "stopwords_path": "none.txt"}),
            serde_json::json!({"type": "keep"}),
            serde_json::json!({"type": "keyword_marker"}),
            serde_json::json!({"type": "dictionary_decompounder"}),
            serde_json::json!({"type": "stemmer_override", "rules": ["a => b => c"]}),
        ] {
            assert!(chain(serde_json::json!([missing]), files).is_err(), "{missing}");
        }
    }

    #[test]
    fn japanese_readings_numbers_and_completion() {
        let ja = |filters: J| {
            let d = serde_json::json!([{"tokenizer": {"type": "kuromoji_tokenizer", "discard_punctuation": false, "mode": "normal"}, "filter": filters}]);
            chain(d, &[]).unwrap()
        };
        assert_eq!(
            ja(serde_json::json!(["kuromoji_readingform"])).terms("寿司"),
            vec!["スシ"]
        );
        let romaji = serde_json::json!([{"type": "kuromoji_readingform", "use_romaji": true}]);
        assert_eq!(ja(romaji).terms("寿司"), vec!["sushi"]);
        assert_eq!(
            ja(serde_json::json!(["kuromoji_number"])).terms("一〇〇〇"),
            vec!["1000"]
        );
        assert_eq!(
            shown(&ja(serde_json::json!(["kuromoji_completion"])), "寿司"),
            "寿司:0@0-6 susi:0@0-6 sushi:0@0-6"
        );
        // the attributes of a word survive the filters before the one that reads them
        assert_eq!(
            ja(serde_json::json!([
                "lowercase",
                "kuromoji_baseform",
                "kuromoji_part_of_speech"
            ]))
            .terms("すしがおいしい"),
            ja(serde_json::json!(["kuromoji_baseform", "kuromoji_part_of_speech"])).terms("すしがおいしい")
        );
        let search = serde_json::json!([{"tokenizer": "kuromoji_tokenizer"}]);
        assert_eq!(
            shown(&chain(search, &[]).unwrap(), "関西国際空港"),
            "関西:0@0-6 関西国際空港:0+3@0-18 国際:1@6-12 空港:2@12-18"
        );
    }

    /// An index made before versions existed reads its settings as it did.
    /// (each answer is one of Elasticsearch 9.5.7)
    #[test]
    fn options_of_filters_and_tokenizers_are_read() {
        let terms = |tokenizer: J, filter: J, text: &str| {
            let s = serde_json::json!({"analyzer": {"a": {"tokenizer": tokenizer, "filter": [filter]}}});
            Registry::from_settings(&s)
                .and_then(|r| r.get("a"))
                .map(|a| a.terms(text).join(" "))
                .map_err(|e| e.reason)
        };
        let f = |filter: J, text: &str| terms("whitespace".into(), filter, text);
        use serde_json::json;
        let edge = |more: J| {
            let mut d = json!({"type": "edge_ngram", "min_gram": 2, "max_gram": 3});
            d.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
            d
        };
        assert_eq!(
            f(edge(json!({"preserve_original": true})), "quick a abc").unwrap(),
            "qu qui quick a ab abc"
        );
        assert_eq!(f(edge(json!({"side": "back"})), "quick a").unwrap(), "ck ick");
        assert!(f(edge(json!({"side": "x"})), "a")
            .unwrap_err()
            .contains("invalid side: x"));
        assert!(f(edge(json!({"preserve_original": "x"})), "a").is_err());
        let lower = |l: &str| json!({"type": "lowercase", "language": l});
        assert_eq!(f(lower("greek"), "ΛΌΓΟΣ Άς").unwrap(), "λογοσ ασ");
        assert_eq!(
            f(lower("Irish"), "nAthair tAthair hAthair").unwrap(),
            "n-athair t-athair hathair"
        );
        assert_eq!(f(lower("turkish"), "ISPARTA İi").unwrap(), "ısparta ii");
        assert_eq!(
            f(lower("xx"), "a").unwrap_err(),
            "language [xx] not support for lower case"
        );
        let icu = |name: &str| json!({"type": "icu_normalizer", "name": name});
        assert_eq!(f(icu("nfkc_cf"), "Straße λόγος ﬁn").unwrap(), "strasse λόγοσ fin");
        assert_eq!(f(icu("nfkc"), "Straße ﬁn").unwrap(), "Straße fin");
        assert!(f(icu("nfd"), "a").is_err());
        assert!(f(json!({"type": "icu_folding", "unicode_set_filter": "[^å]"}), "a").is_err());
        assert_eq!(f("asciifolding".into(), "Größe й ĳ").unwrap(), "Grosse й ij");
        assert_eq!(f("icu_folding".into(), "ΛΌΓΟΣ λόγος").unwrap(), "λογοσ λογοσ");

        let t = |tokenizer: J, text: &str| terms(tokenizer, "lowercase".into(), text);
        let grams = |chars: J| json!({"type": "edge_ngram", "min_gram": 1, "max_gram": 3, "token_chars": chars});
        assert_eq!(t(grams("letter, digit".into()), "ab1+c").unwrap(), "a ab ab1 c");
        assert!(t(grams(json!(["foo"])), "a")
            .unwrap_err()
            .starts_with("Unknown token type: 'foo'"));
        assert!(t(grams(json!(["custom"])), "a").is_err());
        let space = json!({"type": "whitespace", "max_token_length": 3});
        assert_eq!(
            t(space, "abcdefg a\u{a0}b c\u{2003}d").unwrap(),
            "abc def g a\u{a0}b c d"
        );
        assert!(t(json!({"type": "whitespace", "max_token_length": 0}), "a").is_err());
        let long = "a".repeat(600);
        assert_eq!(
            t("whitespace".into(), &long)
                .unwrap()
                .split(' ')
                .map(str::len)
                .collect::<Vec<_>>(),
            [255, 255, 90]
        );

        let tokens = |a: &str, text: &str| {
            let all = builtin(a).unwrap().analyze(text).into_iter();
            all.map(|t| (t.term, t.start, t.end, t.pos)).collect::<Vec<_>>()
        };
        assert_eq!(
            tokens("cjk", "ｶﾞｷﾞｸﾞ"),
            [("ガギ".to_string(), 0, 18, 0), ("ギグ".to_string(), 0, 18, 1)]
        );
        // words of two scripts come in the order of the text
        let mixed = tokens("icu_analyzer", "สวัสดี中国人");
        assert!(
            mixed.windows(2).all(|w| w[0].1 < w[1].1 && w[0].3 < w[1].3),
            "{mixed:?}"
        );
    }

    /// Tokens of Elasticsearch 9.5.7, and those of an index of version 2 where they differ.
    #[test]
    fn filters_keep_what_lucene_keeps() {
        let word = |f: J| serde_json::json!({"tokenizer": "whitespace", "filter": [f]});
        let of = |d: J, version: u32, text: &str| {
            let s = serde_json::json!({"analyzer": {"a": d}});
            let all = Registry::new(&s, version, &Files::default()).unwrap();
            shown(&all.get("a").unwrap(), text)
        };
        for (d, text, want, old) in [
            (word("elision".into()), "a l' b l'", "a:0@0-1 :1@2-4 b:2@5-6 :3@7-9", ""),
            (
                serde_json::json!({"tokenizer": "keyword", "filter": ["lowercase", "porter_stem", "kstem", "asciifolding"]}),
                "",
                ":0@0-0",
                "",
            ),
            (
                word("cjk_bigram".into()),
                "日本語 ab",
                "日本語:0@0-9 ab:1@10-12",
                "日本:0@0-6",
            ),
            (
                serde_json::json!({"tokenizer": "standard", "filter": ["cjk_bigram"]}),
                "日本語",
                "日本:0@0-6 本語:1@3-9",
                "日本:0@0-6",
            ),
            (
                serde_json::json!({"tokenizer": "standard", "filter": [{"type": "synonym", "synonyms": ["ab, 日本"]}, "cjk_bigram"]}),
                "ab",
                "ab:0@0-2 日:0@0-2 本:1@0-2",
                "ab:0@0-2 日:0@0-2 本",
            ),
            (
                word(serde_json::json!({"type": "snowball", "name": "Russian"})),
                "домами",
                "дом:0@0-12",
                "домами",
            ),
            (
                word(serde_json::json!({"type": "snowball", "language": "german"})),
                "houses",
                "hous:0@0-6",
                "hous",
            ),
        ] {
            assert_eq!(of(d.clone(), VERSION, text), want, "{d} {text}");
            let was = of(d.clone(), 2, text);
            match old {
                "" => assert!(!was.contains(" :") && !was.starts_with(':'), "{d} {text}: {was}"),
                old => assert!(was.contains(old), "{d} {text}: {was}"),
            }
        }
        let french = |v: u32| {
            Registry::new(&J::Null, v, &Files::default())
                .unwrap()
                .get("french")
                .unwrap()
                .old
        };
        assert!(french(2) && !french(3));
        let turkish = word(serde_json::json!({"type": "lowercase", "language": "turkish"}));
        for (text, want) in [
            ("I\u{307}stanbul", "istanbul"),
            ("I\u{301}\u{307}x", "i\u{301}x"),
            ("I\u{307}\u{307}x", "ix"),
            ("Ix\u{307}", "ıx\u{307}"),
            ("I\u{301}x", "ı\u{301}x"),
            ("i\u{307}", "i\u{307}"),
            ("I\u{327}\u{301}\u{307}a\u{307}", "i\u{327}\u{301}a\u{307}"),
        ] {
            let all = Registry::new(
                &serde_json::json!({"analyzer": {"a": turkish}}),
                VERSION,
                &Files::default(),
            );
            assert_eq!(all.unwrap().get("a").unwrap().terms(text), [want], "{text}");
        }
    }

    /// Statuses and reasons of Elasticsearch 9.5.7 for definitions no analyzer names.
    #[test]
    fn definitions_nobody_uses_are_read_too() {
        let why = |kind: &str, d: J| {
            let all = serde_json::json!({kind: {"f": d}});
            check_new(&all, None)
                .and_then(|()| check_definitions(&all))
                .err()
                .map(|e| e.reason)
        };
        for (kind, d, want) in [
            (
                "filter",
                serde_json::json!({"type": "no_such"}),
                "Unknown filter type [no_such] for [f]",
            ),
            (
                "filter",
                serde_json::json!({"type": 5}),
                "Unknown filter type [5] for [f]",
            ),
            (
                "tokenizer",
                serde_json::json!({"type": "no_such"}),
                "Unknown tokenizer type [no_such] for [f]",
            ),
            (
                "char_filter",
                serde_json::json!({"type": "htmlStrip"}),
                "Unknown char_filter type [htmlStrip] for [f]",
            ),
            (
                "filter",
                serde_json::json!({"type": "stemmer_override"}),
                "stemmer override filter requires either `rules` or `rules_path` to be configured",
            ),
            (
                "filter",
                serde_json::json!({"type": "synonym"}),
                "synonym requires either `synonyms`, `synonyms_set` or `synonyms_path` to be configured",
            ),
            (
                "filter",
                serde_json::json!({"type": "stemmer", "language": "nolang"}),
                "Invalid stemmer class specified: Nolang",
            ),
            (
                "filter",
                serde_json::json!({"type": "synonym", "synonyms": ["a,b"], "updateable": "yes"}),
                "Failed to parse value [yes] as only [true] or [false] are allowed.",
            ),
            (
                "filter",
                serde_json::json!({"type": "kuromoji_readingform", "use_romaji": "yes"}),
                "Failed to parse value [yes] as only [true] or [false] are allowed.",
            ),
            (
                "filter",
                serde_json::json!({"type": "kuromoji_stemmer", "minimum_length": "abc"}),
                "Failed to parse value [abc] for setting [minimum_length]",
            ),
            (
                "filter",
                serde_json::json!({"type": "elision", "articles": ["l"], "articles_case": "yes"}),
                "Failed to parse value [yes] as only [true] or [false] are allowed.",
            ),
        ] {
            assert_eq!(why(kind, d.clone()).as_deref(), Some(want), "{d}");
        }
        for (kind, d) in [
            ("filter", serde_json::json!({})),
            ("filter", serde_json::json!({"type": "snowball", "language": "nolang"})),
            ("filter", serde_json::json!({"type": "synonym", "synonyms": ["a=>"]})),
            (
                "filter",
                serde_json::json!({"type": "synonym", "synonyms_path": "nofile"}),
            ),
            ("filter", serde_json::json!({"type": "shingle", "min_shingle_size": 1})),
            (
                "filter",
                serde_json::json!({"type": "edge_ngram", "min_gram": 5, "max_gram": 2}),
            ),
            ("filter", serde_json::json!({"type": "stop", "stopwords": "_no_"})),
            ("filter", serde_json::json!({"type": "truncate"})),
            (
                "tokenizer",
                serde_json::json!({"type": "edge_ngram", "min_gram": 5, "max_gram": 2}),
            ),
            ("tokenizer", serde_json::json!({"type": "classic"})),
        ] {
            assert_eq!(why(kind, d.clone()), None, "{d}");
        }
    }

    #[test]
    fn snowball_takes_the_names_of_classes() {
        for (name, want) in [
            ("english", ""),
            ("porter", ""),
            ("Arabic", "not supported by this server: snowball language [Arabic]"),
            ("Yiddish", "not supported by this server: snowball language [Yiddish]"),
            ("light_german", "Invalid stemmer class specified: Light_german"),
            ("GERMAN", "Invalid stemmer class specified: GERMAN"),
        ] {
            let made = snowball_class(name);
            assert_eq!(made.err().map(|e| e.reason).unwrap_or_default(), want, "{name}");
        }
    }

    #[test]
    fn the_katakana_stemmer_reads_its_length() {
        let of = |n: J, version: u32| {
            let f = serde_json::json!([{"type": "kuromoji_stemmer", "minimum_length": n}]);
            let s = serde_json::json!({"analyzer": {"a": {"tokenizer": "kuromoji_tokenizer", "filter": f}}});
            let all = Registry::new(&s, version, &Files::default())?;
            Ok::<_, EsError>(all.get("a")?.terms("コピー"))
        };
        assert_eq!(of("3".into(), VERSION).unwrap(), ["コピ"]);
        assert_eq!(of(3.into(), VERSION).unwrap(), ["コピ"]);
        for bad in [J::from(-1), 0.into(), 2.5.into(), "abc".into()] {
            assert!(of(bad.clone(), VERSION).is_err(), "{bad}");
            assert!(of(bad, 2).is_ok());
        }
        assert_eq!(of("3".into(), 2).unwrap(), ["コピー"]);
    }

    /// Words that are known to a large group, each on the next line too: every one makes a group of its own.
    #[test]
    fn synonyms_of_version_0_are_counted() {
        let words = |from: usize| {
            (from..from + 4000)
                .map(|i| format!("w{i}"))
                .collect::<Vec<_>>()
                .join(",")
        };
        let s = |lines: J| {
            serde_json::json!({
                "filter": {"s": {"type": "synonym", "synonyms": lines}},
                "analyzer": {"a": {"tokenizer": "standard", "filter": ["s"]}},
            })
        };
        let read = |lines: J| within(64 << 20, || Registry::new(&s(lines), 0, &Files::default()).map(drop));
        assert!(matches!(read(serde_json::json!([words(0)])), Some(Ok(()))));
        assert!(read(serde_json::json!([words(0), format!("{},new", words(0))])).is_none());
    }

    /// What an index of version 1 has stored is found again with the same terms.
    #[test]
    fn analyzers_of_version_1_stay_as_they_were() {
        let s = serde_json::json!({"analyzer": {
            "a": {"tokenizer": "whitespace", "filter": ["asciifolding"]},
            "f": {"tokenizer": "whitespace", "filter": ["icu_folding"]},
        }});
        let old = Registry::new(&s, 1, &Files::default()).unwrap();
        assert_eq!(old.get("a").unwrap().terms("й"), ["и"]);
        assert_eq!(old.get("f").unwrap().terms("λόγος"), ["λογος"]);
        assert_eq!(old.get("whitespace").unwrap().terms(&"a".repeat(600)).len(), 1);
        assert_eq!(old.get("icu_analyzer").unwrap().terms("λόγος"), ["λογος"]);
    }

    #[test]
    fn analyzers_of_version_0_stay_as_they_were() {
        let settings = serde_json::json!({
            "filter": {"s": {"type": "synonym_graph", "synonyms": ["Quick Fox, fast"]}},
            "analyzer": {
                "syn": {"tokenizer": "standard", "filter": ["lowercase", "s"]},
                "stops": {"type": "standard", "stopwords": ["the"]},
                "chars": {"tokenizer": "standard", "char_filter": ["html_strip"]},
            }
        });
        let old = Registry::new(&settings, 0, &Files::default()).unwrap();
        assert_eq!(old.get("syn").unwrap().terms("quick fox"), vec!["quick", "fox", "fast"]);
        assert_eq!(old.get("stops").unwrap().terms("the x"), vec!["the", "x"]);
        assert_eq!(old.get("chars").unwrap().terms("<b>x"), vec!["b", "x"]);
        assert!(Registry::from_settings(&settings).is_err());
    }
}
