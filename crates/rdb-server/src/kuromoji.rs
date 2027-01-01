//! The `kuromoji` tokenizer: Japanese morphological analysis as Lucene's `JapaneseTokenizer` does it in
//! search mode.
//!
//! The text is a lattice of every dictionary word (and of "unknown" words by character class); the path with
//! the least sum of word costs and connection costs between neighbours is the segmentation. Search mode adds a
//! penalty to long words so that compounds come apart. The dictionary is Lucene's build of IPADIC, repacked.
use crate::analysis::{DictAttr, Token};
use crate::lattice::{partition, Lattice, Link};
use crate::longest::{Longest, Run};
use std::io::Read;

static ENTRIES: &[u8] = include_bytes!("../data/kuromoji/entries.bin.gz");
static CONNECTIONS: &[u8] = include_bytes!("../data/kuromoji/conn.bin.gz");
static UNKNOWN: &[u8] = include_bytes!("../data/kuromoji/unknown.bin.gz");
static READINGS: &[u8] = include_bytes!("../data/kuromoji/readings.bin.gz");
static POS: &str = include_str!("../data/kuromoji/pos.txt");
static STOP_TAGS: &str = include_str!("../data/kuromoji/stoptags.txt");
pub static STOP_WORDS: &str = include_str!("../data/kuromoji/stopwords.txt");

const SEARCH_MODE_KANJI_LENGTH: usize = 2;
const SEARCH_MODE_OTHER_LENGTH: usize = 7;
const SEARCH_MODE_KANJI_PENALTY: i32 = 3000;
const SEARCH_MODE_OTHER_PENALTY: i32 = 1700;
/// longest run of one character class taken as an unknown word
const MAX_UNKNOWN_WORD_LENGTH: usize = 1024;
const CLASS_KANJI: u8 = 10;
const CLASS_KANJI_NUMERIC: u8 = 11;

#[derive(Clone, Copy)]
struct Morph {
    left: u16,
    right: u16,
    cost: i16,
    pos: u16,
    /// index into `bases` (0 — the word is its own base form)
    base: u32,
}

struct Dict {
    /// the surfaces as UTF-16 units, ascending; surface `i` is `units[bounds[i]..bounds[i + 1]]`
    units: Vec<u16>,
    bounds: Vec<u32>,
    /// surfaces that start with unit `u` are `by_unit[u]..by_unit[u + 1]`
    by_unit: Vec<u32>,
    /// `first[i]..first[i + 1]` are the entries of surface `i`
    first: Vec<u32>,
    morphs: Vec<Morph>,
    bases: Vec<Box<str>>,
    /// connection cost by (right id of the previous word, left id of this one)
    conn: Vec<i16>,
    dim: usize,
    /// per UTF-16 unit: character class, `0x40` — unknown words are always tried, `0x80` — they span the run
    chars: Vec<u8>,
    unknown: Vec<Vec<Morph>>,
}

fn unpack(gz: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let _ = flate2::read::GzDecoder::new(gz).read_to_end(&mut out);
    out
}

struct Reader<'a> {
    b: &'a [u8],
    i: usize,
}

impl Reader<'_> {
    fn u8(&mut self) -> u8 {
        let v = self.b[self.i];
        self.i += 1;
        v
    }
    fn u16(&mut self) -> u16 {
        let v = u16::from_le_bytes([self.b[self.i], self.b[self.i + 1]]);
        self.i += 2;
        v
    }
    fn u32(&mut self) -> u32 {
        let v = u32::from_le_bytes([
            self.b[self.i],
            self.b[self.i + 1],
            self.b[self.i + 2],
            self.b[self.i + 3],
        ]);
        self.i += 4;
        v
    }
    fn units(&mut self, n: usize) -> Vec<u16> {
        (0..n).map(|_| self.u16()).collect()
    }
    fn morph(&mut self) -> Morph {
        Morph {
            left: self.u16(),
            right: self.u16(),
            cost: self.u16() as i16,
            pos: self.u16(),
            base: 0,
        }
    }
}

fn dict() -> &'static Dict {
    static D: rdb_common::sync::LazyLock<Dict> = rdb_common::sync::LazyLock::new(|| {
        let raw = unpack(ENTRIES);
        let mut r = Reader { b: &raw, i: 0 };
        let n = r.u32() as usize;
        let mut units = Vec::with_capacity(n * 3);
        let mut bounds = Vec::with_capacity(n + 1);
        let mut by_unit = vec![0u32; 65537];
        let mut first = Vec::with_capacity(n + 1);
        let mut morphs = Vec::with_capacity(n + n / 4);
        let mut bases: Vec<Box<str>> = vec!["".into()];
        for _ in 0..n {
            let len = r.u8() as usize;
            bounds.push(units.len() as u32);
            for k in 0..len {
                let u = r.u16();
                if k == 0 {
                    by_unit[u as usize + 1] += 1;
                }
                units.push(u);
            }
            first.push(morphs.len() as u32);
            for _ in 0..r.u8() {
                let mut m = r.morph();
                let base_len = r.u8() as usize;
                if base_len > 0 {
                    m.base = bases.len() as u32;
                    bases.push(String::from_utf16_lossy(&r.units(base_len)).into_boxed_str());
                }
                morphs.push(m);
            }
        }
        bounds.push(units.len() as u32);
        for u in 0..65536 {
            by_unit[u + 1] += by_unit[u];
        }
        first.push(morphs.len() as u32);
        let raw = unpack(CONNECTIONS);
        let mut r = Reader { b: &raw, i: 0 };
        let dim = r.u32() as usize;
        let conn: Vec<i16> = (0..dim * dim).map(|_| r.u16() as i16).collect();
        let raw = unpack(UNKNOWN);
        let chars = raw[..65536].to_vec();
        let mut r = Reader { b: &raw, i: 65536 };
        let classes = r.u16() as usize;
        let unknown = (0..classes)
            .map(|_| {
                let k = r.u16() as usize;
                (0..k).map(|_| r.morph()).collect()
            })
            .collect();
        Dict {
            units,
            bounds,
            by_unit,
            first,
            morphs,
            bases,
            conn,
            dim,
            chars,
            unknown,
        }
    });
    static THERE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    crate::memgov::once(&D, &THERE, 32 << 20, "<dictionary>")
}

impl Dict {
    #[inline]
    fn connection(&self, right_of_previous: u16, left: u16) -> i32 {
        self.conn[right_of_previous as usize * self.dim + left as usize] as i32
    }
    #[inline]
    fn surface(&self, i: usize) -> &[u16] {
        &self.units[self.bounds[i] as usize..self.bounds[i + 1] as usize]
    }
    fn class(&self, u: u16) -> u8 {
        self.chars[u as usize] & 0x3F
    }
    fn is_kanji(&self, u: u16) -> bool {
        matches!(self.class(u), CLASS_KANJI | CLASS_KANJI_NUMERIC)
    }
}

/// `JapaneseTokenizer.isPunctuation`: by Unicode general category.
pub(crate) fn is_punctuation(u: u16) -> bool {
    use unicode_general_category::{get_general_category as gc, GeneralCategory as G};
    let Some(c) = char::from_u32(u as u32) else {
        // a lone surrogate
        return false;
    };
    matches!(
        gc(c),
        G::SpaceSeparator
            | G::LineSeparator
            | G::ParagraphSeparator
            | G::Control
            | G::Format
            | G::DashPunctuation
            | G::OpenPunctuation
            | G::ClosePunctuation
            | G::ConnectorPunctuation
            | G::OtherPunctuation
            | G::MathSymbol
            | G::CurrencySymbol
            | G::ModifierSymbol
            | G::OtherSymbol
            | G::InitialPunctuation
            | G::FinalPunctuation
    )
}

/// An arc of the lattice that ends at some position.
#[derive(Clone, Copy)]
struct Arc {
    cost: i32,
    /// where the word starts, and which arc ending there precedes it
    from: u32,
    from_arc: u32,
    /// number of the dictionary entry + 1 (0 — an unknown word); for a user word the number of its rule
    word: u32,
    left: u16,
    right: u16,
    word_cost: i32,
    pos: u16,
    unknown: bool,
}

impl Link for Arc {
    fn cost(&self) -> i32 {
        self.cost
    }
    fn set_cost(&mut self, cost: i32) {
        self.cost = cost;
    }
    fn from(&self) -> (usize, usize) {
        (self.from as usize, self.from_arc as usize)
    }
}

/// The penalty search mode puts on a long word (so that its parts win).
fn penalty(d: &Dict, word: &[u16]) -> i32 {
    let len = word.len();
    if len > SEARCH_MODE_KANJI_LENGTH {
        if word.iter().all(|u| d.is_kanji(*u)) {
            return (len - SEARCH_MODE_KANJI_LENGTH) as i32 * SEARCH_MODE_KANJI_PENALTY;
        } else if len > SEARCH_MODE_OTHER_LENGTH {
            return (len - SEARCH_MODE_OTHER_LENGTH) as i32 * SEARCH_MODE_OTHER_PENALTY;
        }
    }
    0
}

/// How compounds are treated (`mode` of the tokenizer).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Mode {
    /// the cheapest path as it is
    Normal,
    /// long words also come apart into their parts
    Search,
    /// search mode, and unknown words become single characters
    Extended,
}

/// Options of the tokenizer, with the steps of the `kuromoji` filters that need the dictionary entry of a word.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Options {
    pub mode: Mode,
    pub discard_punctuation: bool,
    /// a long word that came apart is not given next to its parts
    pub discard_compound: bool,
    /// character widths are folded before the words are cut (the character filter of the analyzer)
    pub fold_width: bool,
    /// `kuromoji_baseform`: inflected words are given in their base form
    pub base_form: bool,
    /// `kuromoji_part_of_speech`: per part of speech, whether its words are dropped (leaving a position)
    pub stop: Option<rdb_common::sync::Arc<[bool]>>,
    /// `user_dictionary_rules`
    pub user: Option<rdb_common::sync::Arc<UserDict>>,
    /// the single characters of `extended` mode are symbols, as in Lucene, not what the unknown word was taken for
    pub symbol_ngrams: bool,
    /// tokens carry what the dictionary says of them, for filters later in the chain
    pub attributes: bool,
}

/// A user dictionary (Lucene's `UserDictionary`): surfaces and the segments each is given as.
#[derive(PartialEq, Eq, Debug)]
pub struct UserDict {
    /// (surface in UTF-16 units, lengths of its segments in units)
    entries: Vec<(Vec<u16>, Vec<usize>)>,
    /// per entry: the readings of its segments and its part of speech
    /// (shared by the tokens: a reading may be longer than all of the text)
    details: Vec<(Vec<rdb_common::sync::Arc<str>>, rdb_common::sync::Arc<str>)>,
    /// the surfaces
    places: Longest,
    /// what a word of it costs
    cost: i32,
}

/// The columns of a line of a dictionary as Lucene reads them (`CSVUtil`): a comma in quotes does not end one.
fn columns(line: &str) -> Vec<String> {
    let (mut out, mut one, mut quoted) = (Vec::new(), String::new(), false);
    for c in line.chars() {
        quoted ^= c == '"';
        match c == ',' && !quoted {
            true => out.push(std::mem::take(&mut one)),
            false => one.push(c),
        }
    }
    out.push(one);
    if quoted {
        return Vec::new();
    }
    let bare = |s: String| {
        let whole = s.strip_prefix('"').and_then(|s| s.strip_suffix('"'));
        let whole = whole.filter(|s| !s.is_empty() && !s.contains('"'));
        whole
            .map_or_else(|| s.replace("\"\"", "\""), String::from)
            .trim()
            .to_string()
    };
    out.into_iter().map(bare).collect()
}

/// The word a rule of a user dictionary is for, in an index of this version of the analysis.
pub fn word_of_rule(rule: &str, version: u32) -> String {
    match version {
        0..3 => rule.split(',').next().unwrap_or("").trim().to_string(),
        _ => columns(rule).into_iter().next().unwrap_or_default(),
    }
}

/// The part of speech that marks a user dictionary word on the lattice (its `word` is the entry).
const USER_POS: u16 = u16::MAX;
/// What a word of a user dictionary costs (Lucene's `WORD_COST`).
const USER_COST: i32 = -100_000;
const USER_ID: u16 = 5;

impl UserDict {
    /// The bytes of the longest reading: one may be of any length.
    pub fn longest_reading(&self) -> usize {
        let of = |d: &(Vec<rdb_common::sync::Arc<str>>, rdb_common::sync::Arc<str>)| d.0.iter().map(|r| r.len()).max();
        self.details.iter().filter_map(of).max().unwrap_or(0)
    }

    /// Rules `surface,segmentation,readings,part of speech` (`#` starts a comment).
    /// `version`: that of the analysis. In version 0 the segmentation may be another word of the same length; before
    /// version 3 quotes are characters like others, a word has no spaces, and costs a little more.
    pub fn parse(rules: &[String], version: u32) -> Result<UserDict, String> {
        let (strict, old) = (version > 0, version < 3);
        let mut entries: Vec<(Vec<u16>, Vec<usize>)> = Vec::new();
        let mut details = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for (i, line) in rules.iter().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            // (pieces, their lengths and readings)
            crate::analysis::charge(64 * line.bytes().filter(|b| *b == b',' || b.is_ascii_whitespace()).count());
            let parts: Vec<String> = match old {
                true => line.split(',').map(|p| p.trim().to_string()).collect(),
                false => columns(line),
            };
            if parts.len() < 4 {
                // (what comes of reading the columns in Lucene)
                let n = parts.len();
                return Err(format!("Index {n} out of bounds for length {n}"));
            }
            let segs: Vec<&str> = parts[1].split_whitespace().collect();
            let readings: Vec<&str> = parts[2].split_whitespace().collect();
            if segs.len() != readings.len() {
                return Err(format!(
                    "Illegal user dictionary entry {} - the number of segmentations ({}) does not the match number of readings ({})",
                    parts[0],
                    segs.len(),
                    readings.len()
                ));
            }
            if !seen.insert(parts[0].to_string()) {
                return Err(format!(
                    "Found duplicate term [{}] in user dictionary at line [{}]",
                    parts[0],
                    i + 1
                ));
            }
            let surface: Vec<u16> = parts[0].encode_utf16().collect();
            let lens: Vec<usize> = segs.iter().map(|x| x.encode_utf16().count()).collect();
            let bare = parts[0].split_whitespace().collect::<String>();
            let spelled = segs.concat() == bare;
            // (a word may have spaces in it: its segments are then laid over it without them, as in Lucene)
            let len = if old {
                surface.len()
            } else {
                bare.encode_utf16().count()
            };
            if surface.is_empty() || lens.iter().sum::<usize>() != len || (strict && !spelled) {
                return Err(format!(
                    "Illegal user dictionary entry {} - the concatenated segmentation ({}) does not match the surface form ({})",
                    parts[0],
                    segs.concat(),
                    parts[0]
                ));
            }
            entries.push((surface, lens));
            details.push((readings.iter().map(|r| (*r).into()).collect(), parts[3].as_str().into()));
        }
        let places = Longest::new(entries.iter().map(|e| e.0.as_slice()));
        Ok(UserDict {
            entries,
            details,
            places,
            cost: if old { i16::MIN.into() } else { USER_COST },
        })
    }

    /// The longest entry that starts at `pos`.
    fn longest(&self, text: &[u16], pos: usize) -> Option<usize> {
        self.places.find(text, pos)
    }
}

impl Options {
    /// `kuromoji_tokenizer` with its defaults.
    pub fn tokenizer() -> Options {
        Options {
            mode: Mode::Search,
            discard_punctuation: true,
            discard_compound: false,
            fold_width: false,
            base_form: false,
            stop: None,
            user: None,
            symbol_ngrams: false,
            attributes: false,
        }
    }
    /// The tokenizer of the `kuromoji` analyzer, with its base form and part-of-speech filters.
    pub fn analyzer() -> Options {
        Options {
            discard_compound: true,
            fold_width: true,
            base_form: true,
            stop: Some(stop_tags(None)),
            ..Options::tokenizer()
        }
    }
}

/// The parts of speech to drop as a table over the dictionary's list; `None` — the default tags of the
/// `kuromoji` analyzer.
pub fn stop_tags(tags: Option<&std::collections::HashSet<String>>) -> rdb_common::sync::Arc<[bool]> {
    static DEFAULT: rdb_common::sync::LazyLock<rdb_common::sync::Arc<[bool]>> = rdb_common::sync::LazyLock::new(|| {
        let tags: std::collections::HashSet<&str> = STOP_TAGS
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .collect();
        POS.lines().map(|p| tags.contains(p)).collect()
    });
    match tags {
        None => DEFAULT.clone(),
        Some(tags) => POS.lines().map(|p| tags.contains(p)).collect(),
    }
}

/// The part of speech of a single character of an unknown word (Lucene's `NGRAM`): a general symbol.
fn symbol_pos() -> u16 {
    static AT: rdb_common::sync::LazyLock<u16> =
        rdb_common::sync::LazyLock::new(|| POS.lines().position(|p| p == "記号-一般").unwrap_or(0) as u16);
    *AT
}

/// Whether a part of speech of a user dictionary is one of `tags` (`None` — the default list).
pub fn is_stop_tag(tags: Option<&std::collections::HashSet<String>>, pos: &str) -> bool {
    static DEFAULT: rdb_common::sync::LazyLock<std::collections::HashSet<&str>> =
        rdb_common::sync::LazyLock::new(|| STOP_TAGS.lines().map(str::trim).collect());
    match tags {
        None => DEFAULT.contains(pos) && !pos.starts_with('#'),
        Some(tags) => tags.contains(pos),
    }
}

/// One word of the result: `[start, end)` in UTF-16 units, its part of speech and base form.
struct Word {
    start: usize,
    end: usize,
    pos: u16,
    /// as [`Arc::word`]
    word: u32,
    /// the number of words it is written as next to it (a compound), else 1
    parts: u16,
}

/// What the dictionary and the user dictionary say of the words of the tokens.
impl DictAttr {
    fn japanese(d: &Dict, o: &Options, w: &Word, surface: &str) -> DictAttr {
        let morph = w.word.checked_sub(1).map(|k| d.morphs[k as usize]);
        DictAttr {
            japanese_pos: w.pos,
            user_pos: None,
            base: match morph {
                Some(m) if m.base != 0 && !o.base_form => Some(d.bases[m.base as usize].clone()),
                _ => None,
            },
            reading: morph.map(|_| reading(w.word as usize - 1, surface)),
            korean_tag: None,
        }
    }
}

/// The reading of dictionary entry `k` in katakana; an entry without one reads as it is written.
fn reading(k: usize, surface: &str) -> rdb_common::sync::Arc<str> {
    // per entry: a length `n << 1 | 1` and `n` katakana as offsets from U+30A0, or `n << 1` and `n` UTF-16 units
    static R: rdb_common::sync::LazyLock<(Vec<u8>, Vec<u32>)> = rdb_common::sync::LazyLock::new(|| {
        let raw = unpack(READINGS);
        let mut at = Vec::with_capacity(dict().morphs.len());
        let mut i = 0usize;
        while i < raw.len() {
            at.push(i as u32);
            let n = raw[i] as usize;
            i += 1 + if n & 1 == 1 { n >> 1 } else { n };
        }
        (raw, at)
    });
    let (raw, at) = &*R;
    let i = at[k] as usize;
    let n = raw[i] as usize;
    if n == 0 {
        return katakana_of(surface).into();
    }
    if n & 1 == 1 {
        return raw[i + 1..i + 1 + (n >> 1)]
            .iter()
            .filter_map(|b| char::from_u32(0x30A0 + *b as u32))
            .collect::<String>()
            .into();
    }
    let units: Vec<u16> = raw[i + 1..i + 1 + n]
        .chunks_exact(2)
        .map(|c| u16::from_le_bytes([c[0], c[1]]))
        .collect();
    String::from_utf16_lossy(&units).into()
}

/// Hiragana letters as katakana, the rest as it is.
pub fn katakana_of(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            '\u{3041}'..='\u{3096}' => char::from_u32(c as u32 + 0x60).unwrap_or(c),
            c => c,
        })
        .collect()
}

/// The arcs between `start` and `end` cost again, this time with the penalty on long words (and only the
/// paths that leave `start` by the arc `best_start` of the committed path): the positions after `start` up to
/// `end` get the new arcs. Lucene's `pruneAndRescore`.
fn rescore(arcs: &mut [Vec<Arc>], text: &[u16], d: &Dict, start: usize, end: usize, best_start: usize) {
    let mut forward: Vec<Vec<(usize, Arc)>> = vec![Vec::new(); end - start];
    for pos in (start + 1..=end).rev() {
        for arc in &arcs[pos] {
            if arc.from as usize >= start {
                forward[arc.from as usize - start].push((pos, *arc));
            }
        }
        arcs[pos].clear();
    }
    for pos in start..end {
        if arcs[pos].is_empty() {
            continue;
        }
        for &(to, word) in &forward[pos - start] {
            let (least, least_arc) = if pos == start {
                let a = &arcs[pos][best_start];
                (a.cost + d.connection(a.right, word.left), best_start)
            } else {
                let mut least = i32::MAX;
                let mut least_arc = 0;
                for (i, a) in arcs[pos].iter().enumerate() {
                    let cost = a.cost + d.connection(a.right, word.left);
                    if cost < least {
                        least = cost;
                        least_arc = i;
                    }
                }
                (least, least_arc)
            };
            arcs[to].push(Arc {
                cost: least + word.word_cost + penalty(d, &text[pos..to]),
                from: pos as u32,
                from_arc: least_arc as u32,
                ..word
            });
        }
    }
}

/// Commits the piece of the path that ends with arc `index` at `end`: its words are appended to `out`.
///
/// In search mode a long word on the path is looked at again: the arcs under it are costed with the penalty,
/// and when another way through them is now the cheapest, the path goes that way — the long word itself is
/// kept as a compound next to its first part.
#[allow(clippy::too_many_arguments)]
fn commit(
    arcs: &mut [Vec<Arc>],
    committed: usize,
    end: usize,
    index: usize,
    text: &[u16],
    d: &Dict,
    o: &Options,
    out: &mut Vec<Word>,
) {
    let first = out.len();
    let (mut pos, mut best) = (end, index);
    let mut compound: Option<Word> = None;
    // the left id of the word after the current one, and the number of parts given since the compound
    let mut next_left: Option<u16> = None;
    let mut parts = 0;
    while pos > committed {
        let mut arc = arcs[pos][best];
        // (a word of the user dictionary stays whole)
        if o.mode != Mode::Normal && compound.is_none() && arc.pos != USER_POS {
            let extra = penalty(d, &text[arc.from as usize..pos]);
            if extra > 0 {
                let join = |a: &Arc| next_left.map_or(0, |l| d.connection(a.right, l));
                let max_cost = arc.cost + extra + join(&arc);
                rescore(arcs, text, d, arc.from as usize, pos, arc.from_arc as usize);
                let mut least: Option<(i32, usize)> = None;
                for (i, a) in arcs[pos].iter().enumerate() {
                    let cost = a.cost + join(a);
                    if least.is_none_or(|l| cost < l.0) {
                        least = Some((cost, i));
                    }
                }
                if let Some((cost, i)) = least {
                    if cost <= max_cost && arcs[pos][i].from != arc.from {
                        compound = Some(Word {
                            start: arc.from as usize,
                            end: pos,
                            pos: arc.pos,
                            word: arc.word,
                            parts: 1,
                        });
                        arc = arcs[pos][i];
                        parts = 0;
                    }
                }
            }
        }
        let start = arc.from as usize;
        if let Some(mut c) = compound.take_if(|c| c.start >= start) {
            // the parts are all given but the first one: the compound goes before it
            if parts > 0 && !o.discard_compound {
                c.parts = parts + 1;
                out.push(c);
            }
        }
        if o.mode == Mode::Extended && arc.unknown {
            let symbol = match o.symbol_ngrams {
                true => symbol_pos(),
                false => arc.pos,
            };
            // an unknown word is given character by character
            let mut at = pos;
            while at > start {
                let low = at - start >= 2
                    && (0xDC00..0xE000).contains(&text[at - 1])
                    && (0xD800..0xDC00).contains(&text[at - 2]);
                let from = at - if low { 2 } else { 1 };
                if !o.discard_punctuation || !is_punctuation(text[from]) {
                    out.push(Word {
                        start: from,
                        end: at,
                        pos: symbol,
                        word: 0,
                        parts: 1,
                    });
                    parts += 1;
                }
                at = from;
            }
        } else if !o.discard_punctuation || pos == start || !is_punctuation(text[start]) {
            out.push(Word {
                start,
                end: pos,
                pos: arc.pos,
                word: arc.word,
                parts: 1,
            });
            parts += 1;
        }
        next_left = Some(arc.left);
        pos = start;
        best = arc.from_arc as usize;
    }
    out[first..].reverse();
    // (the list may be twice as long as what is in it)
    crate::analysis::charge(2 * std::mem::size_of::<Word>() * (out.len() - first));
}

/// The segmentation of a piece of text.
fn segment(text: &[u16], d: &Dict, o: &Options) -> Vec<Word> {
    let n = text.len();
    let mut lattice = Lattice::new(
        n,
        Arc {
            cost: 0,
            from: 0,
            from_arc: 0,
            word: 0,
            left: 0,
            right: 0,
            word_cost: 0,
            pos: 0,
            unknown: false,
        },
    );
    let add =
        |lattice: &mut Lattice<Arc>, start: usize, end: usize, m: &Morph, word_cost: i32, word: u32, unknown: bool| {
            let mut least = i32::MAX;
            let mut least_arc = 0u32;
            for (i, a) in lattice.arcs[start].iter().enumerate() {
                let cost = a.cost + d.connection(a.right, m.left);
                if cost < least {
                    least = cost;
                    least_arc = i as u32;
                }
            }
            lattice.push(
                end,
                Arc {
                    cost: least + word_cost,
                    from: start as u32,
                    from_arc: least_arc,
                    word,
                    left: m.left,
                    right: m.right,
                    word_cost,
                    pos: m.pos,
                    unknown,
                },
            );
        };
    let mut out = Vec::new();
    let mut trace = |arcs: &mut [Vec<Arc>], committed: usize, end: usize, index: usize| {
        commit(arcs, committed, end, index, text, d, o, &mut out)
    };
    let mut run = Run::default();
    let mut pos = 0;
    while pos < n {
        if lattice.arcs[pos].is_empty() {
            pos += 1;
            continue;
        }
        pos = lattice.settle(pos, &mut trace);
        if pos >= n {
            break;
        }
        // the longest user word that starts here stands in for the system dictionary
        let mut any = false;
        let u = text[pos];
        if let Some((i, ud)) = o.user.as_ref().and_then(|ud| Some((ud.longest(text, pos)?, ud))) {
            let len = ud.entries[i].0.len();
            let m = Morph {
                left: USER_ID,
                right: USER_ID,
                cost: 0,
                pos: USER_POS,
                base: 0,
            };
            add(&mut lattice, pos, pos + len, &m, ud.cost, i as u32, false);
            any = true;
        }
        // every dictionary word that starts here: narrow the range of surfaces unit by unit
        let (mut lo, mut hi) = if any {
            (0, 0)
        } else {
            (d.by_unit[u as usize] as usize, d.by_unit[u as usize + 1] as usize)
        };
        let mut len = 1;
        while lo < hi {
            if d.bounds[lo + 1] - d.bounds[lo] == len as u32 {
                any = true;
                for k in d.first[lo]..d.first[lo + 1] {
                    let m = &d.morphs[k as usize];
                    add(&mut lattice, pos, pos + len, m, m.cost.into(), k + 1, false);
                }
            }
            if pos + len >= n {
                break;
            }
            // surfaces in lo..hi share the first len units (the one that ends there sorts first); keep those
            // whose next unit is the next of the text
            let next = Some(text[pos + len]);
            let unit_at = |i: usize| d.surface(i).get(len).copied();
            lo += partition(lo, hi, |i| unit_at(i) < next);
            hi = lo + partition(lo, hi, |i| unit_at(i) <= next);
            len += 1;
        }
        // unknown words by character class: when nothing matched, or when the class always tries them
        if !any || d.chars[u as usize] & 0x40 != 0 {
            let class = d.class(u);
            let punct = is_punctuation(u);
            let mut len = 1;
            if d.chars[u as usize] & 0x80 != 0 {
                // (the places of a run have the same class: the rest of it is not looked at again)
                let same = |i: usize| d.class(text[i]) == class && is_punctuation(text[i]) == punct;
                len = run.end_from(pos, n, MAX_UNKNOWN_WORD_LENGTH, same) - pos;
            }
            if let Some(list) = d.unknown.get(class as usize) {
                for m in list {
                    add(&mut lattice, pos, pos + len, m, m.cost.into(), 0, true);
                }
            }
        }
        pos += 1;
    }
    // the end of the text connects to the end-of-sentence state
    let mut best: Option<(i32, usize)> = None;
    for (i, a) in lattice.arcs[n].iter().enumerate() {
        let cost = a.cost + d.connection(a.right, 0);
        if best.is_none_or(|b| cost < b.0) {
            best = Some((cost, i));
        }
    }
    if let Some((_, i)) = best {
        lattice.finish(i, &mut trace);
    }
    out
}

/// Tokens of `text`.
pub fn tokenize(text: &str, o: &Options, out: &mut Vec<Token>) {
    let d = dict();
    // the analyzer folds character widths before the words are cut (`CJKWidthCharFilter`), so full-width
    // letters and digits group the way their ASCII forms do; offsets keep pointing into the given text
    let mut all: Vec<u16> = Vec::with_capacity(text.len());
    let mut byte_of = Vec::with_capacity(text.len() + 1);
    let mut units = [0u16; 2];
    let mut push = |c: char, b: usize| {
        for &u in c.encode_utf16(&mut units).iter() {
            all.push(u);
            byte_of.push(b);
        }
    };
    if o.fold_width {
        // (beside the sixteen bytes for each of the text that every text of this tokenizer is counted with)
        crate::analysis::charge(text.len() * 10);
        width_folded(text).into_iter().for_each(|(c, b)| push(c, b));
    } else {
        text.char_indices().for_each(|(b, c)| push(c, b));
    }
    byte_of.push(text.len());
    let mut pos = 0u32;
    // a compound follows its first part and shares the position with it
    let mut last_start = usize::MAX;
    for w in segment(&all, d, o) {
        if w.start != last_start && last_start != usize::MAX {
            pos += 1;
        }
        last_start = w.start;
        if w.pos == USER_POS {
            // a user word is given as its segments, one position each
            let Some(ud) = &o.user else { continue };
            let (lens, (readings, part_of_speech)) = (&ud.entries[w.word as usize].1, &ud.details[w.word as usize]);
            let mut at = w.start;
            for (k, l) in lens.iter().enumerate() {
                if k > 0 {
                    pos += 1;
                }
                let mut t = Token::word(
                    String::from_utf16_lossy(&all[at..at + l]),
                    pos,
                    byte_of[at],
                    byte_of[at + l],
                );
                if o.attributes {
                    crate::analysis::charge(std::mem::size_of::<DictAttr>());
                    t.attr = Some(Box::new(DictAttr {
                        japanese_pos: USER_POS,
                        user_pos: Some(part_of_speech.clone()),
                        base: None,
                        reading: readings.get(k).cloned(),
                        korean_tag: None,
                    }));
                }
                out.push(t);
                at += l;
            }
            continue;
        }
        if o.stop
            .as_ref()
            .is_some_and(|stop| stop.get(w.pos as usize) == Some(&true))
        {
            continue;
        }
        let base = match w.word.checked_sub(1) {
            Some(k) if o.base_form => d.morphs[k as usize].base,
            _ => 0,
        };
        let surface = || String::from_utf16_lossy(&all[w.start..w.end]);
        let term = if base != 0 {
            d.bases[base as usize].to_string()
        } else {
            surface()
        };
        let mut t = Token::word(term, pos, byte_of[w.start], byte_of[w.end]);
        t.len = w.parts;
        if o.attributes {
            let attr = DictAttr::japanese(d, o, &w, &surface());
            let texts = attr.base.as_ref().map_or(0, |b| b.len()) + attr.reading.as_ref().map_or(0, |r| 16 + r.len());
            crate::analysis::charge(std::mem::size_of::<DictAttr>() + texts);
            t.attr = Some(Box::new(attr));
        }
        out.push(t);
    }
}

/// `CJKWidthFilter`: full-width ASCII variants become ASCII, half-width katakana become full-width (a voiced
/// or semi-voiced mark joins the kana before it).
pub fn cjk_width(s: &str) -> String {
    width_folded(s).into_iter().map(|(c, _)| c).collect()
}

/// The characters of `s` after width folding, each with the byte offset of the character it came from.
fn width_folded(s: &str) -> Vec<(char, usize)> {
    const KANA: [char; 58] = [
        'ヲ', 'ァ', 'ィ', 'ゥ', 'ェ', 'ォ', 'ャ', 'ュ', 'ョ', 'ッ', 'ー', 'ア', 'イ', 'ウ', 'エ', 'オ', 'カ', 'キ',
        'ク', 'ケ', 'コ', 'サ', 'シ', 'ス', 'セ', 'ソ', 'タ', 'チ', 'ツ', 'テ', 'ト', 'ナ', 'ニ', 'ヌ', 'ネ', 'ノ',
        'ハ', 'ヒ', 'フ', 'ヘ', 'ホ', 'マ', 'ミ', 'ム', 'メ', 'モ', 'ヤ', 'ユ', 'ヨ', 'ラ', 'リ', 'ル', 'レ', 'ロ',
        'ワ', 'ン', '゙', '゚',
    ];
    let mut out: Vec<(char, usize)> = Vec::with_capacity(s.len());
    for (at, c) in s.char_indices() {
        let u = c as u32;
        if (0xFF01..=0xFF5E).contains(&u) {
            out.push((char::from_u32(u - 0xFEE0).unwrap_or(c), at));
        } else if u == 0xFF65 {
            out.push(('\u{30FB}', at));
        } else if (0xFF66..=0xFF9F).contains(&u) {
            let voiced = u == 0xFF9E;
            let semi = u == 0xFF9F;
            if voiced || semi {
                // combine with the kana before it when that kana has such a form
                if let Some((last, _)) = out.last_mut() {
                    let l = *last as u32;
                    let combined = match (*last, voiced) {
                        ('ウ', true) => Some('ヴ'),
                        (_, true)
                            if matches!(l, 0x30AB..=0x30C2 | 0x30C4..=0x30C8)
                                && l % 2 == (if l <= 0x30C2 { 1 } else { 0 }) =>
                        {
                            char::from_u32(l + 1)
                        }
                        (_, true) if matches!(l, 0x30CF..=0x30DB) && (l - 0x30CF).is_multiple_of(3) => {
                            char::from_u32(l + 1)
                        }
                        (_, false) if matches!(l, 0x30CF..=0x30DB) && (l - 0x30CF).is_multiple_of(3) => {
                            char::from_u32(l + 2)
                        }
                        (_, true) if matches!(l, 0x30EF..=0x30F2) => char::from_u32(l + 8),
                        (_, true) if l == 0x30FD => Some('\u{30FE}'),
                        _ => None,
                    };
                    if let Some(k) = combined {
                        *last = k;
                        continue;
                    }
                }
            }
            out.push((KANA[(u - 0xFF66) as usize], at));
        } else {
            out.push((c, at));
        }
    }
    out
}

/// `JapaneseKatakanaStemFilter`: a katakana word of `minimum` characters or more loses its final prolonged
/// sound mark.
pub fn katakana_stem(s: &str, minimum: usize) -> String {
    let n = s.chars().count();
    if n >= minimum && s.ends_with('ー') && s.chars().all(|c| matches!(c as u32, 0x30A0..=0x30FF)) {
        return s[..s.len() - 'ー'.len_utf8()].to_string();
    }
    s.to_string()
}

/// `hiragana_uppercase` / `katakana_uppercase`: small kana become their full-size letters.
pub fn kana_uppercase(s: &str, katakana: bool) -> String {
    const HIRAGANA: [(char, char); 12] = [
        ('ぁ', 'あ'),
        ('ぃ', 'い'),
        ('ぅ', 'う'),
        ('ぇ', 'え'),
        ('ぉ', 'お'),
        ('っ', 'つ'),
        ('ゃ', 'や'),
        ('ゅ', 'ゆ'),
        ('ょ', 'よ'),
        ('ゎ', 'わ'),
        ('ゕ', 'か'),
        ('ゖ', 'け'),
    ];
    const KATAKANA: [(char, char); 28] = [
        ('ァ', 'ア'),
        ('ィ', 'イ'),
        ('ゥ', 'ウ'),
        ('ェ', 'エ'),
        ('ォ', 'オ'),
        ('ヵ', 'カ'),
        ('ㇰ', 'ク'),
        ('ヶ', 'ケ'),
        ('ㇱ', 'シ'),
        ('ㇲ', 'ス'),
        ('ッ', 'ツ'),
        ('ㇳ', 'ト'),
        ('ㇴ', 'ヌ'),
        ('ㇵ', 'ハ'),
        ('ㇶ', 'ヒ'),
        ('ㇷ', 'フ'),
        ('ㇸ', 'ヘ'),
        ('ㇹ', 'ホ'),
        ('ㇺ', 'ム'),
        ('ャ', 'ヤ'),
        ('ュ', 'ユ'),
        ('ョ', 'ヨ'),
        ('ㇻ', 'ラ'),
        ('ㇼ', 'リ'),
        ('ㇽ', 'ル'),
        ('ㇾ', 'レ'),
        ('ㇿ', 'ロ'),
        ('ヮ', 'ワ'),
    ];
    let table: &[(char, char)] = if katakana { &KATAKANA } else { &HIRAGANA };
    // (the small FU with its mark is one sign)
    let whole = s.replace("\u{31F7}\u{309A}", "\u{30D7}");
    let s = if katakana { whole.as_str() } else { s };
    s.chars()
        .map(|c| table.iter().find(|(small, _)| *small == c).map_or(c, |(_, big)| *big))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn terms(s: &str, analyzer: bool) -> Vec<String> {
        let mut out = Vec::new();
        let options = if analyzer {
            Options::analyzer()
        } else {
            Options::tokenizer()
        };
        tokenize(s, &options, &mut out);
        out.into_iter().map(|t| t.term).collect()
    }

    /// The words of users: columns in quotes, words with spaces, and a word that wins over those of the dictionary.
    #[test]
    fn words_of_users() {
        let cut = |rule: &str, text: &str| {
            let reg = crate::analysis::Registry::from_settings(&serde_json::json!({
                "tokenizer": {"k": {"type": "kuromoji_tokenizer", "mode": "normal", "user_dictionary_rules": [rule]}},
                "analyzer": {"a": {"tokenizer": "k"}}
            }))
            .unwrap_or_else(|e| panic!("{rule}: {}", e.reason));
            reg.get("a").unwrap().terms(text)
        };
        assert_eq!(cut(r#""1,000円","1,000円",センエン,名詞"#, "1,000円"), ["1,000円"]);
        assert_eq!(
            cut(r#""東京都","東 京都","ヒガシ キョウト","名詞""#, "東京都"),
            ["東", "京都"]
        );
        let word = cut("ード,ード,ード,名詞", "クレードル興農");
        assert!(word.contains(&"ード".to_string()), "{word:?}");
        let parse = |rules: &[&str]| {
            let rules: Vec<String> = rules.iter().map(|r| r.to_string()).collect();
            UserDict::parse(&rules, 3).map(|_| ())
        };
        assert!(parse(&["New York,New York,ニュー ヨーク,名詞"]).is_ok());
        assert!(parse(&["ab,a b,x y,z", "ab,a b,x y,z"]).is_err_and(|e| e.contains("duplicate term [ab]")));
        assert!(parse(&["ab,a b,x,z"]).is_err_and(|e| e.contains("number of segmentations (2)")));
    }

    #[test]
    fn words_base_forms_and_stop_tags() {
        assert_eq!(
            terms("関西国際空港", false),
            vec!["関西", "関西国際空港", "国際", "空港"]
        );
        assert_eq!(terms("関西国際空港", true), vec!["関西", "国際", "空港"]);
        assert_eq!(
            terms("東京都に行きました。", false),
            vec!["東京", "都", "に", "行き", "まし", "た"]
        );
        // the analyzer keeps content words in their base form
        assert_eq!(terms("東京都に行きました。", true), vec!["東京", "都", "行く"]);
        assert_eq!(cjk_width("ＡＢＣ１２３ ｶﾞｷﾞ ﾊﾟ ｳﾞ ﾃｽﾄ"), "ABC123 ガギ パ ヴ テスト");
        assert_eq!(katakana_stem("センター", 4), "センタ");
        assert_eq!(katakana_stem("コピー", 4), "コピー");
    }
}
