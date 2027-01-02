//! The `nori` tokenizer: Korean morphological analysis as Lucene's `KoreanTokenizer` does it.
//!
//! The text is a lattice of every dictionary word (and of "unknown" words by script); the path with the least
//! sum of word costs and connection costs between neighbours is the segmentation. A space before a word is not
//! a word: the word connects to the word before the space, and particles, endings and suffixes pay a penalty
//! there (they attach to the word they follow). Compound and inflected words come apart into their morphemes.
//! The dictionary is Lucene's build of mecab-ko-dic, repacked.
use crate::analysis::{DictAttr, Token};
use crate::kuromoji::is_punctuation as is_general_punctuation;
use crate::lattice::{partition, trace, Lattice, Link};
use crate::longest::{Longest, Run};
use icu_properties::props::Script;
use icu_properties::CodePointMapData;
use std::io::Read;
use unicode_general_category::{get_general_category, GeneralCategory};

static ENTRIES: &[u8] = include_bytes!("../data/nori/entries.bin.gz");
static CONNECTIONS: &[u8] = include_bytes!("../data/nori/conn.bin.gz");
static UNKNOWN: &[u8] = include_bytes!("../data/nori/unknown.bin.gz");

/// Part-of-speech tags in dictionary order (`POS.Tag`).
pub const TAGS: [&str; 48] = [
    "EP", "EF", "EC", "ETN", "ETM", "IC", "JKS", "JKC", "JKG", "JKO", "JKB", "JKV", "JKQ", "JX", "JC", "MAG", "MAJ",
    "MM", "NNG", "NNP", "NNB", "NNBC", "NP", "NR", "SF", "SH", "SL", "SN", "SP", "SSC", "SSO", "SC", "SY", "SE", "VA",
    "VCN", "VCP", "VV", "VX", "XPN", "XR", "XSA", "XSN", "XSV", "UNKNOWN", "UNA", "NA", "VSV",
];

/// The tags the `nori` analyzer drops (`KoreanPartOfSpeechStopFilter.DEFAULT_STOP_TAGS`).
pub const DEFAULT_STOP_TAGS: [&str; 30] = [
    "EP", "EF", "EC", "ETN", "ETM", "IC", "JKS", "JKC", "JKG", "JKO", "JKB", "JKV", "JKQ", "JX", "JC", "MAG", "MAJ",
    "MM", "SP", "SSC", "SSO", "SC", "SE", "XPN", "XSA", "XSN", "XSV", "UNA", "NA", "VSV",
];

/// A set of tags as a bit mask over `TAGS`.
pub fn tag_mask<'a>(names: impl IntoIterator<Item = &'a str>) -> Option<u64> {
    let mut mask = 0u64;
    for n in names {
        let i = TAGS.iter().position(|t| t.eq_ignore_ascii_case(n))?;
        mask |= 1 << i;
    }
    Some(mask)
}

/// Tags that pay the space penalty: endings (E*), particles (J*), the copula and derivational suffixes.
const ATTACHING: u64 = 0x7FDF | (1 << 36) | (1 << 41) | (1 << 42) | (1 << 43);
const SPACE_PENALTY: i32 = 3000;
/// longest run of one script taken as an unknown word
const MAX_UNKNOWN_WORD_LENGTH: usize = 1024;

const TYPE_MORPHEME: u8 = 0;
const TYPE_COMPOUND: u8 = 1;
/// a user dictionary word: its `extra` is the entry
const TYPE_USER: u8 = u8::MAX;
/// Lucene's `UserDictionary`: a user word costs this, and connects as a common noun (`NNG`)
const USER_COST: i32 = -100000;
const USER_LEFT: u16 = 1781;
const USER_RIGHT: u16 = 3533;
const USER_RIGHT_CODA: u16 = 3535;
const USER_RIGHT_NO_CODA: u16 = 3534;
const NNG: u8 = 18;

/// A user dictionary: words, each with the lengths of the segments it comes apart into.
#[derive(PartialEq, Eq, Debug)]
pub struct UserDict {
    entries: Vec<(Vec<u16>, Vec<usize>)>,
    /// the surfaces
    places: Longest,
}

impl UserDict {
    /// Rules `word [segment...]` (`#` starts a comment).
    pub fn parse(rules: &[String]) -> Result<UserDict, String> {
        let mut entries = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for (i, line) in rules.iter().enumerate() {
            let line = line.split('#').next().unwrap_or_default().trim();
            if line.is_empty() {
                continue;
            }
            // (pieces, their lengths and readings)
            crate::analysis::charge(64 * line.bytes().filter(|b| *b == b',' || b.is_ascii_whitespace()).count());
            let mut words = line.split_whitespace();
            let word = words.next().unwrap_or_default();
            if !seen.insert(word.to_string()) {
                return Err(format!(
                    "Found duplicate term [{word}] in user dictionary at line [{}]",
                    i + 1
                ));
            }
            let segs: Vec<&str> = words.collect();
            let lens: Vec<usize> = segs.iter().map(|w| w.encode_utf16().count()).collect();
            // (only the lengths are looked at, as in Lucene)
            if lens.iter().sum::<usize>() > word.encode_utf16().count() {
                return Err(format!(
                    "Illegal user dictionary entry {line} - the segmentation is bigger than the surface form ({word})"
                ));
            }
            entries.push((word.encode_utf16().collect::<Vec<u16>>(), lens));
        }
        let places = Longest::new(entries.iter().map(|e| e.0.as_slice()));
        Ok(UserDict { entries, places })
    }

    /// The longest entry that starts at `pos`.
    fn longest(&self, text: &[u16], pos: usize) -> Option<usize> {
        self.places.find(text, pos)
    }
}

/// What happens to a compound word: kept whole, replaced by its parts, or both.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Decompound {
    None,
    Discard,
    Mixed,
}

#[derive(Clone, Copy)]
struct Morph {
    left: u16,
    right: u16,
    cost: i16,
    kind: u8,
    left_pos: u8,
    /// offset + 1 of the reading and the morphemes in `Dict::extra` (0 — neither)
    extra: u32,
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
    /// readings and morphemes: `[reading length][reading units][count]([tag][length][units])*`, lengths in
    /// units, units as little-endian pairs
    extra: Vec<u8>,
    /// connection cost by (right id of the previous word, left id of this one)
    conn: Vec<i16>,
    lefts: usize,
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
    /// One entry; its reading and morphemes (when it has any) are copied to `extra`.
    fn morph(&mut self, extra: &mut Vec<u8>) -> Morph {
        let (left, right, cost) = (self.u16(), self.u16(), self.u16() as i16);
        let (kind, left_pos, _right_pos) = (self.u8(), self.u8(), self.u8());
        let from = self.i;
        let reading = self.u8() as usize;
        self.i += reading * 2;
        let parts = self.u8();
        for _ in 0..parts {
            self.i += 1;
            let len = self.u8() as usize;
            self.i += len * 2;
        }
        let mut at = 0;
        if reading > 0 || parts > 0 {
            at = extra.len() as u32 + 1;
            extra.extend_from_slice(&self.b[from..self.i]);
        }
        Morph {
            left,
            right,
            cost,
            kind,
            left_pos,
            extra: at,
        }
    }
}

fn dict() -> &'static Dict {
    static D: rdb_common::sync::LazyLock<Dict> = rdb_common::sync::LazyLock::new(|| {
        let raw = unpack(ENTRIES);
        let mut r = Reader { b: &raw, i: 0 };
        let n = r.u32() as usize;
        let mut units = Vec::with_capacity(n * 4);
        let mut bounds = Vec::with_capacity(n + 1);
        let mut first = Vec::with_capacity(n + 1);
        let mut morphs = Vec::with_capacity(n + n / 8);
        let mut extra = Vec::new();
        let mut by_unit = vec![0u32; 65537];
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
                morphs.push(r.morph(&mut extra));
            }
        }
        bounds.push(units.len() as u32);
        first.push(morphs.len() as u32);
        for u in 0..65536 {
            by_unit[u + 1] += by_unit[u];
        }
        drop(raw);
        let raw = unpack(CONNECTIONS);
        let mut r = Reader { b: &raw, i: 0 };
        let (rights, lefts) = (r.u32() as usize, r.u32() as usize);
        let conn: Vec<i16> = raw[8..8 + rights * lefts * 2]
            .chunks_exact(2)
            .map(|c| i16::from_le_bytes([c[0], c[1]]))
            .collect();
        drop(raw);
        let raw = unpack(UNKNOWN);
        let chars = raw[..65536].to_vec();
        let mut r = Reader { b: &raw, i: 65536 };
        let classes = r.u16() as usize;
        let unknown = (0..classes)
            .map(|_| {
                let k = r.u16() as usize;
                (0..k).map(|_| r.morph(&mut extra)).collect()
            })
            .collect();
        extra.shrink_to_fit();
        Dict {
            units,
            bounds,
            by_unit,
            first,
            morphs,
            extra,
            conn,
            lefts,
            chars,
            unknown,
        }
    });
    static THERE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    crate::memgov::once(&D, &THERE, 100 << 20, "<dictionary>")
}

impl Dict {
    #[inline]
    fn connection(&self, right_of_previous: u16, left: u16) -> i32 {
        self.conn[right_of_previous as usize * self.lefts + left as usize] as i32
    }
    #[inline]
    fn surface(&self, i: usize) -> &[u16] {
        &self.units[self.bounds[i] as usize..self.bounds[i + 1] as usize]
    }
    /// The reading of an entry (empty — none) and its morphemes as (tag, surface form).
    fn extra_of(&self, m: &Morph) -> (String, Vec<(u8, String)>) {
        if m.extra == 0 {
            return (String::new(), Vec::new());
        }
        let b = &self.extra[m.extra as usize - 1..];
        let text = |at: usize, len: usize| -> String {
            let units: Vec<u16> = b[at..at + len * 2]
                .chunks_exact(2)
                .map(|c| u16::from_le_bytes([c[0], c[1]]))
                .collect();
            String::from_utf16_lossy(&units)
        };
        let reading_len = b[0] as usize;
        let reading = text(1, reading_len);
        let mut at = 1 + reading_len * 2;
        let count = b[at];
        at += 1;
        let mut parts = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let (tag, len) = (b[at], b[at + 1] as usize);
            parts.push((tag, text(at + 2, len)));
            at += 2 + len * 2;
        }
        (reading, parts)
    }
}

fn category(u: u16) -> Option<GeneralCategory> {
    // a lone surrogate has no category of its own
    char::from_u32(u as u32).map(get_general_category)
}

/// `KoreanTokenizer.isPunctuation`: by Unicode general category, plus the Korean interpunct.
fn is_punctuation(u: u16) -> bool {
    u == 0x318D || is_general_punctuation(u)
}

fn is_space(u: u16) -> bool {
    category(u) == Some(GeneralCategory::SpaceSeparator)
}

fn is_digit(u: u16) -> bool {
    category(u) == Some(GeneralCategory::DecimalNumber)
}

fn common_or_inherited(s: Script) -> bool {
    s == Script::Common || s == Script::Inherited
}

/// An arc of the lattice that ends at some position.
#[derive(Clone, Copy)]
struct Arc {
    cost: i32,
    /// the position the path came from (before any spaces), the arc ending there, and where the word starts
    from: u32,
    from_arc: u32,
    start: u32,
    morph: Morph,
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

/// The cheapest segmentation of a piece of text: (end, arc) of each word.
fn segment(text: &[u16], d: &Dict, user: Option<&UserDict>) -> Vec<(usize, Arc)> {
    let n = text.len();
    let scripts = CodePointMapData::<Script>::new();
    let mut lattice = Lattice::new(
        n,
        Arc {
            cost: 0,
            from: 0,
            from_arc: 0,
            start: 0,
            morph: Morph {
                left: 0,
                right: 0,
                cost: 0,
                kind: TYPE_MORPHEME,
                left_pos: 0,
                extra: 0,
            },
        },
    );
    let add = |lattice: &mut Lattice<Arc>, from: usize, start: usize, end: usize, m: &Morph| {
        let mut least = i32::MAX;
        let mut least_arc = 0u32;
        for (i, a) in lattice.arcs[from].iter().enumerate() {
            let cost = a.cost + d.connection(a.morph.right, m.left);
            if cost < least {
                least = cost;
                least_arc = i as u32;
            }
        }
        let mut cost = least + if m.kind == TYPE_USER { USER_COST } else { m.cost as i32 };
        if start > from && ATTACHING & (1 << m.left_pos) != 0 {
            cost += SPACE_PENALTY;
        }
        lattice.push(
            end,
            Arc {
                cost,
                from: from as u32,
                from_arc: least_arc,
                start: start as u32,
                morph: *m,
            },
        );
    };
    let mut path = Vec::new();
    let mut commit = |arcs: &mut [Vec<Arc>], committed: usize, end: usize, index: usize| {
        trace(arcs, committed, end, index, &mut path)
    };
    let mut run = Run::default();
    // the script of the run, where it begins, and the class of the character there
    let mut run_script = (Script::Common, 0, 0);
    let mut pos = 0;
    while pos < n {
        if lattice.arcs[pos].is_empty() {
            pos += 1;
            continue;
        }
        pos = lattice.settle(pos, &mut commit);
        if pos >= n {
            break;
        }
        let from = pos;
        // one space before a word is not a word: the word connects to the path that ends before the space
        // (further spaces are words of their own, and so is a space that ends the text)
        if is_space(text[pos]) && pos + 1 < n {
            pos += 1;
        }
        // every dictionary word that starts here: narrow the range of surfaces unit by unit
        let mut any = false;
        let u = text[pos];
        // the longest user word that starts here stands in for the system dictionary
        if let Some((i, ud)) = user.and_then(|ud| ud.longest(text, pos).map(|i| (i, ud))) {
            let len = ud.entries[i].0.len();
            let last = text[pos + len - 1];
            let right = match last {
                0xAC00..=0xD7A3 if !(last - 0xAC00).is_multiple_of(28) => USER_RIGHT_CODA,
                0xAC00..=0xD7A3 => USER_RIGHT_NO_CODA,
                _ if d.chars[last as usize] & 0x3F != d.chars[0xAC00] & 0x3F => USER_RIGHT,
                _ if (last as i32 - 0xAC00) % 28 == 0 => USER_RIGHT_NO_CODA,
                _ => USER_RIGHT_CODA,
            };
            let m = Morph {
                left: USER_LEFT,
                right,
                cost: 0,
                kind: TYPE_USER,
                left_pos: NNG,
                extra: i as u32,
            };
            add(&mut lattice, from, pos, pos + len, &m);
            any = true;
        }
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
                    add(&mut lattice, from, pos, pos + len, &d.morphs[k as usize]);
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
        // unknown words: when nothing matched, or when the class always tries them
        let flags = d.chars[u as usize];
        if !any || flags & 0x40 != 0 {
            let mut class = flags & 0x3F;
            let mut len = 1;
            if flags & 0x80 != 0 {
                // the run of one script; punctuation and digits never mix with the rest
                let mine = scripts.get32(u as u32);
                let (punct, digit) = (is_punctuation(u), is_digit(u));
                // (the places before the first script of the run, and those of that script, have the same run: the rest of
                // it is not looked at again)
                if pos >= run.end || pos > run_script.1 && mine != run_script.0 {
                    run = Run::default();
                    run_script = (mine, if common_or_inherited(mine) { usize::MAX } else { pos }, class);
                }
                let (script, at, of) = &mut run_script;
                len = run.end_from(pos, n, MAX_UNKNOWN_WORD_LENGTH, |i| {
                    let c = text[i];
                    let sc = scripts.get32(c as u32);
                    let same = sc == *script
                        || common_or_inherited(*script)
                        || common_or_inherited(sc)
                        // marks take the script of their base character
                        || category(c) == Some(GeneralCategory::NonspacingMark);
                    if !(same && is_punctuation(c) == punct && is_digit(c) == digit && d.chars[c as usize] & 0x80 != 0)
                    {
                        return false;
                    }
                    if common_or_inherited(*script) && !common_or_inherited(sc) {
                        (*script, *at, *of) = (sc, i, d.chars[c as usize] & 0x3F);
                    }
                    true
                }) - pos;
                if common_or_inherited(mine) && !common_or_inherited(*script) {
                    class = *of;
                }
            }
            if let Some(list) = d.unknown.get(class as usize) {
                for m in list {
                    add(&mut lattice, from, pos, pos + len, m);
                }
            }
        }
        pos += 1;
    }
    // the end of the text connects to the end-of-sentence state
    let mut best: Option<(i32, usize)> = None;
    for (i, a) in lattice.arcs[n].iter().enumerate() {
        let cost = a.cost + d.connection(a.morph.right, 0);
        if best.is_none_or(|b| cost < b.0) {
            best = Some((cost, i));
        }
    }
    if let Some((_, i)) = best {
        lattice.finish(i, &mut commit);
    }
    path
}

/// One word of the path: `[start, end)` in UTF-16 units.
struct Word {
    start: usize,
    end: usize,
}

/// Options of the tokenizer, with the steps of the `nori` filters that need the dictionary entry of a word.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Options {
    pub mode: Decompound,
    pub discard_punctuation: bool,
    /// `nori_part_of_speech`: the tags whose words are dropped (leaving a position), as a mask over `TAGS`
    pub stop: u64,
    /// `nori_readingform`: a word written in Hanja is replaced by its Hangul reading
    pub reading: bool,
    /// `user_dictionary_rules`
    pub user: Option<rdb_common::sync::Arc<UserDict>>,
    /// tokens carry what the dictionary says of them, for filters later in the chain
    pub attributes: bool,
    /// a word of the user dictionary that begins with punctuation is a token all the same (analysis before version 3)
    pub user_punctuation: bool,
}

impl Options {
    /// `nori_tokenizer` with its defaults.
    pub const TOKENIZER: Options = Options {
        mode: Decompound::Discard,
        discard_punctuation: true,
        stop: 0,
        reading: false,
        user: None,
        attributes: false,
        user_punctuation: false,
    };
}

/// Tokens of `text`.
pub fn tokenize(text: &str, o: &Options, out: &mut Vec<Token>) {
    let d = dict();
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
    // (`len`: the number of parts given next to a whole word)
    let mut emit = |term: String, tag: u8, start: usize, end: usize, pos: u32, len: usize, reading: Option<&str>| {
        if o.stop & (1 << tag) == 0 {
            let mut t = Token::word(term, pos, byte_of[start], byte_of[end]);
            t.len = len.clamp(1, u16::MAX as usize) as u16;
            if o.attributes {
                t.attr = Some(Box::new(DictAttr {
                    japanese_pos: 0,
                    user_pos: None,
                    base: None,
                    reading: reading.filter(|r| !r.is_empty()).map(Into::into),
                    korean_tag: Some(tag),
                }));
            }
            out.push(t);
        }
    };
    // the tag of the space before a word, when it is kept as a token
    let space_tag = d
        .unknown
        .get((d.chars[' ' as usize] & 0x3F) as usize)
        .and_then(|list| list.first())
        .map_or(0, |m| m.left_pos);
    for (end, arc) in segment(&all, d, o.user.as_deref()) {
        let w = Word {
            start: arc.start as usize,
            end,
        };
        let m = &arc.morph;
        if !o.discard_punctuation && w.start > arc.from as usize {
            emit(
                String::from_utf16_lossy(&all[arc.from as usize..w.start]),
                space_tag,
                arc.from as usize,
                w.start,
                pos,
                1,
                None,
            );
            pos += 1;
        }
        let surface = || String::from_utf16_lossy(&all[w.start..w.end]);
        if m.kind == TYPE_USER {
            // a user word comes apart into its segments, pieces of the text from its start
            let lens = o
                .user
                .as_ref()
                .map(|ud| ud.entries[m.extra as usize].1.clone())
                .unwrap_or_default();
            let whole = lens.is_empty() || o.mode == Decompound::None;
            if whole && o.discard_punctuation && !o.user_punctuation && is_punctuation(all[w.start]) {
                continue;
            }
            if lens.is_empty() || o.mode != Decompound::Discard {
                let parts = if o.mode == Decompound::Mixed { lens.len() } else { 1 };
                emit(surface(), NNG, w.start, w.end, pos, parts, None);
            }
            if !lens.is_empty() && o.mode != Decompound::None {
                // (segments shorter than the word: their text is counted from its start, their place from its end)
                let shift = (w.end - w.start).saturating_sub(lens.iter().sum());
                let mut at = w.start;
                for len in lens {
                    let end = (at + len).min(w.end);
                    let text = String::from_utf16_lossy(&all[at..end]);
                    emit(text, NNG, at + shift, end + shift, pos, 1, None);
                    pos += 1;
                    at = end;
                }
            } else {
                pos += 1;
            }
            continue;
        }
        let (read, parts) = d.extra_of(m);
        let whole = || {
            if o.reading && !read.is_empty() {
                read.clone()
            } else {
                surface()
            }
        };
        if m.kind == TYPE_MORPHEME || o.mode == Decompound::None {
            // punctuation and spaces are not tokens and take no position
            if o.discard_punctuation && is_punctuation(all[w.start]) {
                continue;
            }
            emit(whole(), m.left_pos, w.start, w.end, pos, 1, Some(&read));
            pos += 1;
        } else if parts.is_empty() {
            emit(whole(), m.left_pos, w.start, w.end, pos, 1, Some(&read));
            pos += 1;
        } else {
            if o.mode == Decompound::Mixed {
                emit(whole(), m.left_pos, w.start, w.end, pos, parts.len(), Some(&read));
            }
            // the parts of a compound are pieces of the text, measured from its end; the morphemes of an
            // inflected word are not, and take the offsets of the whole word
            let total: usize = parts.iter().map(|p| p.1.encode_utf16().count()).sum();
            let mut at = w.end.saturating_sub(total);
            for (tag, form) in parts {
                let len = form.encode_utf16().count();
                let (start, end) = if m.kind == TYPE_COMPOUND {
                    (at.max(w.start), (at + len).min(w.end))
                } else {
                    (w.start, w.end)
                };
                at += len;
                emit(form, tag, start, end, pos, 1, None);
                pos += 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_dict_segments_must_spell_the_word() {
        assert!(UserDict::parse(&["abc x y z w".to_string()]).is_err());
        assert!(UserDict::parse(&["abc ab c".to_string(), "def d x".to_string()]).is_ok());
    }

    fn terms(s: &str, mode: Decompound, analyzer: bool) -> Vec<String> {
        let mut out = Vec::new();
        let stop = if analyzer {
            tag_mask(DEFAULT_STOP_TAGS).unwrap_or(0)
        } else {
            0
        };
        let options = Options {
            mode,
            stop,
            reading: analyzer,
            ..Options::TOKENIZER
        };
        tokenize(s, &options, &mut out);
        out.into_iter().map(|t| t.term).collect()
    }

    #[test]
    fn attaching_tags_are_endings_particles_and_suffixes() {
        let names = TAGS
            .iter()
            .filter(|t| t.starts_with('E') || t.starts_with('J') || matches!(**t, "VCP" | "XSA" | "XSN" | "XSV"));
        assert_eq!(tag_mask(names.copied()), Some(ATTACHING));
    }

    #[test]
    fn compounds_come_apart() {
        let text = "가락지나물은 한국, 중국, 일본";
        assert_eq!(
            terms(text, Decompound::Discard, false),
            ["가락지", "나물", "은", "한국", "중국", "일본"]
        );
        assert_eq!(
            terms(text, Decompound::None, false),
            ["가락지나물", "은", "한국", "중국", "일본"]
        );
        assert_eq!(
            terms(text, Decompound::Mixed, false),
            ["가락지나물", "가락지", "나물", "은", "한국", "중국", "일본"]
        );
    }

    #[test]
    fn analyzer_drops_particles_and_reads_hanja() {
        assert_eq!(
            terms("화학 이외의 것", Decompound::Discard, true),
            ["화학", "이외", "것"]
        );
        assert_eq!(
            terms("大韓民國 會議", Decompound::Discard, true),
            ["대한", "민국", "회의"]
        );
        assert_eq!(
            terms("大韓民國 會議", Decompound::Discard, false),
            ["大韓", "民國", "會議"]
        );
    }
}
