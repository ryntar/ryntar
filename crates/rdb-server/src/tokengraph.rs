//! Token filters that work on the token stream as a graph: synonyms, word delimiters, the flattening of a graph,
//! compound words. A token starts at position `pos` and ends at `pos + len`.
//!
//! Ported from Apache Lucene 10 (Apache License 2.0; see THIRD-PARTY.md): `SynonymFilter`, `SynonymGraphFilter`,
//! `SynonymMap`, `WordDelimiterFilter`, `WordDelimiterGraphFilter`, `WordDelimiterIterator`, `FlattenGraphFilter`,
//! `DictionaryCompoundWordTokenFilter`. The filters of Lucene see one token at a time and speak of position
//! increments; here the whole stream is at hand and positions are absolute.
use crate::analysis::{Kind, Token, WordSet};
use std::collections::{HashMap, HashSet};

/// The position increments of a stream.
fn increments(toks: &[Token]) -> Vec<u32> {
    let mut last: i64 = -1;
    toks.iter()
        .map(|t| {
            let inc = (t.pos as i64 - last).max(0) as u32;
            last = last.max(t.pos as i64);
            inc
        })
        .collect()
}

/// Writes tokens out by position increment.
struct Out {
    toks: Vec<Token>,
    last: i64,
}

impl Out {
    fn new(room: usize) -> Out {
        Out {
            toks: Vec::with_capacity(room),
            last: -1,
        }
    }
    fn push(&mut self, mut t: Token, inc: u32) {
        self.last += inc as i64;
        t.pos = self.last.max(0) as u32;
        self.toks.push(t);
    }
}

fn length(n: usize) -> u16 {
    n.clamp(1, u16::MAX as usize) as u16
}

// ------------------------------------------------------------------ synonyms

/// One synonym: its words, and whether the matched words stay next to it.
#[derive(Debug, Default, PartialEq)]
pub struct SynonymEntry {
    pub outputs: Vec<Vec<String>>,
    pub keep: bool,
    /// what the outputs have together
    bytes: usize,
    /// the outputs once there are [`MANY`]
    seen: HashSet<Vec<String>>,
}

const MANY: usize = 32;

/// Word sequences and what each is replaced by or accompanied with (Lucene's `SynonymMap`).
#[derive(Debug, Default)]
pub struct SynonymMap {
    entries: HashMap<String, SynonymEntry>,
    /// what the hashes of the sequences and of their beginnings tell, made when a text is first looked at
    starts: std::sync::OnceLock<HashMap<u64, u32>>,
    /// bytes and words of all outputs of the sequence that has the most
    pub widest: usize,
}

/// The hash of a sequence is a number written with a digit for each of its words: that of any part of a text is told from
/// the hashes of its beginnings, however long it is.
const PRIME: u64 = (1 << 61) - 1;
const BASE: u64 = 0x0b5a_d4ce_9a3f_21c7;

fn times(a: u64, b: u64) -> u64 {
    let n = a as u128 * b as u128;
    let n = (n as u64 & PRIME) + (n >> 61) as u64;
    if n >= PRIME {
        n - PRIME
    } else {
        n
    }
}

/// The hash of a sequence with one more word.
fn go_on(before: u64, word: &str) -> u64 {
    let h = word.bytes().fold(0xcbf2_9ce4_8422_2325, |h: u64, b| {
        (h ^ b as u64).wrapping_mul(0x100_0000_01b3)
    });
    (times(before, BASE) + h % (PRIME - 1) + 1) % PRIME
}

/// The words of a text, to look for the sequences of a [`SynonymMap`] in it.
struct Sequences<'a> {
    map: &'a SynonymMap,
    toks: &'a [Token],
    starts: &'a HashMap<u64, u32>,
    /// the hash of the first `n` words, and the base to the power of `n`
    hashes: Vec<(u64, u64)>,
}

impl<'a> Sequences<'a> {
    fn new(map: &'a SynonymMap, toks: &'a [Token]) -> Sequences<'a> {
        let mut hashes = Vec::with_capacity(toks.len() + 1);
        hashes.push((0, 1));
        let (mut h, mut p) = (0, 1);
        for t in toks {
            crate::analysis::work(16 + t.term.len());
            crate::util::paced(16 + t.term.len());
            (h, p) = (go_on(h, &t.term), times(p, BASE));
            hashes.push((h, p));
        }
        Sequences {
            map,
            toks,
            starts: map.starts(),
            hashes,
        }
    }

    /// The longest sequence that starts at token `i`: its length in tokens and its synonyms.
    fn longest(&self, i: usize) -> Option<(usize, &'a SynonymEntry)> {
        // what the first `n` words from here are the beginning of: the length of the longest sequence in them
        let known = |n: usize| {
            crate::analysis::work(16);
            let ((from, _), (to, p)) = (self.hashes[i], (self.hashes[i + n].0, self.hashes[n].1));
            self.starts.get(&((to + PRIME - times(from, p)) % PRIME)).copied()
        };
        // a sequence that is known to a word is known to every word before
        let most = self.toks.len() - i;
        let (mut good, mut whole) = (1, known(1)?);
        let mut bad = most + 1;
        let mut step = 1;
        while good + 1 < bad {
            let n = if bad > most {
                (good + step).min(most)
            } else {
                good + (bad - good) / 2
            };
            match known(n) {
                Some(w) => (good, whole, step) = (n, w, step * 2),
                None => bad = n,
            }
        }
        if whole == 0 {
            return None;
        }
        // (what a hash says may be wrong)
        let words: Vec<&str> = self
            .toks
            .get(i..i + whole as usize)?
            .iter()
            .map(|t| t.term.as_str())
            .collect();
        let key = words.join("\0");
        crate::analysis::work(key.len());
        crate::util::paced(key.len());
        Some((whole as usize, self.map.entries.get(&key)?))
    }
}

impl SynonymMap {
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// `SynonymMap.Builder.add`.
    pub fn add(&mut self, input: &[String], output: &[String], keep: bool) {
        let key = input.join("\0");
        crate::analysis::charge(48 + key.len() + 16 * input.len());
        self.starts.take();
        let e = self.entries.entry(key).or_default();
        e.keep |= keep;
        // (a rule of n words makes n * n of these)
        crate::analysis::charge(32 + output.iter().map(|w| 32 + w.len()).sum::<usize>());
        let new = if e.outputs.len() < MANY {
            !e.outputs.iter().any(|o| o == output)
        } else {
            if e.seen.is_empty() {
                e.seen = e.outputs.iter().cloned().collect();
            }
            e.seen.insert(output.to_vec())
        };
        if new {
            // (a rule of n words makes n * n)
            crate::memgov::tick("synonyms");
            e.outputs.push(output.to_vec());
            e.bytes += output.iter().map(|w| 1 + w.len()).sum::<usize>();
            self.widest = self.widest.max(e.bytes);
        }
    }

    /// The hashes of the beginnings of all sequences, each with the length of the longest sequence it holds (0: none).
    /// n words have n beginnings: kept as text they would take n * n.
    fn starts(&self) -> &HashMap<u64, u32> {
        self.starts.get_or_init(|| {
            let hashes = |key: &str| {
                let words = key.split('\0').scan(0, |h, w| {
                    *h = go_on(*h, w);
                    Some(*h)
                });
                words.collect::<Vec<u64>>()
            };
            let whole: HashSet<u64> = self.entries.keys().filter_map(|k| hashes(k).pop()).collect();
            let mut starts = HashMap::new();
            for key in self.entries.keys() {
                let mut longest = 0;
                for (n, h) in hashes(key).into_iter().enumerate() {
                    if whole.contains(&h) {
                        longest = n as u32 + 1;
                    }
                    starts.insert(h, longest);
                }
            }
            starts
        })
    }
}

fn synonym(term: String, start: u32, end: u32) -> Token {
    let mut t = Token::word(term, 0, start as usize, end as usize);
    t.kind = Kind::Synonym;
    t
}

/// Lucene's `SynonymFilter`: the words of a synonym go to the positions from the start of the match on, over the
/// words that follow when there are more of them.
pub fn synonyms_flat(map: &SynonymMap, toks: Vec<Token>) -> Vec<Token> {
    let n = toks.len();
    let incs = increments(&toks);
    // what stands at each place of the stream besides its token: (word, end offset when known, length)
    let mut pending: Vec<Vec<(String, Option<u32>, u16)>> = vec![Vec::new(); n];
    let mut out = Out::new(n);
    let known = Sequences::new(map, &toks);
    let (mut last_start, mut last_end) = (0, 0);
    // tokens up to here belong to a match whose words are not kept
    let (mut skip, mut keep) = (0usize, true);
    for i in 0..n {
        if i >= skip {
            keep = true;
            if let Some((len, e)) = known.longest(i) {
                skip = i + len;
                keep = e.keep;
                for words in &e.outputs {
                    for (k, w) in words.iter().enumerate() {
                        if pending.len() <= i + k {
                            pending.resize(i + k + 1, Vec::new());
                        }
                        crate::analysis::charge(40 + w.len());
                        let one = k == 0 && words.len() == 1;
                        pending[i + k].push((
                            w.clone(),
                            one.then(|| toks[i + len - 1].end),
                            if one && e.keep { length(len) } else { 1 },
                        ));
                    }
                }
            } else {
                skip = i + 1;
            }
        }
        let mut inc = 1;
        if keep {
            out.push(toks[i].clone(), incs[i]);
            inc = 0;
        }
        (last_start, last_end) = (toks[i].start, toks[i].end);
        for (w, end, len) in std::mem::take(&mut pending[i]) {
            let mut t = synonym(w, toks[i].start, end.unwrap_or(toks[i].end));
            t.len = len;
            out.push(t, inc);
            inc = 0;
        }
    }
    for words in pending.into_iter().skip(n) {
        for (k, (w, ..)) in words.into_iter().enumerate() {
            out.push(synonym(w, last_start, last_end), u32::from(k == 0));
        }
    }
    out.toks
}

/// Lucene's `SynonymGraphFilter`: the words matched and each synonym are paths of the graph between the same two
/// positions, each word of a path at positions of its own.
pub fn synonyms_graph(map: &SynonymMap, toks: Vec<Token>) -> Vec<Token> {
    let incs = increments(&toks);
    let mut out: Vec<Token> = Vec::with_capacity(toks.len());
    let known = Sequences::new(map, &toks);
    let mut last: i64 = -1;
    let mut next: i64 = 0;
    let mut i = 0;
    while i < toks.len() {
        let Some((n, e)) = known.longest(i) else {
            let mut t = toks[i].clone();
            last += incs[i] as i64;
            t.pos = last.max(0) as u32;
            next = last + t.len as i64;
            out.push(t);
            i += 1;
            continue;
        };
        let (from, to) = (toks[i].start, toks[i + n - 1].end);
        let inner: usize = e.outputs.iter().map(|w| w.len() - 1).sum::<usize>() + if e.keep { n - 1 } else { 0 };
        let start = next;
        let end = start + inner as i64 + 1;
        let mut put = |mut t: Token, a: i64, b: i64| {
            t.pos = a.max(0) as u32;
            t.len = length((b - a) as usize);
            last = a;
            out.push(t);
        };
        // the first word of every path, then the rest of each path
        let mut used = 0i64;
        let mut ends = Vec::with_capacity(e.outputs.len() + 1);
        let mut first_end = |words: usize| {
            let b = if words == 1 { end } else { start + used + 1 };
            used += words as i64 - 1;
            ends.push(b);
            b
        };
        for words in &e.outputs {
            let b = first_end(words.len());
            put(synonym(words[0].clone(), from, to), start, b);
        }
        if e.keep {
            let b = first_end(n);
            put(toks[i].clone(), start, b);
        }
        for (words, first) in e.outputs.iter().zip(&ends) {
            for (k, w) in words.iter().enumerate().skip(1) {
                let a = first + k as i64 - 1;
                let b = if k + 1 == words.len() { end } else { a + 1 };
                put(synonym(w.clone(), from, to), a, b);
            }
        }
        if e.keep {
            let first = ends[e.outputs.len()];
            for k in 1..n {
                let a = first + k as i64 - 1;
                put(toks[i + k].clone(), a, if k + 1 == n { end } else { a + 1 });
            }
        }
        next = end;
        i += n;
    }
    out
}

// ------------------------------------------------------------------ flattening

#[derive(Clone)]
struct InputNode {
    tokens: Vec<usize>,
    /// the node itself is known (a token starts or ends there)
    known: bool,
    output: i64,
    min_to: i64,
    max_to: i64,
    next_out: usize,
}

#[derive(Clone)]
struct OutputNode {
    inputs: Vec<i64>,
    known: bool,
    start: i64,
    end: i64,
    next_out: usize,
    /// so many inputs as the node has now were found to get no more tokens
    complete: usize,
}

/// Nodes by number; asking for one makes it exist (Lucene's `RollingBuffer`).
struct Nodes<T> {
    list: Vec<T>,
    blank: T,
}

impl<T: Clone> Nodes<T> {
    fn at(&mut self, i: i64) -> &mut T {
        let i = i.max(0) as usize;
        if self.list.len() <= i {
            self.list.resize(i + 1, self.blank.clone());
        }
        &mut self.list[i]
    }
    fn last(&self) -> i64 {
        self.list.len() as i64 - 1
    }
}

struct Flatten {
    inputs: Nodes<InputNode>,
    outputs: Nodes<OutputNode>,
    input_from: i64,
    output_from: i64,
    last_output: i64,
    last_start: i64,
    done: bool,
}

impl Flatten {
    /// `recoverFromHole`: the output node of an input node no token arrived at.
    fn recover(&mut self, start: i64, inc: i64) -> i64 {
        let from = self.input_from;
        let before = from - inc;
        let index = if before >= 0 {
            let min_to = self.inputs.at(before).min_to;
            if min_to < from {
                self.inputs.at(min_to).output + 1
            } else {
                self.outputs.last()
            }
        } else {
            self.outputs.last() + 1
        };
        let node = self.outputs.at(index);
        if node.known {
            node.start = node.start.max(start);
        } else {
            node.known = true;
            node.start = start;
        }
        node.inputs.push(from);
        node.complete = 0;
        let input = self.inputs.at(from);
        input.known = true;
        input.output = index;
        index
    }

    fn free(&mut self) {
        self.output_from += 1;
    }

    /// `releaseBufferedToken`: the next token of the result, when no token still to come can change it.
    fn release(&mut self, toks: &mut [Token], out: &mut Vec<Token>) -> bool {
        while self.output_from < self.outputs.last() {
            let at = self.output_from;
            // (many tokens may start at one node, and as many calls come here for them: no list is copied)
            let node = self.outputs.at(at);
            let (inputs, next_out, node_start) = (node.inputs.len(), node.next_out, node.start);
            let first = node.inputs.get(next_out).copied();
            if inputs == 0 {
                self.output_from += 1;
                continue;
            }
            // (not for every token of the node: there may be as many of them as inputs)
            if !self.done && node.complete != inputs {
                let (from, mut past) = (self.input_from, true);
                for k in 0..inputs {
                    crate::analysis::work(1);
                    crate::util::paced(1);
                    let i = self.outputs.at(at).inputs[k];
                    if self.inputs.at(i).max_to > from {
                        return false;
                    }
                    past &= i < from;
                }
                if past {
                    self.outputs.at(at).complete = inputs;
                }
            }
            let Some(input_id) = first else {
                self.free();
                continue;
            };
            let input = self.inputs.at(input_id);
            let (tokens, input_next) = (input.tokens.len(), input.next_out);
            let token = input.tokens.get(input_next).copied();
            if tokens == 0 {
                if inputs > 1 {
                    self.outputs.at(at).next_out += 1;
                    if next_out + 1 < inputs {
                        continue;
                    }
                }
                self.free();
                continue;
            }
            let Some(token) = token else { return false };
            // (each token goes out once)
            let term = std::mem::take(&mut toks[token].term);
            let mut t = Token {
                term,
                ..toks[token].clone()
            };
            let to = self.inputs.at(input_id + t.len as i64).output;
            t.pos = at.max(0) as u32;
            t.len = length((to - at).max(1) as usize);
            self.last_output = at;
            let start = self.last_start.max(node_start);
            let end = start.max(self.outputs.at(to).end);
            t.start = start.max(0) as u32;
            t.end = end.max(0) as u32;
            self.last_start = start;
            let next = input_next + 1;
            self.inputs.at(input_id).next_out = next;
            if next == tokens {
                self.outputs.at(at).next_out += 1;
                if next_out + 1 == inputs {
                    self.free();
                }
            }
            out.push(t);
            return true;
        }
        false
    }

    fn take(&mut self, k: usize, t: &Token, inc: i64) {
        self.input_from += inc;
        let from = self.input_from;
        let (start, end) = (t.start as i64, t.end as i64);
        let to = from + t.len as i64;
        if !self.inputs.at(from).known {
            self.recover(start, inc);
        } else {
            let mut output = self.inputs.at(from).output;
            if inc > 1 {
                let before = self.inputs.at(from - inc);
                if output - before.output <= 1 && before.min_to != from {
                    // a hole between two tokens that a path around it had closed
                    self.outputs.at(output).inputs.retain(|i| *i != from);
                    self.inputs.at(from).output = -1;
                    let kept = self.outputs.at(output).end;
                    output = self.recover(start, inc);
                    self.outputs.at(output).end = kept;
                }
            }
            let node = self.outputs.at(output);
            if node.start == -1 || start > node.start {
                node.start = start.max(node.start);
            }
        }
        let source = self.inputs.at(from);
        source.tokens.push(k);
        source.max_to = source.max_to.max(to);
        source.min_to = source.min_to.min(to);
        let next = source.output + 1;
        self.inputs.at(to).known = true;
        let current = self.inputs.at(to).output;
        if next > current {
            if current != -1 {
                let list = &mut self.outputs.at(current).inputs;
                if let Some(i) = list.iter().position(|i| *i == to) {
                    list.remove(i);
                }
            }
            let node = self.outputs.at(next);
            node.inputs.push(to);
            node.complete = 0;
            self.inputs.at(to).output = next;
        }
        let output = self.inputs.at(to).output;
        let node = self.outputs.at(output);
        if node.end == -1 || end < node.end {
            node.end = end;
        }
    }
}

/// Lucene's `FlattenGraphFilter`: the side paths of the graph are laid over one another, so that a token ends
/// where the next one starts (what an index can hold).
pub fn flatten(mut toks: Vec<Token>) -> Vec<Token> {
    // (two nodes for a position, with a list each)
    let ends = toks.iter().map(|t| t.pos as usize + t.len as usize);
    let nodes = ends.fold(toks.len(), usize::max);
    crate::analysis::charge(nodes * (std::mem::size_of::<InputNode>() + std::mem::size_of::<OutputNode>() + 64));
    let mut f = Flatten {
        inputs: Nodes {
            list: Vec::new(),
            blank: InputNode {
                tokens: Vec::new(),
                known: false,
                output: -1,
                min_to: i64::MAX,
                max_to: -1,
                next_out: 0,
            },
        },
        outputs: Nodes {
            list: Vec::new(),
            blank: OutputNode {
                inputs: Vec::new(),
                known: false,
                start: -1,
                end: -1,
                next_out: 0,
                complete: 0,
            },
        },
        input_from: -1,
        output_from: 0,
        last_output: -1,
        last_start: 0,
        done: false,
    };
    let first = f.inputs.at(0);
    (first.known, first.output) = (true, 0);
    let first = f.outputs.at(0);
    (first.known, first.start) = (true, 0);
    first.inputs.push(0);
    let mut out = Vec::with_capacity(toks.len());
    for (k, inc) in increments(&toks).into_iter().enumerate() {
        while f.release(&mut toks, &mut out) {}
        f.take(k, &toks[k], inc as i64);
    }
    while f.release(&mut toks, &mut out) {}
    f.done = true;
    while f.release(&mut toks, &mut out) {}
    out
}

// ------------------------------------------------------------------ word delimiters

const LOWER: u8 = 1;
const UPPER: u8 = 2;
const DIGIT: u8 = 4;
const DELIM: u8 = 8;
const ALPHA: u8 = LOWER | UPPER;
const ALPHANUM: u8 = ALPHA | DIGIT;

/// `WordDelimiterIterator.getType`: by the general category of a UTF-16 unit.
fn unit_type(u: u16) -> u8 {
    use unicode_general_category::{get_general_category as gc, GeneralCategory as G};
    let Some(c) = char::from_u32(u as u32) else {
        // a half of a surrogate pair
        return ALPHANUM;
    };
    match gc(c) {
        G::UppercaseLetter => UPPER,
        G::LowercaseLetter => LOWER,
        G::TitlecaseLetter
        | G::ModifierLetter
        | G::OtherLetter
        | G::NonspacingMark
        | G::EnclosingMark
        | G::SpacingMark => ALPHA,
        G::DecimalNumber | G::LetterNumber | G::OtherNumber => DIGIT,
        _ => DELIM,
    }
}

/// The types of the characters below U+0100 when no table is given.
fn default_types() -> Vec<u8> {
    (0..256u32)
        .map(|u| match char::from_u32(u) {
            Some(c) if c.is_lowercase() => LOWER,
            Some(c) if c.is_uppercase() => UPPER,
            Some(c) if c.is_ascii_digit() => DIGIT,
            _ => DELIM,
        })
        .collect()
}

/// Options of `word_delimiter` and `word_delimiter_graph`.
#[derive(Debug, Clone)]
pub struct WordDelimiter {
    pub generate_words: bool,
    pub generate_numbers: bool,
    pub catenate_words: bool,
    pub catenate_numbers: bool,
    pub catenate_all: bool,
    pub preserve_original: bool,
    pub split_on_case: bool,
    pub split_on_numerics: bool,
    pub possessive: bool,
    pub ignore_keywords: bool,
    /// (the graph filter only) the parts carry their own offsets
    pub adjust_offsets: bool,
    /// types by UTF-16 unit; units past the end go by their general category
    pub types: Vec<u8>,
    pub protected: Option<WordSet>,
}

impl Default for WordDelimiter {
    fn default() -> Self {
        WordDelimiter {
            generate_words: true,
            generate_numbers: true,
            catenate_words: false,
            catenate_numbers: false,
            catenate_all: false,
            preserve_original: false,
            split_on_case: true,
            split_on_numerics: true,
            possessive: true,
            ignore_keywords: false,
            adjust_offsets: true,
            types: default_types(),
            protected: None,
        }
    }
}

/// `type_table`: rules `character => TYPE`.
pub fn parse_types(rules: &[String]) -> Result<Vec<u8>, String> {
    let mut types: crate::btree::BTreeMap<u16, u8> = Default::default();
    for rule in rules {
        let Some((left, right)) = split_rule(rule) else {
            return Err(format!("Invalid Mapping Rule : [{rule}]"));
        };
        let (left, right) = (unescape_units(left.trim())?, right.trim());
        let kind = match right {
            "LOWER" => Some(LOWER),
            "UPPER" => Some(UPPER),
            "ALPHA" => Some(ALPHA),
            "DIGIT" => Some(DIGIT),
            "ALPHANUM" => Some(ALPHANUM),
            "SUBWORD_DELIM" => Some(DELIM),
            _ => None,
        };
        if left.len() != 1 {
            return Err(format!(
                "Invalid Mapping Rule : [{rule}]. Only a single character is allowed."
            ));
        }
        let Some(kind) = kind else {
            return Err(format!("Invalid Mapping Rule : [{rule}]. Illegal type."));
        };
        types.insert(left[0], kind);
    }
    let size = types.keys().next_back().map_or(0, |u| *u as usize + 1).max(256);
    let mut table: Vec<u8> = (0..size).map(|u| unit_type(u as u16)).collect();
    for (u, t) in types {
        table[u as usize] = t;
    }
    Ok(table)
}

/// The two sides of a rule `left => right` (`(.*)\s*=>\s*(.*)\s*$`: cut at the last arrow).
pub fn split_rule(rule: &str) -> Option<(&str, &str)> {
    // (`.` of the pattern matches no line break)
    let line = rule.rsplit(['\n', '\r', '\u{85}', '\u{2028}', '\u{2029}']).next()?;
    let i = line.rfind("=>")?;
    Some((&line[..i], &line[i + 2..]))
}

/// The backslash escapes of the rules of `type_table` and of the `mapping` character filter, as UTF-16 units.
pub fn unescape_units(s: &str) -> Result<Vec<u16>, String> {
    let u: Vec<u16> = s.encode_utf16().collect();
    let invalid = || format!("Invalid escaped char in [{s}]");
    let mut out = Vec::with_capacity(u.len());
    let mut i = 0;
    while i < u.len() {
        let mut c = u[i];
        i += 1;
        if c == b'\\' as u16 {
            c = *u.get(i).ok_or_else(invalid)?;
            i += 1;
            c = match char::from_u32(c as u32) {
                Some('n') => 0x0A,
                Some('t') => 0x09,
                Some('r') => 0x0D,
                Some('b') => 0x08,
                Some('f') => 0x0C,
                Some('u') => {
                    if i + 3 >= u.len() {
                        return Err(invalid());
                    }
                    let hex = String::from_utf16_lossy(&u[i..i + 4]);
                    i += 4;
                    u16::from_str_radix(&hex, 16).map_err(|_| format!("For input string: \"{hex}\" under radix 16"))?
                }
                _ => c,
            };
        }
        out.push(c);
    }
    Ok(out)
}

/// `WordDelimiterIterator`: the subwords of a word, `current..end` at a time (`end` is `None` at the end).
struct Subwords<'a> {
    o: &'a WordDelimiter,
    text: Vec<u16>,
    from: usize,
    to: usize,
    current: usize,
    end: Option<usize>,
    final_possessive: bool,
    skip_possessive: bool,
}

impl<'a> Subwords<'a> {
    fn new(o: &'a WordDelimiter, word: &str) -> Subwords<'a> {
        let text: Vec<u16> = word.encode_utf16().collect();
        let mut s = Subwords {
            o,
            from: 0,
            to: text.len(),
            text,
            current: 0,
            end: Some(0),
            final_possessive: false,
            skip_possessive: false,
        };
        while s.from < s.text.len() && s.kind_at(s.from) == DELIM {
            s.from += 1;
        }
        while s.to > s.from && s.kind_at(s.to - 1) == DELIM {
            s.to -= 1;
        }
        s.final_possessive = s.possessive(s.to);
        s.current = s.from;
        s.end = Some(s.from);
        s.next();
        s
    }

    fn kind_at(&self, i: usize) -> u8 {
        let u = self.text[i];
        match self.o.types.get(u as usize) {
            Some(t) => *t,
            None => unit_type(u),
        }
    }

    fn possessive(&self, pos: usize) -> bool {
        self.o.possessive
            && pos > 2
            && self.text[pos - 2] == b'\'' as u16
            && matches!(self.text[pos - 1], 0x73 | 0x53)
            && self.kind_at(pos - 3) & ALPHA != 0
            && (pos == self.to || self.kind_at(pos) & DELIM != 0)
    }

    fn breaks(&self, last: u8, kind: u8) -> bool {
        if kind & last != 0 {
            return false;
        }
        if !self.o.split_on_case && last & ALPHA != 0 && kind & ALPHA != 0 {
            return false;
        }
        if last & UPPER != 0 && kind & ALPHA != 0 {
            return false;
        }
        if !self.o.split_on_numerics
            && ((last & ALPHA != 0 && kind & DIGIT != 0) || (last & DIGIT != 0 && kind & ALPHA != 0))
        {
            return false;
        }
        true
    }

    fn next(&mut self) {
        let Some(end) = self.end else { return };
        self.current = end;
        if self.skip_possessive {
            self.current += 2;
            self.skip_possessive = false;
        }
        let mut last = 0;
        while self.current < self.to {
            last = self.kind_at(self.current);
            if last & DELIM == 0 {
                break;
            }
            self.current += 1;
        }
        if self.current >= self.to {
            self.end = None;
            return;
        }
        let mut end = self.current + 1;
        while end < self.to {
            let kind = self.kind_at(end);
            if self.breaks(last, kind) {
                break;
            }
            last = kind;
            end += 1;
        }
        if end + 1 < self.to && self.possessive(end + 2) {
            self.skip_possessive = true;
        }
        self.end = Some(end);
    }

    fn kind(&self) -> u8 {
        match self.kind_at(self.current) {
            LOWER | UPPER => ALPHA,
            t => t,
        }
    }

    fn single(&self) -> bool {
        let last = if self.final_possessive {
            self.to as i64 - 2
        } else {
            self.to as i64
        };
        self.current == self.from && self.end.map(|e| e as i64) == Some(last)
    }

    /// The word is left as it is: one piece without delimiters.
    fn whole(&self) -> bool {
        self.current == 0 && self.end == Some(self.text.len())
    }
}

/// Parts joined back together (`WordDelimiterConcatenation`).
#[derive(Default)]
struct Joined {
    units: Vec<u16>,
    from: usize,
    to: usize,
    pos: usize,
    kind: u8,
    parts: usize,
}

impl WordDelimiter {
    fn joins(&self, kind: u8) -> bool {
        (self.catenate_words && kind & ALPHA != 0) || (self.catenate_numbers && kind & DIGIT != 0)
    }
    fn generates(&self, kind: u8) -> bool {
        (self.generate_words && kind & ALPHA != 0) || (self.generate_numbers && kind & DIGIT != 0)
    }
    fn passes(&self, word: &Subwords, term: &str) -> bool {
        word.whole() || self.protected.as_ref().is_some_and(|p| p.contains(term))
    }
}

/// The byte offset in `src` that is `units` UTF-16 units after `start`.
fn offset_after(src: &str, start: usize, units: usize) -> usize {
    let mut n = 0;
    for (i, c) in src.get(start..).unwrap_or("").char_indices() {
        if n + c.len_utf16() > units {
            return start + i;
        }
        n += c.len_utf16();
    }
    src.len().max(start)
}

/// [`offset_after`] for every number of units up to `most`.
fn offsets_after(src: &str, start: usize, most: usize) -> Vec<usize> {
    let mut out = Vec::with_capacity(most + 1);
    for (i, c) in src.get(start..).unwrap_or("").char_indices() {
        if out.len() > most {
            return out;
        }
        out.extend(std::iter::repeat_n(start + i, c.len_utf16()));
    }
    out.resize(out.len().max(most + 1), src.len().max(start));
    out
}

/// Whether a token covers as many characters of the text as its term has, so that offsets inside the term are
/// offsets in the text.
fn covers(t: &Token, src: &str) -> bool {
    src.get(t.start as usize..t.end as usize)
        // (many parts may stand for one long word, which is not read for each: a character of `n` bytes in one text is no
        // fewer than a third of that in units of the other)
        .filter(|s| s.len() <= 3 * t.term.len())
        .is_some_and(|s| s.chars().map(char::len_utf16).sum::<usize>() == t.term.encode_utf16().count())
}

/// Lucene's `WordDelimiterGraphFilter`.
pub fn word_delimiter_graph(o: &WordDelimiter, toks: Vec<Token>, src: &str) -> Vec<Token> {
    struct Part {
        term: Option<Vec<u16>>,
        start: usize,
        end: usize,
        from: usize,
        to: usize,
    }
    let incs = increments(&toks);
    let mut out = Out::new(toks.len());
    let mut held = 0u32;
    let mut last_start = 0usize;
    for (t, inc) in toks.into_iter().zip(incs) {
        if o.ignore_keywords && t.keyword {
            out.push(t, inc);
            continue;
        }
        held += inc;
        let mut it = Subwords::new(o, &t.term);
        if o.passes(&it, &t.term) {
            out.push(t, std::mem::take(&mut held));
            continue;
        }
        if it.end.is_none() {
            if o.preserve_original {
                held = 0;
                out.push(t, inc);
            }
            continue;
        }
        // (its units with an offset each)
        crate::analysis::charge(it.text.len() * 10);
        let own_offsets = o.adjust_offsets && covers(&t, src);
        let mut parts: Vec<Part> = Vec::new();
        let mut pos = 0usize;
        let mut last_joined = 0usize;
        let mut joined = Joined::default();
        let mut all = Joined::default();
        if o.preserve_original {
            parts.push(Part {
                term: None,
                start: 0,
                end: 1,
                from: 0,
                to: it.text.len(),
            });
        }
        let write = |parts: &mut Vec<Part>, j: &mut Joined, pos: usize| {
            parts.push(Part {
                term: Some(std::mem::take(&mut j.units)),
                start: j.pos,
                end: pos,
                from: j.from,
                to: j.to,
            })
        };
        let flush = |parts: &mut Vec<Part>, j: &mut Joined, pos: &mut usize, last_joined: &mut usize| {
            if *pos == j.pos {
                *pos += 1;
            }
            *last_joined = j.parts;
            if j.parts != 1 || !o.generates(j.kind) {
                write(parts, j, *pos);
            }
            *j = Joined::default();
        };
        let add = |j: &mut Joined, it: &Subwords, end: usize, pos: usize| {
            if j.units.is_empty() {
                (j.kind, j.from, j.pos) = (it.kind(), it.current, pos);
            }
            j.units.extend_from_slice(&it.text[it.current..end]);
            j.parts += 1;
            j.to = end;
        };
        if it.single() {
            let end = it.end.unwrap_or(it.current);
            parts.push(Part {
                term: None,
                start: pos,
                end: pos + 1,
                from: it.current,
                to: end,
            });
            pos += 1;
        } else {
            while let Some(end) = it.end {
                // (up to two parts and two tokens, and three times the text: itself, joined, all joined)
                crate::analysis::charge(
                    2 * (std::mem::size_of::<Part>() + std::mem::size_of::<Token>() + 16) + 9 * (end - it.current),
                );
                let kind = it.kind();
                if !joined.units.is_empty() && joined.kind & kind == 0 {
                    flush(&mut parts, &mut joined, &mut pos, &mut last_joined);
                }
                if o.joins(kind) {
                    add(&mut joined, &it, end, pos);
                }
                if o.catenate_all {
                    add(&mut all, &it, end, pos);
                }
                if o.generates(kind) {
                    parts.push(Part {
                        term: None,
                        start: pos,
                        end: pos + 1,
                        from: it.current,
                        to: end,
                    });
                    pos += 1;
                }
                it.next();
            }
            if !joined.units.is_empty() {
                flush(&mut parts, &mut joined, &mut pos, &mut last_joined);
            }
            if !all.units.is_empty() && all.parts > last_joined {
                if pos == all.pos {
                    pos += 1;
                }
                write(&mut parts, &mut all, pos);
            }
        }
        if o.preserve_original {
            if pos == 0 {
                pos += 1;
            }
            parts[0].end = pos;
        }
        // (the preserved original stays first)
        let sorted = usize::from(o.preserve_original);
        parts[sorted..].sort_by(|a, b| a.from.cmp(&b.from).then(b.to.cmp(&a.to)));
        let mut at = 0usize;
        let offs = match own_offsets {
            true => offsets_after(src, t.start as usize, it.text.len()),
            false => Vec::new(),
        };
        // (a part is not made from a copy of the whole word: a word may have a part for every other letter)
        let mut bare = t;
        bare.term = String::new();
        let t = bare;
        for p in parts {
            let mut n = t.clone();
            let (start, end) = if own_offsets {
                (offs[p.from], offs[p.to])
            } else {
                (t.start as usize, t.end as usize)
            };
            let start = start.max(last_start);
            n.start = start as u32;
            n.end = end.max(last_start) as u32;
            last_start = start;
            n.term = match p.term {
                Some(u) => String::from_utf16_lossy(&u),
                None => String::from_utf16_lossy(&it.text[p.from..p.to]),
            };
            n.len = length(p.end - p.start);
            out.push(n, std::mem::take(&mut held) + (p.start - at) as u32);
            at = p.start;
        }
    }
    out.toks
}

/// Lucene's `WordDelimiterFilter`.
pub fn word_delimiter(o: &WordDelimiter, toks: Vec<Token>, src: &str) -> Vec<Token> {
    let incs = increments(&toks);
    let mut out = Out::new(toks.len());
    let mut held = 0u32;
    let mut first = true;
    for (t, inc) in toks.into_iter().zip(incs) {
        if o.ignore_keywords && t.keyword {
            out.push(t, inc);
            continue;
        }
        held += inc;
        let mut it = Subwords::new(o, &t.term);
        if o.passes(&it, &t.term) {
            out.push(t, std::mem::take(&mut held));
            first = false;
            continue;
        }
        if it.end.is_none() && !o.preserve_original {
            if inc == 1 && !first {
                held -= 1;
            }
            continue;
        }
        crate::analysis::charge(it.text.len() * 10);
        let covered = covers(&t, src);
        let offs = match covered {
            true => offsets_after(src, t.start as usize, it.text.len()),
            false => Vec::new(),
        };
        let (mut given, mut follows) = (false, !o.preserve_original);
        if o.preserve_original {
            out.push(t.clone(), std::mem::take(&mut held));
            first = false;
        }
        // `position`: the increment of the next part
        let position = |inject: bool, given: &mut bool, follows: &mut bool, held: &mut u32| -> u32 {
            let inc = *held;
            if *given {
                *held = 0;
                return if inject { 0 } else { inc.max(1) };
            }
            *given = true;
            if !*follows {
                *follows = true;
                return 0;
            }
            *held = 0;
            inc.max(1)
        };
        let make = |units: &[u16], from: usize, to: usize| {
            let mut n = Token::word(String::from_utf16_lossy(units), 0, t.start as usize, t.end as usize);
            n.kind = t.kind;
            if covered {
                n.start = offs[from] as u32;
                n.end = offs[to] as u32;
            }
            n
        };
        if it.end.is_some() && it.single() {
            let end = it.end.unwrap_or(it.current);
            let mut n = make(&it.text[it.current..end], it.current, end);
            if !covered {
                let start = offset_after(src, t.start as usize, it.current);
                if start <= t.end as usize {
                    n.start = start as u32;
                }
            }
            let inc = position(false, &mut given, &mut follows, &mut held);
            out.push(n, inc);
            first = false;
            continue;
        }
        let mut last_joined = 0usize;
        let mut joined = Joined::default();
        let mut all = Joined::default();
        // (token, its offset in the word, its increment)
        let mut parts: Vec<(Token, usize, u32)> = Vec::new();
        let add = |j: &mut Joined, it: &Subwords, end: usize| {
            if j.units.is_empty() {
                j.from = it.current;
            }
            j.units.extend_from_slice(&it.text[it.current..end]);
            j.parts += 1;
            j.to = end;
        };
        while let Some(end) = it.end {
            crate::analysis::charge(16 + std::mem::size_of::<Token>() + 4 * (end - it.current));
            let kind = it.kind();
            if !joined.units.is_empty() && joined.kind & kind == 0 {
                last_joined = joined.parts;
                if joined.parts != 1 || !o.generates(joined.kind) {
                    let n = make(&joined.units, joined.from, joined.to);
                    let inc = position(true, &mut given, &mut follows, &mut held);
                    held = 0;
                    parts.push((n, joined.from, inc));
                }
                joined = Joined::default();
                given = false;
            }
            if o.joins(kind) {
                if joined.units.is_empty() {
                    joined.kind = kind;
                }
                add(&mut joined, &it, end);
            }
            if o.catenate_all {
                add(&mut all, &it, end);
            }
            if o.generates(kind) {
                let n = make(&it.text[it.current..end], it.current, end);
                let inc = position(false, &mut given, &mut follows, &mut held);
                parts.push((n, it.current, inc));
            }
            it.next();
        }
        if !joined.units.is_empty() {
            last_joined = joined.parts;
            if joined.parts != 1 || !o.generates(joined.kind) {
                let n = make(&joined.units, joined.from, joined.to);
                let inc = position(true, &mut given, &mut follows, &mut held);
                held = 0;
                parts.push((n, joined.from, inc));
            }
        }
        if !all.units.is_empty() && all.parts > last_joined {
            let n = make(&all.units, all.from, all.to);
            let inc = position(true, &mut given, &mut follows, &mut held);
            held = 0;
            parts.push((n, all.from, inc));
        }
        // sorted by start offset (the same for all when the offsets are those of the whole word), then the
        // larger increment first
        parts.sort_by(|a, b| {
            let start = if covered {
                a.1.cmp(&b.1)
            } else {
                std::cmp::Ordering::Equal
            };
            start.then(b.2.cmp(&a.2))
        });
        for (n, _, mut inc) in parts {
            if first && inc == 0 {
                inc = 1;
            }
            first = false;
            out.push(n, inc);
        }
    }
    out.toks
}

// ------------------------------------------------------------------ compound words

/// Options of `dictionary_decompounder`.
#[derive(Debug, Clone)]
pub struct Decompounder {
    pub min_word: usize,
    pub min_subword: usize,
    /// the words of the list that are as long as they may be
    words: std::sync::Arc<crate::endmatch::Matcher>,
}

impl Decompounder {
    pub fn new(words: &WordSet, min_word: usize, min_subword: usize, max_subword: usize) -> Decompounder {
        let units = words.iter().map(|w| w.encode_utf16().collect::<Vec<u16>>());
        let words: Vec<Vec<u16>> = units
            .filter(|w| (min_subword..=max_subword).contains(&w.len()))
            .collect();
        crate::analysis::charge(crate::endmatch::UNIT * words.iter().map(Vec::len).sum::<usize>());
        Decompounder {
            min_word,
            min_subword,
            words: std::sync::Arc::new(crate::endmatch::Matcher::of(words.iter().map(Vec::as_slice))),
        }
    }
}
/// Lucene's `DictionaryCompoundWordTokenFilter` as Elasticsearch sets it up: after a word, the longest word of the
/// list at each place of it, not looking inside a word found.
pub fn decompound(o: &Decompounder, toks: Vec<Token>) -> Vec<Token> {
    let mut out = Vec::with_capacity(toks.len());
    for t in toks {
        let units: Vec<u16> = t.term.encode_utf16().collect();
        let mut parts = Vec::new();
        if units.len() >= o.min_word {
            let longest = o.words.at_each(&units);
            let mut i = 0;
            while i + o.min_subword <= units.len() {
                let n = longest[i] as usize;
                if let Some(w) = String::from_utf16(&units[i..i + n]).ok().filter(|_| n > 0) {
                    // (as a part, and as a token)
                    crate::analysis::charge(80 + std::mem::size_of::<Token>() + 2 * w.len());
                    parts.push(w);
                    i += n.saturating_sub(1);
                }
                i += 1;
            }
        }
        if parts.is_empty() {
            out.push(t);
            continue;
        }
        let bare = Token {
            term: String::new(),
            attr: t.attr.clone(),
            ..t
        };
        let mut rest: Vec<Token> = parts
            .into_iter()
            .map(|w| Token {
                term: w,
                ..bare.clone()
            })
            .collect();
        out.push(t);
        out.append(&mut rest);
    }
    out
}

#[test]
fn offsets_of_all_units_are_those_of_each() {
    for src in ["ab-cd é𝄞x", "", "𝄞"] {
        let l = offsets_after(src, 0, 12);
        for (u, at) in l.iter().enumerate().take(13) {
            assert_eq!(*at, offset_after(src, 0, u), "{src} {u}");
        }
    }
}
