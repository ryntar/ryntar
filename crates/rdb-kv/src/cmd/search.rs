//! `FT.*`: the basic commands of the RediSearch module (2.10, query dialect 1) over hashes and JSON documents
//! under the prefixes of an index. The documents are read when a query runs (no inverted index is kept):
//! tokens, stems (`+stem`, as RediSearch stores them), tags and numbers come from each document, and the
//! default scorer (TFIDF, normalized by the largest term frequency of a document and divided by the slop of
//! the matched terms) gives the same scores as RediSearch.
use crate::cmd::{self, eq};
use crate::ctx::Ctx;
use crate::json::{self, Path, J};
use crate::resp::Reply;
use crate::types::{Bytes, Value};
use rdb_common::btree::{BTreeMap, BTreeSet};
/// (words of the documents are chosen by clients: the hash has a seed)
type Words<K, V> = std::collections::HashMap<K, V, foldhash::fast::RandomState>;
type WordSet<K> = std::collections::HashSet<K, foldhash::fast::RandomState>;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

pub const META_PREFIX: &str = "ft.index:";

const STOPWORDS: [&str; 33] = [
    "a", "is", "the", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into", "it", "no", "not",
    "of", "on", "or", "such", "that", "their", "then", "there", "these", "they", "this", "to", "was", "will", "with",
];

const MAX_EXPANSIONS: usize = 200;
/// The most fields of an index, as in RediSearch.
const MAX_FIELDS: usize = 1024;
/// The most TEXT fields of one, as in RediSearch: a term says in which of them it is with a bit for each.
const MAX_TEXT_FIELDS: usize = 128;
/// Each key that is written is compared with all of them.
const MAX_PREFIXES: usize = 1024;
/// The indexes there may be: a key that is written is compared with the prefixes of each.
const MAX_INDEXES: usize = 1024;
const MAX_STOPWORDS: usize = 1 << 16;
/// The `FILTER`s of one `FT.SEARCH`: each goes through what the ones before it left.
const MAX_FILTERS: usize = 1024;
/// The most words with `*` or typos in a query (each is looked for in the whole dictionary), and the most words.
const MAX_LOOKUPS: usize = 1024;
const MAX_TOKENS: usize = 50_000;
/// How long a query may take: no command that writes runs beside it.
pub(crate) const QUERY_TIME: std::time::Duration = std::time::Duration::from_secs(5);

/// `?` for a command: its error is its reply.
macro_rules! tryr {
    ($e:expr) => {
        match $e {
            Ok(x) => x,
            Err(e) => return e,
        }
    };
}

fn too_many_fields() -> Reply {
    Reply::err(format!("Schema is limited to {MAX_FIELDS} fields"))
}

fn too_many_text_fields() -> Reply {
    Reply::err(format!("Schema is limited to {MAX_TEXT_FIELDS} TEXT fields"))
}

/// When a query has to be done, looked at every so many steps.
pub(crate) struct Until {
    at: std::time::Instant,
    steps: std::cell::Cell<usize>,
}

impl Until {
    fn new() -> Until {
        Until::after(QUERY_TIME)
    }

    fn after(time: std::time::Duration) -> Until {
        Until {
            at: std::time::Instant::now() + time,
            steps: std::cell::Cell::new(0),
        }
    }

    /// `n` more small steps.
    fn step(&self, n: usize) -> Result<(), Reply> {
        let all = self.steps.get().saturating_add(n);
        self.steps.set(all % 4096);
        if all >= 4096 && (std::time::Instant::now() > self.at || crate::time_is_up()) {
            return Err(timeout());
        }
        Ok(())
    }
}
const MIN_STEM_LEN: usize = 4;
/// `MINPREFIX`: shorter prefixes match nothing.
const MIN_PREFIX: usize = 2;

#[derive(Clone, Debug, PartialEq)]
pub enum Kind {
    Text {
        weight: f64,
        nostem: bool,
    },
    /// `sep`: as the definition gives it; without one the values of a hash are split at commas, those of JSON are whole
    Tag {
        sep: Option<u8>,
        case: bool,
    },
    Numeric,
    Geo,
}

#[derive(Clone, Debug)]
pub struct Field {
    /// The hash field, or the JSONPath of a JSON index.
    pub path: String,
    /// The name queries use (`AS`).
    pub name: String,
    pub kind: Kind,
    pub sortable: bool,
    pub unf: bool,
    pub noindex: bool,
    /// The bit of a TEXT field in the mask of a term.
    pub bit: u128,
}

#[derive(Clone, Debug)]
pub struct Index {
    pub name: String,
    pub json: bool,
    pub prefixes: Vec<Bytes>,
    /// The prefixes in their order, without those that begin with another of them: see [`Index::takes`].
    cover: Vec<Bytes>,
    pub fields: Vec<Field>,
    pub stopwords: Arc<HashSet<String>>,
    pub score: f64,
    pub score_field: String,
    /// The arguments it was created with, then those of each `FT.ALTER` (kept in the metadata).
    pub args: Vec<Vec<Bytes>>,
}

impl Index {
    /// Whether a key is under one of the prefixes: there may be a thousand of them, and every key of the server is asked.
    fn takes(&self, k: &[u8]) -> bool {
        let after = self.cover.partition_point(|p| p.as_slice() <= k);
        after > 0 && k.starts_with(&self.cover[after - 1]) && crate::dbs::is_of(0, k)
    }

    fn set_cover(&mut self) {
        let mut all = self.prefixes.clone();
        all.sort_unstable();
        // (what begins with another one comes after it)
        all.dedup_by(|p, kept| p.starts_with(kept));
        self.cover = all;
    }
}

/// The indexes and the ids of the documents (each write gives a document a new id, as in RediSearch: ties of
/// score are in the order of the ids).
#[derive(Default)]
pub struct Ft {
    pub idx: indexmap::IndexMap<String, Arc<Index>>,
    ids: Ids,
    next: u64,
    /// How many ids make [`tidy`] look for those of keys that are gone.
    tidy_at: usize,
    /// The documents of each index as last built, brought up to date by each query.
    cache: HashMap<String, Cache>,
    recent: Recent,
    /// The index that is built for a command now ([`ahead`]): that is memory of the command, as its reply is, and no cache.
    /// It is not in [`Ft::mem`], and stays when the caches go: a query is answered also where there is no room to keep it.
    building: Option<String>,
    line: Line,
}

/// The keys written or expired last, once for all indexes, by the ids they got then: each [`Cache`] knows how far it has
/// come. (A list for each index would be as many copies of a key as there are indexes, made after the command that wrote
/// it can be refused.)
#[derive(Default)]
struct Recent {
    keys: std::collections::VecDeque<(u64, Bytes)>,
    bytes: usize,
    /// With so many of them [`Ft::trim`] looks for what nobody needs.
    look_at: usize,
}

impl Recent {
    const FEW: usize = 1000;
    const BYTES: usize = 1 << 20;

    fn mem(k: &[u8]) -> usize {
        64 + k.len()
    }

    fn push(&mut self, id: u64, k: Bytes) {
        self.bytes += Self::mem(&k);
        self.keys.push_back((id, k));
    }

    /// Those that came after `seen`.
    fn after(&self, seen: u64) -> impl ExactSizeIterator<Item = &(u64, Bytes)> {
        self.keys.range(self.keys.partition_point(|(id, _)| *id <= seen)..)
    }

    fn last(&self) -> u64 {
        self.keys.back().map_or(0, |(id, _)| *id)
    }
}

/// The id of each key, in many small tables: one grows at a time, by little, and is gone through by itself.
#[derive(Default)]
struct Ids {
    parts: Vec<HashMap<Bytes, u64>>,
    how: std::hash::RandomState,
    len: usize,
    bytes: usize,
}

impl Ids {
    const PARTS: usize = 1024;

    /// About what the table takes for a key.
    fn mem(k: &[u8]) -> usize {
        64 + k.len()
    }

    fn part(&self, k: &[u8]) -> usize {
        use std::hash::BuildHasher;
        self.how.hash_one(k) as usize % Self::PARTS
    }

    fn get(&self, k: &[u8]) -> Option<u64> {
        self.parts.get(self.part(k))?.get(k).copied()
    }

    fn insert(&mut self, k: Bytes, id: u64) {
        if self.parts.is_empty() {
            self.parts.resize_with(Self::PARTS, HashMap::new);
        }
        let (i, size) = (self.part(&k), Self::mem(&k));
        if self.parts[i].insert(k, id).is_none() {
            self.len += 1;
            self.bytes += size;
        }
    }

    fn remove(&mut self, k: &[u8]) {
        let i = self.part(k);
        if self.parts.get_mut(i).is_some_and(|p| p.remove(k).is_some()) {
            self.len -= 1;
            self.bytes -= Self::mem(k);
        }
    }
}

/// Built documents of an index, each with the version of its key (`Entry::ver`, new with every change), so
/// a query rebuilds only documents whose key changed since; and the counts queries score with.
#[derive(Default)]
struct Cache {
    keys: Words<Bytes, Cached>,
    by_id: BTreeMap<u64, Arc<Doc>>,
    st: Stats,
    /// The keys in [`Ft::recent`] up to this id are looked at.
    seen: u64,
    /// What a transaction wrote that asked in the middle of it.
    dirty: HashSet<Bytes>,
    /// Keys with an expiry, by when: they leave at their time without a write.
    volatile: BTreeSet<(i64, Bytes)>,
    /// About how many bytes all this takes.
    mem: usize,
    /// The keys that were there when it was begun and are not looked at yet, with their ids: the lowest id is the last of
    /// them, so that the lists of terms grow at their ends. None: not begun.
    todo: Option<Vec<(u64, Bytes)>>,
    /// All of them have been looked at once.
    built: bool,
}

/// About what a key in [`Cache::todo`] takes.
fn todo_mem(k: &[u8]) -> usize {
    64 + k.len()
}

struct Cached {
    ver: u64,
    exp: i64,
    /// None: the key does not make a document (a field is not a number, say).
    doc: Option<Arc<Doc>>,
}

/// About how many bytes a key takes in a [`Cache`]: its document, and its places in the lists of terms and values. What
/// those lists take for a term or value of their own is counted where it comes in and goes ([`Cache::add`]).
fn entry_mem(key: &[u8], d: Option<&Doc>) -> usize {
    let mut n = 200 + 2 * key.len();
    if let Some(d) = d {
        n += 300
            + d.terms
                .iter()
                .map(|(t, e)| t.len() + 200 + 4 * e.pos.capacity())
                .sum::<usize>();
        n += d.tags.iter().flatten().map(|t| t.len() + 60).sum::<usize>();
        n += d.nums.iter().map(|v| 24 + 40 * v.len()).sum::<usize>();
        n += d
            .text
            .iter()
            .map(|t| 24 + t.as_ref().map_or(0, String::len))
            .sum::<usize>();
        n += d.content.iter().map(|(k, v)| 48 + k.len() + v.len()).sum::<usize>();
    }
    n
}

/// About what the lists of a [`Cache`] take for one term or value, beside its text.
const VALUE_MEM: usize = 160;

impl Cache {
    /// Puts what the key holds now (None: no key) in place of what was built for it.
    /// `force`: the key changed in this command, before its version did.
    fn set(&mut self, ix: &Index, key: &[u8], e: Option<&crate::db::Entry>, force: bool, id: impl FnOnce() -> u64) {
        if let (Some(e), Some(x), false) = (e, self.keys.get(key), force) {
            if x.ver == e.ver && x.exp == e.exp {
                return;
            }
        }
        if let Some(o) = self.keys.remove(key) {
            if o.exp != 0 {
                self.volatile.remove(&(o.exp, key.to_vec()));
            }
            self.mem = self.mem.saturating_sub(entry_mem(key, o.doc.as_deref()));
            if let Some(d) = o.doc {
                self.sub(ix, &d);
                self.by_id.remove(&d.id);
            }
        }
        let Some(e) = e else { return };
        let doc = build_doc(ix, key, &e.val, id()).map(Arc::new);
        if let Some(d) = &doc {
            self.add(ix, d);
            self.by_id.insert(d.id, d.clone());
        }
        if e.exp != 0 {
            let k = (e.exp, key.to_vec());
            self.volatile.insert(k);
        }
        self.mem += entry_mem(key, doc.as_deref());
        self.keys.insert(
            key.to_vec(),
            Cached {
                ver: e.ver,
                exp: e.exp,
                doc,
            },
        );
    }

    fn add(&mut self, ix: &Index, d: &Doc) {
        self.st.n += 1;
        self.st.records += d.places();
        for (fi, f) in ix.fields.iter().enumerate() {
            if matches!(f.kind, Kind::Numeric) {
                for x in &d.nums[fi] {
                    let m = self.st.num_post.entry(fi).or_default();
                    let ids = m.entry(num_key(*x)).or_default();
                    self.mem += if ids.ids.is_empty() { VALUE_MEM } else { 0 };
                    ids.add(d.id);
                }
            }
        }
        for t in d.terms.keys() {
            let k = t.clone();
            let n = self.st.df.entry(k).or_default();
            self.mem += if *n == 0 { VALUE_MEM + 2 * t.len() } else { 0 };
            *n += 1;
            self.st.post.entry(t.clone()).or_default().add(d.id);
        }
        for (fi, ts) in d.tags.iter().enumerate() {
            for t in ts {
                let n = self.st.tag_df.entry((fi, t.clone())).or_default();
                self.mem += if *n == 0 { VALUE_MEM + 2 * t.len() } else { 0 };
                *n += 1;
                self.st.tag_post.entry((fi, t.clone())).or_default().add(d.id);
            }
        }
    }
    fn sub(&mut self, ix: &Index, d: &Doc) {
        self.st.n -= 1;
        self.st.records -= d.places();
        for (fi, f) in ix.fields.iter().enumerate() {
            if matches!(f.kind, Kind::Numeric) {
                if let Some(m) = self.st.num_post.get_mut(&fi) {
                    for x in &d.nums[fi] {
                        let k = num_key(*x);
                        if m.get_mut(&k).is_some_and(|v| v.sub(d.id, &self.by_id)) {
                            m.remove(&k);
                            self.mem = self.mem.saturating_sub(VALUE_MEM);
                        }
                    }
                }
            }
        }
        for t in d.terms.keys() {
            if let Some(n) = self.st.df.get_mut(t) {
                *n -= 1;
                if *n == 0 {
                    self.st.df.remove(t);
                    self.mem = self.mem.saturating_sub(VALUE_MEM + 2 * t.len());
                }
            }
            if self.st.post.get_mut(t).is_some_and(|v| v.sub(d.id, &self.by_id)) {
                self.st.post.remove(t);
            }
        }
        for (fi, ts) in d.tags.iter().enumerate() {
            for t in ts {
                let k = (fi, t.clone());
                if let Some(n) = self.st.tag_df.get_mut(&k) {
                    *n -= 1;
                    if *n == 0 {
                        self.st.tag_df.remove(&k);
                        self.mem = self.mem.saturating_sub(VALUE_MEM + 2 * t.len());
                    }
                }
                if self.st.tag_post.get_mut(&k).is_some_and(|v| v.sub(d.id, &self.by_id)) {
                    self.st.tag_post.remove(&k);
                }
            }
        }
    }
}

impl Ft {
    /// Keys were written. `there`: whether a key is still there; one that is gone needs no id.
    pub fn touched(&mut self, kv: &crate::Kv, keys: &[Bytes], mut there: impl FnMut(&[u8]) -> bool) {
        for k in keys {
            if self.idx.values().any(|i| i.takes(k)) {
                self.next += 1;
                match there(k) {
                    true => self.ids.insert(k.clone(), self.next),
                    false => self.ids.remove(k),
                }
                if !self.cache.is_empty() {
                    self.recent.push(self.next, k.clone());
                }
            }
        }
        if self.recent.keys.len() >= self.recent.look_at.max(Recent::FEW) || self.recent.bytes >= Recent::BYTES {
            self.trim();
        }
        self.tell_ids(kv);
    }

    /// Without an index no key has an id.
    pub fn drop_ids(&mut self, kv: &crate::Kv) {
        if self.idx.is_empty() && !self.ids.parts.is_empty() {
            const MUCH: usize = 10_000;
            let old = std::mem::take(&mut self.ids);
            let much = old.len > MUCH;
            crate::db::free((old, std::mem::take(&mut self.recent)), much);
            self.tell_ids(kv);
        }
    }

    /// The ids are counted apart from what was built: they do not go when memory runs out.
    fn tell_ids(&self, kv: &crate::Kv) {
        kv.ft_ids.store(self.ids.bytes, std::sync::atomic::Ordering::Relaxed);
    }

    /// Forgets the recent keys that every index has looked at, and those that were written again since.
    fn trim(&mut self) {
        let r = &mut self.recent;
        let seen = |cache: &HashMap<String, Cache>| cache.values().map(|c| c.seen).min().unwrap_or(u64::MAX);
        let forget = |r: &mut Recent, to: u64| {
            while let Some((_, k)) = r.keys.pop_front_if(|(id, _)| *id <= to) {
                r.bytes -= Recent::mem(&k);
            }
        };
        forget(r, seen(&self.cache));
        if r.keys.len() >= r.look_at.max(Recent::FEW) {
            let (ids, bytes) = (&self.ids, &mut r.bytes);
            r.keys.retain(|(id, k)| {
                let last = ids.get(k).is_none_or(|i| i == *id);
                *bytes -= if last { 0 } else { Recent::mem(k) };
                last
            });
            // (an index nobody asks while its keys are written is built again when asked)
            let building = self.building.as_ref();
            self.cache.retain(|n, c| {
                let behind = r.after(c.seen).len();
                behind < 100_000 || behind < c.keys.len() || building == Some(n)
            });
            forget(r, seen(&self.cache));
            r.look_at = 2 * r.keys.len();
        }
        if r.keys.capacity() > 4 * r.keys.len().max(Recent::FEW) {
            r.keys.shrink_to_fit();
        }
    }

    /// What is kept of the indexes takes this many bytes.
    pub(crate) fn mem(&self) -> usize {
        self.cache
            .iter()
            .filter(|(n, _)| self.building.as_ref() != Some(*n))
            .map(|(_, c)| c.mem)
            .sum::<usize>()
            + self.recent.bytes
    }

    /// Forgets what is kept of the indexes; the next query builds it again.
    fn drop_kept(&mut self, kv: &crate::Kv) -> Vec<Cache> {
        let kept: Vec<String> = self
            .cache
            .keys()
            .filter(|n| self.building.as_ref() != Some(*n))
            .cloned()
            .collect();
        let old = kept.iter().filter_map(|n| self.cache.remove(n)).collect();
        self.trim();
        kv.ft_mem.store(self.mem(), std::sync::atomic::Ordering::Relaxed);
        old
    }

    /// A key was evicted: what was built for it goes at once, else memory would stay over its limit.
    pub fn gone(&mut self, kv: &crate::Kv, key: &[u8]) {
        for (name, c) in self.cache.iter_mut() {
            if let Some(ix) = self.idx.get(name) {
                c.set(ix, key, None, true, || 0);
            }
        }
        kv.ft_mem.store(self.mem(), std::sync::atomic::Ordering::Relaxed);
    }

    /// Forgets what was built for an index (made, changed or dropped).
    pub fn forget(&mut self, name: &str) {
        self.cache.remove(name);
        self.trim();
    }
}

/// Forgets what was built for the indexes: the next query builds it again.
pub(crate) fn drop_caches(kv: &crate::Kv) {
    let old = {
        let mut ft = kv.ft.lock().unwrap_or_else(|p| p.into_inner());
        ft.drop_kept(kv)
    };
    drop(old);
}

/// Forgets the ids of keys that are gone: every write gives its key one, the last one too.
pub(crate) fn tidy(kv: &crate::Kv) {
    let lock = || kv.ft.lock().unwrap_or_else(|p| p.into_inner());
    {
        let mut ft = lock();
        ft.drop_ids(kv);
        kv.ft_mem.store(ft.mem(), std::sync::atomic::Ordering::Relaxed);
        if ft.ids.len <= ft.tidy_at.max(1000) {
            return;
        }
    }
    for part in 0..Ids::PARTS {
        let ids: Vec<(Bytes, u64)> = match lock().ids.parts.get(part) {
            Some(p) => p.iter().map(|(k, i)| (k.clone(), *i)).collect(),
            None => return,
        };
        // (the locks of the keys come before that of the indexes everywhere)
        let gone: Vec<(Bytes, u64)> = ids
            .into_iter()
            .filter(|(k, _)| {
                let h = kv.db.hash(k);
                kv.db.shard(crate::db::Db::shard_of(h)).get(h, k).is_none()
            })
            .collect();
        let mut ft = lock();
        for (k, i) in gone {
            if ft.ids.get(&k) == Some(i) {
                ft.ids.remove(&k);
            }
        }
    }
    let mut ft = lock();
    ft.tidy_at = 2 * ft.ids.len;
    ft.tell_ids(kv);
}

fn doc_id(ids: &mut Ids, next: &mut u64, k: &[u8]) -> u64 {
    if let Some(i) = ids.get(k) {
        return i;
    }
    *next += 1;
    ids.insert(k.to_vec(), *next);
    *next
}

fn unknown_index() -> Reply {
    Reply::err("Unknown Index name")
}

fn no_such_index(name: &[u8]) -> Reply {
    Reply::err(format!("{}: no such index", String::from_utf8_lossy(name)))
}

// ---- schema ----

/// `new`: a definition that is given now, and not one that was taken before (by another version, say): what does nothing
/// here, or nothing good, is refused.
fn parse_create(name: &str, a: &[Bytes], new: bool) -> Result<Index, Reply> {
    let mut ix = Index {
        name: name.to_string(),
        json: false,
        prefixes: Vec::new(),
        cover: Vec::new(),
        fields: Vec::new(),
        stopwords: Arc::new(STOPWORDS.iter().map(|s| s.to_string()).collect()),
        score: 1.0,
        score_field: String::new(),
        args: vec![a.to_vec()],
    };
    let mut i = 0;
    let s = |b: &[u8]| String::from_utf8_lossy(b).to_string();
    let need = |i: usize, what: &str| -> Result<&Bytes, Reply> {
        a.get(i)
            .ok_or_else(|| Reply::err(format!("Missing argument for {what}")))
    };
    while i < a.len() {
        let w = &a[i];
        if eq(w, "schema") {
            i += 1;
            break;
        } else if eq(w, "on") {
            let t = need(i + 1, "ON")?;
            if eq(t, "json") {
                ix.json = true;
            } else if !eq(t, "hash") {
                return Err(Reply::err(format!("Invalid `ON` value '{}'", s(t))));
            }
            i += 2;
        } else if eq(w, "prefix") {
            let n = cmd::count(need(i + 1, "PREFIX")?)?;
            if i + 2 + n > a.len() {
                return Err(Reply::err(
                    "Bad arguments for PREFIX: Expected an argument, but none provided",
                ));
            }
            ix.prefixes.extend(a[i + 2..i + 2 + n].iter().cloned());
            i += 2 + n;
        } else if eq(w, "stopwords") {
            let n = cmd::count(need(i + 1, "STOPWORDS")?)?;
            if i + 2 + n > a.len() {
                return Err(Reply::err(
                    "Bad arguments for STOPWORDS: Expected an argument, but none provided",
                ));
            }
            ix.stopwords = Arc::new(a[i + 2..i + 2 + n].iter().map(|x| s(x).to_lowercase()).collect());
            i += 2 + n;
        } else if eq(w, "score") {
            ix.score = cmd::float(need(i + 1, "SCORE")?)?;
            if new && !(0.0..=1.0).contains(&ix.score) {
                return Err(Reply::err("Invalid score: it must be from 0 to 1"));
            }
            i += 2;
        } else if eq(w, "score_field") {
            ix.score_field = s(need(i + 1, "SCORE_FIELD")?);
            i += 2;
        } else if eq(w, "language") {
            english(need(i + 1, "LANGUAGE")?)?;
            i += 2;
        } else if ["language_field", "payload_field", "temporary", "filter"]
            .iter()
            .any(|x| eq(w, x))
        {
            // (an index without them has other documents than were asked for)
            return Err(unsupported(w));
        } else if new && ["nofields", "nofreqs", "skipinitialscan"].iter().any(|x| eq(w, x)) {
            return Err(unsupported(w));
        } else if [
            "maxtextfields",
            "nooffsets",
            "nohl",
            "nofields",
            "nofreqs",
            "skipinitialscan",
        ]
        .iter()
        .any(|x| eq(w, x))
        {
            i += 1;
        } else {
            return Err(Reply::err(format!("Unknown argument `{}`", s(w))));
        }
    }
    if ix.prefixes.is_empty() {
        ix.prefixes.push(Vec::new());
    }
    ix.set_cover();
    if i > a.len() || i == a.len() {
        return Err(Reply::err("Fields arguments are missing"));
    }
    if ix.score_field.is_empty() && !ix.json {
        ix.score_field = "__score".into();
    }
    if new && ix.json && !ix.score_field.is_empty() && Path::parse(ix.score_field.as_bytes()).is_err() {
        return Err(Reply::err(format!(
            "Invalid JSONPath '{}' in SCORE_FIELD",
            ix.score_field
        )));
    }
    add_fields(&mut ix, &a[i..], new)?;
    Ok(ix)
}

fn unsupported(w: &[u8]) -> Reply {
    let w = String::from_utf8_lossy(&w[..w.len().min(64)]).to_uppercase();
    Reply::err(format!("{w} is not supported by this server"))
}

/// Terms are stemmed as English ones.
fn english(l: &[u8]) -> Result<(), Reply> {
    match eq(l, "english") {
        true => Ok(()),
        false => Err(Reply::err(
            "Languages other than english are not supported by this server",
        )),
    }
}

/// The time of a query from the argument of TIMEOUT: milliseconds, and 0 is as long as there may be.
fn query_time(ms: &[u8]) -> Result<std::time::Duration, Reply> {
    Ok(match cmd::count(ms)? {
        0 => QUERY_TIME,
        ms => QUERY_TIME.min(std::time::Duration::from_millis(ms as u64)),
    })
}

fn text_fields(ix: &Index) -> usize {
    let text = |f: &&Field| matches!(f.kind, Kind::Text { .. });
    ix.fields.iter().filter(text).count()
}

/// Whether the arguments of a definition can be kept as they are: it is stored as JSON, and other versions read it.
fn storable(a: &[Bytes]) -> Result<(), Reply> {
    match a.iter().all(|x| std::str::from_utf8(x).is_ok()) {
        true => Ok(()),
        false => Err(Reply::err("The definition of an index must be valid UTF-8")),
    }
}

/// `new`: see [`parse_create`].
fn add_fields(ix: &mut Index, a: &[Bytes], new: bool) -> Result<(), Reply> {
    let s = |b: &[u8]| String::from_utf8_lossy(b).to_string();
    let mut i = 0;
    while i < a.len() {
        let path = s(&a[i]);
        i += 1;
        let mut name = path.clone();
        if a.get(i).is_some_and(|w| eq(w, "as")) {
            name = a
                .get(i + 1)
                .map(|b| s(b))
                .ok_or_else(|| Reply::err("Missing argument for AS"))?;
            i += 2;
        }
        if new && ix.json && Path::parse(path.as_bytes()).is_err() {
            return Err(Reply::err(format!(
                "Invalid JSONPath '{path}' in attribute '{name}' in index '{}'",
                ix.name
            )));
        }
        let Some(t) = a.get(i) else {
            return Err(Reply::err(format!("Field `{name}` does not have a type")));
        };
        i += 1;
        let mut kind = if eq(t, "text") {
            Kind::Text {
                weight: 1.0,
                nostem: false,
            }
        } else if eq(t, "tag") {
            Kind::Tag { sep: None, case: false }
        } else if eq(t, "numeric") {
            Kind::Numeric
        } else if eq(t, "geo") {
            Kind::Geo
        } else {
            return Err(Reply::err(format!("Invalid field type for field `{name}`")));
        };
        let (mut sortable, mut unf, mut noindex) = (false, false, false);
        while let Some(o) = a.get(i) {
            let of_text = matches!(kind, Kind::Text { .. }) && eq(o, "phonetic");
            if new && (of_text || eq(o, "indexempty") || eq(o, "indexmissing")) {
                return Err(unsupported(o));
            }
            match &mut kind {
                Kind::Text { weight, .. } if eq(o, "weight") => {
                    *weight = a.get(i + 1).and_then(|b| crate::num::parse_f64(b)).ok_or_else(|| {
                        Reply::err("Bad arguments for WEIGHT: Could not convert argument to expected type")
                    })?;
                    if new && !(weight.is_finite() && *weight >= 0.0) {
                        return Err(Reply::err("Bad arguments for WEIGHT: it must be a number not below 0"));
                    }
                    i += 2;
                    continue;
                }
                Kind::Text { nostem, .. } if eq(o, "nostem") => *nostem = true,
                Kind::Text { .. } if eq(o, "phonetic") => {
                    i += 2;
                    continue;
                }
                Kind::Tag { sep, .. } if eq(o, "separator") => {
                    let v = a
                        .get(i + 1)
                        .ok_or_else(|| Reply::err("Missing argument for SEPARATOR"))?;
                    if v.len() != 1 {
                        return Err(Reply::err("Tag separator must be a single character"));
                    }
                    *sep = Some(v[0]);
                    i += 2;
                    continue;
                }
                Kind::Tag { case, .. } if eq(o, "casesensitive") => *case = true,
                _ if eq(o, "sortable") => sortable = true,
                _ if eq(o, "unf") && sortable => unf = true,
                _ if eq(o, "noindex") => noindex = true,
                _ if eq(o, "withsuffixtrie") || eq(o, "indexempty") || eq(o, "indexmissing") => {}
                _ => break,
            }
            i += 1;
        }
        if ix.fields.len() >= MAX_FIELDS {
            return Err(too_many_fields());
        }
        if matches!(kind, Kind::Numeric | Kind::Geo) && sortable {
            unf = true;
        }
        if ix.fields.iter().any(|f| f.name == name) {
            return Err(Reply::err(format!("Duplicate field in schema - {name}")));
        }
        // (an index of an earlier version may have more of them: those past the last bit share it, as they did there)
        let bit = match kind {
            Kind::Text { .. } => 1u128 << text_fields(ix).min(MAX_TEXT_FIELDS - 1),
            _ => 0,
        };
        ix.fields.push(Field {
            path,
            name,
            kind,
            sortable,
            unf,
            noindex,
            bit,
        });
    }
    Ok(())
}

// ---- documents ----

struct TermEnt {
    freq: u32,
    /// The fields it is in (see [`Field::bit`]), in two halves: one number of this size would leave a hole of eight bytes
    /// in each term.
    mask: [u64; 2],
    pos: Vec<u32>,
}

fn halves(m: u128) -> [u64; 2] {
    [m as u64, (m >> 64) as u64]
}

struct Doc {
    key: Bytes,
    id: u64,
    score: f64,
    max_freq: u32,
    terms: Words<String, TermEnt>,
    /// Per field of the schema: tag values, numbers, the value as text (for sorting, RETURN, LOAD).
    tags: Vec<Vec<String>>,
    nums: Vec<Vec<f64>>,
    text: Vec<Option<String>>,
    /// What FT.SEARCH returns by default: the hash fields, or `$` and the document.
    content: Vec<(Bytes, Bytes)>,
}

impl Doc {
    fn places(&self) -> usize {
        self.terms.values().map(|t| t.pos.len()).sum()
    }

    /// The value of a field as RETURN and LOAD give it: that of a hash byte for byte.
    fn shown(&self, ix: &Index, fi: usize) -> Option<Bytes> {
        let t = self.text[fi].as_ref()?;
        // (only what was no text is not in it as it was)
        let path = ix.fields[fi].path.as_bytes();
        let raw = (!ix.json && t.contains(char::REPLACEMENT_CHARACTER))
            .then(|| self.content.iter().find(|(k, _)| k == path))
            .flatten();
        Some(raw.map_or_else(|| t.clone().into_bytes(), |(_, v)| v.clone()))
    }
}

fn is_sep(c: u8) -> bool {
    b" \t,./(){}[]:;~!@#$%^&*-=+|'`\"<>?".contains(&c)
}

/// The tokens of a text, as RediSearch's simple tokenizer gives them: lower case, without stopwords.
fn tokenize(s: &str, stop: &HashSet<String>) -> Vec<String> {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut cur: Vec<u8> = Vec::new();
    let mut escaped = false;
    let flush = |cur: &mut Vec<u8>, out: &mut Vec<String>| {
        if cur.is_empty() {
            return;
        }
        let t = String::from_utf8_lossy(cur).to_lowercase();
        cur.clear();
        if !stop.contains(&t) {
            out.push(t);
        }
    };
    for &c in b {
        if escaped {
            cur.push(c);
            escaped = false;
            continue;
        }
        if c == b'\\' {
            escaped = true;
            continue;
        }
        if is_sep(c) {
            flush(&mut cur, &mut out);
            continue;
        }
        // (blanks and control characters are dropped from a token)
        if c < 0x20 || c == 0x7f {
            continue;
        }
        cur.push(c);
    }
    flush(&mut cur, &mut out);
    out
}

fn stem_of(t: &str) -> Option<String> {
    if t.chars().count() < MIN_STEM_LEN {
        return None;
    }
    let s = crate::snowball::stem(t);
    (s != t).then_some(s)
}

fn fmt_num(x: f64) -> String {
    crate::num::fmt_f64(x)
}

/// The values of a path in a document that is indexed: those of one that takes too much are not, and the command that
/// wrote the document is none the worse for it.
fn found(p: &Path, root: &J) -> Vec<Vec<json::Step>> {
    let mut paths = p.find(root);
    json::too_many();
    // (a value named twice says no more than once)
    let mut seen = HashSet::new();
    let once: Vec<bool> = paths.iter().map(|q| seen.insert(q)).collect();
    let mut once = once.into_iter();
    paths.retain(|_| once.next().unwrap_or(true));
    paths
}

/// What all fields read of one document together: a schema may name one value a thousand times. The values of what is
/// past it are not indexed.
fn room_of(v: &Value) -> usize {
    let size = match v {
        Value::Json(root) => root.held(),
        Value::Hash(h) => h.bytes(),
        _ => 0,
    };
    (8 * size + (1 << 20)).min(super::max_reply())
}

/// The values of a field in a JSON document, none when they take more than `room`: a path may name one value again and
/// again (`$['a','a','a']`), and values that are in one another.
fn json_values<'a>(f: &Field, root: &'a J, room: &mut usize) -> Vec<&'a J> {
    let Ok(p) = Path::parse(f.path.as_bytes()) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for q in found(&p, root) {
        let v = json::at(root, &q);
        match room.checked_sub(32 + v.map_or(0, J::held)) {
            Some(left) => *room = left,
            None => {
                *room = 0;
                return Vec::new();
            }
        }
        out.extend(v);
    }
    out
}

/// The value of a field of a hash, if there is `room` for it.
fn hash_value<'a>(h: &'a crate::types::Hash, f: &Field, room: &mut usize) -> Option<&'a Bytes> {
    // (all fields together read little of those)
    const SHORT: usize = 1 << 10;
    let x = h.map().get(f.path.as_bytes())?;
    if x.len() > SHORT {
        *room = room.checked_sub(x.len()).unwrap_or(0);
        if *room == 0 {
            return None;
        }
    }
    Some(x)
}

/// A value as RETURN and LOAD show it: a string as it is, any other as JSON.
fn shown(v: &J) -> String {
    match v {
        J::Str(s) => s.clone(),
        x => x.to_text(),
    }
}

/// The values of a field in a document as texts, and what RETURN shows of them.
fn field_values(ix: &Index, f: &Field, v: &Value, room: &mut usize) -> (Vec<String>, String) {
    match v {
        Value::Hash(h) if !ix.json => {
            let x = hash_value(h, f, room).map(|x| String::from_utf8_lossy(x).to_string());
            (x.iter().cloned().collect(), x.unwrap_or_default())
        }
        Value::Json(root) if ix.json => {
            let vals = json_values(f, root, room);
            let mut out = Vec::new();
            for v in &vals {
                match v {
                    J::Arr(a) => out.extend(a.iter().filter(|x| !matches!(x, J::Null)).map(shown)),
                    J::Null => {}
                    x => out.push(shown(x)),
                }
            }
            let first = match out.is_empty() {
                true => String::new(),
                false => vals.first().map_or(String::new(), |v| shown(v)),
            };
            (out, first)
        }
        _ => Default::default(),
    }
}

/// The point a text names, `lon,lat`.
fn point(s: &str) -> Option<[f64; 2]> {
    let mut it = s.split(',').map(|x| x.trim().parse::<f64>());
    match (it.next(), it.next()) {
        (Some(Ok(lon)), Some(Ok(lat))) => Some([lon, lat]),
        _ => None,
    }
}

/// Whether [`build_doc`] makes a document of it, without that: only numbers and points that are none stand in the way.
fn makes_doc(ix: &Index, v: &Value) -> bool {
    if !matches!((v, ix.json), (Value::Hash(_), false) | (Value::Json(_), true)) {
        return false;
    }
    let strict = |f: &Field| matches!(f.kind, Kind::Numeric | Kind::Geo) && !f.noindex;
    let Some(last) = ix.fields.iter().rposition(strict) else {
        return true;
    };
    json::work_anew();
    let mut room = room_of(v);
    for f in &ix.fields[..=last] {
        let fine = |s: &str| match f.kind {
            Kind::Numeric => crate::num::parse_f64(s.as_bytes()).is_some(),
            _ => point(s).is_some(),
        };
        if strict(f) {
            if !field_values(ix, f, v, &mut room).0.iter().all(|s| fine(s)) {
                return false;
            }
            continue;
        }
        // (what it takes of the room is missing for those after it)
        match v {
            Value::Hash(h) => drop(hash_value(h, f, &mut room)),
            Value::Json(root) => drop(json_values(f, root, &mut room)),
            _ => {}
        }
    }
    true
}

fn build_doc(ix: &Index, key: &[u8], v: &Value, id: u64) -> Option<Doc> {
    #[cfg(test)]
    tests::BUILT.set(tests::BUILT.get() + 1);
    let mut d = Doc {
        key: key.to_vec(),
        id,
        score: ix.score,
        max_freq: 0,
        terms: Words::default(),
        tags: vec![Vec::new(); ix.fields.len()],
        nums: vec![Vec::new(); ix.fields.len()],
        text: vec![None; ix.fields.len()],
        content: Vec::new(),
    };
    match v {
        Value::Hash(h) if !ix.json => {
            d.content = h.map().iter().map(|(k, x)| (k.clone(), x.clone())).collect();
            if let Some(s) = h
                .map()
                .get(ix.score_field.as_bytes())
                .and_then(|x| crate::num::parse_f64(x))
            {
                d.score = s;
            }
        }
        Value::Json(j) if ix.json => {
            d.content = vec![(b"$".to_vec(), j.to_text().into_bytes())];
            if let Some(p) = Some(&ix.score_field).filter(|p| !p.is_empty()) {
                json::work_anew();
                let p = Path::parse(p.as_bytes()).ok();
                let first = p.and_then(|p| found(&p, j).into_iter().next());
                match first.and_then(|q| json::at(j, &q)) {
                    Some(J::Int(x)) => d.score = *x as f64,
                    Some(J::UInt(x)) => d.score = *x as f64,
                    Some(J::Float(x)) => d.score = *x,
                    _ => {}
                }
            }
        }
        _ => return None,
    }
    let mut pos = 0u32;
    json::work_anew();
    let mut room = room_of(v);
    for (fi, f) in ix.fields.iter().enumerate() {
        let (vals, first) = field_values(ix, f, v, &mut room);
        if vals.is_empty() {
            continue;
        }
        d.text[fi] = Some(first);
        if f.noindex {
            continue;
        }
        match &f.kind {
            Kind::Text { weight, nostem } => {
                let w = *weight as f32;
                for (i, s) in vals.iter().enumerate() {
                    // (100 places between the values of an array, as in RediSearch)
                    pos = pos.saturating_add(if i > 0 { 100 } else { 0 });
                    for t in tokenize(s, &ix.stopwords) {
                        pos += 1;
                        let add = |t: &str, score: f32, d: &mut Doc| {
                            let e = d.terms.entry(t.to_string()).or_insert(TermEnt {
                                freq: 0,
                                mask: [0; 2],
                                pos: Vec::new(),
                            });
                            for (m, b) in e.mask.iter_mut().zip(halves(f.bit)) {
                                *m |= b;
                            }
                            e.freq = e.freq.saturating_add((score as u32).max(1));
                            e.pos.push(pos);
                            d.max_freq = d.max_freq.max(e.freq);
                        };
                        add(&t, w, &mut d);
                        if !nostem {
                            if let Some(st) = stem_of(&t) {
                                add(&format!("+{st}"), w * 0.2, &mut d);
                            }
                        }
                    }
                }
            }
            Kind::Tag { sep, case } => {
                // (a document may have a hundred thousand of them)
                let mut seen: WordSet<String> = WordSet::default();
                for s in &vals {
                    let parts: Vec<&str> = match sep.or((!ix.json).then_some(b',')) {
                        None => vec![s.as_str()],
                        Some(sep) => s.split(sep as char).collect(),
                    };
                    for p in parts {
                        let p = p.trim();
                        if p.is_empty() {
                            continue;
                        }
                        let p = if *case { p.to_string() } else { p.to_lowercase() };
                        if !seen.contains(&p) {
                            seen.insert(p.clone());
                            d.tags[fi].push(p);
                        }
                    }
                }
            }
            Kind::Numeric => {
                for s in &vals {
                    // (a value that is not a number: the document is not indexed)
                    d.nums[fi].push(crate::num::parse_f64(s.as_bytes())?);
                }
            }
            Kind::Geo => {
                for s in &vals {
                    d.nums[fi].extend(point(s)?);
                }
            }
        }
    }
    Some(d)
}

/// Brings what is built of an index up to date with the keys as they are (they are locked by the caller), and leaves it
/// in its place. False: the time is up, and the next call goes on from there. An error when what is built for all indexes
/// takes more than the server has for it.
fn update(c: &mut Ctx, ix: &Index, ft: &mut Ft, until: &Until) -> Result<bool, Reply> {
    use std::sync::atomic::Ordering::Relaxed;
    let most = if c.loading { usize::MAX } else { super::max_index() };
    let now = c.now;
    let kv = c.kv;
    // (out of its place while it changes: a command that is ended here leaves no cache that is half up to date, but none)
    let had = ft.cache.remove(&ix.name);
    let mut others: usize = ft.cache.values().map(|c| c.mem).sum();
    kv.ft_mem.store(ft.mem(), Relaxed);
    let building = ft.building.as_ref();
    let (ids, next, caches, recent) = (&mut ft.ids, &mut ft.next, &mut ft.cache, &ft.recent);
    let mine = |k: &[u8]| ix.takes(k);
    let mut fits = |cache: &Cache| {
        if cache.mem.saturating_add(others) > most && others > 0 {
            // (what was built for the other indexes can be built again; the one that is being built would never be done)
            caches.retain(|n, _| building == Some(n));
            others = 0;
        }
        cache.mem <= most
    };
    // (a look at the clock with every document: one may be long)
    let goes_on = || c.loading || until.step(4096).is_ok();
    let mut cache = had.unwrap_or_default();
    let (mut whole, mut done) = (true, true);
    if cache.todo.is_none() {
        let mut todo = Vec::new();
        for sh in c.lk.shards() {
            for e in sh.all() {
                if !e.expired(now) && mine(&e.key) {
                    todo.push((doc_id(ids, next, &e.key), e.key.clone()));
                }
            }
        }
        todo.sort_unstable_by_key(|(id, _)| std::cmp::Reverse(*id));
        cache.mem += todo.iter().map(|(_, k)| todo_mem(k)).sum::<usize>();
        cache.todo = Some(todo);
        cache.seen = recent.last();
    }
    loop {
        while let Some((id, k)) = cache.todo.as_mut().and_then(Vec::pop) {
            cache.mem = cache.mem.saturating_sub(todo_mem(&k));
            // (one that was written since has a new id, and is with those. One that has none was written and is gone)
            if ids.get(&k).is_none_or(|i| i == id) {
                let h = kv.db.hash(&k);
                let e = c.lk.shard(h).get(h, &k).filter(|e| !e.expired(now) && mine(&e.key));
                cache.set(ix, &k, e, false, || doc_id(ids, next, &k));
                whole = fits(&cache);
            }
            if !whole {
                break;
            }
            done = goes_on();
            if !done {
                break;
            }
        }
        if !whole || !done || cache.dirty.is_empty() && recent.last() <= cache.seen {
            break;
        }
        // (the keys written since the last query, or since this one began with them: they are put in order once,
        // however many parts it takes)
        let mut todo: Vec<(u64, Bytes)> = std::mem::take(&mut cache.dirty)
            .into_iter()
            .map(|k| (ids.get(&k).unwrap_or(0), k))
            .collect();
        let new = recent
            .after(cache.seen)
            .filter(|(id, k)| mine(k) && ids.get(k).is_none_or(|i| i == *id));
        todo.extend(new.cloned());
        cache.seen = recent.last();
        todo.sort_unstable_by_key(|(id, _)| std::cmp::Reverse(*id));
        cache.mem += todo.iter().map(|(_, k)| todo_mem(k)).sum::<usize>();
        cache.todo = Some(todo);
    }
    // (keys whose time passed)
    while whole && done {
        match cache.volatile.first().cloned() {
            Some((exp, k)) if exp <= now => cache.set(ix, &k, None, false, || 0),
            _ => break,
        }
        done = goes_on();
    }
    if whole && done {
        let pending: Vec<Bytes> = c.pending().iter().filter(|k| mine(k)).cloned().collect();
        // (what this very transaction wrote: all of it, or the query is not run)
        for k in &pending {
            if !whole || !done {
                break;
            }
            let h = kv.db.hash(k);
            let e = c.lk.shard(h).get(h, k).filter(|e| !e.expired(now) && mine(&e.key));
            cache.set(ix, k, e, true, || doc_id(ids, next, k));
            whole = fits(&cache);
            done = goes_on();
            if !done {
                // (some of them are as they are now, and not as they will be when their versions change)
                cache.dirty.extend(pending.iter().cloned());
            }
        }
    }
    if !(whole && fits(&cache)) {
        // (some of its documents are missing now)
        drop(cache);
        kv.ft_mem.store(ft.mem(), Relaxed);
        return Err(Reply::err(format!(
            "OOM the documents of the index take more than {}MB",
            most >> 20
        )));
    }
    cache.built |= done;
    ft.cache.insert(ix.name.clone(), cache);
    kv.ft_mem.store(ft.mem(), Relaxed);
    ft.tell_ids(kv);
    Ok(done)
}

/// The documents of the index now, in the order of their ids, and the counts to score with: see [`update`].
///
/// `ix` is of the indexes as they are with the locks that `c` has.
fn with_docs<T>(c: &mut Ctx, ix: &Index, f: impl FnOnce(&BTreeMap<u64, Arc<Doc>>, &Stats) -> T) -> Result<T, Reply> {
    let kv = c.kv;
    let mut g = kv.ft.lock().unwrap_or_else(|p| p.into_inner());
    let ft = &mut *g;
    // (all the keys are locked: the commands of one transaction or script have one time together to build indexes)
    let begins = !ft.cache.get(&ix.name).is_some_and(|c| c.built);
    if begins && c.ft_left.is_zero() {
        return Err(timeout());
    }
    let t0 = std::time::Instant::now();
    let until = if begins { Until::after(c.ft_left) } else { Until::new() };
    let done = update(c, ix, ft, &until);
    if begins {
        c.ft_left = c.ft_left.saturating_sub(t0.elapsed());
    }
    let done = done?;
    let r = match ft.cache.get(&ix.name) {
        Some(cache) if done => Ok(f(&cache.by_id, &cache.st)),
        // (the next command goes on with it, if there is room to keep it)
        _ => Err(timeout()),
    };
    // (there is no room to keep it: a query must not make writes fail, or push keys out)
    if kv.over_limit() {
        drop(ft.drop_kept(kv));
        if !done {
            c.ft_left = std::time::Duration::ZERO;
            return Err(crate::oom());
        }
    }
    r
}

/// Those that wait to build an index, in the order they came: a client that asks for a small one again and again would
/// keep a long one from its turn.
#[derive(Default)]
struct Line {
    next: u64,
    waiting: std::collections::VecDeque<(u64, String)>,
    /// Commands that use [`Ft::building`].
    users: usize,
    /// Counts what is done meanwhile: whoever waits sees that it goes on.
    moved: u64,
}

/// A place in the [`Line`] of a command that needs an index that is not there, then its turn: what is built stays until
/// all have run that came for it ([`Ft::building`]).
pub(crate) struct Turn<'a> {
    kv: &'a crate::Kv,
    place: u64,
    mine: bool,
}

impl<'a> Turn<'a> {
    fn wait(kv: &'a crate::Kv, ft: &mut Ft, name: &str) -> Turn<'a> {
        let place = ft.line.next;
        ft.line.waiting.push_back((place, name.to_string()));
        ft.line.next += 1;
        Turn { kv, place, mine: false }
    }

    /// Whether it is its turn now: to build the index `name`, or to use it if it is `ready`.
    fn come(&mut self, ft: &mut Ft, name: &str, ready: bool) -> bool {
        if self.mine {
            return true;
        }
        let first = match &ft.building {
            // (whoever waits for another one is not passed)
            Some(b) => {
                let before = ft.line.waiting.iter().take_while(|w| w.0 != self.place);
                ready && b == name && before.into_iter().all(|w| w.1 == name)
            }
            None => ft.line.waiting.front().is_some_and(|w| w.0 == self.place),
        };
        if !first {
            return false;
        }
        if ft.building.is_none() {
            ft.building = Some(name.to_string());
            self.kv.ft_mem.store(ft.mem(), std::sync::atomic::Ordering::Relaxed);
        }
        ft.line.waiting.retain(|w| w.0 != self.place);
        ft.line.users += 1;
        ft.line.moved += 1;
        self.mine = true;
        true
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut ft = self.kv.ft.lock().unwrap_or_else(|p| p.into_inner());
        if !self.mine {
            ft.line.waiting.retain(|w| w.0 != self.place);
            return;
        }
        ft.line.moved += 1;
        ft.line.users -= 1;
        if ft.line.users > 0 {
            return;
        }
        ft.building = None;
        self.kv.ft_mem.store(ft.mem(), std::sync::atomic::Ordering::Relaxed);
        // (it is kept where there is room)
        let old = self.kv.over_limit().then(|| ft.drop_kept(self.kv));
        drop(ft);
        drop(old);
    }
}

pub(crate) type Built<'a> = Option<Turn<'a>>;

/// The index that the command `a` reads.
fn read_by(a: &[Bytes]) -> Option<String> {
    let reads = ["ft.search", "ft.aggregate", "ft.info", "ft.tagvals"];
    let name = a.get(1).filter(|_| reads.iter().any(|r| eq(&a[0], r)))?;
    Some(String::from_utf8_lossy(name).to_string())
}

/// Whether the command `a` finds its index built ([`ahead`] did that, but others may have dropped it since).
pub(crate) fn is_built(kv: &crate::Kv, a: &[Bytes]) -> bool {
    let Some(name) = read_by(a) else { return true };
    let ft = kv.ft.lock().unwrap_or_else(|p| p.into_inner());
    !ft.idx.contains_key(&name) || ft.cache.get(&name).is_some_and(|c| c.built)
}

/// Before a command that reads an index, with nothing locked: builds what is missing of it part by part, so that the
/// other commands go on meanwhile. (Within a transaction or a script the command does it itself, and has a limit of time.)
pub(crate) fn ahead<'a>(kv: &'a crate::Kv, a: &[Bytes]) -> Result<Built<'a>, Reply> {
    use std::sync::atomic::Ordering::Relaxed;
    use std::time::{Duration, Instant};
    const PART: Duration = Duration::from_millis(50);
    // (fewer changes than this are no work)
    const FEW: usize = 256;
    enum Now {
        Done,
        Work,
        /// and what is [`Line::moved`]
        Wait(u64),
    }
    let Some(name) = read_by(a) else { return Ok(None) };
    // (one after the other: two that do not fit together would each begin anew when the other has gone on)
    let mut built: Built = None;
    // (what is waited for is progress, however long the whole takes)
    let mut moved = (0, Instant::now());
    let mut spent = Duration::ZERO;
    loop {
        let now = {
            let mut ft = kv.ft.lock().unwrap_or_else(|p| p.into_inner());
            let ft = &mut *ft;
            let cache = ft.cache.get(&name);
            // (what is there needs only its changes)
            let known = cache.is_some_and(|c| c.built);
            // (the time of a part may end with its last document: the next one sees that there is nothing left)
            let recent = &ft.recent;
            let no_work = |c: &Cache| {
                c.todo.as_ref().is_some_and(Vec::is_empty) && c.dirty.len() + recent.after(c.seen).len() < FEW
            };
            let ready = known && cache.is_some_and(no_work);
            if !ft.idx.contains_key(&name) || ready && ft.building.as_ref() != Some(&name) {
                Now::Done
            } else if known && !ready {
                Now::Work
            } else if built
                .get_or_insert_with(|| Turn::wait(kv, ft, &name))
                .come(ft, &name, ready)
            {
                if ready {
                    Now::Done
                } else {
                    Now::Work
                }
            } else {
                Now::Wait(ft.line.moved)
            }
        };
        if crate::time_is_up() || kv.stop.load(Relaxed) {
            return Err(timeout());
        }
        match now {
            Now::Done => return Ok(built.filter(|t| t.mine)),
            Now::Work => {}
            Now::Wait(n) => {
                if n != moved.0 {
                    moved = (n, Instant::now());
                }
                // (a query has that much time itself)
                if moved.1.elapsed() > 2 * QUERY_TIME {
                    return Err(timeout());
                }
                std::thread::sleep(PART / 10);
                continue;
            }
        }
        let mine = built.as_ref().is_some_and(|t| t.mine);
        let mut old = Vec::new();
        let mut c = Ctx::new(kv, kv.db.lock_all(), crate::now_ms());
        let done = crate::refuse::run(|| {
            let mut ft = kv.ft.lock().unwrap_or_else(|p| p.into_inner());
            // (as it is now that nothing changes: it may have been made anew since the last part)
            let Some(ix) = ft.idx.get(&name).cloned() else {
                return Ok(true);
            };
            let t0 = Instant::now();
            let done = update(&mut c, &ix, &mut ft, &Until::after(PART))?;
            ft.line.moved += 1;
            spent += t0.elapsed();
            // (one that is not kept is built for each query anew: that has a limit of time. The others go before it)
            let bytes = ft.cache.get(&name).map_or(0, |c| c.mem);
            if !done && mine && spent > QUERY_TIME && kv.over_limit_with(bytes) {
                old = ft.drop_kept(kv);
                if kv.over_limit_with(bytes) {
                    return Err(crate::oom());
                }
            }
            Ok(done)
        })??;
        drop(c);
        drop(old);
        if done {
            // (what changed since is little, and the command does it: while others write without a pause something always has)
            return Ok(built.filter(|t| t.mine));
        }
        // (those that wait for a lock get it)
        std::thread::sleep(PART / 10);
    }
}

fn timeout() -> Reply {
    Reply::err("Timeout limit was reached")
}

// ---- queries ----

#[derive(Clone, Debug)]
enum Node {
    /// Any of these terms of the index ([`resolve`]).
    Terms {
        /// (one that several words of the query found is there once)
        list: Vec<Arc<str>>,
        mask: u128,
    },
    Token {
        t: String,
        mask: u128,
        verbatim: bool,
    },
    Phrase {
        kids: Vec<Node>,
        exact: bool,
    },
    Union(Vec<Node>),
    Not(Box<Node>),
    Opt(Box<Node>),
    Affix {
        s: String,
        prefix: bool,
        suffix: bool,
        mask: u128,
    },
    Fuzzy {
        t: String,
        d: usize,
        mask: u128,
    },
    Tag {
        field: usize,
        vals: Vec<(String, Like)>,
    },
    Num {
        field: usize,
        lo: f64,
        lo_ex: bool,
        hi: f64,
        hi_ex: bool,
    },
    Geo {
        field: usize,
        lon: f64,
        lat: f64,
        r: f64,
    },
    All,
}

impl Node {
    fn set_mask(&mut self, m: u128) {
        match self {
            Node::Token { mask, .. }
            | Node::Affix { mask, .. }
            | Node::Fuzzy { mask, .. }
            | Node::Terms { mask, .. } => *mask &= m,
            Node::Phrase { kids, .. } | Node::Union(kids) => kids.iter_mut().for_each(|k| k.set_mask(m)),
            Node::Not(k) | Node::Opt(k) => k.set_mask(m),
            _ => {}
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Term(String),
    Num(String),
    Prefix(String),
    Suffix(String),
    Contains(String),
    Mod(String),
    /// The value of a parameter, and its words where text is looked for.
    Param(String, Vec<String>),
    /// A stopword (kept for tags).
    Stop(String),
    Quote,
    Or,
    Lp,
    Rp,
    Lb,
    Rb,
    Lsqb,
    Rsqb,
    Colon,
    Minus,
    Tilde,
    Star,
    Percent,
}

/// The tokens of a query, in small letters, and by their places those that were written otherwise: a TAG field may be
/// CASESENSITIVE.
fn lex(q: &str, stop: &HashSet<String>, params: &Params) -> Result<(Vec<Tok>, HashMap<usize, String>), Reply> {
    const MAX: usize = 16 << 20;
    let mut told = 0;
    let b = q.as_bytes();
    let mut out = Vec::new();
    let mut written = HashMap::new();
    let mut i = 0;
    let is_term = |c: u8| c >= 0x80 || c == b'_' || !(c.is_ascii_punctuation() || c.is_ascii_control() || c == b' ');
    let word = |i: &mut usize| -> String {
        let mut w = Vec::new();
        while *i < b.len() {
            let c = b[*i];
            if c == b'\\' && *i + 1 < b.len() && (b[*i + 1].is_ascii_punctuation() || b[*i + 1] == b' ') {
                w.push(b[*i + 1]);
                *i += 2;
                continue;
            }
            if !is_term(c) {
                break;
            }
            w.push(c);
            *i += 1;
        }
        String::from_utf8_lossy(&w).into_owned()
    };
    while i < b.len() {
        if out.len() > MAX_TOKENS {
            return Err(Reply::err("The query is too complex"));
        }
        let c = b[i];
        let anywhere = c == b'*' && b.get(i + 1) == Some(&b'$');
        if c == b'$' || anywhere {
            let from = i + 1 + usize::from(anywhere);
            if let Some((n, v)) = q.get(from..).and_then(|r| params.at(r)) {
                i = from + n;
                told += v.len();
                if told > MAX {
                    return Err(Reply::err("The query with its parameters is too long"));
                }
                let more = b.get(i) == Some(&b'*');
                i += usize::from(more);
                if more || anywhere {
                    written.insert(out.len(), v.to_string());
                }
                out.push(match (anywhere, more) {
                    (true, true) => Tok::Contains(v.to_lowercase()),
                    (true, false) => Tok::Suffix(v.to_lowercase()),
                    (false, true) => Tok::Prefix(v.to_lowercase()),
                    (false, false) => {
                        let words = v.split(|c: char| c.is_ascii() && !is_term(c as u8));
                        let words = words.filter(|w| !w.is_empty()).map(str::to_lowercase);
                        Tok::Param(v.to_string(), words.filter(|w| !stop.contains(w)).collect())
                    }
                });
                continue;
            }
        }
        // (a number: an optional minus, digits, a fraction, an exponent)
        let num_end = {
            let mut j = i;
            if j < b.len() && b[j] == b'-' {
                j += 1;
            }
            let d0 = j;
            while j < b.len() && b[j].is_ascii_digit() {
                j += 1;
            }
            if j > d0 {
                if j + 1 < b.len() && b[j] == b'.' && b[j + 1].is_ascii_digit() {
                    j += 1;
                    while j < b.len() && b[j].is_ascii_digit() {
                        j += 1;
                    }
                }
                if j + 1 < b.len() && (b[j] == b'e' || b[j] == b'E') {
                    let mut k = j + 1;
                    if b[k] == b'-' {
                        k += 1;
                    }
                    if k < b.len() && b[k].is_ascii_digit() {
                        while k < b.len() && b[k].is_ascii_digit() {
                            k += 1;
                        }
                        j = k;
                    }
                }
                // (digits followed by letters are a term)
                if j < b.len() && is_term(b[j]) && b[j] != b'.' {
                    None
                } else {
                    Some(j)
                }
            } else {
                None
            }
        };
        if let Some(j) = num_end {
            let s = q[i..j].to_string();
            i = j;
            if i < b.len() && b[i] == b'*' {
                i += 1;
                out.push(Tok::Prefix(s));
            } else {
                out.push(Tok::Num(s));
            }
            continue;
        }
        let rest = &q[i..];
        if (rest.starts_with("+inf") || rest.starts_with("-inf")) && !rest[4..].bytes().next().is_some_and(is_term) {
            out.push(Tok::Num(rest[..4].to_string()));
            i += 4;
            continue;
        }
        match c {
            b'"' => out.push(Tok::Quote),
            b'|' => out.push(Tok::Or),
            b'(' => out.push(Tok::Lp),
            b')' => out.push(Tok::Rp),
            b'{' => out.push(Tok::Lb),
            b'}' => out.push(Tok::Rb),
            b'[' => out.push(Tok::Lsqb),
            b']' => out.push(Tok::Rsqb),
            b':' => out.push(Tok::Colon),
            b'-' => out.push(Tok::Minus),
            b'~' => out.push(Tok::Tilde),
            b'%' => out.push(Tok::Percent),
            b'@' => {
                i += 1;
                let mut j = i;
                let mut w = Vec::new();
                while j < b.len() {
                    if b[j] == b'\\' && j + 1 < b.len() {
                        w.push(b[j + 1]);
                        j += 2;
                        continue;
                    }
                    if !is_term(b[j]) {
                        break;
                    }
                    w.push(b[j]);
                    j += 1;
                }
                if w.is_empty() {
                    return Err(Reply::err(format!(
                        "Syntax error at offset {} near {}",
                        i - 1,
                        &q[i - 1..]
                    )));
                }
                out.push(Tok::Mod(String::from_utf8_lossy(&w).to_string()));
                i = j;
                continue;
            }
            b'*' => {
                i += 1;
                if i < b.len() && (is_term(b[i]) || b[i] == b'\\') {
                    let w = word(&mut i);
                    written.insert(out.len(), w.clone());
                    let w = w.to_lowercase();
                    if i < b.len() && b[i] == b'*' {
                        i += 1;
                        out.push(Tok::Contains(w));
                    } else {
                        out.push(Tok::Suffix(w));
                    }
                } else {
                    out.push(Tok::Star);
                }
                continue;
            }
            c if is_term(c) || c == b'\\' => {
                let w = word(&mut i);
                if w.is_empty() {
                    i += 1;
                    continue;
                }
                let low = w.to_lowercase();
                if low != w {
                    written.insert(out.len(), w);
                }
                let w = low;
                if i < b.len() && b[i] == b'*' {
                    i += 1;
                    out.push(Tok::Prefix(w));
                } else if stop.contains(&w) {
                    out.push(Tok::Stop(w));
                } else {
                    out.push(Tok::Term(w));
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    Ok((out, written))
}

struct Parser<'a> {
    t: Vec<Tok>,
    written: HashMap<usize, String>,
    i: usize,
    ix: &'a Index,
    /// how deep the nodes are nested here: reading, evaluating and dropping them recurse
    depth: usize,
}

const MAX_QUERY_DEPTH: usize = 128;

const ALL_FIELDS: u128 = u128::MAX;

impl Parser<'_> {
    fn peek(&self) -> Option<&Tok> {
        self.t.get(self.i)
    }

    fn err(&self) -> Reply {
        Reply::err(format!(
            "Syntax error at offset {} near {}",
            self.i,
            self.t.get(self.i).map(|t| format!("{t:?}")).unwrap_or_default()
        ))
    }

    fn field(&self, name: &str) -> Option<usize> {
        self.ix.fields.iter().position(|f| f.name == name)
    }

    fn mask_of(&self, names: &[String]) -> u128 {
        fields_mask(self.ix, names)
    }

    fn starts_expr(&self) -> bool {
        matches!(
            self.peek(),
            Some(
                Tok::Term(_)
                    | Tok::Num(_)
                    | Tok::Param(..)
                    | Tok::Prefix(_)
                    | Tok::Suffix(_)
                    | Tok::Contains(_)
                    | Tok::Mod(_)
                    | Tok::Stop(_)
                    | Tok::Quote
                    | Tok::Lp
                    | Tok::Minus
                    | Tok::Tilde
                    | Tok::Percent
                    | Tok::Star
            )
        )
    }

    /// An intersection of unions: OR binds tighter than juxtaposition (dialect 1).
    fn expr(&mut self) -> Result<Option<Node>, Reply> {
        let mut parts: Vec<Node> = Vec::new();
        let mut any = false;
        while self.starts_expr() {
            any = true;
            if let Some(n) = self.union()? {
                // (plain terms side by side are one phrase node; an intersection takes later nodes as children)
                parts.push(n);
            }
        }
        if !any {
            return Err(self.err());
        }
        Ok(match parts.len() {
            0 => None,
            1 => parts.pop(),
            _ => Some(Node::Phrase {
                kids: parts,
                exact: false,
            }),
        })
    }

    fn union(&mut self) -> Result<Option<Node>, Reply> {
        // (every nested node is read through here)
        self.depth += 1;
        if self.depth > MAX_QUERY_DEPTH {
            return Err(self.err());
        }
        let r = self.union_of();
        self.depth -= 1;
        r
    }

    fn union_of(&mut self) -> Result<Option<Node>, Reply> {
        let mut kids = Vec::new();
        if let Some(n) = self.unary()? {
            kids.push(n);
        }
        while self.peek() == Some(&Tok::Or) {
            self.i += 1;
            if let Some(n) = self.unary()? {
                kids.push(n);
            }
        }
        Ok(match kids.len() {
            0 => None,
            1 => kids.pop(),
            _ => {
                // (a union of unions is flattened, as RediSearch adds children to the first)
                let mut flat = Vec::new();
                for (i, k) in kids.into_iter().enumerate() {
                    match k {
                        Node::Union(v) if i == 0 => flat.extend(v),
                        k => flat.push(k),
                    }
                }
                Some(Node::Union(flat))
            }
        })
    }

    /// One operand: MINUS and TILDE take what follows up to the next lower-precedence operator.
    fn unary(&mut self) -> Result<Option<Node>, Reply> {
        match self.peek().cloned() {
            Some(Tok::Minus) => {
                self.i += 1;
                Ok(self.rest_expr()?.map(|n| Node::Not(Box::new(n))))
            }
            Some(Tok::Tilde) => {
                self.i += 1;
                Ok(self.rest_expr()?.map(|n| Node::Opt(Box::new(n))))
            }
            Some(Tok::Mod(m)) => {
                self.i += 1;
                let mut names = vec![m];
                while self.peek() == Some(&Tok::Or) {
                    self.i += 1;
                    // (a name is not in lower case, as a word is)
                    let written = self.written.get(&self.i).cloned();
                    match self.peek().cloned() {
                        Some(Tok::Term(t) | Tok::Stop(t) | Tok::Mod(t)) => {
                            names.push(written.unwrap_or(t));
                            self.i += 1;
                        }
                        _ => return Err(self.err()),
                    }
                }
                if self.peek() != Some(&Tok::Colon) {
                    return Err(self.err());
                }
                self.i += 1;
                if names.len() == 1 {
                    let fi = self.field(&names[0]);
                    match self.peek() {
                        Some(Tok::Lb) => {
                            let fi = fi.ok_or_else(|| Reply::err(format!("Unknown field `{}`", names[0])))?;
                            return self.tags(fi).map(Some);
                        }
                        Some(Tok::Lsqb) => {
                            let fi = fi.ok_or_else(|| Reply::err(format!("Unknown field `{}`", names[0])))?;
                            return self.range(fi).map(Some);
                        }
                        _ => {}
                    }
                }
                let m = self.mask_of(&names);
                // (a field modifier takes one operand, with the unions in it)
                let n = self.union()?;
                Ok(n.map(|mut n| {
                    n.set_mask(m);
                    n
                }))
            }
            _ => self.atom(),
        }
    }

    /// The operand of MINUS or TILDE: terms side by side bind tighter than these, so `-a b` is `-(a b)`.
    fn rest_expr(&mut self) -> Result<Option<Node>, Reply> {
        self.union()
    }

    fn atom(&mut self) -> Result<Option<Node>, Reply> {
        let t = self.peek().cloned().ok_or_else(|| self.err())?;
        self.i += 1;
        Ok(match t {
            Tok::Term(_) | Tok::Num(_) | Tok::Param(..) => {
                // (terms side by side are one operand, a termlist: `a b|c` is `(a b)|c`)
                let mut kids = Vec::new();
                let mut t = Some(t);
                while let Some(x) = t {
                    let words = match x {
                        Tok::Term(t) | Tok::Num(t) => vec![t],
                        Tok::Param(_, words) => words,
                        _ => vec![],
                    };
                    kids.extend(words.into_iter().map(|t| Node::Token {
                        t,
                        mask: ALL_FIELDS,
                        verbatim: false,
                    }));
                    let more = matches!(
                        self.peek(),
                        Some(Tok::Term(_) | Tok::Num(_) | Tok::Stop(_) | Tok::Param(..))
                    );
                    t = self.peek().filter(|_| more).cloned();
                    self.i += usize::from(more);
                }
                if kids.len() <= 1 {
                    kids.pop()
                } else {
                    Some(Node::Phrase { kids, exact: false })
                }
            }
            Tok::Stop(_) => None,
            Tok::Star => Some(Node::All),
            Tok::Prefix(s) => Some(Node::Affix {
                s,
                prefix: true,
                suffix: false,
                mask: ALL_FIELDS,
            }),
            Tok::Suffix(s) => Some(Node::Affix {
                s,
                prefix: false,
                suffix: true,
                mask: ALL_FIELDS,
            }),
            Tok::Contains(s) => Some(Node::Affix {
                s,
                prefix: true,
                suffix: true,
                mask: ALL_FIELDS,
            }),
            Tok::Percent => {
                let mut d = 1;
                while self.peek() == Some(&Tok::Percent) {
                    d += 1;
                    self.i += 1;
                }
                let t = match self.peek().cloned() {
                    Some(Tok::Term(t)) | Some(Tok::Num(t)) => t,
                    Some(Tok::Param(t, _)) => t.to_lowercase(),
                    Some(Tok::Stop(_)) => String::new(),
                    _ => return Err(self.err()),
                };
                self.i += 1;
                for _ in 0..d {
                    if self.peek() != Some(&Tok::Percent) {
                        return Err(self.err());
                    }
                    self.i += 1;
                }
                if t.is_empty() {
                    None
                } else {
                    Some(Node::Fuzzy {
                        t,
                        d: d.min(3),
                        mask: ALL_FIELDS,
                    })
                }
            }
            Tok::Quote => {
                let mut kids = Vec::new();
                loop {
                    match self.peek().cloned() {
                        Some(Tok::Quote) => {
                            self.i += 1;
                            break;
                        }
                        Some(Tok::Term(t)) | Some(Tok::Num(t)) => {
                            kids.push(Node::Token {
                                t,
                                mask: ALL_FIELDS,
                                verbatim: true,
                            });
                            self.i += 1;
                        }
                        Some(Tok::Param(_, words)) => {
                            kids.extend(words.into_iter().map(|t| Node::Token {
                                t,
                                mask: ALL_FIELDS,
                                verbatim: true,
                            }));
                            self.i += 1;
                        }
                        Some(Tok::Stop(_)) => self.i += 1,
                        // (punctuation in a phrase separates its words)
                        Some(Tok::Minus | Tok::Colon | Tok::Tilde | Tok::Or | Tok::Percent) => self.i += 1,
                        _ => return Err(self.err()),
                    }
                }
                match kids.len() {
                    0 => None,
                    1 => kids.pop(),
                    _ => Some(Node::Phrase { kids, exact: true }),
                }
            }
            Tok::Lp => {
                let n = self.expr()?;
                if self.peek() != Some(&Tok::Rp) {
                    return Err(self.err());
                }
                self.i += 1;
                n
            }
            _ => {
                return Err(Reply::err(format!(
                    "Syntax error at offset {} near {:?}",
                    self.i - 1,
                    t
                )))
            }
        })
    }

    fn tags(&mut self, fi: usize) -> Result<Node, Reply> {
        self.i += 1;
        let case = matches!(self.ix.fields[fi].kind, Kind::Tag { case: true, .. });
        let mut vals = Vec::new();
        let mut cur: Vec<String> = Vec::new();
        // (a star before the value, and one behind it)
        let (mut front, mut back) = (false, false);
        let push = |cur: &mut Vec<String>, stars: (bool, bool), vals: &mut Vec<(String, Like)>| {
            if !cur.is_empty() {
                let v = cur.join(" ");
                let like = match stars {
                    (false, false) => Like::Same,
                    (false, true) => Like::Begins,
                    (true, false) => Like::Ends,
                    (true, true) => Like::Has,
                };
                vals.push((if case { v } else { v.to_lowercase() }, like));
            }
            cur.clear();
        };
        loop {
            let written = self.written.get(&self.i).filter(|_| case).cloned();
            match self.peek().cloned() {
                Some(Tok::Rb) => {
                    self.i += 1;
                    push(&mut cur, (front, back), &mut vals);
                    break;
                }
                Some(Tok::Or) => {
                    self.i += 1;
                    push(&mut cur, (front, back), &mut vals);
                    (front, back) = (false, false);
                }
                Some(Tok::Term(t)) | Some(Tok::Num(t)) | Some(Tok::Param(t, _)) => {
                    cur.push(written.unwrap_or(t));
                    self.i += 1;
                }
                Some(Tok::Prefix(t)) => {
                    cur.push(written.unwrap_or(t));
                    back = true;
                    self.i += 1;
                }
                Some(t @ (Tok::Suffix(_) | Tok::Contains(_))) if cur.is_empty() => {
                    (front, back) = (true, matches!(t, Tok::Contains(_)));
                    if let Tok::Suffix(t) | Tok::Contains(t) = t {
                        cur.push(written.unwrap_or(t));
                    }
                    self.i += 1;
                }
                Some(Tok::Stop(t)) => {
                    cur.push(written.unwrap_or(t));
                    self.i += 1;
                }
                _ => return Err(self.err()),
            }
        }
        Ok(Node::Tag { field: fi, vals })
    }

    fn range(&mut self, fi: usize) -> Result<Node, Reply> {
        self.i += 1;
        for t in self.t[self.i..].iter_mut().take_while(|t| **t != Tok::Rsqb) {
            let Tok::Param(v, _) = t else { continue };
            let v = v.to_ascii_lowercase();
            *t = if v.parse::<f64>().is_ok_and(|x| !x.is_nan()) {
                Tok::Num(v)
            } else if ["m", "km", "mi", "ft"].contains(&v.as_str()) {
                Tok::Term(v)
            } else {
                return Err(Reply::err("Invalid numeric value for a parameter"));
            };
        }
        if matches!(self.ix.fields[fi].kind, Kind::Geo) {
            let mut nums = Vec::new();
            let mut unit = 1.0;
            loop {
                match self.peek().cloned() {
                    Some(Tok::Rsqb) => {
                        self.i += 1;
                        break;
                    }
                    Some(Tok::Num(n)) => {
                        let x = n.parse::<f64>().map_err(|_| self.err())?;
                        // (the minus of `-$lon`)
                        nums.push(if self.t[self.i - 1] == Tok::Minus { -x } else { x });
                        self.i += 1;
                    }
                    Some(Tok::Term(u)) => {
                        unit = match u.as_str() {
                            "m" => 1.0,
                            "km" => 1000.0,
                            "mi" => 1609.34,
                            "ft" => 0.3048,
                            _ => return Err(self.err()),
                        };
                        self.i += 1;
                    }
                    Some(Tok::Minus) => self.i += 1,
                    _ => return Err(self.err()),
                }
            }
            if nums.len() != 3 {
                return Err(self.err());
            }
            return Ok(Node::Geo {
                field: fi,
                lon: nums[0],
                lat: nums[1],
                r: nums[2] * unit,
            });
        }
        let mut bound = || -> Result<(f64, bool), Reply> {
            let mut ex = false;
            if self.peek() == Some(&Tok::Lp) {
                ex = true;
                self.i += 1;
            }
            let neg = if self.peek() == Some(&Tok::Minus) {
                self.i += 1;
                true
            } else {
                false
            };
            let v = match self.peek().cloned() {
                Some(Tok::Num(n)) => match n.as_str() {
                    "+inf" | "inf" => f64::INFINITY,
                    "-inf" => f64::NEG_INFINITY,
                    n => n.parse::<f64>().map_err(|_| self.err())?,
                },
                Some(Tok::Term(t)) if t == "inf" => f64::INFINITY,
                _ => return Err(self.err()),
            };
            self.i += 1;
            Ok((if neg { -v } else { v }, ex))
        };
        let (lo, lo_ex) = bound()?;
        let (hi, hi_ex) = bound()?;
        if self.peek() != Some(&Tok::Rsqb) {
            return Err(self.err());
        }
        self.i += 1;
        Ok(Node::Num {
            field: fi,
            lo,
            lo_ex,
            hi,
            hi_ex,
        })
    }
}

/// Stems added to each term of the query (not to a phrase in quotes, nor with VERBATIM).
fn expand(n: Node, ix: &Index, verbatim: bool) -> Node {
    match n {
        Node::Token {
            t,
            mask,
            verbatim: false,
        } if !verbatim => {
            let stems = ix
                .fields
                .iter()
                .any(|f| mask & f.bit != 0 && matches!(f.kind, Kind::Text { nostem: false, .. }));
            if !stems {
                return Node::Token {
                    t,
                    mask,
                    verbatim: true,
                };
            }
            let st = crate::snowball::stem(&t);
            let mut kids = vec![
                Node::Token {
                    t: t.clone(),
                    mask,
                    verbatim: true,
                },
                Node::Token {
                    t: format!("+{st}"),
                    mask,
                    verbatim: true,
                },
            ];
            if st != t {
                kids.push(Node::Token {
                    t: st,
                    mask,
                    verbatim: true,
                });
            }
            Node::Union(kids)
        }
        Node::Phrase { kids, exact } => Node::Phrase {
            kids: kids.into_iter().map(|k| expand(k, ix, verbatim || exact)).collect(),
            exact,
        },
        Node::Union(kids) => Node::Union(kids.into_iter().map(|k| expand(k, ix, verbatim)).collect()),
        Node::Not(k) => Node::Not(Box::new(expand(*k, ix, verbatim))),
        Node::Opt(k) => Node::Opt(Box::new(expand(*k, ix, verbatim))),
        n => n,
    }
}

// ---- evaluation and scores ----

#[derive(Debug)]
enum R<'a> {
    Term { freq: u32, idf: f64, pos: &'a [u32] },
    Agg { kids: Vec<R<'a>> },
    Virt { freq: f64, w: f64 },
}

impl R<'_> {
    fn tfidf(&self) -> f64 {
        match self {
            R::Term { freq, idf, .. } => *freq as f64 * idf,
            R::Agg { kids } => kids.iter().map(R::tfidf).sum(),
            R::Virt { freq, w } => freq * w,
        }
    }

    /// The lists of positions of its words.
    fn lists<'b>(&'b self, out: &mut Vec<&'b [u32]>) {
        match self {
            R::Term { pos, .. } => out.push(pos),
            R::Agg { kids } => kids.iter().for_each(|k| k.lists(out)),
            R::Virt { .. } => {}
        }
    }

    /// The positions of its words in rising order. A word the query repeats has one list, taken once: only how near
    /// the words are to each other is asked.
    fn offsets(&self, cost: &Until) -> Result<Vec<u32>, Reply> {
        let mut lists = Vec::new();
        self.lists(&mut lists);
        cost.step(1 + lists.len() + lists.iter().map(|l| l.len()).sum::<usize>())?;
        lists.sort_unstable_by_key(|l| l.as_ptr());
        lists.dedup_by_key(|l| l.as_ptr());
        let mut v = lists.concat();
        v.sort_unstable();
        Ok(v)
    }

    /// Whether one of the words is at `p`.
    fn is_at(&self, p: u32) -> bool {
        match self {
            R::Term { pos, .. } => pos.binary_search(&p).is_ok(),
            R::Agg { kids } => kids.iter().any(|k| k.is_at(p)),
            R::Virt { .. } => false,
        }
    }

    fn has_offsets(&self) -> bool {
        match self {
            R::Term { pos, .. } => !pos.is_empty(),
            R::Agg { kids } => kids.iter().any(R::has_offsets),
            R::Virt { .. } => false,
        }
    }

    /// RediSearch's `IndexResult_MinOffsetDelta`.
    fn slop(&self, cost: &Until) -> Result<f64, Reply> {
        let R::Agg { kids } = self else { return Ok(1.0) };
        if kids.len() <= 1 {
            return Ok(1.0);
        }
        // (a term's positions are in rising order already: they are taken as they are; no list is made)
        fn offs<'b>(k: &'b R<'_>, cost: &Until) -> Result<std::borrow::Cow<'b, [u32]>, Reply> {
            Ok(match k {
                R::Term { pos, .. } => std::borrow::Cow::Borrowed(*pos),
                _ => std::borrow::Cow::Owned(k.offsets(cost)?),
            })
        }
        let mut dist: i64 = 0;
        let mut prev: Option<std::borrow::Cow<'_, [u32]>> = None;
        for k in kids.iter().filter(|k| k.has_offsets()) {
            let cur = offs(k, cost)?;
            if let Some(a) = &prev {
                let b = &cur;
                cost.step((a.len() + b.len()) / 8 + 1)?;
                let (mut i, mut j) = (0, 0);
                let mut cd = (b[0] as i64 - a[0] as i64).abs();
                while cd > 1 && i < a.len() && j < b.len() {
                    cd = cd.min((b[j] as i64 - a[i] as i64).abs());
                    if b[j] > a[i] {
                        i += 1;
                    } else {
                        j += 1;
                    }
                }
                dist += cd * cd;
            }
            prev = Some(cur);
        }
        // (an int in RediSearch: the root is truncated)
        Ok(if dist != 0 {
            (dist as f64).sqrt().floor()
        } else {
            (kids.len() - 1) as f64
        })
    }
}

/// What a tag that a query names has to do with one of a document.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Like {
    Same,
    Begins,
    Ends,
    Has,
}

#[derive(Default)]
struct Stats {
    n: usize,
    /// The places of all terms in all documents together.
    records: usize,
    /// Documents of each term, in the order of the terms (prefix and fuzzy queries go through them).
    df: BTreeMap<String, usize>,
    tag_df: Words<(usize, String), usize>,
    /// The documents of each term and tag value, ids in rising order: what a query has to look at.
    post: Words<String, Post>,
    tag_post: Words<(usize, String), Post>,
    /// Per NUMERIC field: the documents of each value, in the order of the values.
    num_post: HashMap<usize, BTreeMap<i64, Post>>,
}

/// The documents of a term or value, ids in rising order. Those of a long list that are gone stay in it until there are as
/// many of them as of the others (half a million documents that leave one after the other would each move all that
/// are behind it), so a query looks at the documents themselves: [`eval`].
#[derive(Default)]
struct Post {
    ids: Vec<u64>,
    /// How many of them may be gone.
    gone: usize,
}

/// A key that orders numbers as they compare (negative ones below positive ones).
fn num_key(x: f64) -> i64 {
    // (-0 is 0)
    let b = if x == 0.0 { 0 } else { x.to_bits() as i64 };
    if b < 0 {
        b ^ i64::MAX
    } else {
        b
    }
}

impl Post {
    /// The length from which on ids are not taken out one by one.
    const LONG: usize = 256;

    fn add(&mut self, id: u64) {
        match self.ids.last() {
            Some(&l) if l >= id => {
                if let Err(i) = self.ids.binary_search(&id) {
                    self.ids.insert(i, id);
                }
            }
            _ => self.ids.push(id),
        }
    }

    /// Takes `id` out; true when none are left. `there`: the documents there are, with this one or without.
    fn sub(&mut self, id: u64, there: &BTreeMap<u64, Arc<Doc>>) -> bool {
        if self.ids.len() < Post::LONG && self.gone == 0 {
            if let Ok(i) = self.ids.binary_search(&id) {
                self.ids.remove(i);
            }
        } else {
            self.gone += 1;
            if self.gone * 2 >= self.ids.len() || self.ids.len() < Post::LONG {
                self.ids.retain(|x| *x != id && there.contains_key(x));
                self.gone = 0;
                if self.ids.capacity() > 4 * self.ids.len() {
                    self.ids.shrink_to_fit();
                }
            }
        }
        self.ids.is_empty()
    }
}

fn idf(n: usize, df: usize) -> f64 {
    let x = 1.0 + (n + 1) as f64 / df.max(1) as f64;
    // (C's logb: the binary exponent)
    (((x.to_bits() >> 52) & 0x7ff) as i64 - 1023) as f64
}

/// Whether `a` becomes `b` with at most `d` changed, added or removed letters: only what is near the diagonal counts.
fn near(a: &str, b: &[char], d: usize) -> bool {
    // (a letter is at most four bytes)
    if a.len() > (b.len() + d) * 4 || a.len() + d < b.len() {
        return false;
    }
    let a: Vec<char> = a.chars().collect();
    if a.len().abs_diff(b.len()) > d {
        return false;
    }
    let far = d + 1;
    let mut prev: Vec<usize> = (0..=b.len()).map(|j| j.min(far)).collect();
    let mut cur = vec![far; b.len() + 1];
    for i in 1..=a.len() {
        let (lo, hi) = (i.saturating_sub(d).max(1), (i + d).min(b.len()));
        cur[lo - 1] = if lo == 1 { i.min(far) } else { far };
        let mut best = cur[lo - 1];
        for j in lo..=hi {
            let c = usize::from(a[i - 1] != b[j - 1]);
            cur[j] = (prev[j] + 1).min(cur[j - 1] + 1).min(prev[j - 1] + c).min(far);
            best = best.min(cur[j]);
        }
        if hi < b.len() {
            cur[hi + 1] = far;
        }
        if best > d {
            return false;
        }
        std::mem::swap(&mut prev, &mut cur);
    }
    prev[b.len()] <= d
}

fn term<'a>(d: &'a Doc, st: &Stats, t: &str, mask: u128) -> Option<R<'a>> {
    let e = d.terms.get(t)?;
    if e.mask.iter().zip(halves(mask)).all(|(e, m)| e & m == 0) {
        return None;
    }
    Some(R::Term {
        freq: e.freq,
        idf: idf(st.n, st.df.get(t).copied().unwrap_or(1)),
        pos: &e.pos,
    })
}

fn eval<'a>(n: &Node, d: &'a Doc, st: &Stats, cost: &Until) -> Result<Option<R<'a>>, Reply> {
    cost.step(1)?;
    Ok(match n {
        Node::Token { t, mask, .. } => term(d, st, t, *mask),
        Node::Union(kids) => {
            let mut m: Vec<R> = Vec::new();
            for k in kids {
                m.extend(eval(k, d, st, cost)?);
            }
            // (one term alone scores as an aggregate of it does; an aggregate kid would not: the slop of
            // the union's parent would see its kids)
            match m.len() {
                0 => None,
                1 if matches!(m[0], R::Term { .. }) => m.pop(),
                _ => Some(R::Agg { kids: m }),
            }
        }
        Node::Phrase { kids, exact } => {
            let mut m = Vec::new();
            for k in kids {
                match eval(k, d, st, cost)? {
                    Some(r) => m.push(r),
                    None => return Ok(None),
                }
            }
            if *exact {
                // (the places of the first word only: a word may be in the phrase, and in the text, very often)
                let first = m[0].offsets(cost)?;
                let mut ok = false;
                for &p in &first {
                    cost.step(1 + m.len() / 8)?;
                    if m.iter().enumerate().all(|(i, r)| r.is_at(p + i as u32)) {
                        ok = true;
                        break;
                    }
                }
                if !ok {
                    return Ok(None);
                }
            }
            Some(R::Agg { kids: m })
        }
        Node::Not(k) => match eval(k, d, st, cost)? {
            Some(_) => None,
            None => Some(R::Virt { freq: 1.0, w: 0.0 }),
        },
        Node::Opt(k) => Some(eval(k, d, st, cost)?.unwrap_or(R::Virt { freq: 1.0, w: 0.0 })),
        Node::All => Some(R::Virt { freq: 1.0, w: 1.0 }),
        // (as `resolve` leaves them)
        Node::Terms { list, mask } => {
            let m: Vec<R> = list.iter().filter_map(|t| term(d, st, t, *mask)).collect();
            (!m.is_empty()).then_some(R::Agg { kids: m })
        }
        Node::Affix { .. } | Node::Fuzzy { .. } => None,
        Node::Tag { field, vals } => {
            let have = &d.tags[*field];
            let mut m = Vec::new();
            let mut seen: WordSet<&String> = WordSet::default();
            cost.step(1 + have.len() + vals.len())?;
            // (many values asked for, or there: each is looked up)
            let set: Option<WordSet<&String>> = (have.len() > 16 && vals.len() > 4).then(|| have.iter().collect());
            for (v, like) in vals {
                let of: &[String] = match &set {
                    Some(set) if *like == Like::Same => match set.get(v) {
                        Some(h) => std::slice::from_ref(*h),
                        None => &[],
                    },
                    _ => have,
                };
                cost.step(1 + of.len())?;
                for h in of {
                    let hit = match like {
                        Like::Same => h == v,
                        _ if v.chars().count() < MIN_PREFIX => false,
                        Like::Begins => h.starts_with(v.as_str()),
                        Like::Ends => h.ends_with(v.as_str()),
                        Like::Has => h.contains(v.as_str()),
                    };
                    if hit && seen.insert(h) {
                        let df = st.tag_df.get(&(*field, h.clone())).copied().unwrap_or(1);
                        m.push(R::Term {
                            freq: 1,
                            idf: idf(st.n, df),
                            pos: &[],
                        });
                    }
                }
            }
            (!m.is_empty()).then_some(R::Agg { kids: m })
        }
        Node::Num {
            field,
            lo,
            lo_ex,
            hi,
            hi_ex,
        } => {
            cost.step(1 + d.nums[*field].len() / 8)?;
            let ok = d.nums[*field]
                .iter()
                .any(|&x| (if *lo_ex { x > *lo } else { x >= *lo }) && (if *hi_ex { x < *hi } else { x <= *hi }));
            ok.then_some(R::Virt { freq: 1.0, w: 1.0 })
        }
        Node::Geo { field, lon, lat, r } => {
            let v = &d.nums[*field];
            // (a distance takes as long as many comparisons)
            cost.step(1 + 4 * v.len())?;
            let ok = v
                .chunks(2)
                .any(|p| p.len() == 2 && crate::cmd::geo::distance(*lon, *lat, p[0], p[1]) <= *r);
            ok.then_some(R::Virt { freq: 1.0, w: 1.0 })
        }
    })
}

fn parse_query(
    (q, params): (&str, &[(String, String)]),
    ix: &Index,
    verbatim: bool,
    stop: bool,
) -> Result<Option<Node>, Reply> {
    if q.len() > 16 << 20 {
        return Err(Reply::err("The query is too long"));
    }
    let none = HashSet::new();
    let (toks, written) = lex(q, if stop { &ix.stopwords } else { &none }, &Params::new(params)?)?;
    if toks.is_empty() {
        return Ok(None);
    }
    let lookups = |t: &&Tok| matches!(t, Tok::Prefix(_) | Tok::Suffix(_) | Tok::Contains(_) | Tok::Percent);
    let words = |t: &Tok| if let Tok::Param(_, w) = t { w.len() } else { 0 };
    if toks.len() + toks.iter().map(words).sum::<usize>() > MAX_TOKENS
        || toks.iter().filter(lookups).count() > MAX_LOOKUPS
    {
        return Err(Reply::err("The query is too complex"));
    }
    if toks == [Tok::Star] {
        return Ok(Some(Node::All));
    }
    let mut p = Parser {
        t: toks,
        written,
        i: 0,
        ix,
        depth: 0,
    };
    let n = p.expr()?;
    if p.i < p.t.len() {
        return Err(p.err());
    }
    Ok(n.map(|n| expand(n, ix, verbatim)))
}

/// The text fields among `names`, as the mask of terms has them.
fn fields_mask(ix: &Index, names: &[String]) -> u128 {
    let text = |n: &String| ix.fields.iter().find(|f| f.name == *n).map(|f| f.bit);
    // (the list may be much longer than the schema)
    let mut seen = HashSet::new();
    let once = names.iter().filter(|n| seen.insert(n.as_str()));
    once.filter_map(text).fold(0, |m, b| m | b)
}

/// The documents a query matches, with their scores, in the order of their ids.
fn run_query(
    c: &mut Ctx,
    ix: &Index,
    q: (&str, &[(String, String)]),
    verbatim: bool,
    stop: bool,
    mask: Option<u128>,
    (cost, time): (&std::cell::OnceCell<Until>, std::time::Duration),
) -> Result<Vec<(Arc<Doc>, f64)>, Reply> {
    let node = parse_query(q, ix, verbatim, stop)?;
    let Some(mut node) = node else {
        // (the documents are still brought up to date: ids follow writes)
        with_docs(c, ix, |_, _| ())?;
        return Ok(Vec::new());
    };
    if let Some(m) = mask {
        node.set_mask(m);
    }
    // (its time begins when the documents are there)
    with_docs(c, ix, |ds, st| {
        scored(&node, ds, st, cost.get_or_init(|| Until::after(time)))
    })?
}

/// The union of two rising lists of ids.
fn merge(a: &[u64], b: &[u64]) -> Vec<u64> {
    if a.is_empty() {
        return b.to_vec();
    }
    let mut out = Vec::with_capacity(a.len() + b.len());
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => {
                out.push(a[i]);
                i += 1;
            }
            std::cmp::Ordering::Greater => {
                out.push(b[j]);
                j += 1;
            }
            std::cmp::Ordering::Equal => {
                out.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
    out.extend_from_slice(&a[i..]);
    out.extend_from_slice(&b[j..]);
    out
}

/// The ids of the documents that may match, in rising order, from the posting lists; None: any may.
fn candidates(n: &Node, st: &Stats, cost: &Until) -> Result<Option<Vec<u64>>, Reply> {
    cost.step(1)?;
    let found = match n {
        Node::Token { t, .. } => Some(st.post.get(t).map(|p| p.ids.clone()).unwrap_or_default()),
        Node::Terms { list, .. } => Some(union(
            list.iter().filter_map(|t| st.post.get(&**t)).map(|p| &p.ids[..]),
            st.n,
            cost,
        )?),
        Node::Union(kids) => {
            let mut all: Vec<u64> = Vec::new();
            for k in kids {
                let Some(more) = candidates(k, st, cost)? else {
                    return Ok(None);
                };
                cost.step((all.len() + more.len()) / 16)?;
                all = merge(&all, &more);
            }
            Some(all)
        }
        Node::Phrase { kids, .. } => {
            // (two lists at a time: a query may have thousands of words)
            let mut all: Option<Vec<u64>> = None;
            for k in kids {
                let Some(s) = candidates(k, st, cost)? else { continue };
                cost.step(s.len() / 16)?;
                all = Some(match all {
                    None => s,
                    Some(have) => {
                        let (few, many) = if have.len() < s.len() { (have, s) } else { (s, have) };
                        few.into_iter().filter(|x| many.binary_search(x).is_ok()).collect()
                    }
                });
            }
            all
        }
        Node::Num { field, lo, hi, .. } => {
            let Some(m) = st.num_post.get(field) else {
                return Ok(None);
            };
            if lo.is_nan() || hi.is_nan() || lo > hi {
                return Ok(None);
            }
            let mut all: Vec<u64> = m
                .range(num_key(*lo)..=num_key(*hi))
                .flat_map(|(_, v)| v.ids.iter().copied())
                .collect();
            all.sort_unstable();
            all.dedup();
            Some(all)
        }
        Node::Tag { field, vals } if vals.iter().all(|(_, like)| *like == Like::Same) => {
            let lists = vals.iter().filter_map(|(v, _)| st.tag_post.get(&(*field, v.clone())));
            Some(union(lists.map(|p| &p.ids[..]), st.n, cost)?)
        }
        _ => None,
    };
    Ok(found)
}

/// The documents of any of the lists, in order, of `n` documents in all. A document may be in many of the lists: no more
/// than a few times all documents are held.
fn union<'a>(lists: impl Iterator<Item = &'a [u64]>, n: usize, cost: &Until) -> Result<Vec<u64>, Reply> {
    let mut all: Vec<u64> = Vec::new();
    let mut most = 2 * n + 4096;
    for p in lists {
        cost.step(1 + p.len() / 16)?;
        all.extend_from_slice(p);
        if all.len() > most {
            all.sort_unstable();
            all.dedup();
            // (some are of documents that are gone)
            most = most.max(2 * all.len());
        }
    }
    all.sort_unstable();
    all.dedup();
    Ok(all)
}

/// A matching document and its score.
type Hit = (Arc<Doc>, f64);

fn scored(node: &Node, ds: &BTreeMap<u64, Arc<Doc>>, st: &Stats, cost: &Until) -> Result<Vec<Hit>, Reply> {
    let mut out = Vec::new();
    let some: Vec<&Arc<Doc>>;
    let node = &resolve(node, st, cost, &mut Words::default())?;
    let docs: Box<dyn Iterator<Item = &Arc<Doc>>> = match candidates(node, st, cost)? {
        // (most of the documents: going through all of them is cheaper than looking each up)
        Some(ids) if ids.len() < ds.len() / 4 => {
            some = ids.iter().filter_map(|id| ds.get(id)).collect();
            Box::new(some.into_iter())
        }
        _ => Box::new(ds.values()),
    };
    for d in docs {
        if let Some(r) = eval(node, d, st, cost)? {
            let raw = r.tfidf();
            let score = if d.score == 0.0 || d.max_freq == 0 {
                0.0
            } else {
                d.score * raw / d.max_freq as f64 / r.slop(cost)?
            };
            out.push((d.clone(), score));
        }
    }
    Ok(out)
}

fn index_of(c: &Ctx, a: &[Bytes]) -> Result<Arc<Index>, Reply> {
    let name = String::from_utf8_lossy(&a[1]).to_string();
    let ft = c.kv.ft.lock().unwrap_or_else(|p| p.into_inner());
    ft.idx.get(&name).cloned().ok_or_else(unknown_index)
}

/// The query with the terms of the index in the place of prefixes, suffixes and words with typos: they are looked for
/// once, not once a document.
fn resolve<'a>(n: &Node, st: &'a Stats, cost: &Until, known: &mut Words<&'a str, Arc<str>>) -> Result<Node, Reply> {
    let mut all = |v: &[Node]| -> Result<Vec<Node>, Reply> { v.iter().map(|k| resolve(k, st, cost, known)).collect() };
    Ok(match n {
        Node::Affix {
            s,
            prefix,
            suffix,
            mask,
        } => {
            let mut list = Vec::new();
            if s.chars().count() >= MIN_PREFIX {
                let from = if *prefix && !*suffix { s.as_str() } else { "" };
                for (t, _) in st
                    .df
                    .range::<str, _>((std::ops::Bound::Included(from), std::ops::Bound::Unbounded))
                {
                    cost.step(1 + t.len() / 64)?;
                    if list.len() == MAX_EXPANSIONS || !t.starts_with(from) {
                        break;
                    }
                    let hit = !t.starts_with('+')
                        && match (prefix, suffix) {
                            (true, false) => true,
                            (false, true) => t.ends_with(s.as_str()),
                            _ => t.contains(s.as_str()),
                        };
                    if hit {
                        list.push(known.entry(t).or_insert_with(|| t.as_str().into()).clone());
                    }
                }
            }
            Node::Terms { list, mask: *mask }
        }
        Node::Fuzzy { t, d, mask } => {
            let word: Vec<char> = t.chars().collect();
            let mut list = Vec::new();
            for x in st.df.keys() {
                cost.step(1 + x.len().min(word.len() * 4) / 4)?;
                if list.len() == MAX_EXPANSIONS {
                    break;
                }
                if near(x, &word, *d) {
                    list.push(known.entry(x).or_insert_with(|| x.as_str().into()).clone());
                }
            }
            Node::Terms { list, mask: *mask }
        }
        Node::Union(kids) => Node::Union(all(kids)?),
        Node::Phrase { kids, exact } => Node::Phrase {
            kids: all(kids)?,
            exact: *exact,
        },
        Node::Not(k) => Node::Not(Box::new(resolve(k, st, cost, known)?)),
        Node::Opt(k) => Node::Opt(Box::new(resolve(k, st, cost, known)?)),
        n => n.clone(),
    })
}

/// `PARAMS`: a value is one token where its name stands, whatever is in it, and never a part of the syntax.
struct Params<'a> {
    by: HashMap<&'a str, &'a str>,
    /// of the names, the longest first: `$ab` is not `$a` and a `b`
    lens: Vec<usize>,
}

impl<'a> Params<'a> {
    const NAME: usize = 128;

    fn new(params: &'a [(String, String)]) -> Result<Params<'a>, Reply> {
        let mut by = HashMap::with_capacity(params.len());
        for (k, v) in params {
            if k.len() > Params::NAME {
                return Err(Reply::err("The name of a parameter is too long"));
            }
            by.entry(k.as_str()).or_insert(v.as_str());
        }
        let mut lens: Vec<usize> = by.keys().map(|k| k.len()).filter(|n| *n > 0).collect();
        lens.sort_unstable_by(|a, b| b.cmp(a));
        lens.dedup();
        Ok(Params { by, lens })
    }

    /// The value of the name at the start of `rest`, and the length of the name.
    fn at(&self, rest: &str) -> Option<(usize, &'a str)> {
        let until = rest
            .bytes()
            .take(Params::NAME)
            .position(|c| c == b'$')
            .unwrap_or(Params::NAME);
        self.lens
            .iter()
            .filter(|n| **n <= until)
            .find_map(|&n| Some((n, *self.by.get(rest.get(..n)?)?)))
    }
}

/// An order of numbers that holds for all of them: NaN is the greatest.
fn cmp_num(a: f64, b: f64) -> std::cmp::Ordering {
    a.partial_cmp(&b).unwrap_or_else(|| a.is_nan().cmp(&b.is_nan()))
}

fn sort_value(d: &Doc, ix: &Index, fi: usize) -> Option<SortV> {
    let f = &ix.fields[fi];
    match f.kind {
        // (one that is not searched has its text only)
        Kind::Numeric => match d.nums[fi].first() {
            Some(x) => Some(*x),
            None => d.text[fi].as_ref().and_then(|s| crate::num::parse_f64(s.as_bytes())),
        }
        .map(SortV::N),
        _ => d.text[fi]
            .as_ref()
            .map(|s| SortV::S(if f.unf { s.clone() } else { s.to_lowercase() })),
    }
}

#[derive(PartialEq, PartialOrd)]
enum SortV {
    N(f64),
    S(String),
}

fn cmp_opt(a: &Option<SortV>, b: &Option<SortV>) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    match (a, b) {
        (None, None) => Equal,
        (None, _) => Greater,
        (_, None) => Less,
        (Some(SortV::N(x)), Some(SortV::N(y))) => cmp_num(*x, *y),
        (Some(x), Some(y)) => x.partial_cmp(y).unwrap_or(Equal),
    }
}

/// What RETURN or LOAD asks for.
enum Asked {
    /// A field of the schema, by its name or its path.
    Field(usize),
    /// Any other field of the hash.
    Other(Bytes),
    /// Any other value of the JSON document.
    Path(Path),
    Nothing,
}

/// `names` as they are found in the documents of `ix`.
fn asked<'a>(ix: &Index, names: impl Iterator<Item = &'a str>) -> Vec<Asked> {
    // (the first field that has it as its name, or else as its path)
    let mut named: HashMap<&str, usize> = HashMap::new();
    for (fi, f) in ix.fields.iter().enumerate() {
        named.entry(&f.name).or_insert(fi);
    }
    for (fi, f) in ix.fields.iter().enumerate() {
        named.entry(&f.path).or_insert(fi);
    }
    names
        .map(|n| match named.get(n) {
            Some(fi) => Asked::Field(*fi),
            None if !ix.json => Asked::Other(n.as_bytes().to_vec()),
            None => Path::parse(n.as_bytes()).map_or(Asked::Nothing, Asked::Path),
        })
        .collect()
}

/// The value of it in the document `d`, as the key is now.
fn value_of(c: &mut Ctx, ix: &Index, d: &Doc, what: &Asked) -> Result<Option<Bytes>, Reply> {
    let of_hash = |k: &[u8]| {
        let x = d.content.iter().find(|(name, _)| name == k && !ix.json);
        x.map(|(_, v)| v.clone())
    };
    Ok(match what {
        Asked::Field(fi) => d.shown(ix, *fi).or_else(|| of_hash(ix.fields[*fi].path.as_bytes())),
        Asked::Other(k) => of_hash(k),
        Asked::Path(p) => {
            let h = c.kv.db.hash(&d.key);
            let Some(Value::Json(root)) = c.lk.shard(h).get(h, &d.key).map(|e| &*e.val) else {
                return Ok(None);
            };
            let first = p.find(root).into_iter().next();
            if json::too_many() {
                return Err(json::too_many_error());
            }
            let v = first.and_then(|q| json::at(root, &q));
            v.filter(|v| !matches!(v, J::Null)).map(|v| shown(v).into_bytes())
        }
        Asked::Nothing => None,
    })
}

/// Options of FT.SEARCH that would change what it answers.
const NOT_SERVED: [&str; 10] = [
    "highlight",
    "summarize",
    "geofilter",
    "withpayloads",
    "withsortkeys",
    "explainscore",
    "inorder",
    "slop",
    "expander",
    "payload",
];

/// The `n` arguments of `what` from the one at `at` on.
fn args_of<'a>(a: &'a [Bytes], at: usize, n: usize, what: &str) -> Result<&'a [Bytes], Reply> {
    a.get(at..at.saturating_add(n)).ok_or_else(|| {
        Reply::err(format!(
            "Bad arguments for {what}: Expected an argument, but none provided"
        ))
    })
}

/// The names and values after PARAMS.
fn params_of(a: &[Bytes], at: usize, n: usize) -> Result<Vec<(String, String)>, Reply> {
    let s = |b: &[u8]| String::from_utf8_lossy(b).to_string();
    let all = args_of(a, at, n, "PARAMS")?;
    if !n.is_multiple_of(2) {
        return Err(Reply::err("Parameters must be specified in PARAM VALUE pairs"));
    }
    Ok(all.chunks_exact(2).map(|p| (s(&p[0]), s(&p[1]))).collect())
}

pub fn search(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let Ok(ix) = index_of(c, a) else {
        return no_such_index(&a[1]);
    };
    let q = String::from_utf8_lossy(&a[2]).to_string();
    let mut time = QUERY_TIME;
    let (mut nocontent, mut withscores, mut verbatim, mut stop) = (false, false, false, true);
    let (mut off, mut num) = (0usize, 10usize);
    let mut ret: Option<Vec<(String, String)>> = None;
    let mut sortby: Option<(usize, bool)> = None;
    let mut inkeys: Option<Vec<Bytes>> = None;
    let mut infields: Option<Vec<String>> = None;
    let mut filters: Vec<(usize, f64, bool, f64, bool)> = Vec::new();
    let mut params: Vec<(String, String)> = Vec::new();
    let mut i = 3;
    let s = |b: &[u8]| String::from_utf8_lossy(b).to_string();
    let field_of = |n: &str| ix.fields.iter().position(|f| f.name == n.trim_start_matches('@'));
    while i < a.len() {
        let w = &a[i];
        let arg = |k: usize| {
            a.get(i + k)
                .ok_or_else(|| Reply::err(format!("Missing argument for {}", s(w).to_uppercase())))
        };
        if eq(w, "nocontent") {
            nocontent = true;
        } else if eq(w, "withscores") {
            withscores = true;
        } else if eq(w, "verbatim") {
            verbatim = true;
        } else if eq(w, "nostopwords") {
            stop = false;
        } else if eq(w, "limit") {
            let o = tryr!(cmd::count(tryr!(arg(1))));
            let n = tryr!(cmd::count(tryr!(arg(2))));
            off = o;
            num = n;
            i += 2;
        } else if eq(w, "return") {
            let n = tryr!(cmd::count(tryr!(arg(1))));
            let mut v = Vec::new();
            let mut j = i + 2;
            let end = j + tryr!(args_of(a, j, n, "RETURN")).len();
            while j < end {
                let f = s(&a[j]);
                if j + 2 < end + 1 && a.get(j + 1).is_some_and(|x| eq(x, "as")) && j + 2 < end {
                    v.push((f, s(&a[j + 2])));
                    j += 3;
                } else {
                    v.push((f.clone(), f));
                    j += 1;
                }
            }
            if n == 0 {
                nocontent = true;
            }
            ret = Some(v);
            i = end - 1;
        } else if eq(w, "sortby") {
            let f = s(tryr!(arg(1)));
            let Some(fi) = field_of(&f) else {
                return Reply::err(format!(
                    "Property `{}` not loaded nor in schema",
                    f.trim_start_matches('@')
                ));
            };
            let mut asc = true;
            if a.get(i + 2).is_some_and(|x| eq(x, "desc")) {
                asc = false;
                i += 1;
            } else if a.get(i + 2).is_some_and(|x| eq(x, "asc")) {
                i += 1;
            }
            if a.get(i + 2).is_some_and(|x| eq(x, "withcount")) {
                i += 1;
            }
            sortby = Some((fi, asc));
            i += 1;
        } else if eq(w, "inkeys") {
            let n = tryr!(cmd::count(tryr!(arg(1))));
            inkeys = Some(tryr!(args_of(a, i + 2, n, "INKEYS")).to_vec());
            i += 1 + n;
        } else if eq(w, "infields") {
            let n = tryr!(cmd::count(tryr!(arg(1))));
            let names = tryr!(args_of(a, i + 2, n, "INFIELDS"));
            infields = Some(names.iter().map(|x| s(x)).collect());
            i += 1 + n;
        } else if eq(w, "filter") {
            let f = s(tryr!(arg(1)));
            let Some(fi) = field_of(&f) else {
                return Reply::err(format!("Unknown field `{f}`"));
            };
            let b = |x: &[u8]| -> Result<(f64, bool), Reply> {
                let t = s(x);
                let (ex, t) = match t.strip_prefix('(') {
                    Some(r) => (true, r.to_string()),
                    None => (false, t),
                };
                let v = match t.to_ascii_lowercase().as_str() {
                    "inf" | "+inf" => f64::INFINITY,
                    "-inf" => f64::NEG_INFINITY,
                    _ => t.parse::<f64>().map_err(|_| Reply::err("Bad lower range"))?,
                };
                Ok((v, ex))
            };
            let (lo, le) = tryr!(b(tryr!(arg(2))));
            let (hi, he) = tryr!(b(tryr!(arg(3))));
            filters.push((fi, lo, le, hi, he));
            if filters.len() > MAX_FILTERS {
                return Reply::err("The query is too complex");
            }
            i += 3;
        } else if eq(w, "params") {
            let n = tryr!(cmd::count(tryr!(arg(1))));
            params.extend(tryr!(params_of(a, i + 2, n)));
            i += 1 + n;
        } else if eq(w, "dialect") {
            tryr!(cmd::count(tryr!(arg(1))));
            i += 1;
        } else if eq(w, "timeout") {
            time = tryr!(query_time(tryr!(arg(1))));
            i += 1;
        } else if eq(w, "language") {
            tryr!(english(tryr!(arg(1))));
            i += 1;
        } else if eq(w, "scorer") {
            if !eq(tryr!(arg(1)), "tfidf") {
                return Reply::err("Scoring functions other than TFIDF are not supported by this server");
            }
            i += 1;
        } else if NOT_SERVED.iter().any(|x| eq(w, x)) {
            return unsupported(w);
        } else {
            return Reply::err(format!("Unknown argument `{}` at position {}", s(w), i));
        }
        i += 1;
    }
    // (INFIELDS: text terms only match in these fields; the documents are kept for all queries of the index)
    let mask = infields.as_ref().map(|fs| fields_mask(&ix, fs));
    let cost = std::cell::OnceCell::new();
    let mut hits = tryr!(run_query(c, &ix, (&q, &params), verbatim, stop, mask, (&cost, time)));
    // (all that is done with them is a part of the query, and of its time)
    let cost = cost.get_or_init(|| Until::after(time));
    if let Some(ks) = &inkeys {
        let ks: HashSet<&Bytes> = ks.iter().collect();
        hits.retain(|(d, _)| ks.contains(&d.key));
    }
    for (fi, lo, le, hi, he) in &filters {
        let mut left = Vec::new();
        for hit in hits {
            let nums = &hit.0.nums[*fi];
            tryr!(cost.step(1 + nums.len()));
            if nums
                .iter()
                .any(|&x| (if *le { x > *lo } else { x >= *lo }) && (if *he { x < *hi } else { x <= *hi }))
            {
                left.push(hit);
            }
        }
        hits = left;
    }
    let total = hits.len();
    // (only the page is put in order: the ids make the order total)
    fn top<T>(hits: &mut Vec<T>, k: usize, cmp: &dyn Fn(&T, &T) -> std::cmp::Ordering) {
        if k < hits.len() {
            hits.select_nth_unstable_by(k, cmp);
            hits.truncate(k);
        }
        hits.sort_by(cmp);
    }
    let last = off.saturating_add(num);
    match sortby {
        Some((fi, asc)) => {
            // (a text is brought to lower case once, not for each pair)
            let mut by = Vec::with_capacity(hits.len());
            for hit in hits {
                tryr!(cost.step(1 + hit.0.text[fi].as_ref().map_or(0, String::len) / 16));
                by.push((sort_value(&hit.0, &ix, fi), hit));
            }
            top(&mut by, last, &|(a, (x, _)), (b, (y, _))| {
                let o = cmp_opt(a, b);
                // (a document without the value is last either way)
                let turned = !asc && a.is_some() && b.is_some();
                let o = if turned { o.reverse() } else { o };
                o.then(x.id.cmp(&y.id))
            });
            hits = by.into_iter().map(|(_, hit)| hit).collect();
        }
        None => top(&mut hits, last, &|(x, sx), (y, sy)| {
            cmp_num(*sy, *sx).then(x.id.cmp(&y.id))
        }),
    }
    let mut out = vec![Reply::Int(total as i64)];
    let shows = asked(&ix, ret.iter().flatten().map(|(f, _)| f.as_str()));
    json::work_anew();
    // (a field may be asked for many times)
    let mut room = super::Room::new();
    for (d, score) in hits.into_iter().skip(off).take(num) {
        out.push(Reply::Bulk(d.key.clone()));
        if withscores {
            out.push(Reply::Bulk(fmt_score(score).into_bytes()));
        }
        if let Err(e) = room.take(96 + d.key.len()) {
            return e;
        }
        if nocontent {
            continue;
        }
        let fields: Vec<Reply> = match &ret {
            None => {
                // (SORTBY: the sort key comes first)
                let mut v = Vec::new();
                let mut skip: Option<&str> = None;
                if let Some((fi, _)) = sortby {
                    let f = &ix.fields[fi];
                    if let Some(t) = d.shown(&ix, fi) {
                        let shown = match (&f.kind, d.nums[fi].first()) {
                            (Kind::Numeric, Some(x)) => fmt_g12(*x).into_bytes(),
                            _ => t,
                        };
                        v.push(Reply::Bulk(f.name.clone().into_bytes()));
                        v.push(Reply::Bulk(shown));
                        if !ix.json {
                            skip = Some(f.path.as_str());
                        }
                    }
                }
                for (k, x) in &d.content {
                    if let Err(e) = room.take(96 + k.len() + x.len()) {
                        return e;
                    }
                    if skip.is_some_and(|p| p.as_bytes() == k.as_slice()) {
                        continue;
                    }
                    v.push(Reply::Bulk(k.clone()));
                    v.push(Reply::Bulk(x.clone()));
                }
                v
            }
            Some(rs) => {
                let mut v = Vec::new();
                for (what, (_, alias)) in shows.iter().zip(rs) {
                    tryr!(cost.step(4 + d.content.len()));
                    let val = tryr!(value_of(c, &ix, &d, what));
                    if let Some(val) = val {
                        if let Err(e) = room.take(96 + val.len() + alias.len()) {
                            return e;
                        }
                        v.push(Reply::Bulk(alias.clone().into_bytes()));
                        v.push(Reply::Bulk(val));
                    }
                }
                v
            }
        };
        out.push(Reply::Array(fields));
    }
    Reply::Array(out)
}

fn fmt_score(x: f64) -> String {
    if x.is_infinite() {
        return if x > 0.0 { "inf".into() } else { "-inf".into() };
    }
    format!("{x}")
}

pub fn create(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if c.db != 0 && !c.loading {
        return Reply::err("Cannot create index on db != 0");
    }
    if let Err(e) = storable(&a[1..]) {
        return e;
    }
    let name = String::from_utf8_lossy(&a[1]).to_string();
    if c.kv
        .ft
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .idx
        .contains_key(&name)
    {
        return Reply::err("Index already exists");
    }
    // (what was taken before is taken again when it is read from the disk or from the primary)
    let there = c.kv.ft.lock().unwrap_or_else(|p| p.into_inner()).idx.len();
    if there >= MAX_INDEXES && !c.loading {
        return Reply::err(format!("There may be no more than {MAX_INDEXES} indexes"));
    }
    let ix = match parse_create(&name, &a[2..], !c.loading) {
        Ok(i) if i.prefixes.len() > MAX_PREFIXES => {
            return Reply::err(format!("An index is limited to {MAX_PREFIXES} prefixes"))
        }
        Ok(i) if i.stopwords.len() > MAX_STOPWORDS => {
            return Reply::err(format!("An index is limited to {MAX_STOPWORDS} stopwords"))
        }
        Ok(i) if text_fields(&i) > MAX_TEXT_FIELDS => return too_many_text_fields(),
        Ok(i) => i,
        Err(e) => return e,
    };
    // (the documents there now get their ids in the order the keys are found)
    let now = c.now;
    let mut keys: Vec<Bytes> = Vec::new();
    for g in c.lk.shards() {
        for e in g.all() {
            if !e.expired(now) && ix.takes(&e.key) {
                keys.push(e.key.clone());
            }
        }
    }
    crate::refuse::room(keys.len() * 200);
    if let Err(e) = save(c, &ix) {
        return e;
    }
    let mut ft = c.kv.ft.lock().unwrap_or_else(|p| p.into_inner());
    let ft = &mut *ft;
    for k in keys {
        doc_id(&mut ft.ids, &mut ft.next, &k);
    }
    ft.tell_ids(c.kv);
    Reply::Ok
}

/// Keeps the definition in the metadata (journal, snapshots, replicas) and in memory.
fn save(c: &mut Ctx, ix: &Index) -> Result<(), Reply> {
    let v = J::Arr(
        ix.args
            .iter()
            .map(|args| {
                J::Arr(
                    args.iter()
                        .map(|x| J::Str(String::from_utf8_lossy(x).to_string()))
                        .collect(),
                )
            })
            .collect(),
    )
    .to_text();
    let k = format!("{META_PREFIX}{}", ix.name);
    // (it stays, here and in the metadata, and is no key that counts. A small one is not refused by itself)
    if !c.loading {
        // (and it is read back from there as a tree)
        let n = ix.args.iter().map(Vec::len).sum::<usize>();
        crate::refuse::kept(6 * v.len() + 300 * n + 1000)?;
    }
    crate::refuse::commit();
    c.kv.meta_local(&k, Some(v.as_bytes().into()));
    c.journal(vec![b"RYNTAR.META".to_vec(), k.into_bytes(), v.into_bytes()]);
    Ok(())
}

/// An index from its metadata (`load` of the journal and snapshots).
pub fn load(ft: &mut Ft, name: &str, v: Option<&[u8]>) {
    ft.forget(name);
    let Some(v) = v else {
        ft.idx.shift_remove(name);
        return;
    };
    let Ok(J::Arr(parts)) = json::parse(v) else {
        return;
    };
    let mut ix: Option<Index> = None;
    for p in parts {
        let J::Arr(args) = p else { continue };
        let args: Vec<Bytes> = args
            .into_iter()
            .map(|x| match x {
                J::Str(s) => s.into_bytes(),
                x => x.to_text().into_bytes(),
            })
            .collect();
        match &mut ix {
            None => ix = parse_create(name, &args, false).ok(),
            Some(i) => {
                if add_fields(i, &args, false).is_ok() {
                    i.args.push(args);
                }
            }
        }
    }
    if let Some(i) = ix {
        ft.idx.insert(name.to_string(), Arc::new(i));
    }
}

pub fn dropindex(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let ix = match index_of(c, a) {
        Ok(i) => i,
        Err(e) => return e,
    };
    let dd = match a.get(2) {
        None => false,
        Some(w) if eq(w, "dd") && a.len() == 3 => true,
        _ => return cmd::syntax(),
    };
    if dd {
        // (looked at one by one, and no more of each than it takes: everyone else waits. What is built for a search may not
        // fit)
        let now = c.now;
        let mut recs = Vec::new();
        for g in c.lk.shards() {
            for e in g.all() {
                if !e.expired(now) && ix.takes(&e.key) && makes_doc(&ix, &e.val) {
                    recs.push(vec![b"DEL".to_vec(), e.key.clone()]);
                }
            }
        }
        let keys: Vec<Bytes> = recs.iter().map(|r| r[1].clone()).collect();
        c.journals(recs);
        for k in &keys {
            c.del(k);
        }
    }
    let k = format!("{META_PREFIX}{}", ix.name);
    crate::refuse::commit();
    c.kv.meta_local(&k, None);
    c.journal(vec![b"RYNTAR.UNMETA".to_vec(), k.into_bytes()]);
    Reply::Ok
}

/// FLUSHALL and FLUSHDB of database 0 drop every index, as in RediSearch.
pub fn drop_all(c: &mut Ctx) {
    if !c.kv.ft_on.load(std::sync::atomic::Ordering::Acquire) {
        return;
    }
    let names: Vec<String> =
        c.kv.ft
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .idx
            .keys()
            .cloned()
            .collect();
    for n in names {
        let k = format!("{META_PREFIX}{n}");
        c.kv.meta_local(&k, None);
        c.journal(vec![b"RYNTAR.UNMETA".to_vec(), k.into_bytes()]);
    }
}

pub fn list(c: &mut Ctx, _a: &[Bytes]) -> Reply {
    let ft = c.kv.ft.lock().unwrap_or_else(|p| p.into_inner());
    Reply::Array(ft.idx.keys().map(|k| Reply::Simple(k.clone())).collect())
}

pub fn alter(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let mut ix = match index_of(c, a) {
        Ok(i) => (*i).clone(),
        Err(e) => return e,
    };
    let mut i = 2;
    if let Some(w) = a.get(i).filter(|w| eq(w, "skipinitialscan")) {
        if !c.loading {
            return unsupported(w);
        }
        i += 1;
    }
    if !(a.get(i).is_some_and(|w| eq(w, "schema")) && a.get(i + 1).is_some_and(|w| eq(w, "add"))) {
        return Reply::err("Unknown action passed to ALTER SCHEMA");
    }
    let add = &a[i + 2..];
    if add.is_empty() {
        return Reply::err("No fields provided");
    }
    if let Err(e) = storable(add) {
        return e;
    }
    let had = text_fields(&ix);
    if let Err(e) = add_fields(&mut ix, add, !c.loading) {
        return e;
    }
    if text_fields(&ix) > MAX_TEXT_FIELDS.max(had) {
        return too_many_text_fields();
    }
    ix.args.push(add.to_vec());
    if let Err(e) = save(c, &ix) {
        return e;
    }
    Reply::Ok
}

pub fn tagvals(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let ix = match index_of(c, a) {
        Ok(i) => i,
        Err(e) => return e,
    };
    let f = String::from_utf8_lossy(&a[2]).to_string();
    let Some(fi) = ix.fields.iter().position(|x| x.name == f) else {
        return Reply::err(format!("No such field `{f}`"));
    };
    if !matches!(ix.fields[fi].kind, Kind::Tag { .. }) {
        return Reply::err(format!("Field `{f}` is not a tag field"));
    }
    // (the keys of `tag_df` are the values, each once)
    let vals = with_docs(c, &ix, |_, st| {
        let mut vals: Vec<String> = Vec::new();
        for (f, t) in st.tag_df.keys() {
            if *f == fi {
                vals.push(t.clone());
            }
        }
        vals.sort_unstable();
        vals
    });
    let vals = match vals {
        Ok(v) => v,
        Err(e) => return e,
    };
    match super::Room::new().many(vals.len(), vals.iter().map(String::len).sum()) {
        Ok(()) => Reply::Set(vals.into_iter().map(|v| Reply::Bulk(v.into_bytes())).collect()),
        Err(e) => e,
    }
}

pub fn info(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let Ok(ix) = index_of(c, a) else {
        return Reply::err("Unknown index name");
    };
    let counts = with_docs(c, &ix, |ds, st| {
        (ds.len(), st.df.len(), st.records, ds.keys().next_back().copied())
    });
    let (ndocs, nterms, records, with_max_id) = match counts {
        Ok(n) => n,
        Err(e) => return e,
    };
    let b = |s: &str| Reply::Simple(s.to_string());
    let bv = |s: &str| Reply::Bulk(s.as_bytes().to_vec());
    let mut attrs = Vec::new();
    for f in &ix.fields {
        let mut v = vec![b("identifier"), b(&f.path), b("attribute"), b(&f.name), b("type")];
        match &f.kind {
            Kind::Text { weight, nostem } => {
                v.push(b("TEXT"));
                v.push(b("WEIGHT"));
                v.push(bv(&fmt_num(*weight)));
                if *nostem {
                    v.push(b("NOSTEM"));
                }
            }
            Kind::Tag { sep, case } => {
                v.push(b("TAG"));
                v.push(b("SEPARATOR"));
                v.push(b(&(sep.unwrap_or(b',') as char).to_string()));
                if *case {
                    v.push(b("CASESENSITIVE"));
                }
            }
            Kind::Numeric => v.push(b("NUMERIC")),
            Kind::Geo => v.push(b("GEO")),
        }
        if f.sortable {
            v.push(b("SORTABLE"));
            if f.unf {
                v.push(b("UNF"));
            }
        }
        if f.noindex {
            v.push(b("NOINDEX"));
        }
        attrs.push(Reply::Array(v));
    }
    let max_id = {
        let ft = c.kv.ft.lock().unwrap_or_else(|p| p.into_inner());
        let top = with_max_id.unwrap_or(0);
        top.max(ft.next.min(ndocs as u64))
    };
    Reply::Array(vec![
        b("index_name"),
        b(&ix.name),
        b("index_options"),
        Reply::Array(vec![]),
        b("index_definition"),
        Reply::Array(vec![
            b("key_type"),
            b(if ix.json { "JSON" } else { "HASH" }),
            b("prefixes"),
            Reply::Array(
                ix.prefixes
                    .iter()
                    .map(|p| Reply::Simple(String::from_utf8_lossy(p).to_string()))
                    .collect(),
            ),
            b("default_score"),
            bv(&fmt_num(ix.score)),
        ]),
        b("attributes"),
        Reply::Array(attrs),
        b("num_docs"),
        Reply::Int(ndocs as i64),
        b("max_doc_id"),
        Reply::Int(max_id as i64),
        b("num_terms"),
        Reply::Int(nterms as i64),
        b("num_records"),
        Reply::Int(records as i64),
        b("hash_indexing_failures"),
        Reply::Int(0),
        b("indexing"),
        Reply::Int(0),
        b("percent_indexed"),
        b("1"),
    ])
}

// ---- FT.AGGREGATE ----

enum Step {
    Group {
        by: Vec<String>,
        reducers: Vec<(String, Vec<String>, String)>,
    },
    Sort {
        by: Vec<(String, bool)>,
        max: Option<usize>,
    },
    Limit(usize, usize),
}

type Row = indexmap::IndexMap<String, AV>;

#[derive(Clone, Debug, PartialEq)]
enum AV {
    S(Bytes),
    N(f64),
    L(Vec<AV>),
    Nil,
}

impl AV {
    fn reply(&self) -> Reply {
        match self {
            AV::S(s) => Reply::Bulk(s.clone()),
            AV::N(x) => Reply::Bulk(fmt_g12(*x).into_bytes()),
            AV::L(v) => Reply::Array(v.iter().map(AV::reply).collect()),
            AV::Nil => Reply::Nil,
        }
    }

    /// About the bytes a copy takes.
    fn held(&self) -> usize {
        match self {
            AV::S(s) => 32 + s.len(),
            AV::L(v) => 32 + v.iter().map(AV::held).sum::<usize>(),
            _ => 32,
        }
    }

    fn num(&self) -> Option<f64> {
        match self {
            AV::N(x) => Some(*x),
            AV::S(s) => std::str::from_utf8(s).ok()?.trim().parse().ok(),
            _ => None,
        }
    }

    /// What values have in common that are the same one: a number is told apart by more digits than are shown.
    fn same(&self) -> Same {
        match self {
            AV::Nil => (0, 0, Bytes::new()),
            AV::N(x) => (1, (x + 0.0).to_bits(), Bytes::new()),
            v => (2, 0, v.key()),
        }
    }

    fn key(&self) -> Bytes {
        match self {
            AV::S(s) => s.clone(),
            AV::N(x) => fmt_g12(*x).into_bytes(),
            AV::L(v) => v.iter().map(AV::key).collect::<Vec<_>>().join(&b','),
            AV::Nil => Bytes::new(),
        }
    }
}

/// See [`AV::same`].
type Same = (u8, u64, Bytes);

/// `%.12g`, as RediSearch prints numbers of an aggregation.
fn fmt_g12(x: f64) -> String {
    if x.is_nan() {
        return "nan".into();
    }
    if x.is_infinite() {
        return if x > 0.0 { "inf".into() } else { "-inf".into() };
    }
    if x == 0.0 {
        return "0".into();
    }
    let s = format!("{x:.11e}");
    let e: i32 = s.split_once('e').map_or(0, |(_, e)| e.parse().unwrap_or(0));
    if !(-4..12).contains(&e) {
        let s = format!("{:.11e}", x);
        let (m, ex) = s.split_once('e').unwrap_or((&s, "0"));
        let m = m.trim_end_matches('0').trim_end_matches('.');
        let ex: i32 = ex.parse().unwrap_or(0);
        return format!("{m}e{}{:02}", if ex < 0 { '-' } else { '+' }, ex.abs());
    }
    let dec = (11 - e).max(0) as usize;
    let s = format!("{:.*}", dec, x);
    if s.contains('.') {
        s.trim_end_matches('0').trim_end_matches('.').to_string()
    } else {
        s
    }
}

/// The rows in the order of the fields `by` (each rising or not), equal ones as they were. Field by field, each among the
/// rows that are equal so far: there may be a hundred thousand of both, and the clock is looked at between them.
fn sorted(rows: Vec<Row>, by: &[(String, bool)], cost: &Until) -> Result<Vec<Row>, Reply> {
    enum Key {
        None,
        Num(f64),
        Text(Bytes),
    }
    let mut order: Vec<usize> = (0..rows.len()).collect();
    // (the rows from one to the other are equal so far)
    let mut runs = vec![(0, rows.len())];
    let mut seen = HashSet::new();
    for (f, asc) in by {
        runs.retain(|(from, to)| to - from > 1);
        if runs.is_empty() {
            break;
        }
        cost.step(rows.len())?;
        // (one named again orders nothing more)
        if !seen.insert(f) {
            continue;
        }
        let there = |r: &&Row| r.get(f).is_some_and(|v| *v != AV::Nil);
        // (a column is one of numbers or one of texts: pairs compared either way would have no order)
        let numbers = rows.iter().filter(there).all(|r| r.get(f).and_then(AV::num).is_some());
        let key = |i: usize| match rows[i].get(f).filter(|v| **v != AV::Nil) {
            None => Key::None,
            Some(v) => match v.num().filter(|_| numbers) {
                Some(x) => Key::Num(x),
                None => Key::Text(v.key()),
            },
        };
        let cmp = |a: &Key, b: &Key| {
            let o = match (a, b) {
                (Key::Num(a), Key::Num(b)) => cmp_num(*a, *b),
                (Key::Text(a), Key::Text(b)) => a.cmp(b),
                (Key::None, Key::None) => std::cmp::Ordering::Equal,
                (Key::None, _) => std::cmp::Ordering::Less,
                (_, Key::None) => std::cmp::Ordering::Greater,
                (Key::Num(_), _) => std::cmp::Ordering::Less,
                (_, Key::Num(_)) => std::cmp::Ordering::Greater,
            };
            if *asc {
                o
            } else {
                o.reverse()
            }
        };
        let mut next = Vec::new();
        for (from, to) in runs {
            let n = to - from;
            cost.step(4 * n * (1 + n.ilog2() as usize))?;
            let mut part: Vec<(Key, usize)> = order[from..to].iter().map(|&i| (key(i), i)).collect();
            part.sort_by(|a, b| cmp(&a.0, &b.0));
            let mut at = from;
            for same in part.chunk_by(|a, b| cmp(&a.0, &b.0).is_eq()) {
                next.push((at, at + same.len()));
                at += same.len();
            }
            for (to, (_, i)) in order[from..to].iter_mut().zip(&part) {
                *to = *i;
            }
        }
        runs = next;
    }
    let mut rows: Vec<Option<Row>> = rows.into_iter().map(Some).collect();
    Ok(order.into_iter().filter_map(|i| rows[i].take()).collect())
}

fn reducer_default_name(f: &str, args: &[String]) -> String {
    let mut n = format!("__generated_alias{}", f.to_lowercase());
    for a in args {
        n.push_str(&a.trim_start_matches('@').to_lowercase());
    }
    n
}

fn reduce(f: &str, args: &[String], rows: &[Row]) -> Result<AV, Reply> {
    let field = args
        .first()
        .map(|a| a.trim_start_matches('@').to_string())
        .unwrap_or_default();
    let vals = || rows.iter().map(|r| r.get(&field).cloned().unwrap_or(AV::Nil));
    let nums = || vals().filter_map(|v| v.num()).collect::<Vec<f64>>();
    Ok(match f.to_lowercase().as_str() {
        "count" => AV::N(rows.len() as f64),
        "count_distinct" | "count_distinctish" => {
            let s: HashSet<_> = vals().filter(|v| *v != AV::Nil).map(|v| v.same()).collect();
            AV::N(s.len() as f64)
        }
        "sum" => AV::N(nums().iter().sum()),
        "min" => nums()
            .into_iter()
            .reduce(|a, b| if b < a { b } else { a })
            .map(AV::N)
            .unwrap_or(AV::N(f64::INFINITY)),
        "max" => nums()
            .into_iter()
            .reduce(|a, b| if b > a { b } else { a })
            .map(AV::N)
            .unwrap_or(AV::N(f64::NEG_INFINITY)),
        "avg" => {
            let n = nums();
            if n.is_empty() {
                AV::N(f64::NAN)
            } else {
                AV::N(n.iter().sum::<f64>() / n.len() as f64)
            }
        }
        "tolist" => {
            let mut seen = HashSet::new();
            AV::L(vals().filter(|v| *v != AV::Nil && seen.insert(v.same())).collect())
        }
        "first_value" => {
            let (by, desc) = match args.get(1..).unwrap_or_default() {
                [] => return Ok(vals().find(|v| *v != AV::Nil).unwrap_or(AV::Nil)),
                [w, by] if w.eq_ignore_ascii_case("by") => (by, false),
                [w, by, o] if w.eq_ignore_ascii_case("by") && o.eq_ignore_ascii_case("asc") => (by, false),
                [w, by, o] if w.eq_ignore_ascii_case("by") && o.eq_ignore_ascii_case("desc") => (by, true),
                _ => {
                    return Err(Reply::err(
                        "Bad arguments for FIRST_VALUE: expected `BY @field [ASC|DESC]`",
                    ))
                }
            };
            let by = by.trim_start_matches('@');
            let there: Vec<(&Row, &AV)> = rows
                .iter()
                .filter_map(|r| Some((r, r.get(by).filter(|v| **v != AV::Nil)?)))
                .collect();
            // (numbers or texts, as a column that is sorted by)
            let numbers = there.iter().all(|(_, v)| v.num().is_some());
            let before = |a: &AV, b: &AV| {
                let o = match (a.num(), b.num()) {
                    (Some(a), Some(b)) if numbers => cmp_num(a, b),
                    _ => a.key().cmp(&b.key()),
                };
                (if desc { o.reverse() } else { o }).is_lt()
            };
            let first = there.into_iter().reduce(|a, b| if before(b.1, a.1) { b } else { a });
            let row = first.map(|(r, _)| r).or(rows.first());
            row.and_then(|r| r.get(&field)).cloned().unwrap_or(AV::Nil)
        }
        _ => return Err(Reply::err(format!("No such reducer `{f}`"))),
    })
}

pub fn aggregate(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let Ok(ix) = index_of(c, a) else {
        return no_such_index(&a[1]);
    };
    let s = |b: &[u8]| String::from_utf8_lossy(b).to_string();
    let q = s(&a[2]);
    // (the property, and the name it gets)
    let mut load: Vec<(String, String)> = Vec::new();
    let mut load_all = false;
    let mut steps: Vec<Step> = Vec::new();
    let mut verbatim = false;
    let mut time = QUERY_TIME;
    let mut params: Vec<(String, String)> = Vec::new();
    let mut i = 3;
    let count = |i: usize| -> Result<usize, Reply> {
        a.get(i)
            .ok_or_else(|| Reply::err("Bad arguments: Expected an argument, but none provided"))
            .and_then(|b| cmd::count(b))
    };
    while i < a.len() {
        let w = &a[i];
        if eq(w, "verbatim") {
            verbatim = true;
            i += 1;
        } else if eq(w, "load") {
            if a.get(i + 1).is_some_and(|x| x == b"*") {
                load_all = true;
                i += 2;
                continue;
            }
            let n = tryr!(count(i + 1));
            let names = tryr!(args_of(a, i + 2, n, "LOAD"));
            let mut j = 0;
            while let Some(f) = names.get(j) {
                let f = s(f).trim_start_matches('@').to_string();
                let named = names.get(j + 1).filter(|x| eq(x, "as")).and(names.get(j + 2));
                j += if named.is_some() { 3 } else { 1 };
                let name = named.map_or(f.clone(), |x| s(x));
                load.push((f, name));
            }
            i += 2 + n;
        } else if eq(w, "groupby") {
            let n = tryr!(count(i + 1));
            let by = tryr!(args_of(a, i + 2, n, "GROUPBY"));
            let by: Vec<String> = by.iter().map(|x| s(x)).collect();
            if let Some(b) = by.iter().find(|b| !b.starts_with('@')) {
                return Reply::err(
                    "Bad arguments for GROUPBY: Unknown property `".to_string() + b + "`. Did you mean `@" + b + "`?",
                );
            }
            i += 2 + n;
            let mut reducers = Vec::new();
            while a.get(i).is_some_and(|x| eq(x, "reduce")) {
                let f = s(&tryr!(args_of(a, i + 1, 1, "REDUCE"))[0]);
                let n = tryr!(count(i + 2));
                let args = tryr!(args_of(a, i + 3, n, &f.to_uppercase()));
                let args: Vec<String> = args.iter().map(|x| s(x)).collect();
                i += 3 + n;
                let most = match f.to_lowercase().as_str() {
                    "count" => 0,
                    "first_value" => 4,
                    _ => 1,
                };
                if args.len() > most {
                    return Reply::err(format!("Bad arguments for {}: too many of them", f.to_uppercase()));
                }
                if args.is_empty() && most > 0 {
                    return Reply::err(format!(
                        "Bad arguments for {}: Expected an argument, but none provided",
                        f.to_uppercase()
                    ));
                }
                let mut name = reducer_default_name(&f, &args);
                if a.get(i).is_some_and(|x| eq(x, "as")) {
                    name = s(&tryr!(args_of(a, i + 1, 1, "AS"))[0]);
                    i += 2;
                }
                reducers.push((f, args, name));
            }
            // (a property named again changes neither the groups nor what is shown of them)
            let mut seen = HashSet::new();
            let by = by.iter().map(|b| b.trim_start_matches('@').to_string());
            steps.push(Step::Group {
                by: by.filter(|b| seen.insert(b.clone())).collect(),
                reducers,
            });
        } else if eq(w, "sortby") {
            let n = tryr!(count(i + 1));
            let args = tryr!(args_of(a, i + 2, n, "SORTBY"));
            let args: Vec<String> = args.iter().map(|x| s(x)).collect();
            i += 2 + n;
            let mut by = Vec::new();
            let mut j = 0;
            while j < args.len() {
                let f = args[j].trim_start_matches('@').to_string();
                let mut asc = true;
                if args.get(j + 1).is_some_and(|x| x.eq_ignore_ascii_case("desc")) {
                    asc = false;
                    j += 1;
                } else if args.get(j + 1).is_some_and(|x| x.eq_ignore_ascii_case("asc")) {
                    j += 1;
                }
                by.push((f, asc));
                j += 1;
            }
            let mut max = None;
            if a.get(i).is_some_and(|x| eq(x, "max")) {
                max = Some(tryr!(count(i + 1)));
                i += 2;
            }
            steps.push(Step::Sort { by, max });
        } else if eq(w, "limit") {
            let o = tryr!(count(i + 1));
            let n = tryr!(count(i + 2));
            steps.push(Step::Limit(o, n));
            i += 3;
        } else if eq(w, "params") {
            let n = tryr!(count(i + 1));
            params.extend(tryr!(params_of(a, i + 2, n)));
            i += 2 + n;
        } else if eq(w, "dialect") {
            tryr!(count(i + 1));
            i += 2;
        } else if eq(w, "timeout") {
            tryr!(count(i + 1));
            time = tryr!(query_time(&a[i + 1]));
            i += 2;
        } else if eq(w, "apply") || eq(w, "filter") || eq(w, "withcursor") {
            return Reply::err(format!("{} is not supported by this server", s(w).to_uppercase()));
        } else {
            return Reply::err(format!("Unknown argument `{}`", s(w)));
        }
    }
    // (fields the steps name are read from the documents; sort keys are shown with the loaded fields)
    let mut refs: Vec<String> = Vec::new();
    let mut shown_extra: Vec<String> = Vec::new();
    let mut known: HashSet<String> = load.iter().map(|(_, n)| n.clone()).collect();
    // (the properties there are before a step; with `LOAD *` a document may have any)
    let mut there: Option<HashSet<&str>> = (!load_all).then(|| {
        let names = ix.fields.iter().map(|f| f.name.as_str());
        names.chain(load.iter().map(|(_, n)| n.as_str())).collect()
    });
    let unknown = |there: &Option<HashSet<&str>>, f: &str| there.as_ref().is_some_and(|t| !t.contains(f));
    for st in &steps {
        match st {
            Step::Group { by, reducers } => {
                if let Some(b) = by.iter().find(|b| unknown(&there, b)) {
                    return Reply::err(format!("No such property `{b}`"));
                }
                for (_, args, _) in reducers {
                    // (the property, and the one of FIRST_VALUE ... BY)
                    let named = args.first().into_iter().chain(args.get(2));
                    for f in named.map(|f| f.trim_start_matches('@')) {
                        if unknown(&there, f) {
                            return Reply::err(format!("Property `{f}` not present in document or pipeline"));
                        }
                    }
                }
                let after = by.iter().chain(reducers.iter().map(|(_, _, name)| name));
                there = Some(after.map(String::as_str).collect());
                refs.extend(by.iter().cloned());
                for (_, args, _) in reducers {
                    refs.extend(
                        args.iter()
                            .filter(|x| x.starts_with('@'))
                            .map(|x| x.trim_start_matches('@').to_string()),
                    );
                }
            }
            Step::Sort { by, .. } => {
                for (f, _) in by {
                    if unknown(&there, f) {
                        return Reply::err(format!("Property `{f}` not loaded nor in schema"));
                    }
                    refs.push(f.clone());
                    if known.insert(f.clone()) {
                        shown_extra.push(f.clone());
                    }
                }
            }
            Step::Limit(..) => {}
        }
    }
    let cost = std::cell::OnceCell::new();
    let hits = tryr!(run_query(c, &ix, (&q, &params), verbatim, true, None, (&cost, time)));
    // (all that is done with them is a part of the query, and of its time)
    let cost = cost.get_or_init(|| Until::after(time));
    let mut rows: Vec<Row> = Vec::new();
    // (the rows are copies of the documents)
    let mut room = super::Room::new();
    let load: Vec<(String, String)> = {
        let mut seen = HashSet::new();
        load.into_iter().filter(|(_, n)| seen.insert(n.clone())).collect()
    };
    let loads = asked(&ix, load.iter().map(|(f, _)| f.as_str()));
    json::work_anew();
    // (sortable fields are there without LOAD; LOAD adds the others)
    let loaded: HashSet<&str> = load.iter().map(|(_, n)| n.as_str()).collect();
    let refs: HashSet<String> = refs.into_iter().collect();
    let wanted = |f: &Field| load_all || loaded.contains(f.name.as_str()) || f.sortable || refs.contains(&f.name);
    let fields: Vec<(usize, &Field)> = ix.fields.iter().enumerate().filter(|(_, f)| wanted(f)).collect();
    for (d, _) in &hits {
        let mut r = Row::new();
        tryr!(cost.step(fields.len() + load.len() * (1 + d.content.len())));
        for &(fi, f) in &fields {
            if let Some(t) = d.shown(&ix, fi) {
                let v = match (&f.kind, d.nums[fi].first()) {
                    (Kind::Numeric, Some(x)) if !loaded.contains(f.name.as_str()) => AV::N(*x),
                    _ => AV::S(t),
                };
                r.insert(f.name.clone(), v);
            }
        }
        for (what, (_, name)) in loads.iter().zip(&load) {
            if let Some(v) = tryr!(value_of(c, &ix, d, what)) {
                r.insert(name.clone(), AV::S(v));
            }
        }
        if load_all {
            for (k, v) in &d.content {
                r.entry(String::from_utf8_lossy(k).to_string())
                    .or_insert(AV::S(v.clone()));
            }
        }
        // (only what LOAD named, the sortables and later steps show up)
        tryr!(room.take(r.iter().map(|(k, v)| 96 + k.len() + v.held()).sum()));
        rows.push(r);
    }
    let shown: Option<Vec<String>> = if load_all {
        None
    } else {
        Some(
            load.iter()
                .map(|(_, n)| n.clone())
                .chain(shown_extra.iter().cloned())
                .collect(),
        )
    };
    let mut grouped = false;
    for st in &steps {
        match st {
            Step::Group { by, reducers } => {
                grouped = true;
                let mut groups: indexmap::IndexMap<Vec<Same>, (Vec<AV>, Vec<Row>)> = indexmap::IndexMap::new();
                for r in rows.drain(..) {
                    tryr!(cost.step(4 * (1 + by.len())));
                    let vals: Vec<AV> = by.iter().map(|b| r.get(b).cloned().unwrap_or(AV::Nil)).collect();
                    // (twice: the values and the key made of them, held for each group)
                    let size = vals.iter().map(|v| 64 + 2 * v.held()).sum::<usize>();
                    tryr!(super::Room::new().take(size));
                    let k: Vec<_> = vals.iter().map(AV::same).collect();
                    if !groups.contains_key(&k) {
                        tryr!(room.take(size));
                    }
                    groups.entry(k).or_insert_with(|| (vals, Vec::new())).1.push(r);
                }
                for (_, (vals, members)) in groups {
                    let mut r = Row::new();
                    for (b, v) in by.iter().zip(vals) {
                        r.insert(b.clone(), v);
                    }
                    for (f, args, name) in reducers {
                        tryr!(cost.step(4 * (1 + members.len())));
                        let v = tryr!(reduce(f, args, &members));
                        tryr!(room.take(96 + name.len() + v.held()));
                        r.insert(name.clone(), v);
                    }
                    rows.push(r);
                }
            }
            Step::Sort { by, max } => {
                rows = tryr!(sorted(rows, by, cost));
                if let Some(m) = max {
                    rows.truncate(*m);
                }
            }
            Step::Limit(o, n) => {
                tryr!(cost.step(1 + rows.len()));
                rows = rows.into_iter().skip(*o).take(*n).collect();
            }
        }
    }
    let total = if grouped { rows.len() } else { hits.len() };
    let mut shown_room = super::Room::new();
    let mut out = vec![Reply::Int(total as i64)];
    for r in rows {
        tryr!(cost.step(1 + shown.as_ref().map_or(0, Vec::len)));
        let mut v = Vec::new();
        match (&shown, grouped) {
            (Some(sh), false) => {
                for k in sh {
                    if let Some(x) = r.get(k) {
                        v.push(Reply::Bulk(k.clone().into_bytes()));
                        v.push(x.reply());
                    }
                }
            }
            _ => {
                for (k, x) in &r {
                    v.push(Reply::Bulk(k.clone().into_bytes()));
                    v.push(x.reply());
                }
            }
        }
        out.push(tryr!(shown_room.fit(Reply::Array(v))));
    }
    Reply::Array(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        /// Documents built on this thread.
        pub(super) static BUILT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    fn words(t: &str) -> Vec<Bytes> {
        t.split(' ').map(|w| w.as_bytes().to_vec()).collect()
    }

    /// Whether a value makes a document is told without making it, and is the same.
    #[test]
    fn documents_are_told_without_being_built() {
        let hash = |pairs: &[(&str, &str)]| {
            let mut h = crate::types::Hash::new();
            for (k, v) in pairs {
                h.insert(k.as_bytes().to_vec(), v.as_bytes().to_vec());
            }
            Value::Hash(h)
        };
        let doc = |t: &str| Value::Json(Box::new(json::Doc::new(json::parse(t.as_bytes()).unwrap())));
        let long = "7".repeat(300_000);
        let values = [
            hash(&[("t", "some words"), ("n", "1"), ("g", "1,2")]),
            hash(&[("t", "x"), ("n", "one")]),
            hash(&[("g", "1,2,3")]),
            hash(&[("g", "1;2")]),
            hash(&[("t", &long), ("n", &long)]),
            hash(&[("t", &long), ("n", "x")]),
            hash(&[]),
            doc(r#"{"t":["a","b"],"n":[1,null,2],"g":"1,2"}"#),
            doc(r#"{"t":1,"n":"x"}"#),
            doc(r#"{"n":[[1]]}"#),
            doc(r#"{"g":["1,2","3"]}"#),
            doc("[1]"),
            Value::Str(b"x".to_vec()),
        ];
        let many: String = (0..20).map(|i| format!(" t AS t{i} TEXT")).collect();
        let (mut yes, mut no) = (0, 0);
        for on in ["HASH", "JSON"] {
            for schema in [
                "t TEXT",
                "t TEXT n NUMERIC",
                "g GEO t TAG n NUMERIC",
                "n NUMERIC NOINDEX g GEO",
                &format!("t TAG{many} n NUMERIC"),
            ] {
                let mut args = words(&format!("ON {on} SCHEMA {schema}"));
                if on == "JSON" {
                    for w in args.iter_mut().filter(|w| w.len() == 1) {
                        *w = [b"$.", &w[..]].concat();
                    }
                }
                let ix = parse_create("i", &args, true).unwrap_or_else(|e| panic!("{e:?}"));
                for v in &values {
                    let want = build_doc(&ix, b"k", v, 0).is_some();
                    assert_eq!(makes_doc(&ix, v), want, "{on} {schema}: {v:.200?}");
                    (yes, no) = (yes + want as usize, no + !want as usize);
                }
            }
        }
        assert!(yes > 20 && no > 20, "{yes} {no}");
    }

    /// A schema that names one value a thousand times reads it a few times; those that are short are all read.
    #[test]
    fn one_value_under_many_names_is_not_read_for_each() {
        let fields: String = (0..500).map(|i| format!(" f AS n{i} TAG s AS s{i} TAG")).collect();
        let ix = parse_create("i", &words(&format!("SCHEMA{fields}")), true).unwrap_or_else(|e| panic!("{e:?}"));
        let mut h = crate::types::Hash::new();
        h.insert(b"f".to_vec(), b"a,".repeat(250_000));
        h.insert(b"s".to_vec(), b"x,y".to_vec());
        let d = build_doc(&ix, b"k", &Value::Hash(h), 0).unwrap();
        let of = |n: usize| d.tags.iter().filter(|t| t.len() == n).count();
        assert!((8..=10).contains(&of(1)), "{}", of(1));
        assert_eq!(of(2), ix.fields.len() / 2);
    }

    #[test]
    fn an_index_is_dropped_with_its_documents_and_none_is_built() {
        let kv = crate::Kv::open(crate::Config::default()).unwrap();
        let call = |t: &str| kv.call(words(t));
        call("FT.CREATE i PREFIX 1 d: SCHEMA t TEXT n NUMERIC");
        for i in 0..50 {
            call(&format!(
                "HSET d:{i} t word n {}",
                if i % 5 == 0 { "none" } else { "1" }
            ));
        }
        let before = BUILT.get();
        assert_eq!(call("FT.DROPINDEX i DD"), Reply::Ok);
        assert_eq!(BUILT.get(), before);
        // (those that were no documents stay)
        assert_eq!(call("DBSIZE"), Reply::Int(10));
    }

    #[test]
    fn tokens_and_numbers() {
        let stop: HashSet<String> = STOPWORDS.iter().map(|s| s.to_string()).collect();
        assert_eq!(
            tokenize("The Running-dogs, x\\-ray", &stop),
            vec!["running", "dogs", "x-ray"]
        );
        assert_eq!(idf(3, 1), 2.0);
        assert_eq!(idf(3, 2), 1.0);
        assert_eq!(fmt_g12(7.0 / 3.0), "2.33333333333");
        assert_eq!(fmt_g12(15.0), "15");
    }

    #[test]
    fn rows_are_in_the_order_of_all_fields() {
        let row = |a: AV, b: AV, i: usize| {
            let mut r = Row::new();
            r.insert("a".into(), a);
            if b != AV::Nil {
                r.insert("b".into(), b);
            }
            r.insert("i".into(), AV::N(i as f64));
            r
        };
        let rows: Vec<Row> = (0..200usize)
            .map(|i| {
                let b = if i % 7 == 0 {
                    AV::Nil
                } else {
                    AV::S(format!("t{}", i % 5).into_bytes())
                };
                row(AV::N((i % 3) as f64), b, i)
            })
            .collect();
        let by = [
            ("a".to_string(), false),
            ("a".to_string(), true),
            ("b".to_string(), true),
        ];
        let got: Vec<usize> = sorted(rows, &by, &Until::new())
            .unwrap_or_default()
            .iter()
            .filter_map(|r| r.get("i")?.num())
            .map(|x| x as usize)
            .collect();
        let mut want: Vec<usize> = (0..200).collect();
        want.sort_by_key(|i| (std::cmp::Reverse(i % 3), (i % 7 != 0).then_some(i % 5)));
        assert_eq!(got, want);
    }
}
