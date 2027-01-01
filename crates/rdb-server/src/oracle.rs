//! Differential oracle for the search path (plan task 0.4): random mappings, documents and search requests, each
//! request run through the legacy executor and through the new one (`exec::with_legacy`), the two responses
//! compared as whole JSON documents (only `took` is ignored).
//!
//! The run also checks itself: that the generated requests are valid (mostly HTTP 200), that they find documents,
//! and that the comparator reports differences. Extended seeds (`run_seed_with(.., ext: true, ..)`) add more field
//! types, `_doc` orders, deep `from`, `terminate_after`, an alias with a filter, `_count`, scrolls, and
//! `_delete_by_query`/`_update_by_query` on two identical servers.
//!
//! Layout of the generator (extended by later stages: geo, vectors, ES|QL): [`Gen::gen_mapping`],
//! [`Gen::gen_docs`], [`Gen::gen_query`], [`Gen::gen_sort`], [`Gen::gen_aggs`], [`Gen::gen_request`].
//! Everything derives from one seed; a failure prints the seed, the mapping, the request and the first difference.

use crate::api::{Server, ServerConf};
use crate::btree::BTreeMap;
use crate::exec;
use crate::http::Request;
use rdb_common::sync::Arc;
use serde_json::{json, Map, Value as J};

// ---------------------------------------------------------------------------------------------------------------
// Random numbers

/// xorshift64* seeded through splitmix64: small, deterministic, no dependency.
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn new(seed: u64) -> Self {
        let mut z = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        Rng((z ^ (z >> 31)) | 1)
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// Uniform in `0..n` (`0` when `n == 0`).
    fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next() % n
        }
    }

    /// Uniform in `lo..=hi`.
    fn range(&mut self, lo: i64, hi: i64) -> i64 {
        lo + self.below((hi - lo + 1) as u64) as i64
    }

    fn chance(&mut self, p: f64) -> bool {
        ((self.next() >> 11) as f64 / (1u64 << 53) as f64) < p
    }

    fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.below(xs.len() as u64) as usize]
    }

    /// Skewed towards small values (a few values are frequent, most are rare).
    fn skewed(&mut self, n: u64) -> u64 {
        let m = self.below(n) + 1;
        self.below(m)
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Schema

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Kind {
    Keyword,
    Long,
    Integer,
    Double,
    Date,
    Bool,
    Ip,
    Text,
    // the kinds below appear only in extended schemas (`Gen::new_ext`)
    Float,
    HalfFloat,
    Short,
    Byte,
    Version,
    /// `scaled_float` with a scaling factor of 100
    Scaled,
    ULong,
    /// keyword with the `lowercase` normalizer
    KwNorm,
    Geo,
}

impl Kind {
    fn es_type(self) -> &'static str {
        match self {
            Kind::Keyword => "keyword",
            Kind::Long => "long",
            Kind::Integer => "integer",
            Kind::Double => "double",
            Kind::Date => "date",
            Kind::Bool => "boolean",
            Kind::Ip => "ip",
            Kind::Text => "text",
            Kind::Float => "float",
            Kind::HalfFloat => "half_float",
            Kind::Short => "short",
            Kind::Byte => "byte",
            Kind::Version => "version",
            Kind::Scaled => "scaled_float",
            Kind::ULong => "unsigned_long",
            Kind::KwNorm => "keyword",
            Kind::Geo => "geo_point",
        }
    }

    /// The mapping of a field of this kind.
    fn mapping(self) -> J {
        match self {
            Kind::Scaled => json!({"type": self.es_type(), "scaling_factor": 100}),
            Kind::KwNorm => json!({"type": self.es_type(), "normalizer": "lowercase"}),
            _ => json!({"type": self.es_type()}),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Field {
    /// Full path (`items.sku` inside the nested object).
    name: String,
    kind: Kind,
    multi: bool,
    /// Number of distinct values (dates: hours in the time span).
    card: u64,
    /// Multiplier of generated integers (wide-range longs).
    scale: i64,
}

impl Field {
    fn new(name: &str, kind: Kind, multi: bool, card: u64) -> Self {
        Field {
            name: name.into(),
            kind,
            multi,
            card,
            scale: 1,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Nested {
    path: String,
    fields: Vec<Field>,
    /// a nested path inside this one (`items.parts`, extended schemas)
    sub: Option<Box<Nested>>,
}

#[derive(Clone, Debug)]
pub(crate) struct Schema {
    shards: u64,
    fields: Vec<Field>,
    nested: Option<Nested>,
    /// `index.sort.field` and `index.sort.order` (extended schemas only)
    sort: Option<(String, &'static str)>,
}

impl Schema {
    /// The body of the index creation request.
    pub(crate) fn create_body(&self) -> J {
        let mut props = Map::new();
        for f in &self.fields {
            props.insert(f.name.clone(), f.kind.mapping());
        }
        fn nested_props(n: &Nested) -> J {
            let mut inner = Map::new();
            for f in &n.fields {
                let short = f.name.strip_prefix(&format!("{}.", n.path)).unwrap_or(&f.name);
                inner.insert(short.into(), f.kind.mapping());
            }
            if let Some(sub) = &n.sub {
                let short = sub.path.strip_prefix(&format!("{}.", n.path)).unwrap_or(&sub.path);
                inner.insert(short.into(), nested_props(sub));
            }
            json!({"type": "nested", "properties": inner})
        }
        if let Some(n) = &self.nested {
            props.insert(n.path.clone(), nested_props(n));
        }
        let mut settings = json!({"number_of_shards": self.shards, "number_of_replicas": 0});
        if let Some((field, order)) = &self.sort {
            settings["index.sort.field"] = json!(field);
            settings["index.sort.order"] = json!(order);
        }
        json!({
            "settings": settings,
            "mappings": {"properties": props},
        })
    }
}

const WORDS: &[&str] = &[
    "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel", "india", "juliet", "kilo", "lima",
    "mike", "november", "oscar", "papa", "quebec", "romeo", "sierra", "tango", "uniform", "victor", "whiskey", "xray",
    "yankee", "zulu", "red", "green", "blue", "black", "white", "river", "stone", "cloud", "night", "storm", "the",
    "of", "and", "quick",
];

/// 2020-01-01T00:00:00Z in epoch milliseconds.
const BASE_MS: i64 = 1_577_836_800_000;
const HOUR_MS: i64 = 3_600_000;
/// Three years of hours.
const DATE_HOURS: u64 = 3 * 365 * 24;

/// Days since 1970-01-01 to (year, month, day) in the proleptic Gregorian calendar.
fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

fn iso(ms: i64) -> String {
    let (y, m, d) = civil(ms.div_euclid(86_400_000));
    let rem = ms.rem_euclid(86_400_000);
    let (h, mi, s, milli) = (rem / HOUR_MS, rem / 60_000 % 60, rem / 1000 % 60, rem % 1000);
    if milli != 0 {
        format!("{y:04}-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}.{milli:03}Z")
    } else {
        format!("{y:04}-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}Z")
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Generator

/// One generated search: the body, and whether a second page is to be fetched with `search_after`.
pub(crate) struct GenReq {
    pub(crate) body: J,
    pub(crate) follow: bool,
    /// Deliberately invalid (ES answers 400): checks that errors are the same both ways.
    pub(crate) invalid: bool,
}

pub(crate) struct Gen {
    r: Rng,
    s: Schema,
    /// Ids handed out so far (`d0..dN`).
    next_id: u64,
    /// A sample of indexed texts, for phrases that exist.
    texts: Vec<String>,
    /// Extended generation (`new_ext`): more field types, index sorts, and leaf queries with edge cases of
    /// value conversion. Off, the generated streams are exactly those of earlier versions.
    ext: bool,
    /// Aggregation-focused generation (`new_aggs`, extended too): most requests carry aggregations of the
    /// shapes block-mode collection covers (plan stage 5) and of some it leaves to the legacy collector,
    /// over a schema with a time-ordered date (`seq`), a time-ordered number (`seq_n`) and integers large
    /// enough for sums to leave the exact doubles across segments (`n_e13`). Off, the streams are unchanged.
    aggs: bool,
    /// Full-text-focused generation (`new_text`, extended too): scored requests ranked by `_score` over
    /// `term`/`match`/`match_phrase`/`multi_match` and `bool` mixes of them with filters (plan stage 6: the
    /// sparse scorers against the legacy dense scores, compared exactly).
    text: bool,
    /// Term-matching generation on top of `text` (`new_terms`): fuzzy queries over text fields, `prefix`,
    /// `wildcard` and `regexp` over them, `multi_match` of the field-centric types (with fuzziness,
    /// `bool_prefix`), `dis_max` and `query_string`. Off, the streams are unchanged.
    terms: bool,
    /// `inner_hits` definitions handed out so far (their names)
    next_ih: u64,
}

impl Gen {
    pub(crate) fn new(seed: u64) -> Self {
        Gen {
            r: Rng::new(seed),
            s: Schema {
                shards: 1,
                fields: vec![],
                nested: None,
                sort: None,
            },
            next_id: 0,
            texts: vec![],
            ext: false,
            aggs: false,
            text: false,
            terms: false,
            next_ih: 0,
        }
    }

    /// A full-text-focused generator (see `text`).
    pub(crate) fn new_text(seed: u64) -> Self {
        let mut g = Gen::new_ext(seed);
        g.text = true;
        g
    }

    /// A term-matching generator (see `terms`).
    pub(crate) fn new_terms(seed: u64) -> Self {
        let mut g = Gen::new_text(seed);
        g.terms = true;
        g
    }

    /// An aggregation-focused generator (see `aggs`).
    pub(crate) fn new_aggs(seed: u64) -> Self {
        let mut g = Gen::new_ext(seed);
        g.aggs = true;
        g
    }

    /// A generator of extended schemas and queries (see `ext`).
    pub(crate) fn new_ext(seed: u64) -> Self {
        let mut g = Gen::new(seed);
        g.ext = true;
        g
    }

    /// A random mapping: 2–4 keywords (one multi-valued, one low-cardinality), 2–3 longs/integers (one
    /// multi-valued), a double, a date, a boolean, an ip, 1–2 texts, optionally a nested object; 1–3 shards.
    pub(crate) fn gen_mapping(&mut self) -> Schema {
        let r = &mut self.r;
        let mut f = vec![
            Field::new("kw_multi", Kind::Keyword, true, 40),
            Field::new("kw_low", Kind::Keyword, false, 4),
        ];
        if r.chance(0.6) {
            f.push(Field::new("kw_high", Kind::Keyword, false, 400));
        }
        if r.chance(0.4) {
            f.push(Field::new("kw_mid", Kind::Keyword, r.chance(0.3), 20));
        }
        f.push(Field::new("n_multi", Kind::Long, true, 60));
        f.push(Field::new("n_int", Kind::Integer, false, 500));
        if r.chance(0.5) {
            let mut big = Field::new("n_big", Kind::Long, false, 2000);
            big.scale = 1_000_000_007;
            f.push(big);
        }
        f.push(Field::new("price", Kind::Double, false, 200));
        f.push(Field::new("ts", Kind::Date, r.chance(0.2), DATE_HOURS));
        f.push(Field::new("flag", Kind::Bool, false, 2));
        f.push(Field::new("addr", Kind::Ip, false, 256));
        f.push(Field::new("body", Kind::Text, false, 0));
        if r.chance(0.5) {
            f.push(Field::new("title", Kind::Text, false, 0));
        }
        let nested = r.chance(0.6).then(|| Nested {
            path: "items".into(),
            fields: vec![
                Field::new("items.sku", Kind::Keyword, false, 15),
                Field::new("items.qty", Kind::Long, false, 20),
                Field::new("items.at", Kind::Date, false, DATE_HOURS),
            ],
            sub: None,
        });
        let mut nested = nested;
        let shards = r.range(1, 3) as u64;
        let mut sort = None;
        if self.ext {
            f.push(Field::new("f_float", Kind::Float, false, 100));
            f.push(Field::new("f_half", Kind::HalfFloat, r.chance(0.5), 50));
            f.push(Field::new("n_short", Kind::Short, false, 300));
            f.push(Field::new("n_byte", Kind::Byte, true, 100));
            f.push(Field::new("ver", Kind::Version, r.chance(0.3), 0));
            f.push(Field::new("scaled", Kind::Scaled, false, 500));
            f.push(Field::new("ulong", Kind::ULong, false, 1000));
            f.push(Field::new("kw_norm", Kind::KwNorm, r.chance(0.3), 30));
            f.push(Field::new("d_multi", Kind::Double, true, 40));
            f.push(Field::new("loc", Kind::Geo, false, 0));
            if r.chance(0.4) {
                let field = *r.pick(&["n_int", "price", "kw_low", "ts"]);
                sort = Some((field.to_string(), *r.pick(&["asc", "desc"])));
            }
            // a second nesting level
            if let Some(n) = nested.as_mut() {
                if r.chance(0.5) {
                    n.sub = Some(Box::new(Nested {
                        path: "items.parts".into(),
                        fields: vec![
                            Field::new("items.parts.p", Kind::Keyword, false, 6),
                            Field::new("items.parts.n", Kind::Long, r.chance(0.3), 12),
                        ],
                        sub: None,
                    }));
                }
            }
        }
        if self.aggs {
            // filled in document order by `gen_docs`
            f.push(Field::new("seq", Kind::Date, false, 0));
            f.push(Field::new("seq_n", Kind::Long, false, 0));
            let mut e13 = Field::new("n_e13", Kind::Long, false, 100);
            e13.scale = 100_000_000_003;
            f.push(e13);
        }
        self.s = Schema {
            shards,
            fields: f,
            nested,
            sort,
        };
        self.s.clone()
    }

    /// One value of a field.
    fn value(&mut self, f: &Field) -> J {
        let r = &mut self.r;
        match f.kind {
            Kind::Keyword => json!(format!("k{}", r.skewed(f.card))),
            Kind::Long | Kind::Integer => {
                let c = f.card as i64;
                json!(r.range(-c / 4, c) * f.scale)
            }
            Kind::Double => {
                let c = f.card as i64;
                if self.ext && r.chance(0.05) {
                    return json!(*r.pick(&[0.0, -0.0]));
                }
                json!(r.range(-c, c * 3) as f64 / 4.0)
            }
            Kind::Float => {
                let c = f.card as i64;
                if r.chance(0.03) {
                    return json!(-0.0);
                }
                json!(r.range(-c, c * 3) as f64 / 8.0)
            }
            Kind::HalfFloat => {
                let c = f.card as i64;
                json!(r.range(-c, c) as f64 / 4.0)
            }
            Kind::Short => {
                let c = f.card as i64;
                json!(r.range(-c, c))
            }
            Kind::Byte => json!(r.range(-100, 100)),
            Kind::Version => {
                let v = format!("{}.{}.{}", r.below(3), r.below(4), r.skewed(12));
                json!(if r.chance(0.1) { format!("{v}-beta") } else { v })
            }
            Kind::Scaled => {
                let c = f.card as i64;
                json!(r.range(-c, c * 3) as f64 / 100.0)
            }
            Kind::ULong => json!(r.below(f.card) * 1_000_003),
            Kind::KwNorm => {
                let k = r.skewed(f.card);
                json!(format!("{}{k}", if r.chance(0.5) { "K" } else { "k" }))
            }
            Kind::Date => {
                let mut ms = BASE_MS + r.below(f.card) as i64 * HOUR_MS;
                if r.chance(0.2) {
                    ms += r.below(HOUR_MS as u64) as i64;
                }
                json!(iso(ms))
            }
            Kind::Bool => json!(r.chance(0.6)),
            Kind::Geo => json!({"lat": r.range(-80, 80) as f64 / 2.0, "lon": r.range(-170, 170) as f64 / 2.0}),
            Kind::Ip => {
                let v = r.skewed(f.card);
                json!(format!("10.0.{}.{}", v / 64, v % 64))
            }
            Kind::Text => {
                let n = r.range(1, 10);
                let words: Vec<&str> = (0..n).map(|_| WORDS[r.skewed(WORDS.len() as u64) as usize]).collect();
                json!(words.join(" "))
            }
        }
    }

    /// The value of a field in a document: missing, null, a value, or an array for multi-valued fields.
    fn doc_value(&mut self, f: &Field) -> Option<J> {
        if self.r.chance(0.12) {
            return None;
        }
        if self.r.chance(0.04) {
            return Some(J::Null);
        }
        if f.multi && self.r.chance(0.6) {
            let n = self.r.below(5);
            return Some(J::Array((0..n).map(|_| self.value(f)).collect()));
        }
        Some(self.value(f))
    }

    fn gen_doc(&mut self) -> J {
        let mut d = Map::new();
        for f in self.s.fields.clone() {
            if matches!(f.name.as_str(), "seq" | "seq_n") && self.aggs {
                continue;
            }
            if let Some(v) = self.doc_value(&f) {
                if f.kind == Kind::Text && self.texts.len() < 200 {
                    if let Some(t) = v.as_str() {
                        self.texts.push(t.into());
                    }
                }
                d.insert(f.name.clone(), v);
            }
        }
        if let Some(n) = self.s.nested.clone() {
            if !self.r.chance(0.2) {
                let k = self.r.below(4);
                let mut items = vec![];
                for _ in 0..k {
                    let mut o = Map::new();
                    for f in &n.fields {
                        if let Some(v) = self.doc_value(f) {
                            let short = f.name.strip_prefix("items.").unwrap_or(&f.name);
                            o.insert(short.into(), v);
                        }
                    }
                    if let Some(sub) = &n.sub {
                        if !self.r.chance(0.2) {
                            let parts: Vec<J> = (0..self.r.below(4))
                                .map(|_| {
                                    let mut p = Map::new();
                                    for f in &sub.fields {
                                        if let Some(v) = self.doc_value(f) {
                                            let short = f.name.strip_prefix("items.parts.").unwrap_or(&f.name);
                                            p.insert(short.into(), v);
                                        }
                                    }
                                    J::Object(p)
                                })
                                .collect();
                            o.insert("parts".into(), J::Array(parts));
                        }
                    }
                    items.push(J::Object(o));
                }
                d.insert(n.path.clone(), J::Array(items));
            }
        }
        J::Object(d)
    }

    /// The load as a list of steps: bulk bodies (NDJSON, explicit ids, some overwrites and deletes), each followed
    /// by a refresh so that every shard gets several segments, optionally a force merge in the middle.
    /// 200–3000 documents, or up to `max_docs` where that is more (less caps it, for quick runs).
    pub(crate) fn gen_docs(&mut self, max_docs: u64) -> Vec<Step> {
        let n = self
            .r
            .range(200, max_docs.max(3000) as i64)
            .min(max_docs.max(200) as i64) as u64;
        let bulks = self.r.range(3, 8) as u64;
        let merge_at = self.r.chance(0.3).then(|| self.r.range(1, bulks as i64 - 1) as u64);
        let mut live: Vec<u64> = vec![];
        let mut steps = vec![];
        let mut made = 0;
        for b in 0..bulks {
            let upto = n * (b + 1) / bulks;
            let mut body = String::new();
            while made < upto {
                if !live.is_empty() && self.r.chance(0.02) {
                    // delete an existing document
                    let i = self.r.below(live.len() as u64) as usize;
                    let id = live.swap_remove(i);
                    body.push_str(&format!("{{\"delete\":{{\"_id\":\"d{id}\"}}}}\n"));
                    continue;
                }
                let id = if !live.is_empty() && self.r.chance(0.03) {
                    // overwrite an existing document
                    live[self.r.below(live.len() as u64) as usize]
                } else {
                    let id = self.next_id;
                    self.next_id += 1;
                    live.push(id);
                    made += 1;
                    id
                };
                let mut doc = self.gen_doc();
                if self.aggs && !self.r.chance(0.05) {
                    // time-ordered: about 7 minutes apart, so that blocks fall into few buckets
                    let at = made as i64 * 7 * 60_000 + self.r.below(400_000) as i64;
                    doc["seq"] = json!(iso(BASE_MS + 40 * 86_400_000 + at));
                    doc["seq_n"] = json!(made as i64 * 3 + self.r.below(3) as i64);
                    if self.r.chance(0.01) {
                        // an outlier, far from the others (histograms too wide for a dense table of keys)
                        let far = 40_000_000_000i64 + self.r.below(1_000_000) as i64;
                        let sign = if self.r.chance(0.5) { -1 } else { 1 };
                        doc["seq_n"] = json!(sign * far);
                        doc["seq"] = json!(iso(BASE_MS + sign * 80 * 365 * 86_400_000));
                    }
                }
                body.push_str(&format!("{{\"index\":{{\"_id\":\"d{id}\"}}}}\n{doc}\n"));
            }
            steps.push(Step::Bulk(body));
            steps.push(Step::Refresh);
            if merge_at == Some(b) {
                steps.push(Step::ForceMerge);
            }
        }
        steps
    }

    fn fields(&self, nested: bool) -> Vec<Field> {
        match (nested, &self.s.nested) {
            (true, Some(n)) => n.fields.clone(),
            _ => self.s.fields.clone(),
        }
    }

    fn field_of(&mut self, nested: bool, kinds: &[Kind]) -> Option<Field> {
        let fs: Vec<Field> = self
            .fields(nested)
            .into_iter()
            .filter(|f| kinds.contains(&f.kind))
            .collect();
        (!fs.is_empty()).then(|| self.r.pick(&fs).clone())
    }

    fn boost(&mut self) -> Option<J> {
        self.r.chance(0.1).then(|| json!(*self.r.pick(&[0.5, 2.0, 3.5])))
    }

    /// Query text for `match`: words from the vocabulary, skewed like the documents.
    fn words(&mut self, n: u64) -> String {
        let w: Vec<&str> = (0..n)
            .map(|_| WORDS[self.r.skewed(WORDS.len() as u64) as usize])
            .collect();
        w.join(" ")
    }

    /// A `match_phrase_prefix` of the phrase with its last word cut.
    fn phrase_prefix(&mut self, field: &str, phrase: &str) -> J {
        let last = phrase.rsplit(' ').next().map_or(0, |w| w.chars().count());
        let cut = self.r.below(last.max(1) as u64) as usize;
        let text: String = phrase.chars().take(phrase.chars().count() - cut).collect();
        let slop = *self.r.pick(&[0, 0, 0, 1, 2]);
        let max = *self.r.pick(&[50, 50, 1, 2, 5]);
        json!({"match_phrase_prefix": {field: {"query": text, "slop": slop, "max_expansions": max}}})
    }

    /// Two or three consecutive words of an indexed text (or random words when none were sampled).
    fn phrase(&mut self) -> String {
        if !self.texts.is_empty() && self.r.chance(0.8) {
            let t = self.r.pick(&self.texts).clone();
            let w: Vec<&str> = t.split(' ').collect();
            let len = (self.r.range(2, 3) as usize).min(w.len());
            let at = self.r.below((w.len() - len + 1) as u64) as usize;
            return w[at..at + len].join(" ");
        }
        self.words(2)
    }

    /// Range bounds over a field: one or two sides, inclusive or not.
    fn range_bounds(&mut self, f: &Field) -> J {
        let date_only = f.kind == Kind::Date && self.r.chance(0.3);
        let bound = |g: &mut Gen| -> J {
            let v = g.value(f);
            match (date_only, v.as_str()) {
                (true, Some(s)) => json!(s[..10]),
                _ => v,
            }
        };
        let (a, b) = (bound(self), bound(self));
        let (lo, hi) = match (&a, &b) {
            (J::Number(x), J::Number(y)) if x.as_f64() > y.as_f64() => (b, a),
            (J::String(x), J::String(y)) if f.kind == Kind::Ip => {
                let key = |s: &str| {
                    s.split('.')
                        .map(|p| p.parse::<u32>().unwrap_or(0))
                        .fold(0u64, |k, p| k * 256 + p as u64)
                };
                if key(x) > key(y) {
                    (b, a)
                } else {
                    (a, b)
                }
            }
            (J::String(x), J::String(y)) if x > y => (b, a),
            _ => (a, b),
        };
        let mut o = Map::new();
        let sides = self.r.below(3);
        if sides != 1 {
            o.insert(if self.r.chance(0.5) { "gte" } else { "gt" }.into(), lo);
        }
        if sides != 2 {
            o.insert(if self.r.chance(0.5) { "lte" } else { "lt" }.into(), hi);
        }
        J::Object(o)
    }

    fn with_boost(&mut self, mut q: Map<String, J>) -> Map<String, J> {
        if let Some(b) = self.boost() {
            q.insert("boost".into(), b);
        }
        q
    }

    /// A leaf query over the top-level fields or (`nested`) the fields of the nested object.
    fn gen_leaf(&mut self, nested: bool) -> J {
        // (the kinds after `Ip`/`Text` exist only in extended schemas: the picks of other schemas are unchanged)
        const COLUMNAR: &[Kind] = &[
            Kind::Keyword,
            Kind::Long,
            Kind::Integer,
            Kind::Double,
            Kind::Date,
            Kind::Bool,
            Kind::Ip,
            Kind::Float,
            Kind::HalfFloat,
            Kind::Short,
            Kind::Byte,
            Kind::Version,
            Kind::Scaled,
            Kind::ULong,
            Kind::KwNorm,
        ];
        const ALL: &[Kind] = &[
            Kind::Keyword,
            Kind::Long,
            Kind::Integer,
            Kind::Double,
            Kind::Date,
            Kind::Bool,
            Kind::Ip,
            Kind::Text,
            Kind::Float,
            Kind::HalfFloat,
            Kind::Short,
            Kind::Byte,
            Kind::Version,
            Kind::Scaled,
            Kind::ULong,
            Kind::KwNorm,
        ];
        if self.ext && self.r.chance(0.45) {
            return self.gen_leaf_ext(nested);
        }
        loop {
            match self.r.below(13) {
                0 => {
                    let q = self.with_boost(Map::new());
                    return json!({"match_all": q});
                }
                1 | 2 => {
                    let Some(f) = self.field_of(nested, ALL) else { continue };
                    let v = if f.kind == Kind::Text {
                        json!(self.words(1))
                    } else {
                        self.value(&f)
                    };
                    return match self.boost() {
                        Some(b) => json!({"term": {f.name: {"value": v, "boost": b}}}),
                        None => json!({"term": {f.name: v}}),
                    };
                }
                3 => {
                    let Some(f) = self.field_of(nested, ALL) else { continue };
                    let n = self.r.range(1, 4);
                    let vs: Vec<J> = (0..n)
                        .map(|_| {
                            if f.kind == Kind::Text {
                                json!(self.words(1))
                            } else {
                                self.value(&f)
                            }
                        })
                        .collect();
                    return json!({"terms": {f.name: vs}});
                }
                4 | 5 => {
                    let kinds = [
                        Kind::Keyword,
                        Kind::Long,
                        Kind::Integer,
                        Kind::Double,
                        Kind::Date,
                        Kind::Ip,
                        Kind::Float,
                        Kind::HalfFloat,
                        Kind::Short,
                        Kind::Byte,
                        Kind::Version,
                        Kind::Scaled,
                        Kind::ULong,
                        Kind::KwNorm,
                    ];
                    let Some(f) = self.field_of(nested, &kinds) else {
                        continue;
                    };
                    let b = self.range_bounds(&f);
                    return json!({"range": {f.name: b}});
                }
                6 => {
                    let Some(f) = self.field_of(nested, ALL) else { continue };
                    return json!({"exists": {"field": f.name}});
                }
                7 if !nested => {
                    let n = self.r.range(1, 6);
                    let ids: Vec<String> = (0..n)
                        .map(|_| format!("d{}", self.r.below(self.next_id + 10)))
                        .collect();
                    return json!({"ids": {"values": ids}});
                }
                8 => {
                    let Some(f) = self.field_of(nested, &[Kind::Keyword]) else {
                        continue;
                    };
                    let p = format!("k{}", self.r.below(10));
                    return match self.r.below(6) {
                        0 => json!({"wildcard": {f.name: format!("{p}*{}", self.r.below(10))}}),
                        1 => {
                            json!({"wildcard": {f.name: {"value": format!("K?{}*", self.r.below(10)), "case_insensitive": true}}})
                        }
                        2 => json!({"regexp": {f.name: format!("k[0-9]*{}", self.r.below(10))}}),
                        3 => json!({"match_bool_prefix": {f.name: p}}),
                        4 => json!({"prefix": {f.name: {"value": p.to_uppercase(), "case_insensitive": true}}}),
                        _ => json!({"prefix": {f.name: p}}),
                    };
                }
                9 | 10 => {
                    let Some(f) = self.field_of(nested, &[Kind::Text, Kind::Keyword]) else {
                        continue;
                    };
                    let text = if f.kind == Kind::Text {
                        let n = self.r.range(1, 3) as u64;
                        self.words(n)
                    } else {
                        format!("k{}", self.r.skewed(f.card))
                    };
                    return if self.r.chance(0.5) {
                        json!({"match": {f.name: text}})
                    } else {
                        let op = *self.r.pick(&["and", "or", "AND", "OR"]);
                        json!({"match": {f.name: {"query": text, "operator": op}}})
                    };
                }
                11 => {
                    let Some(f) = self.field_of(nested, &[Kind::Text]) else {
                        continue;
                    };
                    let p = self.phrase();
                    if self.r.chance(0.4) {
                        return self.phrase_prefix(&f.name, &p);
                    }
                    return if self.r.chance(0.3) {
                        json!({"match_phrase": {f.name: {"query": p, "slop": self.r.range(1, 2)}}})
                    } else {
                        json!({"match_phrase": {f.name: p}})
                    };
                }
                12 => {
                    // a term on a columnar field with a value that may not exist
                    let Some(f) = self.field_of(nested, COLUMNAR) else {
                        continue;
                    };
                    let v = self.value(&f);
                    return json!({"term": {f.name: v}});
                }
                _ => continue,
            }
        }
    }

    /// Leaves of extended generation: edge cases of value conversion and of the query shapes the executor
    /// compiles natively (many terms, CIDR blocks, date math and formats, fractional bounds of integer fields,
    /// both lower bounds, numbers as strings, `_id`, unmapped fields, zeros of doubles, a few malformed values).
    fn gen_leaf_ext(&mut self, nested: bool) -> J {
        const COLS: &[Kind] = &[
            Kind::Keyword,
            Kind::Long,
            Kind::Integer,
            Kind::Double,
            Kind::Date,
            Kind::Bool,
            Kind::Ip,
            Kind::Float,
            Kind::HalfFloat,
            Kind::Short,
            Kind::Byte,
            Kind::Version,
            Kind::Scaled,
            Kind::ULong,
            Kind::KwNorm,
        ];
        loop {
            match self.r.below(16) {
                0 | 1 => {
                    // many values
                    let Some(f) = self.field_of(nested, COLS) else { continue };
                    let n = *self.r.pick(&[5, 20, 70, 150]);
                    let vs: Vec<J> = (0..n).map(|_| self.value(&f)).collect();
                    return json!({"terms": {f.name: vs}});
                }
                2 | 3 => {
                    // a value in another form than the field's own
                    let Some(f) = self.field_of(nested, COLS) else { continue };
                    let v = self.value(&f);
                    let v = match (f.kind, &v) {
                        (Kind::Long | Kind::Integer | Kind::Short | Kind::Byte | Kind::ULong, J::Number(n)) => {
                            match self.r.below(3) {
                                0 => json!(n.to_string()),
                                1 => json!(n.as_f64().unwrap_or(0.0) + 0.5),
                                _ => json!(format!("{}.0", n)),
                            }
                        }
                        (Kind::Double | Kind::Float | Kind::HalfFloat | Kind::Scaled, J::Number(n)) => {
                            match self.r.below(3) {
                                0 => json!(n.to_string()),
                                1 => json!(*self.r.pick(&[0.0, -0.0])),
                                _ => json!(n.as_f64().unwrap_or(0.0) + 0.001),
                            }
                        }
                        (Kind::Bool, J::Bool(b)) => json!(if self.r.chance(0.5) {
                            b.to_string()
                        } else {
                            "false".into()
                        }),
                        (Kind::Ip, J::String(s)) => {
                            let p = s.rsplit_once('.').map(|x| x.0).unwrap_or("10.0.0");
                            json!(format!("{p}.0/{}", *self.r.pick(&[24, 26, 28, 30, 16])))
                        }
                        (Kind::Date, J::String(s)) => json!(if self.r.chance(0.5) {
                            s[..10].to_string()
                        } else {
                            s.clone()
                        }),
                        (Kind::KwNorm, J::String(s)) => json!(s.to_uppercase()),
                        (Kind::Keyword, _) if self.r.chance(0.3) => json!(self.r.below(5)),
                        _ => v,
                    };
                    return json!({"term": {f.name: v}});
                }
                4 | 5 => {
                    // ranges with conversions: fractional bounds, strings, both lower or upper bounds, from/to
                    let Some(f) = self.field_of(nested, COLS) else { continue };
                    let b = self.range_bounds(&f);
                    let mut o = b.as_object().cloned().unwrap_or_default();
                    match self.r.below(5) {
                        0 => {
                            for (_, v) in o.iter_mut() {
                                if let J::Number(n) = v {
                                    *v = json!(n.as_f64().unwrap_or(0.0) + 0.5);
                                }
                            }
                        }
                        1 => {
                            for (_, v) in o.iter_mut() {
                                if let J::Number(n) = v {
                                    *v = json!(n.to_string());
                                }
                            }
                        }
                        2 => {
                            let lo = self.value(&f);
                            o.insert("gt".into(), lo.clone());
                            o.insert("gte".into(), lo);
                        }
                        3 => {
                            let mut p = Map::new();
                            if let Some(v) = o.get("gte").or(o.get("gt")) {
                                p.insert("from".into(), v.clone());
                                p.insert("include_lower".into(), json!(self.r.chance(0.5)));
                            }
                            if let Some(v) = o.get("lte").or(o.get("lt")) {
                                p.insert("to".into(), v.clone());
                                p.insert("include_upper".into(), json!(self.r.chance(0.5)));
                            }
                            o = p;
                        }
                        _ => {}
                    }
                    return json!({"range": {f.name: o}});
                }
                6 => {
                    // dates: math, rounding, formats, time zones
                    let Some(f) = self.field_of(nested, &[Kind::Date]) else {
                        continue;
                    };
                    let day = format!("202{}-0{}-1{}", self.r.below(3), 1 + self.r.below(9), self.r.below(9));
                    let mut o = Map::new();
                    match self.r.below(4) {
                        0 => {
                            o.insert("gte".into(), json!(format!("{day}||-1M/d")));
                            o.insert("lt".into(), json!(format!("{day}||+3M/M")));
                        }
                        1 => {
                            o.insert("gt".into(), json!(day.replace('-', "/")));
                            o.insert("format".into(), json!("yyyy/MM/dd"));
                            o.insert(
                                "time_zone".into(),
                                json!(*self.r.pick(&["+05:00", "-08:00", "Europe/Paris"])),
                            );
                        }
                        2 => {
                            o.insert("lte".into(), json!(format!("{day}||/y")));
                        }
                        _ => {
                            o.insert("gte".into(), json!(BASE_MS + self.r.below(DATE_HOURS) as i64 * HOUR_MS));
                            o.insert("lte".into(), json!("now"));
                        }
                    }
                    return json!({"range": {f.name: o}});
                }
                7 => {
                    let Some(f) = self.field_of(nested, &[Kind::Bool]) else {
                        continue;
                    };
                    let (a, b) = (self.r.chance(0.5), self.r.chance(0.5));
                    return json!({"range": {f.name: {"gte": a, "lte": b}}});
                }
                8 => {
                    let field = *self.r.pick(&["missing_field", "n_*", "kw*", "items", "*", "ver"]);
                    return json!({"exists": {"field": field}});
                }
                9 => {
                    let v = self.r.below(5);
                    return json!({"term": {"missing_field": v}});
                }
                10 if !nested => {
                    let ids: Vec<String> = (0..self.r.range(1, 4))
                        .map(|_| format!("d{}", self.r.below(self.next_id + 5)))
                        .collect();
                    return match self.r.below(3) {
                        0 => json!({"terms": {"_id": ids}}),
                        1 => json!({"term": {"_id": ids[0]}}),
                        _ => json!({"exists": {"field": "_id"}}),
                    };
                }
                11 => return json!({"match_none": {}}),
                12 => {
                    // a value the field cannot hold (rare: it fails the whole query)
                    if !self.r.chance(0.05) {
                        continue;
                    }
                    let Some(f) = self.field_of(nested, &[Kind::Long, Kind::Double, Kind::Date, Kind::Float]) else {
                        continue;
                    };
                    return if self.r.chance(0.5) {
                        json!({"term": {f.name: "not a number"}})
                    } else {
                        json!({"range": {f.name: {"gte": "xyz"}}})
                    };
                }
                13 => {
                    let Some(f) = self.field_of(nested, COLS) else { continue };
                    let v = self.value(&f);
                    let q = self.with_boost(Map::from_iter([("value".to_string(), v)]));
                    return json!({"term": {f.name: q}});
                }
                14 => {
                    // a nested bool of leaves with a named clause
                    let a = self.gen_leaf(nested);
                    return json!({"bool": {"filter": [a], "_name": "n"}});
                }
                _ => {
                    let Some(f) = self.field_of(nested, &[Kind::Long, Kind::Integer, Kind::Short]) else {
                        continue;
                    };
                    // integer bounds at the extremes of the type
                    // (a bound that is no number of the type is refused)
                    let v = match f.kind {
                        Kind::Long => *self.r.pick(&[i64::MAX, i64::MIN, 1 << 53, -(1 << 53) - 1]),
                        _ => *self
                            .r
                            .pick(&[i32::MAX as i64, i32::MIN as i64, 1 << 16, -(1 << 16) - 1]),
                    };
                    let op = *self.r.pick(&["gt", "gte", "lt", "lte"]);
                    return json!({"range": {f.name: {op: v}}});
                }
            }
        }
    }

    /// A query tree of the given depth: leaves, `bool`, `constant_score`, `nested`.
    pub(crate) fn gen_query(&mut self, depth: u32) -> J {
        self.gen_q(depth, false)
    }

    fn gen_q(&mut self, depth: u32, nested: bool) -> J {
        if depth == 0 {
            return self.gen_leaf(nested);
        }
        let roll = self.r.below(100);
        if roll < 40 {
            self.gen_bool(depth, nested)
        } else if roll < 48 {
            let filter = self.gen_q(depth - 1, nested);
            let q = self.with_boost(Map::from_iter([("filter".to_string(), filter)]));
            json!({"constant_score": q})
        } else if roll < 58 && !nested && self.s.nested.is_some() {
            let path = self.s.nested.as_ref().map(|n| n.path.clone()).unwrap_or_default();
            // (extended: sometimes the second level straight from the documents)
            let deep = self.ext && self.sub().is_some() && self.r.chance(0.2);
            let (path, inner) = if deep {
                ("items.parts".to_string(), self.gen_parts_q())
            } else {
                (path, self.gen_q(depth - 1, true))
            };
            let mode = *self.r.pick(&["avg", "max", "min", "sum", "none"]);
            let mut q = if self.r.chance(0.5) {
                json!({"nested": {"path": path, "query": inner, "score_mode": mode}})
            } else {
                json!({"nested": {"path": path, "query": inner}})
            };
            if self.ext && self.r.chance(0.3) {
                q["nested"]["inner_hits"] = self.gen_inner_hits(&path);
            }
            q
        } else if nested && self.ext && self.sub().is_some() && roll < 62 {
            // the second level inside the first
            let inner = self.gen_parts_q();
            let mut q = json!({"nested": {"path": "items.parts", "query": inner}});
            if self.r.chance(0.5) {
                q["nested"]["score_mode"] = json!(*self.r.pick(&["avg", "max", "min", "sum", "none"]));
            }
            if self.r.chance(0.3) {
                q["nested"]["inner_hits"] = self.gen_inner_hits("items.parts");
            }
            q
        } else {
            self.gen_leaf(nested)
        }
    }

    /// The second nesting level of the schema, if any.
    fn sub(&self) -> Option<&Nested> {
        self.s.nested.as_ref().and_then(|n| n.sub.as_deref())
    }

    /// A query over the objects of the second level (`items.parts`): a leaf, or a `bool` of two.
    fn gen_parts_q(&mut self) -> J {
        let leaf = |g: &mut Gen| -> J {
            match g.r.below(4) {
                0 => json!({"term": {"items.parts.p": format!("k{}", g.r.skewed(6))}}),
                1 => {
                    let lo = g.r.range(-3, 12);
                    json!({"range": {"items.parts.n": {"gte": lo, "lte": lo + g.r.range(0, 6)}}})
                }
                2 => json!({"exists": {"field": "items.parts.n"}}),
                _ => json!({"match_all": {}}),
            }
        };
        if self.r.chance(0.3) {
            let (a, b) = (leaf(self), leaf(self));
            json!({"bool": {"must": [a], "filter": [b]}})
        } else {
            leaf(self)
        }
    }

    /// An `inner_hits` definition of a nested query on `path`, under a name of its own.
    fn gen_inner_hits(&mut self, path: &str) -> J {
        self.next_ih += 1;
        let mut o = Map::new();
        if self.r.chance(0.5) {
            o.insert("name".into(), json!(format!("ih{}", self.next_ih)));
        }
        if self.r.chance(0.5) {
            o.insert("size".into(), json!(*self.r.pick(&[1, 2, 3, 100])));
        }
        if self.r.chance(0.2) {
            o.insert("from".into(), json!(self.r.range(0, 2)));
        }
        if self.r.chance(0.3) {
            let f = if path == "items" { "items.qty" } else { "items.parts.n" };
            o.insert("sort".into(), json!([{f: *self.r.pick(&["asc", "desc"])}]));
        }
        if self.r.chance(0.2) {
            o.insert("_source".into(), json!(false));
        }
        J::Object(o)
    }

    fn gen_bool(&mut self, depth: u32, nested: bool) -> J {
        let mut b = Map::new();
        for (occur, max) in [("must", 2), ("filter", 2), ("should", 3), ("must_not", 2)] {
            let n = self.r.below(max + 1);
            if n == 0 {
                continue;
            }
            let qs: Vec<J> = (0..n).map(|_| self.gen_q(depth - 1, nested)).collect();
            if n == 1 && self.r.chance(0.3) {
                b.insert(occur.into(), qs.into_iter().next().unwrap_or_default());
            } else {
                b.insert(occur.into(), J::Array(qs));
            }
        }
        let should = match b.get("should") {
            Some(J::Array(a)) => a.len(),
            Some(_) => 1,
            None => 0,
        };
        if should > 0 && self.r.chance(0.4) {
            let msm = match self.r.below(3) {
                0 => json!(self.r.range(1, should as i64)),
                1 => json!(format!("{}%", self.r.pick(&[25, 50, 75, 100]))),
                _ => json!(-1),
            };
            b.insert("minimum_should_match".into(), msm);
        }
        let b = self.with_boost(b);
        json!({"bool": b})
    }

    /// 0–3 sort keys over `_score`, `_doc` and columnar fields, in the shapes ES accepts.
    pub(crate) fn gen_sort(&mut self) -> Vec<J> {
        if self.ext {
            return self.gen_sort_ext();
        }
        let n = *self.r.pick(&[0, 1, 1, 2, 2, 3]);
        let mut keys: Vec<J> = vec![];
        let mut used: Vec<String> = vec![];
        let sortable = [Kind::Keyword, Kind::Long, Kind::Integer, Kind::Double, Kind::Date];
        for _ in 0..n {
            let roll = self.r.below(10);
            let name = if roll == 0 {
                "_score".to_string()
            } else if roll == 1 {
                "_doc".to_string()
            } else {
                match self.field_of(false, &sortable) {
                    Some(f) => f.name,
                    None => continue,
                }
            };
            if used.contains(&name) {
                continue;
            }
            used.push(name.clone());
            let order = if self.r.chance(0.5) { "asc" } else { "desc" };
            let key = if name.starts_with('_') {
                match self.r.below(3) {
                    0 => json!(name),
                    1 => json!({name: order}),
                    _ => json!({name: {"order": order}}),
                }
            } else {
                match self.r.below(4) {
                    0 => json!(name),
                    1 => json!({name: order}),
                    _ => {
                        let mut o = Map::new();
                        o.insert("order".into(), json!(order));
                        if self.r.chance(0.6) {
                            o.insert("missing".into(), json!(*self.r.pick(&["_first", "_last"])));
                        }
                        let multi = self.s.fields.iter().any(|f| f.name == name && f.multi);
                        if multi && self.r.chance(0.7) {
                            o.insert("mode".into(), json!(*self.r.pick(&["min", "max"])));
                        }
                        json!({name: o})
                    }
                }
            };
            keys.push(key);
        }
        keys
    }

    /// A sort key by a field of the nested objects (one or two levels, filters, modes, missing values).
    fn gen_nested_sort(&mut self, order: &str) -> J {
        let deep = self.sub().is_some() && self.r.chance(0.35);
        let f = if deep {
            *self.r.pick(&["items.parts.n", "items.parts.p"])
        } else {
            *self.r.pick(&["items.qty", "items.sku", "items.at"])
        };
        let mut o = Map::new();
        o.insert("order".into(), json!(order));
        let mut nested = json!({"path": "items"});
        if self.r.chance(0.4) {
            nested["filter"] = json!({"range": {"items.qty": {"gte": 3}}});
        }
        if deep {
            let mut sub = json!({"path": "items.parts"});
            if self.r.chance(0.4) {
                sub["filter"] = json!({"term": {"items.parts.p": format!("k{}", self.r.skewed(6))}});
            }
            nested["nested"] = sub;
        } else if self.r.chance(0.1) {
            nested["max_children"] = json!(self.r.range(1, 2));
        }
        o.insert("nested".into(), nested);
        if self.r.chance(0.3) {
            o.insert("mode".into(), json!(*self.r.pick(&["min", "max"])));
        } else if self.r.chance(0.1) && !f.ends_with(".sku") && !f.ends_with(".p") {
            o.insert("mode".into(), json!(*self.r.pick(&["sum", "avg"])));
        }
        if self.r.chance(0.25) {
            let m = match self.r.below(3) {
                0 => json!("_first"),
                1 => json!("_last"),
                _ if f.ends_with(".sku") || f.ends_with(".p") => json!("k3"),
                _ if f.ends_with(".at") => json!(BASE_MS + 100 * HOUR_MS),
                _ => json!(*self.r.pick(&[0, 5, -2])),
            };
            o.insert("missing".into(), m);
        }
        json!({f: o})
    }

    /// Sorts of extended requests: every doc-valued type, `missing` (`_first`, `_last`, a custom value), every
    /// `mode`, `unmapped_type`, `format`/`numeric_type` on dates, distance, script and nested sorts,
    /// `_shard_doc`, and keys that tie (low-cardinality fields first).
    fn gen_sort_ext(&mut self) -> Vec<J> {
        let n = *self.r.pick(&[0, 1, 1, 1, 2, 2, 3]);
        let mut keys: Vec<J> = vec![];
        let mut used: Vec<String> = vec![];
        let sortable = [
            Kind::Keyword,
            Kind::Long,
            Kind::Integer,
            Kind::Double,
            Kind::Date,
            Kind::Bool,
            Kind::Ip,
            Kind::Float,
            Kind::HalfFloat,
            Kind::Short,
            Kind::Byte,
            Kind::Version,
            Kind::Scaled,
            Kind::ULong,
            Kind::KwNorm,
        ];
        for _ in 0..n {
            let order = if self.r.chance(0.5) { "asc" } else { "desc" };
            let roll = self.r.below(40);
            let key = match roll {
                0..=2 => json!({"_score": order}),
                3..=4 => json!({"_doc": order}),
                5 => json!({"_shard_doc": order}),
                6..=7 => {
                    // distance from one or two points
                    let pts = if self.r.chance(0.5) {
                        json!([{"lat": 10.0, "lon": 20.0}])
                    } else {
                        json!([[20.0, 10.0], [-40.0, 50.5]])
                    };
                    let mut g = Map::new();
                    g.insert("loc".into(), pts);
                    g.insert("order".into(), json!(order));
                    if self.r.chance(0.5) {
                        g.insert("unit".into(), json!(*self.r.pick(&["km", "m", "mi"])));
                    }
                    if self.r.chance(0.3) {
                        g.insert("mode".into(), json!(*self.r.pick(&["min", "max", "avg", "median"])));
                    }
                    json!({"_geo_distance": g})
                }
                8..=9 => {
                    let src = *self.r.pick(&[
                        "doc['n_int'].size() == 0 ? -1 : doc['n_int'].value % 7",
                        "doc['price'].size() == 0 ? 0.5 : doc['price'].value * 2",
                    ]);
                    if self.r.chance(0.3) {
                        json!({"_script": {"type": "string", "order": order,
                            "script": {"source": "doc['kw_low'].size() == 0 ? '' : doc['kw_low'].value"}}})
                    } else {
                        json!({"_script": {"type": "number", "order": order, "script": {"source": src}}})
                    }
                }
                10 if self.s.nested.is_some() => self.gen_nested_sort(order),
                11 => {
                    // a field no document has
                    let mut o = Map::new();
                    o.insert("order".into(), json!(order));
                    o.insert(
                        "unmapped_type".into(),
                        json!(*self.r.pick(&["long", "keyword", "date"])),
                    );
                    if self.r.chance(0.3) {
                        o.insert("missing".into(), json!(*self.r.pick(&["_first", "_last"])));
                    }
                    json!({"no_such_field": o})
                }
                _ => {
                    // low-cardinality fields more often: many ties for the next keys
                    let f = if self.r.chance(0.3) {
                        let low: Vec<Field> = self
                            .s
                            .fields
                            .iter()
                            .filter(|f| matches!(f.name.as_str(), "kw_low" | "flag" | "n_byte"))
                            .cloned()
                            .collect();
                        if low.is_empty() {
                            None
                        } else {
                            Some(self.r.pick(&low).clone())
                        }
                    } else {
                        self.field_of(false, &sortable)
                    };
                    let Some(f) = f else { continue };
                    let name = f.name.clone();
                    match self.r.below(5) {
                        0 => json!(name),
                        1 => json!({name: order}),
                        _ => {
                            let mut o = Map::new();
                            o.insert("order".into(), json!(order));
                            match self.r.below(5) {
                                0 | 1 => {
                                    o.insert("missing".into(), json!(*self.r.pick(&["_first", "_last"])));
                                }
                                2 => {
                                    // a custom missing value of the field's kind (sometimes of another kind)
                                    let v = match f.kind {
                                        Kind::Keyword | Kind::KwNorm => json!(format!("k{}", self.r.below(8))),
                                        Kind::Ip | Kind::Version => json!("1.2.3"),
                                        Kind::Bool => json!(self.r.chance(0.5)),
                                        Kind::Date => json!(*self.r.pick(&[BASE_MS, BASE_MS + 500 * HOUR_MS])),
                                        Kind::Double | Kind::Float | Kind::HalfFloat | Kind::Scaled => {
                                            json!(*self.r.pick(&[0.0, -0.0, 12.25, -3.5]))
                                        }
                                        _ => json!(*self.r.pick(&[0, 7, -5, 100])),
                                    };
                                    o.insert("missing".into(), v);
                                }
                                _ => {}
                            }
                            if f.multi && self.r.chance(0.7) {
                                o.insert(
                                    "mode".into(),
                                    json!(*self.r.pick(&["min", "max", "min", "max", "sum", "avg", "median"])),
                                );
                            }
                            if f.kind == Kind::Date && self.r.chance(0.3) {
                                if self.r.chance(0.5) {
                                    o.insert("format".into(), json!("strict_date_optional_time"));
                                } else {
                                    o.insert(
                                        "numeric_type".into(),
                                        json!(*self.r.pick(&["date", "date_nanos", "long"])),
                                    );
                                }
                            }
                            json!({name: o})
                        }
                    }
                }
            };
            let name = key
                .as_object()
                .and_then(|o| o.keys().next().cloned())
                .or_else(|| key.as_str().map(String::from));
            let name = name.unwrap_or_default();
            if used.contains(&name) {
                continue;
            }
            used.push(name);
            keys.push(key);
        }
        keys
    }

    fn metric_agg(&mut self, nested: bool) -> Option<J> {
        let num = [Kind::Long, Kind::Integer, Kind::Double, Kind::Date];
        let any = [
            Kind::Keyword,
            Kind::Long,
            Kind::Integer,
            Kind::Double,
            Kind::Date,
            Kind::Bool,
            Kind::Ip,
        ];
        let typ = *self
            .r
            .pick(&["stats", "min", "max", "sum", "avg", "value_count", "cardinality"]);
        let kinds: &[Kind] = if matches!(typ, "value_count" | "cardinality") {
            &any
        } else {
            &num
        };
        let f = self.field_of(nested, kinds)?;
        Some(json!({typ: {"field": f.name}}))
    }

    /// One aggregation; bucket aggregations get one level of sub-aggregations when `sub` is set.
    fn gen_agg(&mut self, nested: bool, sub: bool) -> J {
        let term_kinds = [
            Kind::Keyword,
            Kind::Long,
            Kind::Integer,
            Kind::Double,
            Kind::Bool,
            Kind::Ip,
            Kind::Date,
        ];
        for _ in 0..20 {
            let mut agg = match self.r.below(10) {
                0 | 1 => {
                    let Some(f) = self.field_of(nested, &term_kinds) else {
                        continue;
                    };
                    let mut t = Map::new();
                    t.insert("field".into(), json!(f.name));
                    if self.r.chance(0.6) {
                        t.insert("size".into(), json!(self.r.range(1, 20)));
                    }
                    match self.r.below(5) {
                        0 => {
                            t.insert("order".into(), json!({"_key": *self.r.pick(&["asc", "desc"])}));
                        }
                        1 => {
                            t.insert("order".into(), json!({"_count": "asc"}));
                        }
                        _ => {}
                    }
                    if self.r.chance(0.1) {
                        t.insert("min_doc_count".into(), json!(self.r.range(0, 3)));
                    }
                    // patterns with a literal start narrow the dictionary codes block mode counts
                    if f.kind == Kind::Keyword && self.r.chance(0.2) {
                        let p = *self
                            .r
                            .pick(&["k1.*", "k1[0-4]?", "k2.*", "k.*", "k3|k4", "zz.*", "k1", "k\\.*"]);
                        t.insert("include".into(), json!(p));
                        if self.r.chance(0.3) {
                            t.insert("exclude".into(), json!(*self.r.pick(&["k1", "k12.*"])));
                        }
                    }
                    json!({"terms": t})
                }
                2 => {
                    let Some(f) = self.field_of(nested, &[Kind::Date]) else {
                        continue;
                    };
                    let mut h = Map::new();
                    h.insert("field".into(), json!(f.name));
                    if self.r.chance(0.5) {
                        h.insert(
                            "fixed_interval".into(),
                            json!(*self.r.pick(&["7d", "30d", "90d", "720h"])),
                        );
                    } else {
                        h.insert(
                            "calendar_interval".into(),
                            json!(*self.r.pick(&["week", "month", "quarter", "year", "1M"])),
                        );
                    }
                    if self.r.chance(0.3) {
                        h.insert("min_doc_count".into(), json!(self.r.range(0, 2)));
                    }
                    json!({"date_histogram": h})
                }
                3 => {
                    let Some(f) = self.field_of(nested, &[Kind::Long, Kind::Integer, Kind::Double]) else {
                        continue;
                    };
                    let interval = match f.name.as_str() {
                        "n_big" => json!(250_000_000_000i64),
                        "price" => json!(*self.r.pick(&[10.0, 25.5, 50.0])),
                        _ => json!(*self.r.pick(&[5, 10, 50, 100])),
                    };
                    let mut h = Map::new();
                    h.insert("field".into(), json!(f.name));
                    h.insert("interval".into(), interval);
                    if self.r.chance(0.3) {
                        h.insert("min_doc_count".into(), json!(self.r.range(0, 2)));
                    }
                    json!({"histogram": h})
                }
                4 => {
                    let kinds = [Kind::Long, Kind::Integer, Kind::Double, Kind::Date];
                    let Some(f) = self.field_of(nested, &kinds) else {
                        continue;
                    };
                    let b = self.range_bounds(&f);
                    let (lo, hi) = (
                        b.get("gte").or(b.get("gt")).cloned(),
                        b.get("lte").or(b.get("lt")).cloned(),
                    );
                    let mut ranges = vec![];
                    if let Some(lo) = &lo {
                        ranges.push(json!({"to": lo}));
                    }
                    match (&lo, &hi) {
                        (Some(lo), Some(hi)) => ranges.push(json!({"from": lo, "to": hi})),
                        (None, None) => ranges.push(json!({})),
                        _ => {}
                    }
                    if let Some(hi) = &hi {
                        ranges.push(json!({"from": hi}));
                    }
                    // string bounds on a date field: `date_range` (a plain `range` here takes numbers only)
                    let typ = if f.kind == Kind::Date { "date_range" } else { "range" };
                    json!({typ: {"field": f.name, "ranges": ranges}})
                }
                5..=7 => match self.metric_agg(nested) {
                    Some(m) => return m,
                    None => continue,
                },
                8 => {
                    let q = self.gen_q(1, nested);
                    json!({"filter": q})
                }
                9 => {
                    if !nested && self.s.nested.is_some() && sub {
                        let path = self.s.nested.as_ref().map(|n| n.path.clone()).unwrap_or_default();
                        let inner = self.gen_agg(true, true);
                        return json!({"nested": {"path": path}, "aggs": {"n0": inner}});
                    }
                    let n = self.r.range(1, 3);
                    let mut fs = Map::new();
                    for i in 0..n {
                        fs.insert(format!("f{i}"), self.gen_q(1, nested));
                    }
                    let mut o = Map::new();
                    o.insert("filters".into(), J::Object(fs));
                    if self.r.chance(0.3) {
                        o.insert("other_bucket".into(), json!(true));
                    }
                    json!({"filters": o})
                }
                _ => continue,
            };
            if sub && self.r.chance(0.5) {
                let n = self.r.range(1, 2);
                let mut subs = Map::new();
                for i in 0..n {
                    subs.insert(format!("s{i}"), self.gen_agg(nested, false));
                }
                agg["aggs"] = J::Object(subs);
            }
            return agg;
        }
        json!({"value_count": {"field": "_id"}})
    }

    /// A histogram without sub-aggregations under no query or a range on its own field: the shapes whose
    /// counts block mode takes from the value index (plan task 5.2).
    fn gen_range_histo(&mut self) -> (Option<J>, J) {
        let day = 86_400_000i64;
        let (field, date) = *self.r.pick(&[
            ("seq", true),
            ("seq", true),
            ("ts", true),
            ("seq_n", false),
            ("n_int", false),
        ]);
        let mut h = Map::new();
        h.insert("field".into(), json!(field));
        let range = if date {
            let (from, span) = if field == "seq" {
                (BASE_MS + 39 * day, 18)
            } else {
                (BASE_MS, 3 * 365)
            };
            let a = from + self.r.below(span) as i64 * day + self.r.below(24) as i64 * 3_600_000;
            let z = a + self.r.range(1, span as i64 / 2 + 2) * day;
            // `ts` spans years: no hourly buckets there
            let hourly = field == "seq";
            if self.r.chance(0.5) {
                let units: &[&str] = if hourly {
                    &["hour", "day", "week"]
                } else {
                    &["day", "week", "month"]
                };
                h.insert("calendar_interval".into(), json!(*self.r.pick(units)));
            } else {
                let units: &[&str] = if hourly {
                    &["1h", "90m", "1d"]
                } else {
                    &["1d", "3d", "30d"]
                };
                h.insert("fixed_interval".into(), json!(*self.r.pick(units)));
                if self.r.chance(0.3) {
                    h.insert("offset".into(), json!("+1h"));
                }
            }
            if self.r.chance(0.3) {
                h.insert(
                    "time_zone".into(),
                    json!(*self.r.pick(&["+05:30", "America/New_York", "Australia/Lord_Howe"])),
                );
            }
            let bound = if self.r.chance(0.5) { "lt" } else { "lte" };
            json!({"range": {field: {"gte": iso(a), bound: iso(z)}}})
        } else {
            let top = if field == "seq_n" { 9000 } else { 500 };
            let a = self.r.range(-130, top);
            let z = a + self.r.range(0, top / 2);
            h.insert("interval".into(), json!(*self.r.pick(&[1.0, 7.0, 50.0, 2.5])));
            if self.r.chance(0.2) {
                h.insert("offset".into(), json!(3));
            }
            json!({"range": {field: {"gt": a, "lte": z}}})
        };
        if self.r.chance(0.2) {
            h.insert("min_doc_count".into(), json!(*self.r.pick(&[0, 2])));
        }
        if date && self.r.chance(0.3) {
            // `auto_date_histogram` over a range on its own field: read from the column without a row set
            let mut a = Map::new();
            a.insert("field".into(), json!(field));
            a.insert("buckets".into(), json!(self.r.range(1, 40)));
            if let Some(z) = h.get("time_zone") {
                a.insert("time_zone".into(), z.clone());
            }
            h = a;
            let q = if self.r.chance(0.8) { Some(range) } else { None };
            return (q, json!({"h": {"auto_date_histogram": h}}));
        }
        let kind = if date { "date_histogram" } else { "histogram" };
        let q = match self.r.below(4) {
            0 => None,
            1 => Some(json!({"match_all": {}})),
            2 => Some(json!({"constant_score": {"filter": range}})),
            _ => Some(range),
        };
        (q, json!({"h": {kind: h}}))
    }

    /// A date histogram (`date_histogram` or `auto_date_histogram`) over a date field: fixed and calendar
    /// intervals, offsets, time zones with and without daylight saving time (one with half-hour shifts).
    fn date_histo(&mut self, f: &Field) -> J {
        let mut h = Map::new();
        h.insert("field".into(), json!(f.name));
        // `seq` spans days, the other dates years
        let narrow = f.name == "seq";
        if self.r.chance(0.15) {
            h.insert("buckets".into(), json!(self.r.range(1, 40)));
            if self.r.chance(0.3) {
                h.insert(
                    "minimum_interval".into(),
                    json!(*self.r.pick(&["minute", "hour", "day", "month"])),
                );
            }
            if self.r.chance(0.4) {
                let z = *self.r.pick(&[
                    "+05:30",
                    "-08:00",
                    "Europe/Berlin",
                    "America/New_York",
                    "Australia/Lord_Howe",
                ]);
                h.insert("time_zone".into(), json!(z));
            }
            if self.r.chance(0.2) {
                h.insert("missing".into(), json!("2021-06-01T00:00:00Z"));
            }
            return json!({"auto_date_histogram": h});
        }
        let fixed: &[&str] = if narrow {
            &["1h", "90m", "6h", "1d", "7d"]
        } else {
            &["7d", "30d", "90d", "720h", "1d"]
        };
        let calendar: &[&str] = if narrow {
            &["hour", "day", "week", "month", "1h", "1d"]
        } else {
            &["day", "week", "month", "quarter", "year", "1M"]
        };
        if self.r.chance(0.4) {
            h.insert("fixed_interval".into(), json!(*self.r.pick(fixed)));
            if self.r.chance(0.3) {
                h.insert("offset".into(), json!(*self.r.pick(&["+1h", "-30m", "+6h"])));
            }
        } else {
            h.insert("calendar_interval".into(), json!(*self.r.pick(calendar)));
        }
        if self.r.chance(0.4) {
            let z = *self.r.pick(&[
                "+05:30",
                "-08:00",
                "Europe/Berlin",
                "America/New_York",
                "Australia/Lord_Howe",
                "UTC",
            ]);
            h.insert("time_zone".into(), json!(z));
        }
        if self.r.chance(0.2) {
            h.insert("min_doc_count".into(), json!(self.r.range(0, 3)));
        }
        json!({"date_histogram": h})
    }

    /// A leaf of the block-mode shapes: the metrics (some with `missing`), cardinality, value_count.
    fn block_metric(&mut self, nested: bool) -> Option<J> {
        let nums = [
            Kind::Long,
            Kind::Integer,
            Kind::Double,
            Kind::Date,
            Kind::Float,
            Kind::Short,
            Kind::Scaled,
        ];
        let any = [
            Kind::Keyword,
            Kind::Long,
            Kind::Integer,
            Kind::Double,
            Kind::Date,
            Kind::Bool,
            Kind::Ip,
        ];
        let typ = *self
            .r
            .pick(&["stats", "min", "max", "sum", "sum", "avg", "value_count", "cardinality"]);
        let f = if matches!(typ, "value_count" | "cardinality") {
            self.field_of(nested, &any)?
        } else {
            self.field_of(nested, &nums)?
        };
        let mut m = Map::new();
        m.insert("field".into(), json!(f.name));
        if typ != "cardinality" && self.r.chance(0.15) {
            m.insert("missing".into(), json!(*self.r.pick(&[0.0, 7.0, -2.5, 1e6])));
        }
        Some(json!({typ: m}))
    }

    /// A bucket aggregation of the block-mode shapes, with `depth` more levels below it at most.
    fn block_bucket(&mut self, nested: bool, depth: u32) -> J {
        for _ in 0..20 {
            let mut agg = match self.r.below(9) {
                0..=2 => {
                    let Some(f) = self.field_of(nested, &[Kind::Date]) else {
                        continue;
                    };
                    self.date_histo(&f)
                }
                3 | 4 => {
                    let kinds = [
                        Kind::Keyword,
                        Kind::Long,
                        Kind::Integer,
                        Kind::Double,
                        Kind::Bool,
                        Kind::Date,
                        Kind::Short,
                    ];
                    let Some(f) = self.field_of(nested, &kinds) else {
                        continue;
                    };
                    let mut t = Map::new();
                    t.insert("field".into(), json!(f.name));
                    t.insert("size".into(), json!(self.r.range(1, 30)));
                    if self.r.chance(0.3) {
                        let o = match self.r.below(3) {
                            0 => json!({"_key": *self.r.pick(&["asc", "desc"])}),
                            1 => json!({"_count": "asc"}),
                            _ => json!([{"_count": "desc"}, {"_key": "asc"}]),
                        };
                        t.insert("order".into(), o);
                    }
                    if self.r.chance(0.15) {
                        let m = match f.kind {
                            Kind::Keyword => json!(*self.r.pick(&["k1", "zz"])),
                            Kind::Double => json!(2.5),
                            _ => json!(7),
                        };
                        t.insert("missing".into(), m);
                    }
                    if self.r.chance(0.1) {
                        t.insert("shard_size".into(), json!(self.r.range(1, 10)));
                    }
                    json!({"terms": t})
                }
                5 => {
                    let Some(f) = self.field_of(nested, &[Kind::Long, Kind::Integer, Kind::Double, Kind::Float]) else {
                        continue;
                    };
                    let interval = match f.name.as_str() {
                        "n_big" => json!(250_000_000_000i64),
                        "n_e13" => json!(2_000_000_000_000i64),
                        "seq_n" => json!(*self.r.pick(&[10, 100, 1000])),
                        "price" | "f_float" => json!(*self.r.pick(&[1.0, 10.0, 25.5, 0.5])),
                        _ => json!(*self.r.pick(&[5, 10, 50, 100])),
                    };
                    let mut h = Map::new();
                    h.insert("field".into(), json!(f.name));
                    h.insert("interval".into(), interval);
                    if self.r.chance(0.2) {
                        h.insert("offset".into(), json!(*self.r.pick(&[1.0, 2.5, -3.0])));
                    }
                    json!({"histogram": h})
                }
                6 => {
                    let kinds = [Kind::Long, Kind::Integer, Kind::Double, Kind::Date];
                    let Some(f) = self.field_of(nested, &kinds) else {
                        continue;
                    };
                    let b = self.range_bounds(&f);
                    let lo = b.get("gte").or(b.get("gt")).cloned();
                    let hi = b.get("lte").or(b.get("lt")).cloned();
                    let mut ranges = vec![json!({})];
                    if let Some(lo) = &lo {
                        ranges.push(json!({"to": lo}));
                        ranges.push(json!({"from": lo}));
                    }
                    if let (Some(lo), Some(hi)) = (&lo, &hi) {
                        ranges.push(json!({"from": lo, "to": hi}));
                    }
                    let typ = if f.kind == Kind::Date { "date_range" } else { "range" };
                    json!({typ: {"field": f.name, "ranges": ranges}})
                }
                7 => json!({"filter": self.gen_q(1, nested)}),
                _ => {
                    let n = self.r.range(1, 3);
                    let mut fs = Map::new();
                    for i in 0..n {
                        fs.insert(format!("f{i}"), self.gen_q(1, nested));
                    }
                    json!({"filters": {"filters": fs}})
                }
            };
            let auto = agg.get("auto_date_histogram").is_some();
            if !auto && self.r.chance(0.7) {
                let n = self.r.range(1, 3);
                let mut subs = Map::new();
                for i in 0..n {
                    let sub = if depth > 0 && self.r.chance(0.35) {
                        self.block_bucket(nested, depth - 1)
                    } else {
                        match self.block_metric(nested) {
                            Some(m) => m,
                            None => continue,
                        }
                    };
                    subs.insert(format!("s{i}"), sub);
                }
                if !subs.is_empty() {
                    agg["aggs"] = J::Object(subs);
                }
            }
            return agg;
        }
        json!({"value_count": {"field": "_id"}})
    }

    /// 1–3 named top-level aggregations of the block-mode shapes: buckets up to three levels deep, metrics
    /// alone, and a `nested` aggregation over the objects with such a tree inside.
    pub(crate) fn gen_block_aggs(&mut self) -> J {
        let n = self.r.range(1, 3);
        let mut a = Map::new();
        for i in 0..n {
            let agg = match self.r.below(8) {
                0 => match self.block_metric(false) {
                    Some(m) => m,
                    None => self.block_bucket(false, 2),
                },
                1 if self.s.nested.is_some() => {
                    let path = self.s.nested.as_ref().map(|n| n.path.clone()).unwrap_or_default();
                    let inner = self.block_bucket(true, 1);
                    let mut subs = Map::new();
                    subs.insert("n0".into(), inner);
                    if self.r.chance(0.3) {
                        if let Some(m) = self.block_metric(true) {
                            subs.insert("n1".into(), m);
                        }
                    }
                    json!({"nested": {"path": path}, "aggs": subs})
                }
                _ => self.block_bucket(false, 2),
            };
            a.insert(format!("a{i}"), agg);
        }
        J::Object(a)
    }

    /// 1–3 named top-level aggregations.
    pub(crate) fn gen_aggs(&mut self) -> J {
        let n = self.r.range(1, 3);
        let mut a = Map::new();
        for i in 0..n {
            a.insert(format!("a{i}"), self.gen_agg(false, true));
        }
        J::Object(a)
    }

    /// What the fetch phase reads (task 4.6): `docvalue_fields`, `fields`, `_source` filtering, `stored_fields`,
    /// versions, and large pages (fetched in parallel parts).
    fn fetch_options(&mut self, b: &mut Map<String, J>) {
        let names: Vec<(String, bool)> = self
            .fields(false)
            .iter()
            .filter(|f| f.kind != Kind::Text)
            .map(|f| (f.name.clone(), f.kind == Kind::Date))
            .collect();
        let all: Vec<String> = self.fields(false).iter().map(|f| f.name.clone()).collect();
        if !names.is_empty() && self.r.chance(0.4) {
            let n = self.r.range(1, 3);
            let dv: Vec<J> = (0..n)
                .map(|_| {
                    let (f, date) = self.r.pick(&names).clone();
                    if date && self.r.chance(0.3) {
                        json!({"field": f, "format": "yyyy-MM-dd"})
                    } else {
                        json!(f)
                    }
                })
                .collect();
            b.insert("docvalue_fields".into(), J::Array(dv));
        }
        if !all.is_empty() && self.r.chance(0.4) {
            let f = if self.r.chance(0.3) {
                json!("*")
            } else {
                json!(self.r.pick(&all).clone())
            };
            b.insert("fields".into(), json!([f]));
        }
        match self.r.below(6) {
            0 => {
                b.insert("_source".into(), json!(false));
            }
            1 if !all.is_empty() => {
                let f = self.r.pick(&all).clone();
                b.insert("_source".into(), json!([f]));
            }
            2 if !all.is_empty() => {
                let f = self.r.pick(&all).clone();
                b.insert("_source".into(), json!({"excludes": [f]}));
            }
            3 => {
                b.insert("stored_fields".into(), json!(*self.r.pick(&["_none_", "_id"])));
            }
            _ => {}
        }
        if self.r.chance(0.3) {
            b.insert("version".into(), json!(true));
        }
        if self.r.chance(0.3) {
            b.insert("seq_no_primary_term".into(), json!(true));
        }
        if self.r.chance(0.5) {
            b.insert("size".into(), json!(self.r.range(64, 1000)));
            b.remove("from");
        }
    }

    /// A text leaf in query context.
    fn gen_text_leaf(&mut self) -> J {
        if self.terms && self.r.chance(0.6) {
            return self.gen_terms_leaf();
        }
        let Some(f) = self.field_of(false, &[Kind::Text]) else {
            return json!({"match_all": {}});
        };
        let name = f.name.clone();
        let boost = self.boost();
        let mut q = match self.r.below(12) {
            0 | 1 => json!({"term": {name.clone(): {"value": self.words(1)}}}),
            2..=4 => {
                let n = self.r.range(1, 5) as u64;
                let mut o = json!({"query": self.words(n)});
                match self.r.below(4) {
                    0 => o["operator"] = json!(*self.r.pick(&["and", "or"])),
                    1 => o["minimum_should_match"] = json!(*self.r.pick(&["1", "2", "3", "-1", "50%", "75%", "100%"])),
                    _ => {}
                }
                json!({"match": {name.clone(): o}})
            }
            5..=7 => {
                let p = self.phrase();
                let slop = *self.r.pick(&[0, 0, 0, 1, 2, 3]);
                if self.r.chance(0.4) {
                    self.phrase_prefix(&name, &p)
                } else {
                    json!({"match_phrase": {name.clone(): {"query": p, "slop": slop}}})
                }
            }
            8 => {
                // the legacy path: fuzziness, synonyms of other shapes, multi_match
                json!({"match": {name.clone(): {"query": self.words(2), "fuzziness": "AUTO"}}})
            }
            9 => {
                let ty = *self.r.pick(&["best_fields", "most_fields", "phrase"]);
                let fields: Vec<String> = self
                    .fields(false)
                    .into_iter()
                    .filter(|f| f.kind == Kind::Text)
                    .map(|f| f.name)
                    .collect();
                json!({"multi_match": {"query": self.words(2), "fields": fields, "type": ty}})
            }
            10 => json!({"match": {name.clone(): self.words(1)}}),
            _ => {
                // words that are not in the index, mixed with ones that are
                json!({"match": {name.clone(): format!("{} zzzunknown", self.words(1))}})
            }
        };
        if let Some(b) = boost {
            if let Some(o) = q
                .as_object_mut()
                .and_then(|o| o.values_mut().next())
                .and_then(|v| v.as_object_mut())
            {
                if let Some(inner) = o.values_mut().next().and_then(|v| v.as_object_mut()) {
                    inner.insert("boost".into(), b);
                } else if o.contains_key("query") {
                    o.insert("boost".into(), b);
                }
            }
        }
        q
    }

    /// A word of the vocabulary changed by up to two edits (dropped, doubled, replaced or swapped letters).
    fn misspelt(&mut self) -> String {
        let mut w: Vec<char> = self.words(1).chars().collect();
        for _ in 0..self.r.below(3) {
            if w.len() < 2 {
                break;
            }
            let i = self.r.below(w.len() as u64 - 1) as usize;
            match self.r.below(4) {
                0 => {
                    w.remove(i);
                }
                1 => w.insert(i, w[i]),
                2 => w[i] = *self.r.pick(&['a', 'e', 'o', 'x']),
                _ => w.swap(i, i + 1),
            }
        }
        w.into_iter().collect()
    }

    /// A term-matching leaf over text fields (see `terms`).
    fn gen_terms_leaf(&mut self) -> J {
        let texts: Vec<String> = self
            .fields(false)
            .into_iter()
            .filter(|f| f.kind == Kind::Text)
            .map(|f| f.name)
            .collect();
        let Some(name) = texts.first().cloned() else {
            return json!({"match_all": {}});
        };
        let name = if self.r.chance(0.5) {
            self.r.pick(&texts).clone()
        } else {
            name
        };
        let word = self.words(1);
        let head: String = word.chars().take(self.r.range(1, 3) as usize).collect();
        let fuzz = json!(*self.r.pick(&["AUTO", "AUTO", "1", "2", "0"]));
        let mut q = match self.r.below(14) {
            0 | 1 => {
                let mut o = json!({"value": self.misspelt(), "fuzziness": fuzz});
                if self.r.chance(0.3) {
                    o["prefix_length"] = json!(self.r.below(2));
                }
                if self.r.chance(0.3) {
                    o["max_expansions"] = json!(*self.r.pick(&[1, 3, 50]));
                }
                if self.r.chance(0.2) {
                    o["transpositions"] = json!(false);
                }
                json!({"fuzzy": {name.clone(): o}})
            }
            2 | 3 => {
                let n = self.r.range(1, 3) as u64;
                let text: Vec<String> = (0..n).map(|_| self.misspelt()).collect();
                let mut o = json!({"query": text.join(" "), "fuzziness": fuzz});
                match self.r.below(4) {
                    0 => o["operator"] = json!("and"),
                    1 => o["minimum_should_match"] = json!(*self.r.pick(&["1", "2", "50%", "-1"])),
                    _ => {}
                }
                json!({"match": {name.clone(): o}})
            }
            4 => json!({"prefix": {name.clone(): head}}),
            5 => json!({"wildcard": {name.clone(): format!("*{}*", &word[word.len() / 2..])}}),
            6 => json!({"regexp": {name.clone(): format!("{head}.*")}}),
            7 | 8 => {
                let ty = *self
                    .r
                    .pick(&["best_fields", "best_fields", "most_fields", "bool_prefix"]);
                let mut o = json!({"query": format!("{} {head}", self.words(1)), "fields": texts.clone(), "type": ty});
                if ty != "bool_prefix" && self.r.chance(0.5) {
                    o["fuzziness"] = json!("AUTO");
                    o["query"] = json!(format!("{} {}", self.misspelt(), self.misspelt()));
                }
                if ty == "best_fields" && self.r.chance(0.4) {
                    o["tie_breaker"] = json!(*self.r.pick(&[0.0, 0.3, 1.0]));
                }
                json!({"multi_match": o})
            }
            9 => json!({"match_bool_prefix": {name.clone(): format!("{} {head}", self.words(1))}}),
            10 => {
                let parts: Vec<J> = (0..self.r.range(1, 3))
                    .map(|_| match self.r.below(3) {
                        0 => json!({"match": {self.r.pick(&texts).clone(): self.words(2)}}),
                        1 => json!({"prefix": {self.r.pick(&texts).clone(): head.clone()}}),
                        _ => json!({"fuzzy": {self.r.pick(&texts).clone(): self.misspelt()}}),
                    })
                    .collect();
                let mut o = json!({"queries": parts});
                if self.r.chance(0.5) {
                    o["tie_breaker"] = json!(*self.r.pick(&[0.0, 0.5, 1.0]));
                }
                json!({"dis_max": o})
            }
            11 => json!({"query_string": {"query": format!("{head}* AND {}", self.words(1)), "default_field": name}}),
            12 => json!({"query_string": {"query": format!("{}~2 OR {}~1", self.misspelt(), self.misspelt()),
                "default_field": name}}),
            _ => json!({"query_string": {"query": format!("{name}:*{}", &word[word.len() / 2..])}}),
        };
        if let Some(b) = self.boost() {
            if let Some(o) = q
                .as_object_mut()
                .and_then(|o| o.values_mut().next())
                .and_then(|v| v.as_object_mut())
            {
                if let Some(inner) = o.get_mut(&name).and_then(|v| v.as_object_mut()) {
                    inner.insert("boost".into(), b);
                } else if !o.contains_key(&name) {
                    o.insert("boost".into(), b);
                }
            }
        }
        q
    }

    /// A scored full-text query: a text leaf, or a `bool` of them with constant-score clauses and filters.
    fn gen_text_query(&mut self, depth: u32) -> J {
        if depth == 0 || self.r.chance(0.35) {
            return self.gen_text_leaf();
        }
        let mut b = Map::new();
        let mut scoring = 0;
        for (occur, max) in [("must", 2u64), ("should", 3), ("filter", 2), ("must_not", 1)] {
            let n = self.r.below(max + 1);
            if n == 0 {
                continue;
            }
            let qs: Vec<J> = (0..n)
                .map(|_| match occur {
                    "must" | "should" => {
                        scoring += 1;
                        if self.r.chance(0.2) {
                            // a constant-score clause among the scored ones
                            self.gen_q(0, false)
                        } else {
                            self.gen_text_query(depth - 1)
                        }
                    }
                    _ => self.gen_q(1, false),
                })
                .collect();
            b.insert(occur.into(), J::Array(qs));
        }
        if scoring == 0 {
            b.insert("must".into(), json!([self.gen_text_leaf()]));
        }
        let should = b.get("should").and_then(|s| s.as_array()).map_or(0, |a| a.len());
        if should > 0 && self.r.chance(0.35) {
            let msm = match self.r.below(3) {
                0 => json!(self.r.range(1, should as i64)),
                1 => json!(format!("{}%", self.r.pick(&[25, 50, 75, 100]))),
                _ => json!(-1),
            };
            b.insert("minimum_should_match".into(), msm);
        }
        let b = self.with_boost(b);
        json!({"bool": b})
    }

    /// A text-focused request: mostly ranked by `_score` alone, with the totals, pages and options that decide
    /// how much the scorers may skip.
    fn gen_text_request(&mut self) -> GenReq {
        let mut b = Map::new();
        let depth = self.r.below(3) as u32;
        b.insert("query".into(), self.gen_text_query(depth));
        match self.r.below(10) {
            0 => {
                b.insert("sort".into(), json!(["_score"]));
            }
            1 => {
                b.insert("sort".into(), json!([{"_score": "desc"}, "_doc"]));
            }
            2 => {
                let sort = self.gen_sort();
                if !sort.is_empty() {
                    b.insert("sort".into(), J::Array(sort));
                }
            }
            _ => {}
        }
        b.insert("size".into(), json!(*self.r.pick(&[1, 3, 10, 10, 10, 25, 100])));
        if self.r.chance(0.2) {
            b.insert("from".into(), json!(self.r.range(0, 40)));
        }
        match self.r.below(6) {
            0 => {
                b.insert("track_total_hits".into(), json!(true));
            }
            1 => {
                b.insert("track_total_hits".into(), json!(false));
            }
            2 | 3 => {
                b.insert(
                    "track_total_hits".into(),
                    json!(*self.r.pick(&[1, 5, 10, 50, 100, 500])),
                );
            }
            _ => {}
        }
        match self.r.below(20) {
            0 => {
                b.insert("post_filter".into(), self.gen_q(1, false));
            }
            1 => {
                b.insert("min_score".into(), json!(*self.r.pick(&[0.5, 1.0, 2.0])));
            }
            2 => {
                b.insert("aggs".into(), json!({"k": {"terms": {"field": "kw_low"}}}));
            }
            3 => {
                b.insert("track_scores".into(), json!(true));
            }
            _ => {}
        }
        GenReq {
            body: J::Object(b),
            follow: false,
            invalid: false,
        }
    }

    /// A whole search request.
    pub(crate) fn gen_request(&mut self) -> GenReq {
        if self.text && self.r.chance(0.8) {
            return self.gen_text_request();
        }
        let mut b = Map::new();
        if self.r.chance(0.85) {
            let depth = self.r.below(4) as u32;
            b.insert("query".into(), self.gen_query(depth));
        }
        let sort = self.gen_sort();
        let sorted = !sort.is_empty();
        if sorted {
            b.insert("sort".into(), J::Array(sort));
        }
        let aggs = self.r.chance(if self.aggs { 0.9 } else { 0.4 });
        if aggs && self.aggs && self.r.chance(0.15) {
            let (q, a) = self.gen_range_histo();
            match q {
                Some(q) => b.insert("query".into(), q),
                None => b.remove("query"),
            };
            b.insert("aggs".into(), a);
        } else if aggs {
            let a = if self.aggs && self.r.chance(0.8) {
                self.gen_block_aggs()
            } else {
                self.gen_aggs()
            };
            b.insert("aggs".into(), a);
        }
        match self.r.below(10) {
            0 => {}
            1 => {
                b.insert("size".into(), json!(0));
            }
            _ if aggs && self.r.chance(0.5) => {
                b.insert("size".into(), json!(0));
            }
            _ => {
                b.insert("size".into(), json!(self.r.range(1, 50)));
            }
        }
        let follow = sorted && self.r.chance(0.4);
        if !follow && self.r.chance(0.25) {
            b.insert("from".into(), json!(self.r.range(0, 30)));
        }
        match self.r.below(6) {
            0 => {
                b.insert("track_total_hits".into(), json!(true));
            }
            1 => {
                b.insert("track_total_hits".into(), json!(false));
            }
            2 => {
                b.insert("track_total_hits".into(), json!(*self.r.pick(&[1, 10, 100, 500, 2000])));
            }
            _ => {}
        }
        if self.r.chance(0.1) {
            b.insert("post_filter".into(), self.gen_q(1, false));
        }
        if self.ext && self.r.chance(0.08) {
            // one text term unscored (the native text leaf): a `term`, or a `match` analyzed to one term (with
            // an operator or a `minimum_should_match` that one term leaves without effect), alone or as a filter,
            // mostly with a sort (geonames `desc_sort_population_*`, `sort_country_code_*`)
            if let Some(f) = self.field_of(false, &[Kind::Text]) {
                let w = self.words(1);
                let leaf = match self.r.below(5) {
                    0 => json!({"term": {f.name.clone(): w}}),
                    1 => json!({"match": {f.name.clone(): {"query": w, "operator": "and"}}}),
                    2 => {
                        let m = *self.r.pick(&["1", "2", "-1", "100%", "75%", "x"]);
                        json!({"match": {f.name.clone(): {"query": w, "minimum_should_match": m}}})
                    }
                    // capitalized and with punctuation: still one term after analysis
                    3 => json!({"match": {f.name.clone(): format!("{}{}!", w[..1].to_uppercase(), &w[1..])}}),
                    _ => json!({"match": {f.name.clone(): w}}),
                };
                let q = match self.r.below(3) {
                    0 => leaf,
                    1 => json!({"bool": {"filter": [leaf, self.gen_q(1, false)]}}),
                    _ => json!({"bool": {"must": [leaf], "must_not": [self.gen_q(0, false)]}}),
                };
                b.insert("query".into(), q);
                if !b.contains_key("sort") && self.r.chance(0.7) {
                    let sort = self.gen_sort();
                    if !sort.is_empty() {
                        b.insert("sort".into(), J::Array(sort));
                    }
                }
            }
        }
        if self.ext && self.s.nested.is_some() && self.r.chance(0.06) {
            // a nested sort alone (the matches' keys only: exec::nested_sort)
            let order = if self.r.chance(0.5) { "asc" } else { "desc" };
            b.insert("sort".into(), json!([self.gen_nested_sort(order)]));
            b.remove("aggs");
        }
        if self.ext && self.r.chance(0.15) {
            self.fetch_options(&mut b);
        }
        if self.ext {
            // the shapes the row-window executor takes: `_doc` order, deep `from`, no hits at all
            match self.r.below(10) {
                0 => {
                    b.insert("sort".into(), json!(["_doc"]));
                }
                1 => {
                    b.insert("from".into(), json!(self.r.range(0, 3000)));
                }
                2 => {
                    b.insert("terminate_after".into(), json!(self.r.range(1, 500)));
                }
                3 => {
                    b.insert("query".into(), json!({"match_all": {}}));
                }
                _ => {}
            }
            if self.r.chance(0.08) {
                b.insert("track_scores".into(), json!(true));
            }
            if sorted && self.r.chance(0.04) {
                b.insert("collapse".into(), json!({"field": "kw_low"}));
            }
        }
        // about 2% invalid requests
        let invalid = self.r.chance(0.02);
        if invalid {
            let text = self.field_of(false, &[Kind::Text]).map(|f| f.name).unwrap_or_default();
            match self.r.below(4) {
                0 => {
                    b.insert("sort".into(), json!([{text.clone(): "asc"}]));
                }
                1 => {
                    b.insert("aggs".into(), json!({"bad": {"terms": {"field": text}}}));
                }
                2 => {
                    b.insert("size".into(), json!(-1));
                }
                _ => {
                    b.insert("query".into(), json!({"range": {"n_int": {"gte": "not a number"}}}));
                }
            }
        }
        GenReq {
            body: J::Object(b),
            follow: follow && !invalid,
            invalid,
        }
    }
}

/// One step of the load.
pub(crate) enum Step {
    Bulk(String),
    Refresh,
    ForceMerge,
}

// ---------------------------------------------------------------------------------------------------------------
// Running

pub(crate) const INDEX: &str = "oracle";

pub(crate) fn server() -> Server {
    server_on(Arc::new(rdb_format::storage::MemStorage::new()))
}

/// A server over the given storage.
pub(crate) fn server_on(storage: Arc<dyn rdb_format::storage::Storage>) -> Server {
    let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
    let cache = rdb_format::BlockCache::new(64 << 20, budget.clone());
    let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().expect("pool"));
    let conf = ServerConf {
        version: "9.5.7".into(),
        cluster_name: "t".into(),
        node_name: "n".into(),
    };
    Server::new(conf, storage, cache, pool, budget)
}

pub(crate) fn http(s: &Server, method: &str, path_q: &str, body: &[u8]) -> (u16, J) {
    let (status, text) = http_text(s, method, path_q, body);
    // (an answer that cannot be read is equal to no other)
    let json = text.trim_start().starts_with(['{', '[']);
    let read = crate::util::read_deep(text.as_bytes());
    match read {
        Ok(v) => (status, v),
        Err(e) if json => panic!("{method} {path_q}: the answer is no JSON: {e:?}\n{text}"),
        Err(_) => (status, J::Null),
    }
}

/// The answer as the text a client gets.
pub(crate) fn http_text(s: &Server, method: &str, path_q: &str, body: impl AsRef<[u8]>) -> (u16, String) {
    let (path, q) = path_q.split_once('?').unwrap_or((path_q, ""));
    let query = q
        .split('&')
        .filter(|x| !x.is_empty())
        .map(|kv| match kv.split_once('=') {
            Some((k, v)) => (k.to_string(), v.to_string()),
            None => (kv.to_string(), String::new()),
        })
        .collect();
    let req = Request {
        method: method.into(),
        path: path.into(),
        query,
        headers: vec![("content-type".into(), "application/json".into())],
        body: body.as_ref().to_vec(),
    };
    let r = s.handle(&req);
    (r.status, String::from_utf8_lossy(&r.body).into_owned())
}

/// Creates the index of the schema and runs the load.
pub(crate) fn load(s: &Server, schema: &Schema, steps: &[Step]) {
    let (st, r) = http(
        s,
        "PUT",
        &format!("/{INDEX}"),
        schema.create_body().to_string().as_bytes(),
    );
    assert_eq!(st, 200, "create index: {r}");
    for step in steps {
        let (st, r) = match step {
            Step::Bulk(b) => http(s, "POST", &format!("/{INDEX}/_bulk"), b.as_bytes()),
            Step::Refresh => http(s, "POST", &format!("/{INDEX}/_refresh"), b""),
            Step::ForceMerge => http(s, "POST", &format!("/{INDEX}/_forcemerge?max_num_segments=1"), b""),
        };
        assert_eq!(st, 200, "load: {r}");
        assert_ne!(r["errors"], json!(true), "bulk errors: {r}");
    }
}

/// Runs one search request with the legacy executor and with the new one.
pub(crate) fn run_both(s: &Server, body: &J) -> ((u16, J), (u16, J)) {
    run_both_at(s, &format!("/{INDEX}/_search"), body)
}

/// Runs one request (any read-only endpoint) with the legacy executor and with the new one.
pub(crate) fn run_both_at(s: &Server, path: &str, body: &J) -> ((u16, J), (u16, J)) {
    let bytes = body.to_string().into_bytes();
    let legacy = exec::with_legacy(true, || http(s, "POST", path, &bytes));
    let new = exec::with_legacy(false, || http(s, "POST", path, &bytes));
    (legacy, new)
}

/// A scroll run on one executor: the first page and up to `pages - 1` more, scroll ids left out (they differ
/// from run to run).
fn scroll_pages(s: &Server, legacy: bool, path: &str, body: &J, pages: usize) -> Vec<(u16, J)> {
    exec::with_legacy(legacy, || {
        let mut out = Vec::new();
        let mut r = http(s, "POST", &format!("{path}?scroll=1m"), body.to_string().as_bytes());
        for _ in 0..pages {
            let id = r.1.get("_scroll_id").and_then(|x| x.as_str()).map(String::from);
            if let Some(o) = r.1.as_object_mut() {
                o.shift_remove("_scroll_id");
            }
            let done = r.0 != 200 || r.1["hits"]["hits"].as_array().is_none_or(|h| h.is_empty());
            out.push(r);
            let Some(id) = id else { break };
            r = http(
                s,
                "POST",
                "/_search/scroll",
                json!({"scroll": "1m", "scroll_id": id}).to_string().as_bytes(),
            );
            if done || out.len() == pages {
                let _ = http(
                    s,
                    "DELETE",
                    "/_search/scroll",
                    json!({"scroll_id": id}).to_string().as_bytes(),
                );
                break;
            }
        }
        out
    })
}

/// A by-query request (`_delete_by_query`, `_update_by_query`) run on one executor against one of two
/// identical servers; the response without `took`.
fn by_query(s: &Server, legacy: bool, path: &str, body: &J) -> (u16, J) {
    exec::with_legacy(legacy, || http(s, "POST", path, body.to_string().as_bytes()))
}

/// The first difference between two JSON values as `path: left != right`; numbers are compared by their exact
/// textual form (bit-exact for floats, `-0.0` differs from `0.0`), object keys including their order.
pub(crate) fn first_diff(a: &J, b: &J, path: &str) -> Option<String> {
    let here = || {
        if path.is_empty() {
            "$".to_string()
        } else {
            path.to_string()
        }
    };
    let short = |v: &J| {
        let s = v.to_string();
        if s.chars().count() > 300 {
            format!("{}…", s.chars().take(300).collect::<String>())
        } else {
            s
        }
    };
    match (a, b) {
        (J::Object(x), J::Object(y)) => {
            for (k, v) in x {
                let p = format!("{path}.{k}");
                match y.get(k) {
                    None => return Some(format!("{p}: {} != <missing>", short(v))),
                    Some(w) => {
                        if let Some(d) = first_diff(v, w, &p) {
                            return Some(d);
                        }
                    }
                }
            }
            if let Some((k, v)) = y.iter().find(|(k, _)| !x.contains_key(*k)) {
                return Some(format!("{path}.{k}: <missing> != {}", short(v)));
            }
            let (kx, ky): (Vec<&String>, Vec<&String>) = (x.keys().collect(), y.keys().collect());
            (kx != ky).then(|| format!("{}: key order {kx:?} != {ky:?}", here()))
        }
        (J::Array(x), J::Array(y)) => {
            for (i, (v, w)) in x.iter().zip(y).enumerate() {
                if let Some(d) = first_diff(v, w, &format!("{path}[{i}]")) {
                    return Some(d);
                }
            }
            (x.len() != y.len()).then(|| format!("{}: length {} != {}", here(), x.len(), y.len()))
        }
        (J::Number(x), J::Number(y)) => (x.to_string() != y.to_string()).then(|| format!("{}: {x} != {y}", here())),
        _ => (a != b).then(|| format!("{}: {} != {}", here(), short(a), short(b))),
    }
}

/// Compares two responses (status and body without `took`); `Err` holds the first difference.
pub(crate) fn assert_same(a: &(u16, J), b: &(u16, J)) -> Result<(), String> {
    if a.0 != b.0 {
        return Err(format!("status {} != {}", a.0, b.0));
    }
    // (no request of a client, right or wrong, is answered so)
    if a.0 >= 500 {
        return Err(format!("both failed: {} {}", a.0, a.1));
    }
    let strip = |v: &J| {
        let mut v = v.clone();
        if let Some(o) = v.as_object_mut() {
            o.shift_remove("took");
        }
        v
    };
    match first_diff(&strip(&a.1), &strip(&b.1), "") {
        Some(d) => Err(d),
        None => Ok(()),
    }
}

/// Counters over a run, to show that the requests really execute.
#[derive(Default, Debug)]
pub(crate) struct Stats {
    pub(crate) requests: u64,
    pub(crate) ok: u64,
    /// Successful requests that asked for hits (size > 0, default included).
    pub(crate) want_hits: u64,
    pub(crate) nonempty_hits: u64,
    pub(crate) nonzero_total: u64,
    pub(crate) with_aggs: u64,
    pub(crate) follow_ups: u64,
    /// `_count` requests, scrolls and by-query requests (extended seeds)
    pub(crate) counts: u64,
    pub(crate) scrolls: u64,
    /// segments whose indexes of values, and of points, were taken away
    pub(crate) stripped: u64,
    pub(crate) stripped_geo: u64,
    /// pages over a point in time
    pub(crate) pits: u64,
    pub(crate) by_query: u64,
    pub(crate) invalid: u64,
    /// Deliberately invalid requests that were answered with 200 (bodies).
    pub(crate) lenient: Vec<String>,
    /// Error type and reason → count and one example request.
    pub(crate) errors: BTreeMap<String, (u64, String)>,
}

impl Stats {
    fn record(&mut self, body: &J, invalid: bool, resp: &(u16, J)) {
        if invalid {
            self.invalid += 1;
            if resp.0 == 200 {
                self.lenient.push(body.to_string());
            }
            return;
        }
        self.requests += 1;
        if resp.0 != 200 {
            // the root cause names the problem; the top level of a search error is "all shards failed"
            let e = match &resp.1["error"]["root_cause"][0] {
                J::Null => &resp.1["error"],
                c => c,
            };
            let key = format!(
                "{} {}: {}",
                resp.0,
                e["type"].as_str().unwrap_or("?"),
                e["reason"].as_str().unwrap_or("?")
            );
            let ent = self.errors.entry(key).or_insert((0, body.to_string()));
            ent.0 += 1;
            return;
        }
        self.ok += 1;
        if body.get("aggs").is_some() {
            self.with_aggs += 1;
        }
        if body.get("size") != Some(&json!(0)) {
            self.want_hits += 1;
            if resp.1["hits"]["hits"].as_array().is_some_and(|h| !h.is_empty()) {
                self.nonempty_hits += 1;
            }
        }
        if resp.1["hits"]["total"]["value"].as_u64().is_some_and(|t| t > 0) {
            self.nonzero_total += 1;
        }
    }

    pub(crate) fn report(&self) -> String {
        let pct = |a: u64, b: u64| if b == 0 { 0.0 } else { a as f64 * 100.0 / b as f64 };
        let mut s = format!(
            "oracle: {} requests ({} search_after pages), {} ok ({:.1}%), non-empty hits {}/{} ({:.1}%), \
             non-zero totals {} ({:.1}%), with aggs {}; {} deliberately invalid requests ({} answered 200)\n",
            self.requests,
            self.follow_ups,
            self.ok,
            pct(self.ok, self.requests),
            self.nonempty_hits,
            self.want_hits,
            pct(self.nonempty_hits, self.want_hits),
            self.nonzero_total,
            pct(self.nonzero_total, self.ok),
            self.with_aggs,
            self.invalid,
            self.lenient.len()
        );
        s.push_str(&format!(
            "  extended: {} _count, {} scrolls, {} point-in-time pages, {} by-query requests\n",
            self.counts, self.scrolls, self.pits, self.by_query
        ));
        for b in self.lenient.iter().take(5) {
            s.push_str(&format!("  invalid request answered 200: {b}\n"));
        }
        for (k, (n, ex)) in &self.errors {
            s.push_str(&format!("  {n} × {k}\n    e.g. {ex}\n"));
        }
        s
    }
}

/// Generates a schema and documents from `seed`, loads them, runs `requests` random requests both ways and
/// panics on the first difference (with the seed, the mapping, the request and the difference).
pub(crate) fn run_seed(seed: u64, requests: u64, max_docs: u64, stats: &mut Stats) {
    run_seed_with(seed, requests, max_docs, false, stats)
}

/// [`run_seed`]; `ext`: extended schemas and requests ([`Gen::new_ext`]) plus the other read paths of the
/// executor: an alias with a filter, `_count`, scrolls, and at the end `_delete_by_query`/`_update_by_query` run
/// on two identical servers (one per executor) and compared, then searched both ways.
pub(crate) fn run_seed_with(seed: u64, requests: u64, max_docs: u64, ext: bool, stats: &mut Stats) {
    let g = if ext { Gen::new_ext(seed) } else { Gen::new(seed) };
    run_gen(g, seed, requests, max_docs, stats)
}

/// [`run_seed_with`] extended and full-text-focused ([`Gen::new_text`]).
pub(crate) fn run_seed_text(seed: u64, requests: u64, max_docs: u64, stats: &mut Stats) {
    run_gen(Gen::new_text(seed), seed, requests, max_docs, stats)
}

/// [`run_seed_text`] with term-matching queries ([`Gen::new_terms`]).
pub(crate) fn run_seed_terms(seed: u64, requests: u64, max_docs: u64, stats: &mut Stats) {
    run_gen(Gen::new_terms(seed), seed, requests, max_docs, stats)
}

/// [`run_seed_with`] extended and aggregation-focused ([`Gen::new_aggs`]).
pub(crate) fn run_seed_aggs(seed: u64, requests: u64, max_docs: u64, stats: &mut Stats) {
    run_gen(Gen::new_aggs(seed), seed, requests, max_docs, stats)
}

fn run_gen(mut g: Gen, seed: u64, requests: u64, max_docs: u64, stats: &mut Stats) {
    let ext = g.ext;
    let schema = g.gen_mapping();
    let steps = g.gen_docs(max_docs);
    let storage: Arc<dyn rdb_format::storage::Storage> = Arc::new(rdb_format::storage::MemStorage::new());
    let s = server_on(storage.clone());
    // extended seeds: small column blocks (block statistics, several blocks per segment) on some, and some
    // segments without their value indexes (the fallbacks)
    let block = if ext {
        [0u32, 0, 16, 64, 256][(seed % 5) as usize]
    } else {
        0
    };
    let key = Arc::as_ptr(&storage) as *const () as usize;
    if block > 0 {
        crate::index::TEST_BLOCK_ROWS.lock().expect("lock").push((key, block));
    }
    load(&s, &schema, &steps);
    if block > 0 {
        crate::index::TEST_BLOCK_ROWS
            .lock()
            .expect("lock")
            .retain(|(k, _)| *k != key);
    }
    let stripped = if ext && seed % 3 == 1 { strip_vix(&s, seed) } else { 0 };
    stats.stripped += stripped;
    // an alias whose filter every search through it applies
    // (one that fails, as some are made to, would fail each of them: the run would check little)
    let works = |q: &J| {
        http(
            &s,
            "POST",
            &format!("/{INDEX}/_count"),
            json!({"query": q}).to_string().as_bytes(),
        )
        .0 == 200
    };
    let alias_filter = ext.then(|| loop {
        let q = g.gen_q(1, false);
        if works(&q) {
            break q;
        }
    });
    if let Some(f) = &alias_filter {
        let body = json!({"actions": [{"add": {"index": INDEX, "alias": "fa", "filter": f}}]});
        let (st, r) = http(&s, "POST", "/_aliases", body.to_string().as_bytes());
        assert_eq!(st, 200, "alias: {r}");
    }
    let (_, c) = http(&s, "GET", &format!("/{INDEX}/_count"), b"");
    let (_, seg) = http(&s, "GET", &format!("/_cat/segments/{INDEX}?format=json"), b"");
    eprintln!(
        "oracle seed {seed}: {} shards, {} live docs, {} segments ({stripped} without value indexes), block rows {}, nested: {}",
        schema.shards,
        c["count"],
        seg.as_array().map_or(0, |a| a.len()),
        if block > 0 { block } else { 8192 },
        schema.nested.is_some()
    );
    let fail = |body: &J, d: String| {
        format!(
            "oracle mismatch\n  seed: {seed}\n  mapping: {}\n  request: {body}\n  first difference: {d}",
            schema.create_body()
        )
    };
    for _ in 0..requests {
        let req = g.gen_request();
        let target = if alias_filter.is_some() && g.r.chance(0.3) {
            "fa"
        } else {
            INDEX
        };
        let (a, b) = run_both_at(&s, &format!("/{target}/_search"), &req.body);
        if let Err(d) = assert_same(&a, &b) {
            panic!("{}", fail(&req.body, format!("{target}: {d}")));
        }
        stats.record(&req.body, req.invalid, &a);
        if ext && g.r.chance(0.15) {
            // `_count` of the same query
            let body = match req.body.get("query") {
                Some(q) => json!({"query": q}),
                None => json!({}),
            };
            let (a, b) = run_both_at(&s, &format!("/{target}/_count"), &body);
            if let Err(d) = assert_same(&a, &b) {
                panic!("{}", fail(&body, format!("{target}/_count: {d}")));
            }
            stats.counts += u64::from(a.0 == 200);
        }
        if ext && !req.invalid && g.r.chance(0.05) {
            // a scroll over the same query, by `_doc` or by score
            let mut body = json!({"size": g.r.range(1, 300)});
            if let Some(q) = req.body.get("query") {
                body["query"] = q.clone();
            }
            // the fetch options of the request, and some pages large enough for a parallel fetch
            for k in [
                "docvalue_fields",
                "fields",
                "_source",
                "stored_fields",
                "version",
                "seq_no_primary_term",
            ] {
                if let Some(v) = req.body.get(k) {
                    body[k] = v.clone();
                }
            }
            if g.r.chance(0.3) {
                body["size"] = json!(g.r.range(64, 600));
            }
            match g.r.below(4) {
                0 | 1 => body["sort"] = json!(["_doc"]),
                // by fields (ties go by shard and doc, as the scroll's cursor continues them)
                2 => {
                    let sort = g.gen_sort();
                    if !sort.is_empty() {
                        body["sort"] = J::Array(sort);
                    }
                }
                _ => {}
            }
            let path = format!("/{target}/_search");
            let pages = g.r.range(2, 6) as usize;
            let a = scroll_pages(&s, true, &path, &body, pages);
            let b = scroll_pages(&s, false, &path, &body, pages);
            assert_eq!(a.len(), b.len(), "{}", fail(&body, "scroll page counts differ".into()));
            for (i, (a, b)) in a.iter().zip(&b).enumerate() {
                if let Err(d) = assert_same(a, b) {
                    panic!("{}", fail(&body, format!("scroll page {i}: {d}")));
                }
            }
            // (one that is an error on both sides reads nothing)
            stats.scrolls += u64::from(a.iter().all(|p| p.0 == 200));
        }
        if ext && !req.invalid && g.r.chance(0.03) {
            pit_round(&s, &mut g, &req.body, &fail, stats);
        }
        if !req.follow || a.0 != 200 {
            continue;
        }
        // the next page of the same request, after the last hit of this one
        let Some(last) = a.1["hits"]["hits"].as_array().and_then(|h| h.last()) else {
            continue;
        };
        let Some(mut after) = last.get("sort").cloned() else {
            continue;
        };
        if ext && g.r.chance(0.3) {
            // values of other JSON types than the hits print: numbers as strings, strings of digits as numbers
            if let Some(a) = after.as_array_mut() {
                for v in a.iter_mut() {
                    *v = match v.clone() {
                        J::Number(n) if g.r.chance(0.6) => J::String(n.to_string()),
                        J::String(t) if g.r.chance(0.5) => t.parse::<i64>().map(|x| json!(x)).unwrap_or(J::String(t)),
                        x => x,
                    };
                }
            }
        }
        let mut body = req.body.clone();
        body["search_after"] = after;
        let (a, b) = run_both_at(&s, &format!("/{target}/_search"), &body);
        if let Err(d) = assert_same(&a, &b) {
            panic!("{}", fail(&body, d));
        }
        stats.follow_ups += 1;
        stats.record(&body, false, &a);
    }
    if ext {
        by_query_round(&mut g, &schema, &steps, &fail, stats);
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Geo (plan stage 9)

/// A geo-focused generator: `geo_point` fields (one multi-valued), points on borders (poles, the date line,
/// cell and polygon edges, circles through other points), and geo queries, sorts and aggregations.
struct GeoGen {
    r: Rng,
    /// points of the documents (lat, lon), for queries that touch them exactly
    pts: Vec<(f64, f64)>,
    centers: Vec<(f64, f64)>,
    /// every document has `loc2` (a column without nulls)
    full_loc2: bool,
}

const GEO_LATS: &[f64] = &[
    90.0, -90.0, 0.0, 45.0, -45.0, 22.5, 48.0, 49.0, 55.0, 60.0, 61.0, 48.75, 48.95, 89.999999, -89.5, 11.25,
];
const GEO_LONS: &[f64] = &[
    180.0,
    -180.0,
    0.0,
    179.999999,
    -179.999999,
    7.0,
    -0.1,
    5.0,
    15.0,
    14.0,
    2.2,
    2.4,
    11.25,
    22.5,
    90.0,
    -90.0,
    -7.0,
    45.0,
];

impl GeoGen {
    fn new(seed: u64) -> GeoGen {
        let mut r = Rng::new(seed ^ 0x6e0);
        let centers = (0..4)
            .map(|_| (r.range(-800, 800) as f64 / 10.0, r.range(-1790, 1790) as f64 / 10.0))
            .collect();
        GeoGen {
            r,
            pts: Vec::new(),
            centers,
            full_loc2: seed.is_multiple_of(2),
        }
    }

    fn unit(&mut self) -> f64 {
        (self.r.next() >> 11) as f64 / (1u64 << 53) as f64
    }

    /// A new point (lat, lon).
    fn point(&mut self) -> (f64, f64) {
        let p = match self.r.below(10) {
            0..=3 => {
                let c = *self.r.pick(&self.centers.clone());
                let sp = *self.r.pick(&[0.01, 0.3, 3.0]);
                let lat = (c.0 + (self.unit() - 0.5) * sp).clamp(-90.0, 90.0);
                let lon = (c.1 + (self.unit() - 0.5) * sp).clamp(-180.0, 180.0);
                ((lat * 1e6).round() / 1e6, (lon * 1e6).round() / 1e6)
            }
            4 | 5 => (*self.r.pick(GEO_LATS), *self.r.pick(GEO_LONS)),
            6 => (
                self.r.range(-360, 360) as f64 / 4.0,
                self.r.range(-720, 720) as f64 / 4.0,
            ),
            7 if !self.pts.is_empty() => *self.r.pick(&self.pts.clone()),
            _ => (
                ((self.unit() * 180.0 - 90.0) * 1e7).round() / 1e7,
                ((self.unit() * 360.0 - 180.0) * 1e7).round() / 1e7,
            ),
        };
        self.pts.push(p);
        p
    }

    /// An existing point, or a new one.
    fn some_point(&mut self) -> (f64, f64) {
        if !self.pts.is_empty() && self.r.chance(0.6) {
            *self.r.pick(&self.pts.clone())
        } else {
            let p = self.point();
            self.pts.pop();
            p
        }
    }

    fn point_json(&mut self, (lat, lon): (f64, f64)) -> J {
        match self.r.below(5) {
            0 => json!([lon, lat]),
            1 => json!(format!("{lat},{lon}")),
            2 => json!(format!("POINT ({lon} {lat})")),
            _ => json!({"lat": lat, "lon": lon}),
        }
    }

    fn mapping(&mut self) -> J {
        let shards = self.r.range(1, 3);
        json!({
            "settings": {"number_of_shards": shards},
            "mappings": {"properties": {
                "loc": {"type": "geo_point"},
                "loc2": {"type": "geo_point"},
                "kw": {"type": "keyword"},
                "n": {"type": "long"}
            }}
        })
    }

    fn doc(&mut self) -> J {
        let mut d = Map::new();
        if !self.r.chance(0.1) {
            let v = if self.r.chance(0.3) {
                let n = self.r.range(0, 3);
                J::Array(
                    (0..n)
                        .map(|_| {
                            let p = self.point();
                            self.point_json(p)
                        })
                        .collect(),
                )
            } else {
                let p = self.point();
                self.point_json(p)
            };
            d.insert("loc".into(), v);
        }
        if self.full_loc2 || !self.r.chance(0.2) {
            let p = self.point();
            d.insert("loc2".into(), json!({"lat": p.0, "lon": p.1}));
        }
        d.insert("kw".into(), json!(format!("k{}", self.r.below(5))));
        d.insert("n".into(), json!(self.r.range(0, 1000)));
        J::Object(d)
    }

    fn docs(&mut self) -> Vec<Step> {
        let n = self.r.range(300, 2500) as u64;
        let bulks = self.r.range(2, 6) as u64;
        let merge_at = self.r.chance(0.3).then(|| self.r.below(bulks));
        let mut steps = Vec::new();
        let mut id = 0u64;
        for b in 0..bulks {
            let mut body = String::new();
            while id < n * (b + 1) / bulks {
                if id > 10 && self.r.chance(0.02) {
                    body.push_str(&format!("{{\"delete\":{{\"_id\":\"g{}\"}}}}\n", self.r.below(id)));
                }
                body.push_str(&format!("{{\"index\":{{\"_id\":\"g{id}\"}}}}\n{}\n", self.doc()));
                id += 1;
            }
            steps.push(Step::Bulk(body));
            steps.push(Step::Refresh);
            if merge_at == Some(b) {
                steps.push(Step::ForceMerge);
            }
        }
        steps
    }

    fn field(&mut self) -> &'static str {
        if self.r.chance(0.75) {
            "loc"
        } else {
            "loc2"
        }
    }

    fn distance(&mut self, from: (f64, f64)) -> J {
        match self.r.below(4) {
            // exactly the distance to another point: points on the circle
            0 => {
                let to = self.some_point();
                json!(format!("{}m", crate::geo::haversine_m(from.0, from.1, to.0, to.1)))
            }
            1 => json!(format!("{}km", self.r.pick(&[1, 50, 300, 1500, 5000, 20000]))),
            2 => json!(format!("{}m", self.r.range(1, 900_000))),
            _ => json!(*self.r.pick(&["400km", "100km", "73204.78m", "73204.77m", "1mi"])),
        }
    }

    /// A ring of `k` vertices around `c` (lon, lat), closed.
    fn ring(&mut self, c: (f64, f64), rad: f64) -> Vec<J> {
        let k = self.r.range(3, 7) as usize;
        let mut angles: Vec<f64> = (0..k).map(|_| self.unit() * std::f64::consts::TAU).collect();
        angles.sort_by(f64::total_cmp);
        let mut v: Vec<(f64, f64)> = angles
            .iter()
            .map(|a| {
                let r = rad * (0.4 + 0.6 * self.unit());
                (
                    (c.0 + r * a.cos()).clamp(-180.0, 180.0),
                    (c.1 + r * a.sin()).clamp(-90.0, 90.0),
                )
            })
            .collect();
        // vertices on document points or on special values
        for p in v.iter_mut() {
            match self.r.below(6) {
                0 if !self.pts.is_empty() => {
                    let q = *self.r.pick(&self.pts.clone());
                    *p = (q.1, q.0);
                }
                1 => p.0 = *self.r.pick(GEO_LONS),
                2 => p.1 = *self.r.pick(GEO_LATS),
                _ => {}
            }
        }
        v.push(v[0]);
        v.into_iter().map(|(x, y)| json!([x, y])).collect()
    }

    fn shape(&mut self) -> J {
        let c = self.some_point();
        let c = (c.1, c.0);
        let rad = *self.r.pick(&[0.001, 0.5, 5.0, 20.0, 60.0]);
        match self.r.below(9) {
            0 => {
                json!({"type": "multipolygon", "coordinates": [[self.ring(c, rad)], [self.ring((c.0 / 2.0, c.1 / 2.0), rad)]]})
            }
            1 => {
                let outer = self.ring(c, rad);
                let hole = self.ring(c, rad * 0.3);
                json!({"type": "polygon", "coordinates": [outer, hole]})
            }
            2 => {
                json!({"type": "envelope", "coordinates": [[c.0 - rad, c.1 + rad / 2.0], [c.0 + rad, c.1 - rad / 2.0]]})
            }
            3 => json!({"type": "point", "coordinates": [c.0, c.1]}),
            4 => {
                let to = self.some_point();
                json!({"type": "linestring", "coordinates": [[c.0, c.1], [to.1, to.0]]})
            }
            5 => {
                let from = (c.1, c.0);
                json!({"type": "circle", "radius": self.distance(from), "coordinates": [c.0, c.1]})
            }
            6 => json!(format!(
                "POLYGON (({} {}, {} {}, {} {}, {} {}))",
                c.0,
                c.1,
                c.0 + rad,
                c.1,
                c.0,
                c.1 + rad / 2.0,
                c.0,
                c.1
            )),
            _ => json!({"type": "polygon", "coordinates": [self.ring(c, rad)]}),
        }
    }

    fn leaf(&mut self) -> J {
        let f = self.field();
        match self.r.below(7) {
            0 => {
                let (a, b) = (self.some_point(), self.some_point());
                let (top, bottom) = (a.0.max(b.0), a.0.min(b.0));
                let (left, right) = if self.r.chance(0.7) {
                    (a.1.min(b.1), a.1.max(b.1))
                } else {
                    (a.1.max(b.1), a.1.min(b.1))
                };
                json!({"geo_bounding_box": {f: {"top_left": {"lat": top, "lon": left}, "bottom_right": {"lat": bottom, "lon": right}}}})
            }
            1 | 2 => {
                let c = self.some_point();
                let mut q = Map::new();
                q.insert(f.into(), self.point_json(c));
                q.insert("distance".into(), self.distance(c));
                if self.r.chance(0.1) {
                    q.insert("distance_type".into(), json!("plane"));
                }
                json!({"geo_distance": q})
            }
            3 | 4 => {
                let rel = *self
                    .r
                    .pick(&["intersects", "intersects", "within", "disjoint", "contains"]);
                json!({"geo_shape": {f: {"shape": self.shape(), "relation": rel}}})
            }
            _ => {
                let (lat, lon) = self.some_point();
                let cell = match self.r.below(3) {
                    0 => {
                        let len = self.r.range(1, 7) as u32;
                        json!({"geohash": crate::geo::geohash_text(crate::geo::geohash_cell(lat, lon, len), len)})
                    }
                    1 => {
                        let z = self.r.range(0, 14) as u32;
                        let n = 1u32 << z;
                        json!({"geotile": format!("{z}/{}/{}", crate::geo::tile_x(lon, n), crate::geo::tile_y(lat, n))})
                    }
                    _ => {
                        let res = h3o::Resolution::try_from(self.r.range(0, 5) as u8).expect("resolution");
                        let (lat, lon) = crate::geo::quantize(lat, lon);
                        let c = h3o::LatLng::new(lat, lon).expect("point").to_cell(res);
                        json!({"geohex": format!("{:x}", u64::from(c))})
                    }
                };
                json!({"geo_grid": {f: cell}})
            }
        }
    }

    fn query(&mut self) -> J {
        match self.r.below(10) {
            0..=5 => self.leaf(),
            6 | 7 => json!({"bool": {"must": [self.leaf()], "filter": [self.leaf()]}}),
            8 => json!({"bool": {"filter": [self.leaf(), {"term": {"kw": format!("k{}", self.r.below(5))}}]}}),
            _ => json!({"bool": {"must": [self.leaf()], "must_not": [self.leaf()]}}),
        }
    }

    fn agg(&mut self) -> J {
        let f = self.field();
        let bounds = |g: &mut GeoGen| {
            let (a, b) = (g.some_point(), g.some_point());
            json!({"top_left": {"lat": a.0.max(b.0), "lon": a.1.min(b.1)}, "bottom_right": {"lat": a.0.min(b.0), "lon": a.1.max(b.1)}})
        };
        let mut a = match self.r.below(8) {
            0 => json!({"geo_centroid": {"field": f}}),
            1 => json!({"value_count": {"field": f}}),
            2 => json!({"geo_bounds": {"field": f}}),
            3 => {
                let o = self.some_point();
                let unit = *self.r.pick(&["km", "m", "mi"]);
                let mut ranges = vec![];
                let mut at = 0.0;
                for _ in 0..self.r.range(1, 4) {
                    let next = at + *self.r.pick(&[10.0, 100.0, 1000.0, 5000.0]);
                    ranges.push(json!({"from": at, "to": next}));
                    at = next;
                }
                if self.r.chance(0.3) {
                    ranges.push(json!({"from": at}));
                }
                json!({"geo_distance": {"field": f, "origin": format!("{}, {}", o.0, o.1), "unit": unit, "ranges": ranges}})
            }
            4 | 5 => {
                let mut g = json!({"geohash_grid": {"field": f, "precision": self.r.range(1, 6)}});
                if self.r.chance(0.4) {
                    g["geohash_grid"]["bounds"] = bounds(self);
                }
                g
            }
            6 => {
                let mut g = json!({"geotile_grid": {"field": f, "precision": self.r.range(0, 12)}});
                if self.r.chance(0.4) {
                    g["geotile_grid"]["bounds"] = bounds(self);
                }
                g
            }
            _ => json!({"geohex_grid": {"field": f, "precision": self.r.range(0, 3)}}),
        };
        if self.r.chance(0.2)
            && a.get("geo_centroid").is_none()
            && a.get("value_count").is_none()
            && a.get("geo_bounds").is_none()
        {
            a["aggs"] = json!({"c": {"geo_centroid": {"field": "loc"}}, "v": {"value_count": {"field": "loc2"}}});
        }
        a
    }

    fn sort(&mut self) -> J {
        // (a field the index does not map, its rows all sorted as missing)
        let unmapped = self.r.chance(0.15);
        let f = if unmapped { "pin.location" } else { self.field() };
        let pts: J = if self.r.chance(0.2) {
            let (a, b) = (self.some_point(), self.some_point());
            json!([[a.1, a.0], [b.1, b.0]])
        } else {
            let p = self.some_point();
            self.point_json(p)
        };
        let mut g = Map::new();
        g.insert(f.into(), pts);
        g.insert("order".into(), json!(*self.r.pick(&["asc", "asc", "desc"])));
        g.insert("unit".into(), json!(*self.r.pick(&["km", "m"])));
        if self.r.chance(0.4) {
            g.insert("mode".into(), json!(*self.r.pick(&["min", "max", "avg", "median"])));
        }
        if self.r.chance(0.1) {
            g.insert("distance_type".into(), json!("plane"));
        }
        if unmapped {
            g.insert("ignore_unmapped".into(), json!(true));
        }
        let mut s = vec![json!({"_geo_distance": g})];
        if unmapped && self.r.chance(0.3) {
            s.push(s[0].clone());
        }
        if self.r.chance(0.3) {
            s.push(json!({"n": "asc"}));
        }
        J::Array(s)
    }

    fn request(&mut self) -> J {
        let mut b = Map::new();
        if !self.r.chance(0.1) {
            b.insert("query".into(), self.query());
        }
        b.insert("size".into(), json!(*self.r.pick(&[0, 3, 10, 10, 50])));
        match self.r.below(4) {
            0 => {
                b.insert("track_total_hits".into(), json!(true));
            }
            1 => {
                b.insert("track_total_hits".into(), json!(*self.r.pick(&[5, 100])));
            }
            _ => {}
        }
        match self.r.below(10) {
            0..=2 => {
                b.insert("sort".into(), self.sort());
            }
            3 => {
                b.insert("sort".into(), json!(["_doc"]));
            }
            _ => {}
        }
        if self.r.chance(0.4) {
            b.insert("aggs".into(), json!({"a": self.agg()}));
        }
        J::Object(b)
    }
}

/// Deletes the files `path_of` gives for the columns of a segment; whether there was one (1) or not (0).
fn strip(seg: &crate::index::Seg, path_of: impl Fn(&crate::index::Seg, u32) -> String) -> u64 {
    let mut files = 0;
    for c in seg.reader.column_ids().collect::<Vec<u32>>() {
        let p = path_of(seg, c);
        if seg.storage().exists(&p).expect("looked for") {
            seg.storage().delete(&p).expect("deleted");
            files += 1;
        }
    }
    seg.vix_cache.lock().expect("the cache").clear();
    u64::from(files > 0)
}

/// Deletes the geo indexes of every other segment (by `seed`): those segments read the columns.
fn strip_gix(s: &Server, seed: u64) -> u64 {
    let Ok(Some(index)) = s.cat().write_index(INDEX) else {
        return 0;
    };
    let mut n = 0;
    let mut i = seed;
    for sh in &index.shards {
        for st in sh.snapshot().segs.iter() {
            i += 1;
            if i.is_multiple_of(2) {
                continue;
            }
            let seg = &st.seg;
            n += strip(seg, crate::gix::path_of);
        }
    }
    n
}

/// Geo seeds: a geo mapping and documents ([`GeoGen`]), `requests` geo requests both ways.
pub(crate) fn run_seed_geo(seed: u64, requests: u64, stats: &mut Stats) {
    let mut g = GeoGen::new(seed);
    let mapping = g.mapping();
    let steps = g.docs();
    let storage: Arc<dyn rdb_format::storage::Storage> = Arc::new(rdb_format::storage::MemStorage::new());
    let s = server_on(storage.clone());
    let block = [0u32, 16, 64, 256][(seed % 4) as usize];
    let key = Arc::as_ptr(&storage) as *const () as usize;
    if block > 0 {
        crate::index::TEST_BLOCK_ROWS.lock().expect("lock").push((key, block));
    }
    let (st, r) = http(&s, "PUT", &format!("/{INDEX}"), mapping.to_string().as_bytes());
    assert_eq!(st, 200, "create index: {r}");
    for step in &steps {
        let (st, r) = match step {
            Step::Bulk(b) => http(&s, "POST", &format!("/{INDEX}/_bulk"), b.as_bytes()),
            Step::Refresh => http(&s, "POST", &format!("/{INDEX}/_refresh"), b""),
            Step::ForceMerge => http(&s, "POST", &format!("/{INDEX}/_forcemerge?max_num_segments=1"), b""),
        };
        assert_eq!(st, 200, "load: {r}");
        assert_ne!(r["errors"], json!(true), "bulk errors: {r}");
    }
    if block > 0 {
        crate::index::TEST_BLOCK_ROWS
            .lock()
            .expect("lock")
            .retain(|(k, _)| *k != key);
    }
    let stripped = if seed % 3 == 1 { strip_gix(&s, seed) } else { 0 };
    stats.stripped_geo += stripped;
    let (_, c) = http(&s, "GET", &format!("/{INDEX}/_count"), b"");
    eprintln!(
        "oracle geo seed {seed}: {} live docs, {stripped} segments without geo indexes",
        c["count"]
    );
    for _ in 0..requests {
        let body = g.request();
        let (a, b) = run_both(&s, &body);
        if let Err(d) = assert_same(&a, &b) {
            panic!(
                "oracle mismatch\n  geo seed: {seed}\n  mapping: {mapping}\n  request: {body}\n  first difference: {d}"
            );
        }
        stats.record(&body, false, &a);
    }
}

/// Deletes the value indexes of every other segment of the index (by `seed`): those segments run on the
/// fallbacks. The number of segments stripped.
fn strip_vix(s: &Server, seed: u64) -> u64 {
    let Ok(Some(index)) = s.cat().write_index(INDEX) else {
        return 0;
    };
    let mut n = 0;
    let mut i = seed;
    for sh in &index.shards {
        for st in sh.snapshot().segs.iter() {
            i += 1;
            if i.is_multiple_of(2) {
                continue;
            }
            let seg = &st.seg;
            n += strip(seg, crate::vixpart::path_of);
        }
    }
    n
}

/// A point in time over the index: a page sorted by the request's sort with `_shard_doc` last, then the pages
/// after it by `search_after`, both executors on the same point in time.
fn pit_round(s: &Server, g: &mut Gen, req: &J, fail: &dyn Fn(&J, String) -> String, stats: &mut Stats) {
    let (st, r) = http(s, "POST", &format!("/{INDEX}/_pit?keep_alive=1m"), b"");
    let id = r["id"].as_str().map(String::from);
    let Some(id) = id.filter(|_| st == 200) else {
        panic!("a point in time was not opened: {st} {r}");
    };
    let mut body = json!({"size": g.r.range(1, 40), "pit": {"id": id}});
    if let Some(q) = req.get("query") {
        body["query"] = q.clone();
    }
    let mut sort = req.get("sort").and_then(|x| x.as_array()).cloned().unwrap_or_default();
    sort.retain(|k| k.get("_shard_doc").is_none() && k.as_str() != Some("_shard_doc"));
    sort.push(json!({"_shard_doc": "asc"}));
    body["sort"] = J::Array(sort);
    for _ in 0..3 {
        let (a, b) = run_both_at(s, "/_search", &body);
        let strip = |mut r: (u16, J)| {
            if let Some(o) = r.1.as_object_mut() {
                o.shift_remove("pit_id");
            }
            r
        };
        let (a, b) = (strip(a), strip(b));
        if let Err(d) = assert_same(&a, &b) {
            panic!("{}", fail(&body, format!("pit: {d}")));
        }
        stats.pits += u64::from(a.0 == 200);
        let Some(after) = a.1["hits"]["hits"]
            .as_array()
            .and_then(|h| h.last())
            .and_then(|h| h.get("sort"))
            .cloned()
        else {
            break;
        };
        body["search_after"] = after;
    }
    let _ = http(s, "DELETE", "/_pit", json!({"id": id}).to_string().as_bytes());
}

/// Two servers create their indexes apart, so an error naming the index carries different uuids.
fn drop_uuids(v: &mut J) {
    match v {
        J::Object(o) => {
            o.shift_remove("index_uuid");
            o.values_mut().for_each(drop_uuids);
        }
        J::Array(a) => a.iter_mut().for_each(drop_uuids),
        _ => {}
    }
}

/// `_delete_by_query` and `_update_by_query` on two servers loaded alike, one per executor: the responses must
/// be equal, and so must the indexes after them (searched both ways on each server).
fn by_query_round(
    g: &mut Gen,
    schema: &Schema,
    steps: &[Step],
    fail: &dyn Fn(&J, String) -> String,
    stats: &mut Stats,
) {
    let (a, b) = (server(), server());
    load(&a, schema, steps);
    load(&b, schema, steps);
    let strip = |mut r: (u16, J)| {
        if let Some(o) = r.1.as_object_mut() {
            o.shift_remove("took");
            if let Some(e) = o.get_mut("error") {
                drop_uuids(e);
            }
        }
        r
    };
    for round in 0..2 {
        let q = g.gen_q(1, false);
        let (path, body) = if round == 0 {
            (format!("/{INDEX}/_delete_by_query?refresh=true"), json!({"query": q}))
        } else {
            (
                format!("/{INDEX}/_update_by_query?refresh=true"),
                json!({"query": q, "script": {"source": "ctx._source.n_int = 7", "lang": "painless"}}),
            )
        };
        let ra = strip(by_query(&a, true, &path, &body));
        let rb = strip(by_query(&b, false, &path, &body));
        if let Err(d) = assert_same(&ra, &rb) {
            panic!("{}", fail(&body, format!("{path}: {d}")));
        }
        stats.by_query += u64::from(ra.0 == 200);
        for check in [
            json!({"size": 10_000, "sort": ["_doc"], "track_total_hits": true, "version": true, "seq_no_primary_term": true}),
            json!({"size": 0, "aggs": {"n": {"terms": {"field": "n_int", "size": 5}}}}),
        ] {
            for s in [&a, &b] {
                let (x, y) = run_both(s, &check);
                assert_eq!(x.0, 200, "after {path}: {}", x.1);
                if let Err(d) = assert_same(&x, &y) {
                    panic!("{}", fail(&check, format!("after {path}: {d}")));
                }
            }
            let x = by_query(&a, true, &format!("/{INDEX}/_search"), &check);
            let y = by_query(&b, false, &format!("/{INDEX}/_search"), &check);
            if let Err(d) = assert_same(&x, &y) {
                panic!("{}", fail(&check, format!("servers after {path}: {d}")));
            }
        }
    }
}

/// A request as a client sends it, for functions that take one.
pub(crate) fn request(method: &str, path: &str, body: &str) -> crate::http::Request {
    crate::http::Request {
        method: method.into(),
        path: path.into(),
        query: Vec::new(),
        headers: Vec::new(),
        body: body.as_bytes().to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn from_clock(n: u64) -> Vec<u64> {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        let now = now.expect("the time").as_nanos() as u64;
        (0..n).map(|i| now.wrapping_add(i * 7919)).collect()
    }

    /// The seeds `a..b` of a variable, or `n` from the clock.
    fn seeds(var: &str, n: u64) -> Vec<u64> {
        let Ok(v) = std::env::var(var) else {
            return from_clock(n);
        };
        let (a, b) = v.split_once("..").unwrap_or_else(|| panic!("{var}: a..b"));
        let of = |x: &str| x.trim().parse::<u64>().unwrap_or_else(|e| panic!("{var}: {x}: {e}"));
        let all: Vec<u64> = (of(a)..of(b)).collect();
        assert!(!all.is_empty(), "{var} has no seed");
        all
    }

    /// Whole numbers that are none as doubles, at the ends of their types.
    #[test]
    fn whole_numbers_keep_their_last_digit() {
        let s = server();
        let fields = json!({"l": {"type": "long"}, "u": {"type": "unsigned_long"}, "m": {"type": "long"}});
        let (st, r) = http(
            &s,
            "PUT",
            "/big",
            json!({"mappings": {"properties": fields}}).to_string().as_bytes(),
        );
        assert_eq!(st, 200, "{r}");
        const E: i64 = 1 << 53;
        let l = [
            i64::MIN,
            i64::MIN + 1,
            -E - 1,
            -E,
            -1,
            0,
            E - 1,
            E,
            E + 1,
            E + 2,
            i64::MAX - 1,
            i64::MAX,
        ];
        let u = [
            0,
            1,
            E as u64,
            E as u64 + 1,
            (1 << 62) + 1,
            // (more is refused, and the last of a long is the missing value: see docs/compatibility.md)
            (1 << 63) - 3,
            (1 << 63) - 2,
        ];
        let mut text = String::new();
        for i in 0..240 {
            let d = json!({"l": l[i % l.len()], "u": u[i % u.len()], "m": [l[i % 5], l[i % 7 + 5]]});
            text += &format!("{{\"index\":{{}}}}\n{d}\n");
        }
        let (st, r) = http(&s, "POST", "/big/_bulk?refresh=true", text.as_bytes());
        assert!(st == 200 && r["errors"] == json!(false), "{r}");
        let mut all = Vec::new();
        for f in ["l", "m"] {
            for x in l {
                all.push((json!({"term": {f: x}}), None));
                all.push((
                    json!({"range": {f: {"gt": x}}}),
                    Some(l.iter().filter(|y| **y > x).count()),
                ));
                all.push((json!({"range": {f: {"lte": x}}}), None));
            }
        }
        for x in u {
            all.push((json!({"term": {"u": x}}), None));
            all.push((json!({"range": {"u": {"gte": x}}}), None));
        }
        for (q, n) in all {
            for f in ["l", "u", "m"] {
                let body = json!({"query": q, "size": 20, "sort": [{f: "desc"}, "_doc"],
                    "aggs": {"t": {"terms": {"field": f, "size": 20}}, "m": {"min": {"field": f}}}});
                let (a, b) = run_both_at(&s, "/big/_search", &body);
                assert_eq!(a.0, 200, "{}", a.1);
                assert_same(&a, &b).unwrap_or_else(|d| panic!("{body}\n{d}"));
                if let (Some(n), true) = (n, q["range"].get("l").is_some()) {
                    assert_eq!(a.1["hits"]["total"]["value"], json!(20 * n), "{body}");
                }
            }
        }
    }

    /// Checks of a run that prove the requests really execute.
    fn check_health(stats: &Stats) {
        let report = stats.report();
        eprintln!("{report}");
        eprintln!("{}", crate::exec::topk::cov::report());
        eprintln!("{}", crate::aggs::block_cov_report());
        eprintln!("{}", crate::exec::leaf_geo::cov::report());
        assert!(stats.requests > 0, "nothing was asked");
        assert!(
            stats.ok * 100 >= stats.requests * 95,
            "too many failing requests\n{report}"
        );
        assert!(
            stats.nonempty_hits * 100 >= stats.want_hits * 50,
            "too few hits\n{report}"
        );
        assert!(
            stats.nonzero_total * 100 >= stats.ok * 40,
            "too many zero totals\n{report}"
        );
        assert!(stats.lenient.is_empty(), "invalid requests were answered\n{report}");
        let unexpected: Vec<&String> = stats.errors.keys().filter(|k| k.starts_with('5')).collect();
        assert!(unexpected.is_empty(), "server errors\n{report}");
    }

    /// The requests of the smoke test went the new ways and the other reads were made: a comparison of the old executor
    /// with itself passes too. (The bounds are about a third of what there was when they were written.)
    fn check_coverage(stats: &Stats) {
        use crate::aggs::block_cov as block;
        use crate::exec::{leaf_geo::cov as geo, topk::cov as topk};
        use std::sync::atomic::Ordering::Relaxed;
        let mut few = Vec::new();
        let mut at_least = |what: &str, n: u64, least: u64| {
            if n < least {
                few.push(format!("{what}: {n}, not {least}"));
            }
        };
        for (what, n, least) in [
            ("_count", stats.counts, 200),
            ("scrolls", stats.scrolls, 100),
            ("point-in-time pages", stats.pits, 200),
            ("by-query requests", stats.by_query, 8),
            ("segments without indexes of values", stats.stripped, 5),
            ("segments without indexes of points", stats.stripped_geo, 2),
        ] {
            at_least(what, n, least);
        }
        for (what, n, least) in [
            ("sorted shards", &topk::SORTED_SHARDS, 3000),
            ("walks", &topk::WALKS, 3000),
            ("walks over a range", &topk::RANGE_WALKS, 150),
            ("filter-first segments", &topk::FILTER_FIRST, 9000),
            ("segments matched first", &topk::MATCHED_FIRST, 2500),
            ("skipped segments", &topk::SKIPPED_SEGS, 500),
            ("native segments", &topk::LOOP_NATIVE, 9000),
            ("nested clauses", &topk::NESTED_CLAUSES, 5000),
            ("sorted by a nested key", &topk::NESTED_SORTED, 80),
            ("inner hits on clauses", &topk::INNER_CLAUSES, 50),
            ("tables", &block::TABLES, 9000),
            ("tables in parts", &block::TABLES_PAR, 1500),
            ("trees", &block::TREES, 2500),
            ("nested tables", &block::NESTED, 1000),
            ("auto histograms", &block::AUTO, 190),
            ("one-bucket blocks", &block::ONE_BUCKET_BLOCKS, 900),
            ("metrics from statistics", &block::META_METRICS, 450),
            ("integer sums", &block::INT_SUMS, 20000),
            ("double sums", &block::FLOAT_SUMS, 9000),
            ("piecewise keys", &block::PIECES, 1500),
            ("wide keys", &block::WIDE, 750),
            ("counts on the value index", &block::VIX_COUNTS, 350),
            ("terms on the value index", &block::VIX_TERMS, 100),
            ("geo leaves", &geo::LEAVES, 4500),
            ("geo bitmaps by index", &geo::FULL_INDEX, 3000),
            ("geo bitmaps by scan", &geo::FULL_SCAN, 200),
            ("geo window scans", &geo::WINDOW_SCANS, 300),
            ("geo aggregations", &geo::AGG_NUMS, 450),
            ("geo grids", &geo::AGG_GRID, 700),
        ] {
            at_least(what, n.load(Relaxed), least);
        }
        assert!(few.is_empty(), "the test does not reach what it is for: {few:?}");
    }

    /// In a process of its own: the counters of [`check_coverage`] are those of the process, and the other tests search too.
    #[test]
    fn oracle_smoke() {
        const ALONE: &str = "ORACLE_SMOKE_ALONE";
        if std::env::var_os(ALONE).is_none() {
            let out = std::process::Command::new(std::env::current_exe().expect("this program"))
                .args(["--exact", "oracle::tests::oracle_smoke", "--nocapture"])
                .env(ALONE, "1")
                .output()
                .expect("started");
            let text = String::from_utf8_lossy(&out.stderr);
            assert!(out.status.success() && text.contains("oracle_smoke: "), "{text}");
            return eprintln!("{text}");
        }
        let t = std::time::Instant::now();
        let mut stats = Stats::default();
        // 18 650 generated requests (plus search_after pages, `_count`s, scrolls and by-query rounds)
        for seed in 1..=6 {
            run_seed(seed, 800, 1500, &mut stats);
        }
        for seed in 7..=14 {
            run_seed_with(seed, 700, 1500, true, &mut stats);
        }
        // aggregations (block-mode collection against the legacy collector)
        for seed in 15..=19 {
            run_seed_aggs(seed, 400, 3000, &mut stats);
        }
        // full text: sparse scorers and pruning against the legacy dense scores
        for seed in 20..=24 {
            run_seed_text(seed, 400, 4000, &mut stats);
        }
        // term matching: fuzzy, multi-term, `multi_match`, `dis_max`, `query_string` over text fields
        for seed in 26..=29 {
            run_seed_terms(seed, 300, 4000, &mut stats);
        }
        // geo queries, sorts and aggregations
        for seed in 20..=25 {
            run_seed_geo(seed, 300, &mut stats);
        }
        // a clock seed of oracle_long: a scored full-text bool whose `must` and `filter` clauses both fail
        // (the error of the filter comes first, as in the legacy evaluation)
        run_seed_with(1796616233341934838, 1250, 3000, false, &mut stats);
        assert!(stats.requests + stats.invalid >= 18_650, "{}", stats.report());
        check_health(&stats);
        check_coverage(&stats);
        eprintln!("oracle_smoke: {:.1} s", t.elapsed().as_secs_f64());
    }

    /// Term-matching seeds only (`ORACLE_TERMS_SEEDS=a..b`, default: 14 seeds from the clock, printed):
    /// `cargo test -p rdb-server oracle_terms -- --ignored`
    #[test]
    #[ignore]
    fn oracle_terms() {
        let mut stats = Stats::default();
        for seed in seeds("ORACLE_TERMS_SEEDS", 14) {
            eprintln!("seed {seed}");
            run_seed_terms(seed, 300, 4000, &mut stats);
        }
        eprintln!("{}", stats.report());
        check_health(&stats);
    }

    /// Geo seeds only (`ORACLE_GEO_SEEDS=a..b`, default: 6 seeds from the clock, printed): `cargo test -p rdb-server oracle_geo -- --ignored`
    #[test]
    #[ignore]
    fn oracle_geo() {
        let mut stats = Stats::default();
        for seed in seeds("ORACLE_GEO_SEEDS", 6) {
            eprintln!("seed {seed}");
            run_seed_geo(seed, 300, &mut stats);
        }
        eprintln!("{}", crate::exec::leaf_geo::cov::report());
        check_health(&stats);
    }

    /// `ORACLE_SEEDS=1,2,3` (default: 8 seeds from the clock, printed) and `ORACLE_REQUESTS=N` (default 10 000,
    /// spread over the seeds). `cargo test -p rdb-server oracle_long -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn oracle_long() {
        let seeds: Vec<u64> = match std::env::var("ORACLE_SEEDS") {
            Ok(s) => s
                .split(',')
                .map(|x| x.trim().parse().expect("ORACLE_SEEDS: a list of numbers"))
                .collect(),
            Err(_) => from_clock(8),
        };
        assert!(!seeds.is_empty(), "ORACLE_SEEDS has no seed");
        let total = std::env::var("ORACLE_REQUESTS").map_or(10_000, |v| v.parse().expect("ORACLE_REQUESTS: a number"));
        eprintln!("oracle_long: seeds {seeds:?}, {total} requests");
        let mut stats = Stats::default();
        for (i, &seed) in seeds.iter().enumerate() {
            let n = total / seeds.len() as u64 + u64::from((i as u64) < total % seeds.len() as u64);
            // every other seed extended (more types, aliases, `_count`, scrolls, by-query), every fourth
            // aggregation-focused, every fourth (the third of four) full-text-focused
            if i % 4 == 3 {
                run_seed_aggs(seed, n, 3000, &mut stats);
            } else if i % 4 == 2 {
                if (i / 4) % 2 == 0 {
                    run_seed_text(seed, n, 5000, &mut stats);
                } else {
                    run_seed_geo(seed, n, &mut stats);
                }
            } else {
                run_seed_with(seed, n, 3000, i % 2 == 1, &mut stats);
            }
        }
        check_health(&stats);
    }

    /// Segments in the storage layout from before id file version 2 (an `_id` column, id file version 1, the
    /// `_source` directory in the meta file, LZ4 blocks of 32 documents) answer as segments in the current
    /// layout do: two servers get the same writes, one of them writes its first segments in the old layout;
    /// gets, mgets, searches with versions and seq_nos, routing, nested `inner_hits` with `_source`, scrolls,
    /// `_id` terms are compared after deletes and updates, `_update_by_query`, restarts and a force merge that
    /// converts the old segments.
    #[test]
    fn old_storage_layout_answers_alike() {
        let mut rng = Rng::new(77);
        let mk = || {
            let st: Arc<dyn rdb_format::storage::Storage> = Arc::new(rdb_format::storage::MemStorage::new());
            (server_on(st.clone()), st)
        };
        let (mut old, old_st) = mk();
        let (mut new, new_st) = mk();
        let mapping = json!({
            "settings": {"number_of_shards": 2},
            "mappings": {"properties": {
                "k": {"type": "keyword"}, "n": {"type": "long"}, "body": {"type": "text"},
                "items": {"type": "nested", "properties": {
                    "name": {"type": "keyword"}, "v": {"type": "long"},
                    "sub": {"type": "nested", "properties": {"w": {"type": "keyword"}}}
                }}
            }}
        });
        for s in [&old, &new] {
            let (st, r) = http(s, "PUT", "/t", mapping.to_string().as_bytes());
            assert_eq!(st, 200, "{r}");
        }
        let uuid = old.cat().write_index("t").expect("index").expect("index").uuid.clone();
        crate::index::LEGACY_LAYOUT.lock().expect("lock").push(uuid.clone());
        let words = ["alpha", "bravo", "charlie", "delta", "echo"];
        let mut doc = |rng: &mut Rng, i: u64| {
            let items: Vec<J> = (0..rng.below(4))
                .map(|j| {
                    let sub: Vec<J> = (0..rng.below(3))
                        .map(|x| json!({"w": format!("w{}", (x + j) % 3)}))
                        .collect();
                    json!({"name": format!("i{}", rng.below(5)), "v": rng.range(0, 50), "sub": sub})
                })
                .collect();
            json!({
                "k": format!("k{}", rng.below(20)),
                "n": i as i64 * 3 - 100,
                "body": format!("{} {} {}", rng.pick(&words), rng.pick(&words), "x".repeat(rng.below(400) as usize)),
                "items": items,
            })
        };
        // ids of every shape, some written with routing
        let id = |i: u64| match i % 4 {
            0 => format!("doc{i}"),
            1 => format!("AaJLXPJ2AAAA{i:08}"),
            2 => format!("é-{i}-{}", "z".repeat((i % 9) as usize)),
            _ => format!("{i}"),
        };
        let routing = |i: u64| i.is_multiple_of(5).then(|| format!("r{}", i % 3));
        let both = |old: &Server, new: &Server, m: &str, p: &str, b: &[u8]| {
            let mut a = http(old, m, p, b);
            let mut c = http(new, m, p, b);
            drop_uuids(&mut a.1);
            drop_uuids(&mut c.1);
            assert!(a.0 < 300 || p.contains("if_seq_no"), "{p}: {}", a.1);
            assert_same(&a, &c).unwrap_or_else(|d| panic!("{m} {p}: {d}"));
        };
        let bulk = |rng: &mut Rng, doc: &mut dyn FnMut(&mut Rng, u64) -> J, ids: std::ops::Range<u64>, del: u64| {
            let mut b = String::new();
            for i in ids {
                let mut meta = json!({"_id": id(i)});
                if let Some(r) = routing(i) {
                    meta["routing"] = json!(r);
                }
                if del > 0 && i % del == 0 {
                    b += &format!("{}\n", json!({"delete": meta}));
                } else {
                    b += &format!("{}\n{}\n", json!({"index": meta}), doc(rng, i));
                }
            }
            b
        };
        let compare = |old: &Server, new: &Server, rng: &mut Rng, stage: &str| {
            let check = |m: &str, p: &str, b: &J| {
                let a = http(old, m, p, b.to_string().as_bytes());
                let c = http(new, m, p, b.to_string().as_bytes());
                assert_same(&a, &c).unwrap_or_else(|d| panic!("{stage}: {m} {p} {b}: {d}"));
                a
            };
            let mut found = 0;
            for i in (0..700).step_by(7) {
                let p = match routing(i) {
                    Some(r) => format!("/t/_doc/{}?routing={r}", urlenc(&id(i))),
                    None => format!("/t/_doc/{}", urlenc(&id(i))),
                };
                found += (check("GET", &p, &J::Null).1["found"] == json!(true)) as usize;
            }
            assert!(found >= 50, "{stage}: {found} found");
            let docs: Vec<J> = (0..700)
                .step_by(3)
                .map(|i| match routing(i) {
                    Some(r) => json!({"_id": id(i), "routing": r}),
                    None => json!({"_id": id(i)}),
                })
                .collect();
            check("POST", "/t/_mget", &json!({"docs": docs}));
            let ids: Vec<String> = (0..700).step_by(11).map(id).collect();
            check(
                "POST",
                "/t/_search",
                &json!({"size": 100, "query": {"ids": {"values": ids}}, "version": true,
                        "seq_no_primary_term": true, "sort": [{"n": "asc"}]}),
            );
            for q in [
                json!({"match_all": {}}),
                json!({"match": {"body": rng.pick(&words)}}),
                json!({"nested": {"path": "items", "query": {"term": {"items.name": "i1"}},
                       "inner_hits": {"size": 3, "version": true}}}),
                json!({"nested": {"path": "items.sub", "query": {"term": {"items.sub.w": "w1"}},
                       "inner_hits": {"_source": ["items.sub.w"]}}}),
                json!({"nested": {"path": "items", "query": {"nested": {"path": "items.sub",
                       "query": {"exists": {"field": "items.sub.w"}}, "inner_hits": {"name": "deep"}}},
                       "inner_hits": {"_source": false, "docvalue_fields": ["items.v"]}}}),
            ] {
                let nested = q.get("nested").is_some();
                let r = check(
                    "POST",
                    "/t/_search",
                    &json!({"size": 40, "query": q, "version": true, "seq_no_primary_term": true,
                            "sort": [{"n": "desc"}], "track_total_hits": true}),
                );
                let hits = r.1["hits"]["hits"].as_array().cloned().unwrap_or_default();
                assert!(!hits.is_empty(), "{stage}: {q}: {}", r.1);
                assert!(
                    !nested || hits.iter().all(|h| h.get("inner_hits").is_some()),
                    "{stage}: {}",
                    r.1
                );
            }
            check(
                "POST",
                "/t/_search",
                &json!({"size": 0, "aggs": {"ids": {"terms": {"field": "_id", "size": 30}},
                        "it": {"nested": {"path": "items"}, "aggs": {"top": {"top_hits": {"size": 2,
                        "sort": [{"items.v": "desc"}]}}}}}}),
            );
            // a scroll over everything, page by page
            let a = http(
                old,
                "POST",
                "/t/_search?scroll=1m",
                json!({"size": 97, "sort": ["_doc"], "version": true})
                    .to_string()
                    .as_bytes(),
            );
            let c = http(
                new,
                "POST",
                "/t/_search?scroll=1m",
                json!({"size": 97, "sort": ["_doc"], "version": true})
                    .to_string()
                    .as_bytes(),
            );
            assert_eq!((a.0, c.0), (200, 200), "{stage}: the first scroll page");
            let (mut ia, mut ic) = (a.1["_scroll_id"].clone(), c.1["_scroll_id"].clone());
            let (mut ha, mut hc) = (a.1["hits"]["hits"].clone(), c.1["hits"]["hits"].clone());
            let mut pages = 0;
            loop {
                assert_eq!(ha, hc, "{stage}: scroll page {pages}");
                if ha.as_array().is_none_or(|h| h.is_empty()) {
                    break;
                }
                pages += 1;
                let a = http(
                    old,
                    "POST",
                    "/_search/scroll",
                    json!({"scroll": "1m", "scroll_id": ia}).to_string().as_bytes(),
                );
                let c = http(
                    new,
                    "POST",
                    "/_search/scroll",
                    json!({"scroll": "1m", "scroll_id": ic}).to_string().as_bytes(),
                );
                assert_eq!((a.0, c.0), (200, 200), "{stage}: after scroll page {pages}");
                (ia, ic) = (a.1["_scroll_id"].clone(), c.1["_scroll_id"].clone());
                (ha, hc) = (a.1["hits"]["hits"].clone(), c.1["hits"]["hits"].clone());
            }
            assert!(pages >= 3, "{stage}: {pages} scroll pages");
        };
        let restart = |s: Server, st: &Arc<dyn rdb_format::storage::Storage>| {
            s.save_catalog().expect("save");
            let s2 = server_on(st.clone());
            s2.load_catalog().expect("load");
            drop(s);
            s2
        };
        // phase 1: the old server writes old segments: three refreshes, updates and deletes between them
        for (k, (ids, del)) in [(0..400, 0), (200..600, 17), (550..700, 13)].into_iter().enumerate() {
            let mut r1 = Rng::new(1000 + k as u64);
            let b = bulk(&mut r1, &mut doc, ids, del);
            both(&old, &new, "POST", "/t/_bulk?refresh=true", b.as_bytes());
        }
        both(
            &old,
            &new,
            "PUT",
            &format!("/t/_doc/{}?version=9&version_type=external&refresh=true", id(3)),
            b"{\"k\":\"ext\",\"n\":1}",
        );
        both(
            &old,
            &new,
            "POST",
            "/t/_doc/doc8?if_seq_no=999&if_primary_term=1",
            b"{\"n\":2}",
        );
        compare(&old, &new, &mut rng, "old segments");
        let index = old.cat().write_index("t").expect("index").expect("index");
        let mut v1 = 0;
        for sh in &index.shards {
            for st in sh.snapshot().segs.iter() {
                assert!(
                    matches!(st.seg.idt, crate::idtable::IdTable::File(_)),
                    "{}",
                    st.seg.base
                );
                assert!(st.seg.reader.column(0).expect("column").is_some(), "{}", st.seg.base);
                v1 += 1;
            }
        }
        assert!(v1 >= 4, "{v1} old segments");
        drop(index);
        crate::index::LEGACY_LAYOUT.lock().expect("lock").retain(|u| *u != uuid);
        old = restart(old, &old_st);
        new = restart(new, &new_st);
        compare(&old, &new, &mut rng, "old segments reopened");
        // phase 2: new segments beside the old ones, then a merge of all
        let mut r2 = Rng::new(2000);
        let b = bulk(&mut r2, &mut doc, 100..300, 19);
        both(&old, &new, "POST", "/t/_bulk?refresh=true", b.as_bytes());
        let ubq =
            json!({"query": {"term": {"k": "k3"}}, "script": {"source": "ctx._source.n = 7", "lang": "painless"}});
        both(
            &old,
            &new,
            "POST",
            "/t/_update_by_query?refresh=true",
            ubq.to_string().as_bytes(),
        );
        compare(&old, &new, &mut rng, "old and new segments");
        both(&old, &new, "POST", "/t/_forcemerge?max_num_segments=1", b"");
        compare(&old, &new, &mut rng, "merged");
        let index = old.cat().write_index("t").expect("index").expect("index");
        for sh in &index.shards {
            for st in sh.snapshot().segs.iter() {
                assert!(
                    matches!(st.seg.idt, crate::idtable::IdTable::Mapped(_)),
                    "{}",
                    st.seg.base
                );
                assert!(st.seg.reader.column(0).expect("column").is_none(), "{}", st.seg.base);
            }
        }
        drop(index);
        old = restart(old, &old_st);
        new = restart(new, &new_st);
        compare(&old, &new, &mut rng, "merged and reopened");
        let mut r3 = Rng::new(3000);
        let b = bulk(&mut r3, &mut doc, 650..800, 7);
        both(&old, &new, "POST", "/t/_bulk?refresh=true", b.as_bytes());
        both(&old, &new, "POST", "/t/_forcemerge?max_num_segments=1", b"");
        compare(&old, &new, &mut rng, "merged again");
    }

    /// Percent-encodes a path segment.
    fn urlenc(s: &str) -> String {
        s.bytes()
            .map(|b| match b {
                b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' => (b as char).to_string(),
                _ => format!("%{b:02X}"),
            })
            .collect()
    }

    #[test]
    fn generator_is_deterministic() {
        let take = |seed| {
            let mut g = Gen::new(seed);
            let m = g.gen_mapping().create_body();
            let docs: Vec<String> = g
                .gen_docs(300)
                .into_iter()
                .filter_map(|s| match s {
                    Step::Bulk(b) => Some(b),
                    _ => None,
                })
                .collect();
            let reqs: Vec<J> = (0..20).map(|_| g.gen_request().body).collect();
            (m, docs, reqs)
        };
        assert_eq!(take(7), take(7));
        assert_ne!(take(7).2, take(8).2);
    }

    #[test]
    fn dates_are_formatted() {
        assert_eq!(iso(BASE_MS), "2020-01-01T00:00:00Z");
        assert_eq!(iso(BASE_MS + 59 * 86_400_000 + HOUR_MS + 5), "2020-02-29T01:00:00.005Z");
        assert_eq!(iso(0), "1970-01-01T00:00:00Z");
    }

    /// The comparator reports perturbed responses: swapped hits, a changed bucket count, a score off by one ulp,
    /// a different total relation, a missing key, a different status.
    #[test]
    fn comparator_bites() {
        let s = server();
        let mut g = Gen::new(11);
        let schema = g.gen_mapping();
        let steps = g.gen_docs(400);
        load(&s, &schema, &steps);
        let body = json!({
            "query": {"match": {"body": "alpha bravo charlie"}},
            "size": 10,
            "aggs": {"t": {"terms": {"field": "kw_low"}}},
        });
        let (a, b) = run_both(&s, &body);
        assert_eq!(a.0, 200, "{}", a.1);
        assert_same(&a, &b).expect("same request, same executor");
        let hits = a.1["hits"]["hits"].as_array().expect("hits").len();
        assert!(hits >= 2, "{}", a.1);

        let perturbed = |f: &dyn Fn(&mut J)| {
            let mut c = a.clone();
            f(&mut c.1);
            assert_same(&a, &c).expect_err("perturbation not reported")
        };
        let d = perturbed(&|v| v["hits"]["hits"].as_array_mut().expect("hits").swap(0, 1));
        assert!(d.starts_with("$.hits.hits[0]") || d.starts_with(".hits.hits[0]"), "{d}");
        let d = perturbed(&|v| {
            let c = &mut v["aggregations"]["t"]["buckets"][0]["doc_count"];
            *c = json!(c.as_u64().expect("count") + 1);
        });
        assert!(d.contains("aggregations.t.buckets[0].doc_count"), "{d}");
        let d = perturbed(&|v| {
            let sc = &mut v["hits"]["hits"][0]["_score"];
            let x = sc.as_f64().expect("score") as f32;
            // (written as the server writes it: the same score is no difference)
            let of = |x: f32| crate::search::score_json(x);
            assert_eq!(of(x).to_string(), sc.to_string());
            *sc = of(f32::from_bits(x.to_bits() + 1));
        });
        assert!(d.contains("hits.hits[0]._score"), "{d}");
        let d = perturbed(&|v| v["hits"]["total"]["relation"] = json!("gte"));
        assert!(d.contains("relation"), "{d}");
        let d = perturbed(&|v| {
            v["hits"].as_object_mut().expect("hits").shift_remove("max_score");
        });
        assert!(d.contains("max_score"), "{d}");
        let d = perturbed(&|v| {
            v["hits"]["hits"].as_array_mut().expect("hits").pop();
        });
        assert!(d.contains("length"), "{d}");
        assert!(assert_same(&a, &(400, a.1.clone())).is_err());
        // `took` is ignored
        let mut c = a.clone();
        c.1["took"] = json!(12345);
        assert_same(&a, &c).expect("took is ignored");
    }
}
