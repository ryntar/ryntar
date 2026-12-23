//! A server with little memory answers requests that ask for much of it: with an error, or by doing them in what it
//! has. Each request here once ended the process of a server: the memory was gone, or the stack was.
//!
//! Every attack runs in a process of its own ([`attacked`]), in sizes from small to the full one: a check that stands
//! in one place often refuses the largest and lets a smaller one through. The allocator of this program gives out no
//! more than [`TOTAL`]; past that the process ends, as a container does, and the attack is reported.
use cdb_server::{Config, KvConfig, Server};
use serde_json::{json, Map, Value};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// The memory of the server.
const TOTAL: usize = 640 << 20;

struct Capped(mimalloc::MiMalloc);

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
/// no limit in the process that only starts the others
static CAP: AtomicUsize = AtomicUsize::new(usize::MAX);

impl Capped {
    /// Counts `n` more bytes; false: there are none left.
    fn take(&self, n: usize) -> bool {
        let now = LIVE.fetch_add(n, Ordering::Relaxed) + n;
        if now > CAP.load(Ordering::Relaxed) {
            LIVE.fetch_sub(n, Ordering::Relaxed);
            return false;
        }
        PEAK.fetch_max(now, Ordering::Relaxed);
        cdb_server::allocated(n as isize);
        true
    }

    fn give(&self, n: usize) {
        LIVE.fetch_sub(n, Ordering::Relaxed);
        cdb_server::allocated(-(n as isize));
    }
}

// SAFETY: every call goes on to the allocator inside as it is, or fails as one that has no memory
unsafe impl std::alloc::GlobalAlloc for Capped {
    unsafe fn alloc(&self, l: std::alloc::Layout) -> *mut u8 {
        if !self.take(l.size()) {
            return std::ptr::null_mut();
        }
        // SAFETY: the caller's contract
        unsafe { self.0.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: std::alloc::Layout) -> *mut u8 {
        if !self.take(l.size()) {
            return std::ptr::null_mut();
        }
        // SAFETY: the caller's contract
        unsafe { self.0.alloc_zeroed(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: std::alloc::Layout) {
        self.give(l.size());
        // SAFETY: the caller's contract
        unsafe { self.0.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: std::alloc::Layout, size: usize) -> *mut u8 {
        // (both are there while the old one is copied)
        if !self.take(size) {
            return std::ptr::null_mut();
        }
        self.give(l.size());
        // SAFETY: the caller's contract
        unsafe { self.0.realloc(p, l, size) }
    }
}

#[global_allocator]
static GLOBAL: Capped = Capped(mimalloc::MiMalloc);

struct Target {
    http: SocketAddr,
    kv: SocketAddr,
    /// the part of its full size the attack has now: one of `1 / part`
    part: usize,
}

impl Target {
    /// `full` in the size of this round.
    fn n(&self, full: usize) -> usize {
        (full / self.part).max(1)
    }

    /// The name of an index of this round.
    fn ix(&self) -> String {
        format!("i{}", self.part)
    }

    /// A request, its status and the beginning of the answer (all of it is read).
    fn send(&self, method: &str, path: &str, body: &str) -> (u16, String) {
        let mut c = TcpStream::connect(self.http).expect("connect");
        c.set_read_timeout(Some(Duration::from_secs(240))).unwrap();
        let head = format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        let _ = c.write_all(head.as_bytes());
        let _ = c.write_all(body.as_bytes());
        let mut first = Vec::new();
        let mut buf = [0u8; 16 << 10];
        loop {
            match c.read(&mut buf) {
                Ok(0) => break,
                Ok(n) if first.len() < 4096 => first.extend_from_slice(&buf[..n]),
                Ok(_) => {}
                Err(e) => panic!("{method} {path}: no answer: {e}"),
            }
        }
        let text = String::from_utf8_lossy(&first).into_owned();
        let status = text.split(' ').nth(1).and_then(|s| s.parse().ok()).expect("a status");
        let shown: String = text
            .split_once("\r\n\r\n")
            .map_or("", |t| t.1)
            .chars()
            .take(1500)
            .collect();
        println!(
            "  1/{} {method} {path} ({} bytes): {status} {shown}",
            self.part,
            body.len()
        );
        // (500 is a bug of the server, or a panic)
        assert_ne!(status, 500, "{shown}");
        (status, shown)
    }

    fn json(&self, method: &str, path: &str, body: Value) -> u16 {
        self.send(method, path, &body.to_string()).0
    }

    /// A request that has to work: what the attack needs.
    fn ok(&self, method: &str, path: &str, body: Value) {
        let (status, text) = self.send(method, path, &body.to_string());
        assert!(status < 300, "{method} {path}: {status} {text}");
    }

    fn docs(&self, index: &str, docs: impl Iterator<Item = Value>) {
        let mut b = String::new();
        for d in docs {
            b.push_str(&format!("{{\"index\":{{\"_index\":\"{index}\"}}}}\n{d}\n"));
        }
        assert_eq!(self.send("POST", "/_bulk?refresh=true", &b).0, 200);
    }

    fn sql(&self, q: String) {
        self.json("POST", "/_sql", json!({ "query": q }));
    }

    fn esql(&self, q: String) {
        self.json("POST", "/_query", json!({ "query": q }));
    }

    /// An index with one document, `few`.
    fn few(&self) {
        self.ok("PUT", "/few/_doc/1?refresh=true", json!({"n": 1, "t": "a b"}));
    }

    fn redis(&self, commands: &[Vec<String>]) -> String {
        let mut c = TcpStream::connect(self.kv).expect("connect");
        c.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
        let mut b = Vec::new();
        for args in commands {
            b.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
            for a in args {
                b.extend_from_slice(format!("${}\r\n{a}\r\n", a.len()).as_bytes());
            }
        }
        b.extend_from_slice(b"*1\r\n$4\r\nQUIT\r\n");
        let mut w = c.try_clone().unwrap();
        let t = std::thread::spawn(move || w.write_all(&b));
        let mut out = Vec::new();
        let mut buf = [0u8; 16 << 10];
        loop {
            let n = c.read(&mut buf).expect("an answer");
            if n == 0 {
                break;
            }
            let from = out.len().saturating_sub(300);
            out.drain(..from);
            out.extend_from_slice(&buf[..n]);
        }
        let _ = t.join().expect("the writer");
        let text = String::from_utf8_lossy(&out).into_owned();
        assert!(text.ends_with("+OK\r\n"), "the connection was closed: {text}");
        text
    }
}

fn many(what: &str, n: usize) -> String {
    vec![what; n].join(",")
}

fn map(n: usize, f: impl Fn(usize) -> (String, Value)) -> Value {
    Value::Object((0..n).map(f).collect::<Map<String, Value>>())
}

/// `{name: v}`
fn one(name: &str, v: Value) -> Value {
    Value::Object([(name.to_string(), v)].into_iter().collect())
}

/// 65,001 buckets.
fn histogram(t: &Target, with: Value, aggs: Value) {
    t.few();
    let mut h = json!({"field": "n", "interval": 1, "min_doc_count": 0, "extended_bounds": {"min": 0, "max": 65000}});
    for (k, v) in with.as_object().unwrap() {
        h[k] = v.clone();
    }
    t.json(
        "POST",
        "/few/_search",
        json!({"size": 0, "aggs": {"h": {"histogram": h, "aggs": aggs}}}),
    );
}

fn script(t: &Target, source: String) {
    t.few();
    let aggs = json!({"m": {"scripted_metric": {
        "init_script": "", "map_script": "", "combine_script": source, "reduce_script": "return 1"}}});
    t.json("POST", "/few/_search", json!({"size": 0, "aggs": aggs}));
}

fn simulate(t: &Target, processors: Vec<Value>, doc: Value) {
    t.json(
        "POST",
        "/_ingest/pipeline/_simulate",
        json!({"pipeline": {"processors": processors}, "docs": [{"_source": doc}]}),
    );
}

type Attack = (&'static str, fn(&Target));

/// The full sizes are those a request may have: some megabytes at most.
const ATTACKS: &[Attack] = &[
    // --- documents
    ("objects below a long name", |t| {
        let (i, name) = (t.ix(), "k".repeat(64_000));
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"dynamic": false}}));
        let v = map(t.n(100_000), |i| (format!("a{i}"), json!({})));
        t.json("POST", &format!("/{i}/_doc"), one(&name, v));
    }),
    ("fields below a long name", |t| {
        let name = "k".repeat(64_000);
        let v = map(t.n(100_000), |i| (format!("a{i}"), json!(1)));
        t.json("POST", &format!("/{}/_doc", t.ix()), one(&name, v));
    }),
    ("a mapping below a long name", |t| {
        let name = "k".repeat(64_000);
        let v = map(t.n(100_000), |i| (format!("a{i}"), json!({"type": "long"})));
        t.json(
            "PUT",
            &format!("/{}", t.ix()),
            json!({"settings": {"index.mapping.total_fields.limit": 200_000},
                "mappings": {"properties": one(&name, json!({"properties": v}))}}),
        );
    }),
    ("flattened keys below a long name", |t| {
        let i = t.ix();
        let props = json!({"fl": {"type": "flattened"}});
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        let v = map(t.n(100_000), |i| (format!("a{i}"), json!(1)));
        t.json(
            "POST",
            &format!("/{i}/_doc"),
            json!({"fl": one(&"k".repeat(32_000), v)}),
        );
    }),
    ("ignored values of a long name", |t| {
        let (i, name) = (t.ix(), "k".repeat(30_000));
        let props = one(&name, json!({"type": "long", "ignore_malformed": true}));
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        let v = vec!["a"; t.n(1_000_000)];
        t.json("POST", &format!("/{i}/_doc"), one(&name, json!(v)));
    }),
    ("values in many sub-fields", |t| {
        let i = t.ix();
        let fields = map(900, |i| (format!("f{i}"), json!({"type": "long"})));
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"index.mapping.total_fields.limit": 2000},
                "mappings": {"properties": {"n": {"type": "long", "fields": fields}}}}),
        );
        t.json("POST", &format!("/{i}/_doc"), json!({"n": vec![1; t.n(200_000)]}));
    }),
    ("nested objects of a long name", |t| {
        let (i, name) = (t.ix(), "k".repeat(64_000));
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"mappings": {"properties": one(&name, json!({"type": "nested"}))}}),
        );
        t.docs(
            &i,
            (0..20).map(|_| one(&name, Value::Array(vec![json!({}); t.n(10_000)]))),
        );
    }),
    ("copies out of nested objects", |t| {
        let i = t.ix();
        let to: Vec<String> = (0..300).map(|i| format!("f{i}")).collect();
        let mut props = map(300, |i| (format!("f{i}"), json!({"type": "text"})));
        props["n"] = json!({"type": "nested", "properties": {"t": {"type": "text", "copy_to": to}}});
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"index.mapping.total_fields.limit": 2000}, "mappings": {"properties": props}}),
        );
        t.json(
            "POST",
            &format!("/{i}/_doc"),
            json!({"n": [{"t": "ab ".repeat(t.n(3_000_000))}]}),
        );
    }),
    ("a regular expression of a dynamic template", |t| {
        let p = "\\w".repeat(t.n(1_000_000));
        t.json(
            "PUT",
            &format!("/{}", t.ix()),
            json!({"mappings": {"dynamic_templates": [
                {"a": {"match_pattern": "regex", "match": p, "mapping": {"type": "keyword"}}}]}}),
        );
    }),
    ("documents of an mget", |t| {
        t.ok(
            "PUT",
            "/few/_doc/big?refresh=true",
            json!({"t": "y".repeat(t.n(20_000_000))}),
        );
        for n in [10, 20, 40, 80] {
            t.json("POST", "/few/_mget", json!({"ids": vec!["big"; n]}));
            t.json(
                "POST",
                "/few/_mget?filter_path=docs._id",
                json!({"ids": vec!["big"; n]}),
            );
        }
    }),
    // --- analysis
    ("ngrams for stored documents", |t| {
        let i = t.ix();
        let analysis = json!({"filter": {"e": {"type": "edge_ngram", "min_gram": 1, "max_gram": 1_000_000}},
            "analyzer": {"z": {"type": "custom", "tokenizer": "keyword", "filter": ["e"]}}});
        t.ok("PUT", &format!("/{i}"), json!({"settings": {"analysis": analysis}}));
        t.ok(
            "PUT",
            &format!("/{i}/_doc/1?refresh=true"),
            json!({"f": "ab ".repeat(t.n(60_000))}),
        );
        t.json(
            "PUT",
            &format!("/{i}/_mapping"),
            json!({"properties": {"f": {"type": "text", "fields": {"z": {"type": "text", "analyzer": "z"}}}}}),
        );
        t.json("POST", &format!("/{i}/_update_by_query?refresh=true"), json!({}));
        t.json(
            "POST",
            &format!("/{i}/_search"),
            json!({"query": {"match": {"f.z": "a"}}}),
        );
    }),
    ("character filters before synonyms", |t| {
        let analysis = json!({
            "char_filter": {"m": {"type": "mapping", "mappings": ["a => aaaaaaaaaa"]}},
            "filter": {"s": {"type": "synonym", "synonyms": ["a, b"]}},
            "analyzer": {"z": {"type": "custom", "tokenizer": "keyword", "filter": ["s"],
                "char_filter": vec!["m"; 4 + t.n(12)]}}});
        t.json(
            "PUT",
            &format!("/{}", t.ix()),
            json!({"settings": {"analysis": analysis}}),
        );
    }),
    ("names of character filters", |t| {
        let rules: Vec<String> = (0..10_000).map(|i| format!("w{i} => x")).collect();
        let analysis = json!({"char_filter": {"m": {"type": "mapping", "mappings": rules}},
            "analyzer": {"z": {"type": "custom", "tokenizer": "keyword", "char_filter": vec!["m"; t.n(100_000)]}}});
        t.json(
            "PUT",
            &format!("/{}", t.ix()),
            json!({"settings": {"analysis": analysis}}),
        );
        t.json(
            "POST",
            "/_analyze",
            json!({"text": "w1", "tokenizer": "keyword",
                "char_filter": vec![json!({"type": "mapping", "mappings": map(100, |i| (format!("w{i} => x"), json!(0))).as_object().unwrap().keys().collect::<Vec<_>>()}); t.n(1_000)]}),
        );
    }),
    ("long stems", |t| {
        let i = t.ix();
        let analysis = json!({
            "filter": {"s": {"type": "stemmer_override", "rules": [format!("a => {}", "x".repeat(100_000))]}},
            "analyzer": {"z": {"type": "custom", "tokenizer": "standard", "filter": ["s"]}}});
        let props = json!({"t": {"type": "text", "analyzer": "z"}});
        t.json(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"analysis": analysis}, "mappings": {"properties": props}}),
        );
        t.json(
            "PUT",
            &format!("/{i}/_doc/1?refresh=true"),
            json!({"t": "a ".repeat(t.n(500_000))}),
        );
    }),
    ("spellings of kana", |t| {
        let i = t.ix();
        let analysis = json!({"filter": {"c": {"type": "kuromoji_completion"}},
            "analyzer": {"z": {"type": "custom", "tokenizer": "whitespace", "filter": ["c"]}}});
        let props = json!({"t": {"type": "text", "analyzer": "z"}});
        t.ok(
            "PUT",
            &format!("/{i}"),
            json!({"settings": {"analysis": analysis}, "mappings": {"properties": props}}),
        );
        let kana = |i: usize| char::from_u32(0x30a2 + i as u32).unwrap();
        let words: Vec<String> = (0..t.n(6000))
            .map(|i| format!("{}{}{}", "シ".repeat(12), kana(i % 80), kana(i / 80)))
            .collect();
        t.json(
            "PUT",
            &format!("/{i}/_doc/1?refresh=true"),
            json!({"t": words.join(" ")}),
        );
    }),
    // --- aggregations
    ("sources of multi_terms and composite", |t| {
        let i = t.ix();
        t.docs(&i, (0..9000).map(|i| json!({"n": i})));
        let terms = vec![json!({"field": "n"}); t.n(75_000)];
        t.json(
            "POST",
            &format!("/{i}/_search"),
            json!({"size": 0, "aggs": {"a": {"multi_terms": {"terms": terms}}}}),
        );
        let sources: Vec<Value> = (0..t.n(75_000))
            .map(|i| one(&format!("s{i}"), json!({"terms": {"field": "n"}})))
            .collect();
        t.json(
            "POST",
            &format!("/{i}/_search"),
            json!({"size": 0, "aggs": {"a": {"composite": {"size": 10_000, "sources": sources}}}}),
        );
    }),
    ("keys of a bucket_sort", |t| {
        let sort = vec!["_key"; t.n(100_000)];
        histogram(t, json!({}), json!({"s": {"bucket_sort": {"sort": sort}}}));
        let subs = map(t.n(300), |i| (format!("m{i}"), json!({"max": {"field": "n"}})));
        let sort: Vec<Value> = (0..t.n(300))
            .map(|i| one(&format!("m{i}"), json!({"order": "asc"})))
            .collect();
        let mut subs = subs;
        subs["s"] = json!({"bucket_sort": {"sort": sort}});
        histogram(t, json!({}), subs);
    }),
    ("order of a histogram", |t| {
        let order = vec![json!({"_count": "asc"}); t.n(50_000)];
        histogram(t, json!({"order": order}), json!({}));
        t.json(
            "POST",
            "/few/_search",
            json!({"size": 0, "aggs": {"a": {"terms": {"field": "n", "order": order}}}}),
        );
    }),
    ("pipelines in every bucket", |t| {
        let subs = map(t.n(1000), |i| {
            (format!("c{i}"), json!({"cumulative_sum": {"buckets_path": "_count"}}))
        });
        histogram(t, json!({}), subs);
    }),
    // --- queries
    ("words times fields of cross_fields", |t| {
        t.few();
        let words: Vec<String> = (0..t.n(20_000)).map(|i| format!("w{i}")).collect();
        let fields: Vec<String> = (0..t.n(20_000)).map(|i| format!("a{i}")).collect();
        let q = json!({"multi_match": {"type": "cross_fields", "query": words.join(" "), "fields": fields}});
        t.json(
            "POST",
            "/few/_search",
            json!({"query": {"bool": {"should": [q.clone()]}}}),
        );
        t.json("POST", "/few/_search", json!({"query": q}));
    }),
    ("clauses of a query string", |t| {
        t.few();
        let name = "a".repeat(500_000);
        for clause in ["+a ", "a ", "(a) ", "a* ", "\"a b\" "] {
            let q = format!("{name}:({})", clause.repeat(t.n(166_000)));
            t.json("POST", "/few/_search", json!({"query": {"query_string": {"query": q}}}));
        }
        let q = "a ".repeat(t.n(300_000));
        let fields: Vec<String> = (0..100).map(|i| format!("{}{i}", "f".repeat(5000))).collect();
        t.json(
            "POST",
            "/few/_search",
            json!({"query": {"simple_query_string": {"query": q, "fields": fields}}}),
        );
    }),
    ("tags of a highlight", |t| {
        t.ok("PUT", "/few/_doc/hl?refresh=true", json!({"t": "a ".repeat(50_000)}));
        for number in [0, 5] {
            t.json(
                "POST",
                "/few/_search",
                json!({"query": {"match": {"t": "a"}}, "highlight": {"number_of_fragments": number,
                    "pre_tags": "p".repeat(t.n(1_000_000)), "post_tags": "x", "fields": {"t": {}}}}),
            );
        }
    }),
    ("sort keys", |t| {
        let i = t.ix();
        t.docs(&i, (0..3000).map(|i| json!({"n": i})));
        let n = t.n(300_000);
        for key in ["_doc", "n"] {
            let sort = vec![key; n];
            t.json("POST", &format!("/{i}/_search"), json!({"size": 1000, "sort": sort}));
            t.json(
                "POST",
                &format!("/{i}/_search"),
                json!({"size": 1, "sort": sort, "search_after": vec![-1; n]}),
            );
        }
    }),
    // --- ingest
    ("a text that doubles", |t| {
        let mut p = vec![json!({"set": {"field": "a", "value": "{{a}}{{a}}"}}); 20];
        p.push(json!({"gsub": {"field": "a", "pattern": "x", "replacement": "y".repeat(t.n(10_000))}}));
        simulate(t, p, json!({"a": "xxxxxxxx"}));
        let long = "x,".repeat(t.n(4_000_000));
        let sep = "s".repeat(t.n(100_000));
        let steps = [
            json!({"split": {"field": "a", "separator": ",", "target_field": "b"}}),
            json!({"join": {"field": "b", "separator": sep}}),
        ];
        simulate(t, steps.to_vec(), json!({"a": long}));
        simulate(
            t,
            vec![json!({"gsub": {"field": "a", "pattern": "(x)", "replacement": "$1".repeat(t.n(10_000))}})],
            json!({"a": long}),
        );
        simulate(
            t,
            vec![json!({"set": {"field": "c", "copy_from": "a"}}); 1]
                .into_iter()
                .chain((0..t.n(300)).map(|i| json!({"set": {"field": format!("c{i}"), "copy_from": "a"}})))
                .collect(),
            json!({"a": long}),
        );
    }),
    ("captures of a grok pattern", |t| {
        for n in [t.n(9999), t.n(999)] {
            simulate(
                t,
                vec![
                    json!({"grok": {"field": "m", "patterns": ["%{A:x}".repeat(n) + "%{GREEDYDATA:g}"],
                    "pattern_definitions": {"A": "a?"}}}),
                ],
                json!({"m": "b".repeat(200)}),
            );
            simulate(
                t,
                vec![json!({"gsub": {"field": "m", "pattern": "(a?)".repeat(n) + "b", "replacement": "$1"}})],
                json!({"m": "b".repeat(200)}),
            );
        }
    }),
    // --- scripts
    ("a list as the key of a map", |t| {
        let double = 23 - (t.part.ilog2() as usize);
        script(t, format!("String s='\u{1}'; for(int i=0;i<{double};i++){{s+=s}} def l=[0,s]; def m=[:]; for(int i=0;i<110;i++){{l[0]=i; m.put(l,1)}} return 1"));
    }),
    ("strings of one statement", |t| {
        let fill = "String s='xxxxxxxxxx'; for(int i=0;i<20;i++){s+=s} s=s.substring(0,10000000);";
        for call in [
            "s.trim()",
            "s.toUpperCase()",
            "s+'a'",
            "s.substring(1)",
            "s.replace('x','y')",
            "[s,s].toString()",
        ] {
            script(t, format!("{fill} def k=[{}]; return 1", many(call, t.n(400))));
        }
    }),
    // --- ES|QL
    ("columns of ROW", |t| {
        let more: Vec<String> = (0..t.n(40_000)).map(|i| format!("b{i}=a")).collect();
        t.esql(format!("ROW a=\"{}\", {}", "x".repeat(500_000), more.join(", ")));
        t.esql(format!("ROW a=\"{}\" | EVAL {}", "x".repeat(500_000), more.join(", ")));
    }),
    ("columns made of columns", |t| {
        t.few();
        let evals: Vec<String> = (0..t.n(4900)).map(|i| format!("a{i}=x+x")).collect();
        t.esql(format!(
            "FROM few | EVAL x={} | EVAL {}",
            vec!["n"; 950].join("+"),
            evals.join(",")
        ));
    }),
    ("keys of ES|QL", |t| {
        t.few();
        let a = "x".repeat(500_000);
        let keys = many("a", t.n(200_000));
        for q in [
            format!("ROW a=\"{a}\" | SORT {keys}"),
            format!("FROM few | EVAL a=\"{a}\" | SORT {keys}"),
            format!("ROW a=\"{a}\" | STATS c=COUNT(*) BY {keys}"),
            format!("FROM few | EVAL a=\"{a}\" | STATS c=COUNT(*) BY {keys}"),
        ] {
            t.esql(q);
        }
    }),
    ("shapes of ES|QL", |t| {
        let shape = format!("POLYGON((1 1,{}1 1))", "1 1,".repeat(200_000));
        let evals: Vec<String> = (0..t.n(4900)).map(|i| format!("a{i}=s")).collect();
        t.esql(format!("ROW s=TO_GEOSHAPE(\"{shape}\") | EVAL {}", evals.join(",")));
    }),
    // --- SQL
    ("stars of SQL", |t| {
        let i = t.ix();
        let props = map(100, |i| (format!("f{i}"), json!({"type": "long"})));
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        t.sql(format!("SELECT {} FROM {i}", many("*", t.n(400_000))));
    }),
    ("a column of SQL many times", |t| {
        let i = t.ix();
        t.docs(&i, (0..1000).map(|_| json!({"a": "x".repeat(100), "n": 1})));
        t.sql(format!("SELECT {} FROM {i}", many("a", t.n(400_000))));
        t.sql(format!("SELECT {} FROM {i} GROUP BY a", many("a", t.n(400_000))));
        t.sql(format!("SELECT {} FROM {i}", many("n+1", t.n(100_000))));
        t.json(
            "POST",
            "/_sql?format=csv",
            json!({"query": format!("SELECT {} FROM {i}", many("a", t.n(400_000)))}),
        );
    }),
    ("problems of SQL", |t| {
        let i = t.ix();
        let props = map(1000, |i| (format!("field_{i:04}"), json!({"type": "long"})));
        t.ok("PUT", &format!("/{i}"), json!({"mappings": {"properties": props}}));
        t.sql(format!("SELECT {} FROM {i}", many("field_000x", t.n(90_000))));
        t.sql(format!(
            "SELECT {} FROM {i} GROUP BY {}",
            many("field_0001", t.n(100_000)),
            many("field_0002", t.n(100_000))
        ));
    }),
    // --- kv
    ("a tag many times", |t| {
        let s = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<String>>();
        let mut c = vec![s(&[
            "FT.CREATE",
            "i",
            "ON",
            "HASH",
            "PREFIX",
            "1",
            "d:",
            "SCHEMA",
            "s",
            "TAG",
        ])];
        c.extend((0..20_000).map(|i| s(&["HSET", &format!("d:{i}"), "s", "active"])));
        let tags = vec!["active"; t.n(24_000)].join("|");
        c.push(s(&["FT.SEARCH", "i", &format!("@s:{{{tags}}}")]));
        println!("  1/{}: {:?}", t.part, t.redis(&c));
    }),
    ("filters in filters of a path", |t| {
        // (levels of the document, and filters that start at its root again)
        for (deep, filters) in [(120, 60), (120, 4), (8, 60)] {
            let filters = t.n(filters);
            let doc = "{\"a\":".repeat(deep) + "[1]" + &"}".repeat(deep);
            let steps = ".a".repeat(deep);
            let mut path = format!("${steps}");
            for _ in 0..filters {
                path = format!("${steps}[?({path})]");
            }
            let s = |x: &[&str]| x.iter().map(|s| s.to_string()).collect::<Vec<String>>();
            let c = [
                s(&["JSON.SET", "j", "$", &doc]),
                s(&["JSON.GET", "j", &path]),
                s(&["JSON.DEL", "j", &path]),
            ];
            println!("  1/{} {deep}/{filters}: {:?}", t.part, t.redis(&c));
        }
    }),
];

const CHILD: &str = "RYNTAR_TEST_ATTACK";

/// The process of one attack.
fn attacked(name: &str) {
    let attack = ATTACKS.iter().find(|a| a.0 == name).expect("an attack").1;
    let dir = std::env::temp_dir().join(format!("ryntar-memory-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    cdb_server::pretend(TOTAL);
    CAP.store(TOTAL, Ordering::Relaxed);
    let server = Server::builder(Config {
        http_addr: "127.0.0.1:0".into(),
        data_dir: dir.clone(),
        memory_limit: Some(TOTAL / 4),
        threads: 2,
        kv: Some(KvConfig {
            addr: "127.0.0.1:0".into(),
            persist: false,
            maxmemory: Some(64 << 20),
            ..KvConfig::default()
        }),
        ..Config::default()
    })
    .start()
    .expect("start");
    for part in [1024, 256, 64, 16, 4, 2, 1] {
        let t = Target {
            http: server.addr(),
            kv: server.kv_addr().expect("kv"),
            part,
        };
        let start = Instant::now();
        PEAK.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
        attack(&t);
        // it still works, for others too
        t.ok("PUT", "/alive/_doc/1?refresh=true", json!({"n": part}));
        let peak = PEAK.load(Ordering::Relaxed) >> 20;
        println!("1/{part}: at most {peak} MB, {} ms", start.elapsed().as_millis());
    }
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
    std::process::exit(0);
}

/// The answers to the requests of an attack: how many of each status.
fn answers(text: &str) -> String {
    let mut n = std::collections::BTreeMap::new();
    for l in text
        .lines()
        .filter(|l| l.contains(" bytes): ") && !l.contains("/alive/"))
    {
        let status = l.split(" bytes): ").nth(1).and_then(|s| s.split(' ').next());
        *n.entry(status.unwrap_or("?")).or_insert(0) += 1;
    }
    n.iter()
        .map(|(s, n)| format!("{n} x {s}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Some attacks at a time: each may take [`TOTAL`].
const SIDE_BY_SIDE: usize = 4;

#[test]
fn no_request_ends_the_server() {
    if let Ok(name) = std::env::var(CHILD) {
        attacked(&name);
    }
    let only = std::env::var("ATTACK").unwrap_or_default();
    let list: Vec<&str> = ATTACKS.iter().map(|a| a.0).filter(|n| n.contains(&only)).collect();
    let next = AtomicUsize::new(0);
    let failed = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for _ in 0..SIDE_BY_SIDE {
            s.spawn(|| {
                while let Some(name) = list.get(next.fetch_add(1, Ordering::Relaxed)) {
                    let start = Instant::now();
                    let out = std::process::Command::new(std::env::current_exe().expect("this program"))
                        .args(["--exact", "no_request_ends_the_server", "--nocapture"])
                        .env(CHILD, name)
                        .output()
                        .expect("a process");
                    let text = String::from_utf8_lossy(&out.stdout);
                    let err = String::from_utf8_lossy(&out.stderr);
                    let took = start.elapsed().as_secs();
                    if out.status.success() {
                        println!("ok     {name} ({took} s): {}", answers(&text));
                    } else {
                        println!("FAILED {name} ({took} s): {}", out.status);
                        failed.lock().unwrap().push(name.to_string());
                    }
                    // (a request that is refused for its form attacks nothing)
                    for l in text.lines().filter(|l| l.contains(" bytes): 400 ")) {
                        let (request, answer) = l.split_once(" bytes): 400 ").unwrap_or((l, ""));
                        // (the last reason is the one of the part that failed)
                        let why = answer.rsplit("\"reason\":\"").next().unwrap_or(answer);
                        println!("       {request}): {}", why.chars().take(160).collect::<String>());
                    }
                    if !out.status.success() || !only.is_empty() {
                        let last = |t: &str, n: usize| {
                            let l: Vec<&str> = t.lines().filter(|l| !l.starts_with('{')).collect();
                            l[l.len().saturating_sub(n)..].join("\n")
                        };
                        println!("{}\n{}\n", last(&text, 40), last(&err, 8));
                    }
                }
            });
        }
    });
    let failed = failed.into_inner().unwrap();
    assert!(failed.is_empty(), "these ended the server: {failed:?}");
}
