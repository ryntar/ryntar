//! `<target>/_eql/search`: event queries of the Event Query Language, translated into searches.
//!
//! Supported: `<category> where <condition>` and `any where <condition>`, with `==`, `!=`, `<`, `<=`, `>`,
//! `>=`, `:` (case-insensitive wildcard), `in`, `not in`, `and`, `or`, `not`, `true`, `false`, `null`; pipes
//! `| head n` and `| tail n`; request options `size`, `filter`, `timestamp_field`, `event_category_field`.
//! Sequences (`by`, `with maxspan`, `until`). Samples, functions and the other pipes are refused.

use serde_json::{json, Value as J};

use crate::api::Server;
use crate::error::{EsError, EsResult};

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Word(String),
    Str(String),
    Num(String),
    Sym(&'static str),
    End,
}

struct Token {
    tok: Tok,
    line: usize,
    col: usize,
}

fn lex(text: &str) -> EsResult<Vec<Token>> {
    let chars: Vec<char> = text.chars().collect();
    let mut out = Vec::new();
    let (mut i, mut line, mut col0) = (0usize, 1usize, 0usize);
    while i < chars.len() {
        let c = chars[i];
        let col = i - col0 + 1;
        if c == '\n' {
            line += 1;
            col0 = i + 1;
            i += 1;
            continue;
        }
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        let tok = if c.is_ascii_alphabetic() || c == '_' || c == '@' {
            let s = i;
            while i < chars.len() && (chars[i].is_ascii_alphanumeric() || matches!(chars[i], '_' | '@' | '.')) {
                i += 1;
            }
            Tok::Word(chars[s..i].iter().collect())
        } else if c.is_ascii_digit() {
            let s = i;
            while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                i += 1;
            }
            Tok::Num(chars[s..i].iter().collect())
        } else if c == '"' {
            let mut s = String::new();
            i += 1;
            loop {
                match chars.get(i) {
                    None => {
                        return Err(EsError::parsing(format!(
                            "line {line}:{col}: token recognition error at: '\"{s}'"
                        )))
                    }
                    Some('"') => {
                        i += 1;
                        break;
                    }
                    Some('\\') => {
                        let e = chars.get(i + 1).copied().unwrap_or('\\');
                        s.push(match e {
                            'n' => '\n',
                            't' => '\t',
                            'r' => '\r',
                            other => other,
                        });
                        i += 2;
                    }
                    Some(&x) => {
                        s.push(x);
                        i += 1;
                    }
                }
            }
            Tok::Str(s)
        } else {
            let two: String = chars[i..(i + 2).min(chars.len())].iter().collect();
            let sym = match two.as_str() {
                "==" => Some("=="),
                "!=" => Some("!="),
                "<=" => Some("<="),
                ">=" => Some(">="),
                _ => None,
            };
            if let Some(s) = sym {
                i += 2;
                Tok::Sym(s)
            } else {
                i += 1;
                Tok::Sym(match c {
                    '<' => "<",
                    '>' => ">",
                    ':' => ":",
                    '(' => "(",
                    ')' => ")",
                    ',' => ",",
                    '|' => "|",
                    '[' => "[",
                    ']' => "]",
                    '~' => "~",
                    '-' => "-",
                    '=' => "=",
                    _ => {
                        return Err(EsError::parsing(format!(
                            "line {line}:{col}: token recognition error at: '{c}'"
                        )))
                    }
                })
            }
        };
        out.push(Token { tok, line, col });
    }
    let col = chars.len() - col0 + 1;
    out.push(Token {
        tok: Tok::End,
        line,
        col,
    });
    Ok(out)
}

struct Parser<'a> {
    toks: Vec<Token>,
    pos: usize,
    srv: &'a Server,
    fields: std::collections::BTreeSet<String>,
}

impl Parser<'_> {
    fn peek(&self) -> &Tok {
        &self.toks[self.pos].tok
    }
    fn at(&self) -> (usize, usize) {
        (self.toks[self.pos].line, self.toks[self.pos].col)
    }
    fn bump(&mut self) -> Tok {
        let t = self.toks[self.pos].tok.clone();
        if self.pos + 1 < self.toks.len() {
            self.pos += 1;
        }
        t
    }
    fn word(&self, w: &str) -> bool {
        matches!(self.peek(), Tok::Word(s) if s == w)
    }
    fn shown(&self) -> String {
        match self.peek() {
            Tok::Word(s) | Tok::Num(s) => s.clone(),
            Tok::Str(s) => format!("\"{s}\""),
            Tok::Sym(s) => s.to_string(),
            Tok::End => "<EOF>".into(),
        }
    }
    fn fail(&self, what: &str) -> EsError {
        let (l, c) = self.at();
        EsError::parsing(format!("line {l}:{c}: {what} '{}'", self.shown()))
    }

    fn or(&mut self) -> EsResult<J> {
        let mut parts = vec![self.and()?];
        while self.word("or") {
            self.bump();
            parts.push(self.and()?);
        }
        Ok(if parts.len() == 1 {
            parts.pop().unwrap_or(J::Null)
        } else {
            json!({"bool": {"should": parts, "minimum_should_match": 1}})
        })
    }
    fn and(&mut self) -> EsResult<J> {
        let mut parts = vec![self.not()?];
        while self.word("and") {
            self.bump();
            parts.push(self.not()?);
        }
        Ok(if parts.len() == 1 {
            parts.pop().unwrap_or(J::Null)
        } else {
            json!({"bool": {"filter": parts}})
        })
    }
    fn not(&mut self) -> EsResult<J> {
        if self.word("not") {
            self.bump();
            let q = self.not()?;
            return Ok(json!({"bool": {"must_not": [q]}}));
        }
        self.predicate()
    }
    fn value(&mut self) -> EsResult<J> {
        let neg = if self.peek() == &Tok::Sym("-") {
            self.bump();
            true
        } else {
            false
        };
        match self.bump() {
            Tok::Str(s) if !neg => Ok(J::String(s)),
            Tok::Num(n) => {
                let v: f64 = n.parse().map_err(|_| self.fail("mismatched input"))?;
                let v = if neg { -v } else { v };
                Ok(if n.contains('.') { json!(v) } else { json!(v as i64) })
            }
            Tok::Word(w) if w == "true" || w == "false" => Ok(J::Bool(w == "true")),
            Tok::Word(w) if w == "null" => Ok(J::Null),
            _ => {
                self.pos -= 1;
                Err(EsError::unsupported(
                    "EQL comparisons other than of a field and a literal",
                ))
            }
        }
    }
    fn predicate(&mut self) -> EsResult<J> {
        if self.peek() == &Tok::Sym("(") {
            self.bump();
            let q = self.or()?;
            if self.bump() != Tok::Sym(")") {
                self.pos -= 1;
                return Err(self.fail("mismatched input"));
            }
            return Ok(q);
        }
        if self.word("true") || self.word("false") {
            let t = self.word("true");
            self.bump();
            return Ok(if t {
                json!({"match_all": {}})
            } else {
                json!({"match_none": {}})
            });
        }
        let at = self.at();
        let field = match self.bump() {
            Tok::Word(w) => w,
            _ => {
                self.pos -= 1;
                return Err(self.fail("mismatched input"));
            }
        };
        if self.peek() == &Tok::Sym("(") {
            return Err(EsError::unsupported(format!("EQL function [{field}]")));
        }
        if !self.fields.contains(&field) {
            return Err(crate::sql::verification(vec![(
                at,
                format!("Unknown column [{field}]"),
            )]));
        }
        let _ = self.srv;
        let neg_in = if self.word("not") {
            self.bump();
            true
        } else {
            false
        };
        if self.word("in") || self.word("like") || self.word("regex") {
            let Tok::Word(op) = self.bump() else { unreachable!() };
            if self.peek() == &Tok::Sym("~") {
                return Err(EsError::unsupported(format!("EQL [{op}~]")));
            }
            if op != "in" {
                return Err(EsError::unsupported(format!("EQL [{op}]")));
            }
            if self.bump() != Tok::Sym("(") {
                self.pos -= 1;
                return Err(self.fail("mismatched input"));
            }
            let mut list = vec![self.value()?];
            while self.peek() == &Tok::Sym(",") {
                self.bump();
                list.push(self.value()?);
            }
            if self.bump() != Tok::Sym(")") {
                self.pos -= 1;
                return Err(self.fail("mismatched input"));
            }
            let q = json!({"terms": {field: list}});
            return Ok(if neg_in { json!({"bool": {"must_not": [q]}}) } else { q });
        }
        if neg_in {
            return Err(self.fail("mismatched input"));
        }
        let op = match self.bump() {
            Tok::Sym(op @ ("==" | "!=" | "<" | "<=" | ">" | ">=" | ":")) => op,
            _ => {
                self.pos -= 1;
                return Err(self.fail("mismatched input"));
            }
        };
        if self.peek() == &Tok::Sym("(") {
            return Err(EsError::unsupported("EQL lists after an operator"));
        }
        let v = self.value()?;
        Ok(match (op, &v) {
            ("==", J::Null) => json!({"bool": {"must_not": [{"exists": {"field": field}}]}}),
            ("!=", J::Null) => json!({"exists": {"field": field}}),
            (_, J::Null) => json!({"match_none": {}}),
            ("==", _) => json!({"term": {field: {"value": v}}}),
            ("!=", _) => json!({"bool": {"must_not": [{"term": {field: {"value": v}}}]}}),
            (":", J::String(s)) => json!({"wildcard": {field: {"value": s, "case_insensitive": true}}}),
            (":", _) => json!({"term": {field: {"value": v}}}),
            _ => {
                let k = match op {
                    "<" => "lt",
                    "<=" => "lte",
                    ">" => "gt",
                    _ => "gte",
                };
                json!({"range": {field: {k: v}}})
            }
        })
    }
}

/// `GET|POST <target>/_eql/search`.
pub fn search(srv: &Server, target: &str, body: &J) -> EsResult<J> {
    let started = std::time::Instant::now();
    let obj = body.as_object().cloned().unwrap_or_default();
    for k in obj.keys() {
        match k.as_str() {
            "query" | "size" | "filter" | "timestamp_field" | "event_category_field" | "fetch_size" => {}
            "wait_for_completion_timeout" | "keep_alive" | "keep_on_completion" => {}
            _ => return Err(EsError::unsupported(format!("_eql/search [{k}]"))),
        }
    }
    let text = obj.get("query").and_then(|q| q.as_str()).ok_or_else(|| {
        EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: query is null or empty;",
        )
    })?;
    let size = obj.get("size").and_then(|s| s.as_u64()).unwrap_or(10) as usize;
    let ts = obj
        .get("timestamp_field")
        .and_then(|s| s.as_str())
        .unwrap_or("@timestamp");
    let cat_field = obj
        .get("event_category_field")
        .and_then(|s| s.as_str())
        .unwrap_or("event.category");

    let indices = srv.cat().resolve(target, false)?;
    let mut fields = std::collections::BTreeSet::new();
    for i in &indices {
        fields.extend(i.mapping().fields.keys().cloned());
    }
    let mut p = Parser {
        toks: lex(text)?,
        pos: 0,
        srv,
        fields,
    };
    if p.word("sample") || p.word("join") {
        return Err(EsError::unsupported("EQL samples and joins"));
    }
    if p.word("sequence") {
        p.bump();
        return sequence(srv, target, &obj, &mut p, size, ts, cat_field, started);
    }
    let category = match p.bump() {
        Tok::Word(w) => w,
        Tok::Str(s) => s,
        _ => {
            p.pos -= 1;
            return Err(p.fail("mismatched input"));
        }
    };
    if !p.word("where") {
        return Err(p.fail("missing 'where' at"));
    }
    p.bump();
    let cond = p.or()?;
    let mut limit = size;
    let mut tail = false;
    while p.peek() == &Tok::Sym("|") {
        p.bump();
        let pipe = match p.bump() {
            Tok::Word(w) => w,
            _ => {
                p.pos -= 1;
                return Err(p.fail("mismatched input"));
            }
        };
        if pipe != "head" && pipe != "tail" {
            return Err(EsError::unsupported(format!("EQL pipe [{pipe}]")));
        }
        let n = match p.bump() {
            Tok::Num(n) => n.parse::<usize>().map_err(|_| p.fail("mismatched input"))?,
            _ => {
                p.pos -= 1;
                return Err(p.fail("mismatched input"));
            }
        };
        limit = limit.min(n);
        tail = pipe == "tail";
    }
    if p.peek() != &Tok::End {
        return Err(p.fail("extraneous input"));
    }
    let mut filter = vec![cond];
    if category != "any" {
        filter.push(json!({"term": {cat_field: {"value": category}}}));
    }
    if let Some(f) = obj.get("filter") {
        filter.push(f.clone());
    }
    // (as Elasticsearch does: `tail` takes the latest events; otherwise the first ones in index order are
    // taken and then put in time order)
    let sort = if tail {
        json!([{ts: {"order": "desc"}}])
    } else {
        json!(["_doc"])
    };
    let req = json!({
        "size": limit,
        "query": {"bool": {"filter": filter}},
        "sort": sort,
        "track_total_hits": false
    });
    let res = srv.dispatch("POST", &format!("/{target}/_search"), vec![], &req)?;
    let mut events: Vec<J> = res["hits"]["hits"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|h| {
            let src = match &h["_source"] {
                J::String(s) if s.starts_with(crate::util::raw_mark()) => {
                    serde_json::from_str(&s[crate::util::raw_mark().len()..]).unwrap_or(J::Null)
                }
                v => v.clone(),
            };
            json!({"_index": h["_index"], "_id": h["_id"], "_source": src})
        })
        .collect();
    if tail {
        events.reverse();
    } else {
        let time = |e: &J| crate::index::parse_date(&value_at(&e["_source"], ts)).unwrap_or(i64::MIN);
        events.sort_by_key(time);
    }
    Ok(json!({
        "is_partial": false,
        "is_running": false,
        "took": started.elapsed().as_millis() as u64,
        "timed_out": false,
        "hits": {"total": {"value": events.len(), "relation": "eq"}, "events": events}
    }))
}

/// `by f1, f2, ...` (the fields must be known).
fn keys(p: &mut Parser) -> EsResult<Vec<String>> {
    let mut out = Vec::new();
    if !p.word("by") {
        return Ok(out);
    }
    p.bump();
    loop {
        let at = p.at();
        match p.bump() {
            Tok::Word(w) => {
                if !p.fields.contains(&w) {
                    return Err(crate::sql::verification(vec![(at, format!("Unknown column [{w}]"))]));
                }
                out.push(w);
            }
            _ => {
                p.pos -= 1;
                return Err(p.fail("mismatched input"));
            }
        }
        if p.peek() != &Tok::Sym(",") {
            return Ok(out);
        }
        p.bump();
    }
}

/// `[ <category> where <condition> ]` → its query.
fn stage(p: &mut Parser, cat_field: &str) -> EsResult<J> {
    if p.bump() != Tok::Sym("[") {
        p.pos -= 1;
        return Err(p.fail("mismatched input"));
    }
    let category = match p.bump() {
        Tok::Word(w) => w,
        Tok::Str(s) => s,
        _ => {
            p.pos -= 1;
            return Err(p.fail("mismatched input"));
        }
    };
    if !p.word("where") {
        return Err(p.fail("missing 'where' at"));
    }
    p.bump();
    let cond = p.or()?;
    if p.bump() != Tok::Sym("]") {
        p.pos -= 1;
        return Err(p.fail("mismatched input"));
    }
    let mut filter = vec![cond];
    if category != "any" {
        filter.push(json!({"term": {cat_field: {"value": category}}}));
    }
    Ok(json!({"bool": {"filter": filter}}))
}

/// The most events of one stage a sequence query reads.
const MAX_STAGE_EVENTS: usize = 10_000;

/// `sequence [by k] [with maxspan=t] [..] [by k] [..] ... [until [..]]`: per join key, the latest event of
/// each stage waits for the next stage; a completed sequence is reported (in the order they complete),
/// an `until` event drops the pending ones of its key, `maxspan` bounds first to last event.
#[allow(clippy::too_many_arguments)]
fn sequence(
    srv: &Server,
    target: &str,
    obj: &serde_json::Map<String, J>,
    p: &mut Parser,
    size: usize,
    ts: &str,
    cat_field: &str,
    started: std::time::Instant,
) -> EsResult<J> {
    let common = keys(p)?;
    let mut maxspan: Option<i64> = None;
    if p.word("with") {
        p.bump();
        if !p.word("maxspan") {
            return Err(p.fail("mismatched input"));
        }
        p.bump();
        if p.bump() != Tok::Sym("=") {
            p.pos -= 1;
            return Err(p.fail("mismatched input"));
        }
        let n: i64 = match p.bump() {
            Tok::Num(n) => n.parse().map_err(|_| p.fail("mismatched input"))?,
            _ => {
                p.pos -= 1;
                return Err(p.fail("mismatched input"));
            }
        };
        let unit = match p.peek() {
            Tok::Word(w) => w.clone(),
            _ => String::new(),
        };
        let ms = match unit.as_str() {
            "ms" => 1,
            "s" => 1_000,
            "m" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            _ => return Err(p.fail("mismatched input")),
        };
        p.bump();
        maxspan = Some(n * ms);
    }
    let mut stages: Vec<(J, Vec<String>)> = Vec::new();
    let mut until: Option<(J, Vec<String>)> = None;
    while p.peek() == &Tok::Sym("[") || p.word("until") {
        let is_until = p.word("until");
        if is_until {
            p.bump();
        }
        let q = stage(p, cat_field)?;
        let mut k = common.clone();
        k.extend(keys(p)?);
        if is_until {
            until = Some((q, k));
            break;
        }
        stages.push((q, k));
    }
    if stages.len() < 2 {
        return Err(p.fail("mismatched input"));
    }
    let width = stages[0].1.len();
    if stages.iter().chain(until.iter()).any(|s| s.1.len() != width) {
        return Err(EsError::unsupported(
            "EQL sequences whose stages have different numbers of join keys",
        ));
    }
    // pipes
    let (mut head, mut tail) = (None, None);
    while p.peek() == &Tok::Sym("|") {
        p.bump();
        let pipe = match p.bump() {
            Tok::Word(w) => w,
            _ => {
                p.pos -= 1;
                return Err(p.fail("mismatched input"));
            }
        };
        let n = match p.bump() {
            Tok::Num(n) => n.parse::<usize>().map_err(|_| p.fail("mismatched input"))?,
            _ => {
                p.pos -= 1;
                return Err(p.fail("mismatched input"));
            }
        };
        match pipe.as_str() {
            "head" => head = Some(n),
            "tail" => tail = Some(n),
            _ => return Err(EsError::unsupported(format!("EQL pipe [{pipe}]"))),
        }
    }
    if p.peek() != &Tok::End {
        return Err(p.fail("extraneous input"));
    }
    // the events of every stage, in time order (then index order)
    let mut events: indexmap::IndexMap<(String, String), (i64, usize, J)> = Default::default();
    let mut matches: Vec<std::collections::HashSet<(String, String)>> = Vec::new();
    let all: Vec<&(J, Vec<String>)> = stages.iter().chain(until.iter()).collect();
    for (q, _) in &all {
        let mut filter = vec![q.clone()];
        if let Some(f) = obj.get("filter") {
            filter.push(f.clone());
        }
        let req = json!({
            "size": MAX_STAGE_EVENTS,
            "query": {"bool": {"filter": filter}},
            "sort": ["_doc"],
            "track_total_hits": MAX_STAGE_EVENTS + 1
        });
        let res = srv.dispatch("POST", &format!("/{target}/_search"), vec![], &req)?;
        let hits = res["hits"]["hits"].as_array().cloned().unwrap_or_default();
        if res["hits"]["total"]["value"].as_u64().unwrap_or(0) > MAX_STAGE_EVENTS as u64 {
            return Err(EsError::unsupported(format!(
                "EQL sequences with more than {MAX_STAGE_EVENTS} events in a stage"
            )));
        }
        let mut set = std::collections::HashSet::new();
        for (order, h) in hits.into_iter().enumerate() {
            let key = (
                h["_index"].as_str().unwrap_or_default().to_string(),
                h["_id"].as_str().unwrap_or_default().to_string(),
            );
            set.insert(key.clone());
            events.entry(key).or_insert_with(|| {
                let src = match &h["_source"] {
                    J::String(s) if s.starts_with(crate::util::raw_mark()) => {
                        serde_json::from_str(&s[crate::util::raw_mark().len()..]).unwrap_or(J::Null)
                    }
                    v => v.clone(),
                };
                let t = crate::index::parse_date(&value_at(&src, ts)).unwrap_or(i64::MIN);
                (
                    t,
                    order,
                    json!({"_index": h["_index"], "_id": h["_id"], "_source": src}),
                )
            });
        }
        matches.push(set);
    }
    let mut order: Vec<((String, String), (i64, usize, J))> = events.into_iter().collect();
    order.sort_by(|a, b| (a.1 .0, &a.0 .0, a.1 .1).cmp(&(b.1 .0, &b.0 .0, b.1 .1)));
    let n = stages.len();
    let key_of = |src: &J, fields: &[String]| -> Vec<J> { fields.iter().map(|f| value_at(src, f)).collect() };
    // pending[stage][join key] = the events so far (indices into `order`)
    let mut pending: Vec<std::collections::HashMap<String, Vec<usize>>> = vec![Default::default(); n];
    let mut done: Vec<(Vec<J>, Vec<usize>)> = Vec::new();
    for (i, (id, (t, _, ev))) in order.iter().enumerate() {
        if let Some((_, uk)) = &until {
            if matches[n].contains(id) {
                let k = serde_json::to_string(&key_of(&ev["_source"], uk)).unwrap_or_default();
                for st in pending.iter_mut() {
                    st.remove(&k);
                }
                continue;
            }
        }
        for s in (0..n).rev() {
            if !matches[s].contains(id) {
                continue;
            }
            let kv = key_of(&ev["_source"], &stages[s].1);
            let k = serde_json::to_string(&kv).unwrap_or_default();
            if s == 0 {
                pending[0].insert(k, vec![i]);
                continue;
            }
            let Some(mut seq) = pending[s - 1].remove(&k) else {
                continue;
            };
            if let Some(span) = maxspan {
                if t - order[seq[0]].1 .0 > span {
                    continue;
                }
            }
            seq.push(i);
            if s == n - 1 {
                done.push((kv, seq));
            } else {
                pending[s].insert(k, seq);
            }
        }
    }
    if let Some(h) = head {
        done.truncate(h);
    }
    // (`tail` and the request's `size` keep the last ones)
    for keep in [tail, Some(size)].into_iter().flatten() {
        if done.len() > keep {
            done.drain(..done.len() - keep);
        }
    }
    let sequences: Vec<J> = done
        .into_iter()
        .map(|(kv, seq)| {
            let mut o = serde_json::Map::new();
            if width > 0 {
                o.insert("join_keys".into(), J::Array(kv));
            }
            o.insert(
                "events".into(),
                J::Array(seq.iter().map(|&i| order[i].1 .2.clone()).collect()),
            );
            J::Object(o)
        })
        .collect();
    Ok(json!({
        "is_partial": false,
        "is_running": false,
        "took": started.elapsed().as_millis() as u64,
        "timed_out": false,
        "hits": {"total": {"value": sequences.len(), "relation": "eq"}, "sequences": sequences}
    }))
}

/// The value at a dotted path of a document.
fn value_at(src: &J, path: &str) -> J {
    if let Some(v) = src.get(path) {
        return v.clone();
    }
    let mut cur = src;
    for part in path.split('.') {
        match cur.get(part) {
            Some(v) => cur = v,
            None => return J::Null,
        }
    }
    cur.clone()
}
