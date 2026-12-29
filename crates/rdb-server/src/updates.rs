//! The body of an update: what it may say, read before anything of the request is carried out.
//!
//! A body that Elasticsearch does not take refuses the whole request, a bulk of many operations too: nothing of it is
//! done, no index is made for it. So the bodies are looked through first. The documents in them are passed over here,
//! they are read where they are written.
use crate::docapi::token_name;
use crate::error::{line_col, EsError, EsResult};
use serde::de::{Deserializer, MapAccess, Visitor};
use serde_json::value::RawValue;
use serde_json::Value as J;

const KNOWN: [&str; 9] = [
    "script",
    "scripted_upsert",
    "upsert",
    "doc",
    "doc_as_upsert",
    "detect_noop",
    "_source",
    "if_seq_no",
    "if_primary_term",
];

/// What a body asks for.
#[derive(Default)]
pub struct Asked {
    doc: bool,
    script: bool,
    upsert: bool,
    doc_as_upsert: bool,
    /// it asks for the document itself
    pub source: bool,
    seq: Option<i64>,
    term: Option<i64>,
    /// it cannot be handed on as it is written: there is something after it, or a flag is a text
    odd: bool,
}

/// `[line:col] [UpdateRequest] what` at the byte `at`.
fn at(text: &[u8], at: usize, what: &str) -> EsError {
    let (line, col) = line_col(text, at);
    EsError::x_content(format!("[{line}:{col}] [UpdateRequest] {what}"))
}

fn failed(text: &[u8], place: usize, key: &str, why: EsError) -> EsError {
    let e = at(text, place, &format!("failed to parse field [{key}]"));
    let mut e = EsError::because(e.status, &e.typ, e.reason, why);
    // (the root of it is the field that was not read)
    e.inner = None;
    e
}

/// Refuses what is not the body of an update.
pub fn look(text: &[u8]) -> EsResult<Asked> {
    let Some(start) = text.iter().position(|b| !b.is_ascii_whitespace()) else {
        return Err(EsError::x_content(
            "[1:0] [UpdateRequest] Expected START_OBJECT but was: null",
        ));
    };
    let broken = |e: serde_json::Error| {
        if e.is_eof() {
            let (line, col) = line_col(text, text.len());
            let why = format!("[{line}:{col}] Unexpected end of file");
            return EsError::new(400, "x_content_e_o_f_exception", why);
        }
        let why = format!("[{}:{}] Failed to parse request body: {e}", e.line(), e.column());
        EsError::x_content(why)
    };
    let mut de = crate::jsonin::reader(text);
    if text[start] != b'{' {
        let v: J = serde::Deserialize::deserialize(&mut de).map_err(broken)?;
        let what = format!("Expected START_OBJECT but was: {}", token_name(&v));
        return Err(at(text, start, &what));
    }
    let mut members = Members {
        text,
        asked: Asked::default(),
        refused: None,
    };
    let read = de.deserialize_map(&mut members);
    if let Some(e) = members.refused {
        return Err(e);
    }
    read.map_err(broken)?;
    let mut asked = members.asked;
    asked.odd |= de.end().is_err();
    Ok(asked)
}

struct Members<'t> {
    text: &'t [u8],
    asked: Asked,
    refused: Option<EsError>,
}

impl<'de> Visitor<'de> for &mut Members<'_> {
    type Value = ();

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the body of an update")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let refuse = |this: &mut Members<'_>, e: EsError| {
            this.refused = Some(e);
            Err(serde::de::Error::custom("refused"))
        };
        let mut seen: Vec<&str> = Vec::new();
        while let Some(raw) = map.next_key::<&RawValue>()? {
            let place = self.place(raw);
            let key: String = crate::jsonin::from_str(raw.get()).map_err(serde::de::Error::custom)?;
            let Some(known) = KNOWN.iter().find(|k| **k == key) else {
                let near = crate::query::did_you_mean(&key, &KNOWN);
                let what = format!("unknown field [{key}]{near}");
                return refuse(self, at(self.text, place, &what));
            };
            if seen.contains(known) {
                let (line, col) = line_col(self.text, place + raw.get().len());
                let what = format!("[{line}:{col}] Duplicate field '{key}'");
                return refuse(self, EsError::x_content(what));
            }
            seen.push(known);
            let value = map.next_value::<&RawValue>()?;
            if let Err(e) = self.member(known, value) {
                return refuse(self, e);
            }
        }
        Ok(())
    }
}

impl Members<'_> {
    /// Where a part of the text stands in it.
    fn place(&self, part: &RawValue) -> usize {
        (part.get().as_ptr() as usize).saturating_sub(self.text.as_ptr() as usize)
    }

    fn member(&mut self, key: &str, value: &RawValue) -> EsResult<()> {
        let (text, raw) = (self.text, value.get());
        let start = self.place(value);
        let read = || crate::jsonin::from_str::<J>(raw).map_err(|e| EsError::x_content(e.to_string()));
        let first = raw.as_bytes().first().copied().unwrap_or_default();
        let fits = match key {
            "doc" | "upsert" => first == b'{',
            "script" => matches!(first, b'{' | b'"'),
            "_source" => matches!(first, b'{' | b'[' | b'"' | b't' | b'f'),
            "if_seq_no" | "if_primary_term" => matches!(first, b'"' | b'-' | b'0'..=b'9'),
            _ => matches!(first, b'"' | b't' | b'f'),
        };
        if !fits {
            let token = match first {
                b'{' => "START_OBJECT",
                b'[' => "START_ARRAY",
                b'"' => "VALUE_STRING",
                b't' | b'f' => "VALUE_BOOLEAN",
                b'n' => "VALUE_NULL",
                _ => "VALUE_NUMBER",
            };
            let what = format!("{key} doesn't support values of type: {token}");
            return Err(at(text, start, &what));
        }
        match key {
            "doc" => self.asked.doc = true,
            "upsert" => self.asked.upsert = true,
            "script" => {
                self.asked.script = true;
                if first == b'{' {
                    let end = start + raw.len() - 1;
                    script(&read()?).map_err(|e| match e.typ.as_str() {
                        "x_content_parse_exception" | "parsing_exception" => {
                            let mut e = EsError::wrapped(e, "[UpdateRequest] failed to parse field [script]");
                            e.place(text);
                            e
                        }
                        _ => failed(text, end, key, e),
                    })?;
                }
            }
            "_source" => {
                self.asked.source = true;
                crate::search::parse_source_of_update(&read()?).map_err(|mut e| {
                    e.place(text);
                    e
                })?;
            }
            "if_seq_no" | "if_primary_term" => {
                let n = whole(&read()?).map_err(|e| failed(text, start, key, e))?;
                let (slot, what, unset) = match key {
                    "if_seq_no" => (&mut self.asked.seq, "sequence numbers must be non negative. got ", -2),
                    _ => (&mut self.asked.term, "primary term must be non negative. got ", 0),
                };
                if n < 0 && n != unset {
                    let dot = if key == "if_seq_no" { "." } else { "" };
                    return Err(failed(text, start, key, EsError::illegal(format!("{what}[{n}]{dot}"))));
                }
                *slot = Some(n).filter(|n| *n != unset);
            }
            _ => {
                let on = flag(&read()?).map_err(|e| failed(text, start, key, e))?;
                self.asked.odd |= first == b'"';
                if key == "doc_as_upsert" {
                    self.asked.doc_as_upsert = on;
                }
            }
        }
        Ok(())
    }
}

fn script(def: &J) -> EsResult<()> {
    crate::painless::shape(def)?;
    match ["source", "inline", "id", "stored"]
        .iter()
        .any(|k| def.get(k).is_some())
    {
        true => Ok(()),
        false => Err(EsError::illegal(
            "must specify either [source] for an inline script or [id] for a stored script",
        )),
    }
}

/// A flag may be a text; an empty one is `false`.
fn flag(v: &J) -> EsResult<bool> {
    match v {
        J::Bool(b) => Ok(*b),
        J::String(s) => match s.as_str() {
            "true" => Ok(true),
            "false" | "" => Ok(false),
            _ => Err(EsError::illegal(format!(
                "Failed to parse value [{s}] as only [true] or [false] are allowed."
            ))),
        },
        _ => Ok(false),
    }
}

/// A whole number, also as a text; what is after the point is cut off.
fn whole(v: &J) -> EsResult<i64> {
    let cut = |f: f64| (f.is_finite() && f.abs() < 9.2e18).then_some(f as i64);
    match v {
        J::String(s) => s.parse().ok().or_else(|| cut(s.parse().ok()?)),
        n => n.as_i64().or_else(|| cut(n.as_f64()?)),
    }
    .ok_or_else(|| {
        let s = v.as_str().map_or_else(|| v.to_string(), String::from);
        EsError::illegal(format!("For input string: \"{s}\""))
    })
}

impl Asked {
    /// What is wrong with an update that has this body; `cas`: the condition its line or its URL gives.
    pub fn lacks(&self, id: bool, cas: Option<(u64, u64)>, retries: u32) -> Vec<String> {
        let mut out = Vec::new();
        let mut say = |wrong: bool, why: &str| {
            if wrong {
                out.push(why.to_string());
            }
        };
        say(!id, "id is missing");
        let seq = self.seq.or(cas.map(|c| c.0 as i64));
        let term = self.term.or(cas.map(|c| c.1 as i64));
        match (seq, term) {
            (Some(_), None) => say(true, "ifSeqNo is set, but primary term is [0]"),
            (None, Some(t)) => say(true, &format!("ifSeqNo is unassigned, but primary term is [{t}]")),
            _ => {}
        }
        if seq.is_some() {
            say(retries > 0, "compare and write operations can not be retried");
            say(
                self.doc_as_upsert,
                "compare and write operations can not be used with upsert",
            );
            say(
                self.upsert,
                "upsert requests don't support `if_seq_no` and `if_primary_term`",
            );
        }
        say(!self.script && !self.doc, "script or doc is missing");
        say(self.script && self.doc, "can't provide both script and doc");
        say(
            self.doc_as_upsert && !self.doc,
            "doc must be specified if doc_as_upsert is enabled",
        );
        out
    }
}

/// The refusal of a request in which all of that is wrong.
pub fn invalid(lacks: &[String]) -> EsResult<()> {
    if lacks.is_empty() {
        return Ok(());
    }
    let list = lacks.iter().enumerate();
    let list: String = list.map(|(i, why)| format!("{}: {why};", i + 1)).collect();
    let why = format!("Validation Failed: {list}");
    Err(EsError::new(400, "action_request_validation_exception", why))
}

/// The body of an update that was looked through, as it is carried out.
pub fn read(text: &[u8]) -> EsResult<J> {
    let text = crate::jsonin::whole_zeros(text);
    let mut de = crate::jsonin::reader(&text);
    let mut body: J = serde::Deserialize::deserialize(&mut de).map_err(|e| EsError::x_content(e.to_string()))?;
    if let J::Object(b) = &mut body {
        for k in ["scripted_upsert", "doc_as_upsert", "detect_noop"] {
            if let Some(v) = b.get_mut(k).filter(|v| v.is_string()) {
                *v = J::Bool(flag(v)?);
            }
        }
    }
    Ok(body)
}

/// The condition of an update: what its body says goes before what its line or its URL does.
pub fn condition(body: &J, given: Option<(u64, u64)>) -> EsResult<Option<(u64, u64)>> {
    let own = |k: &str| match body.get(k) {
        Some(v) => Ok::<_, EsError>(u64::try_from(whole(v)?).ok()),
        None => Ok(None),
    };
    let seq = own("if_seq_no")?.or(given.map(|c| c.0));
    let term = own("if_primary_term")?.filter(|t| *t > 0).or(given.map(|c| c.1));
    Ok(seq.zip(term))
}

/// The text of an update as another node is to read it, with the `_source` its line or its URL asks for.
pub fn text(written: &[u8], asked: Asked, source: Option<J>) -> EsResult<Option<Vec<u8>>> {
    if !asked.odd && source.is_none() {
        return Ok(None);
    }
    let mut body = crate::api::guarded_reading(|| read(written))?;
    if let (J::Object(b), Some(s)) = (&mut body, source) {
        b.insert("_source".into(), s);
    }
    Ok(Some(body.to_string().into_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// As Elasticsearch 9.5.7 says it.
    #[test]
    fn a_wrong_body_is_refused() {
        for (body, why) in [
            (
                r#"{"doc":1}"#,
                "[1:8] [UpdateRequest] doc doesn't support values of type: VALUE_NUMBER",
            ),
            (
                r#"{"doc":{"m":1},"foo":zz}"#,
                "[1:16] [UpdateRequest] unknown field [foo]",
            ),
            (
                r#"{"doc":{"m":1}, "script":[1]}"#,
                "[1:26] [UpdateRequest] script doesn't support values of type: START_ARRAY",
            ),
            (
                "{\"doc\":{\"m\":1},\n \"upsert\": 5}",
                "[2:12] [UpdateRequest] upsert doesn't support values of type: VALUE_NUMBER",
            ),
            (
                r#"{"detect_noop":"x"}"#,
                "[1:16] [UpdateRequest] failed to parse field [detect_noop]",
            ),
            (
                r#"{"if_seq_no":-5}"#,
                "[1:14] [UpdateRequest] failed to parse field [if_seq_no]",
            ),
            (
                r#"{"script":{}}"#,
                "[1:12] [UpdateRequest] failed to parse field [script]",
            ),
            (
                r#"{"script":{"source":1}}"#,
                "[1:21] [UpdateRequest] failed to parse field [script]",
            ),
            (
                r#"{"script":{"foo":1}}"#,
                "[1:18] [UpdateRequest] failed to parse field [script]",
            ),
            (
                r#"{"doc":{},"_source":{"a":1}}"#,
                "[1:26] [UpdateRequest] failed to parse field [_source]",
            ),
            (
                r#"{"doc":{},"_source":null}"#,
                "[1:21] [UpdateRequest] _source doesn't support values of type: VALUE_NULL",
            ),
            (
                "[1]",
                "[1:1] [UpdateRequest] Expected START_OBJECT but was: START_ARRAY",
            ),
            ("", "[1:0] [UpdateRequest] Expected START_OBJECT but was: null"),
            (r#"{"doc":"#, "[1:8] Unexpected end of file"),
            (r#"{"doc":{"m":1}"#, "[1:15] Unexpected end of file"),
            (r#"{"doc":{"m":1},"doc":{"m":2}}"#, "[1:21] Duplicate field 'doc'"),
        ] {
            assert_eq!(
                look(body.as_bytes()).err().map(|e| e.reason).as_deref(),
                Some(why),
                "{body}"
            );
        }
    }

    #[test]
    fn what_a_body_lacks() {
        let lacks = |b: &str, cas, retries| look(b.as_bytes()).unwrap().lacks(true, cas, retries).join("; ");
        assert_eq!(lacks(r#"{"doc":{}}"#, None, 0), "");
        assert_eq!(lacks(r#"{"doc":{}} x"#, None, 3), "");
        assert_eq!(lacks(r#"{"upsert":{}}"#, None, 0), "script or doc is missing");
        assert_eq!(
            lacks(r#"{"doc":{},"script":"x"}"#, None, 0),
            "can't provide both script and doc"
        );
        assert_eq!(
            lacks(r#"{"doc_as_upsert":"true"}"#, None, 0),
            "script or doc is missing; doc must be specified if doc_as_upsert is enabled"
        );
        assert_eq!(
            lacks(r#"{"doc_as_upsert":true,"upsert":{},"doc":{}}"#, Some((9, 1)), 3),
            "compare and write operations can not be retried; compare and write operations can not be used with upsert; \
             upsert requests don't support `if_seq_no` and `if_primary_term`"
        );
        assert_eq!(
            lacks(r#"{"doc":{},"if_primary_term":1}"#, None, 0),
            "ifSeqNo is unassigned, but primary term is [1]"
        );
    }

    #[test]
    fn the_body_goes_before_the_line() {
        let of = |b: &str, given| condition(&read(b.as_bytes()).unwrap(), given).unwrap();
        assert_eq!(of("{}", None), None);
        assert_eq!(of("{}", Some((3, 1))), Some((3, 1)));
        assert_eq!(
            of(r#"{"if_seq_no":"5","if_primary_term":2}"#, Some((3, 1))),
            Some((5, 2))
        );
        assert_eq!(of(r#"{"if_seq_no":1.5}"#, Some((3, 1))), Some((1, 1)));
        assert_eq!(of(r#"{"if_seq_no":-2}"#, None), None);
        assert_eq!(
            read(br#"{"detect_noop":""} zz"#).unwrap(),
            serde_json::json!({"detect_noop": false})
        );
    }
}
