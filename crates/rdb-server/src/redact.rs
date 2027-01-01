//! The processor `redact`: every text that a Grok pattern finds in a field is replaced by the name in the pattern.
//!
//! In Elasticsearch it needs a paid licence, so it was written after the public documentation and was not compared
//! with a running one, except for the errors of its configuration.

use crate::error::{EsError, EsResult};
use crate::grok::Grok;
use rdb_common::sync::Arc;

/// A stretch of the text that goes, with the pattern that found it.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Part {
    start: usize,
    end: usize,
    of: usize,
}

/// `text` with what the patterns find replaced by `prefix`, the name and `suffix`; `None`: they find nothing. `on_time` ends it.
pub fn redact(
    text: &str,
    patterns: &[Arc<Grok>],
    (prefix, suffix): (&str, &str),
    on_time: impl Fn() -> EsResult<()>,
) -> EsResult<Option<String>> {
    let mut parts: Vec<Part> = Vec::new();
    for (of, g) in patterns.iter().enumerate() {
        on_time()?;
        g.each(text, |start, end| {
            on_time()?;
            // (an empty match may be found twice)
            let part = Part { start, end, of };
            if parts.last() != Some(&part) {
                if parts.len() == parts.capacity() {
                    crate::memgov::take(parts.len().max(64) * std::mem::size_of::<Part>(), "<ingest>");
                }
                parts.push(part);
            }
            Ok(())
        })?;
    }
    if parts.is_empty() {
        return Ok(None);
    }
    // (stable: of two that begin together the one of the earlier pattern is first)
    parts.sort_by_key(|p| p.start);
    let found: std::collections::HashSet<usize> = parts.iter().map(|p| p.of).collect();
    let names: Vec<String> = patterns
        .iter()
        .enumerate()
        .map(|(i, g)| match g.first_name() {
            _ if !found.contains(&i) => Ok(String::new()),
            Some(n) => Ok(format!("{prefix}{n}{suffix}")),
            None => Err(EsError::illegal(
                "a pattern to redact needs a name for what it finds, as in %{IP:CLIENT}",
            )),
        })
        .collect::<EsResult<_>>()?;
    let merged = merge(parts);
    let size = text.len() + merged.iter().map(|p| names[p.of].len()).sum::<usize>();
    crate::memgov::take(size, "<ingest>");
    let mut out = String::with_capacity(size);
    let mut at = 0;
    for p in &merged {
        out.push_str(&text[at..p.start]);
        out.push_str(&names[p.of]);
        at = p.end;
    }
    out.push_str(&text[at..]);
    Ok(Some(out))
}

/// Parts that overlap or touch become one, with the name of the longest (of equal ones the first). They come in the order of
/// their beginnings.
fn merge(mut parts: Vec<Part>) -> Vec<Part> {
    let mut done = 0;
    let mut longest = 0;
    for i in 0..parts.len() {
        let p = parts[i];
        if done > 0 && parts[done - 1].end >= p.start {
            let last = &mut parts[done - 1];
            last.end = last.end.max(p.end);
            if p.end - p.start > longest {
                longest = p.end - p.start;
                last.of = p.of;
            }
        } else {
            parts[done] = p;
            longest = p.end - p.start;
            done += 1;
        }
    }
    parts.truncate(done);
    parts
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value as J};

    fn run(cfg: J, text: &str) -> String {
        let all = Grok::list(&cfg).unwrap_or_else(|e| panic!("{}", e.reason));
        let get = |k: &str, or: &str| cfg.get(k).and_then(|v| v.as_str()).unwrap_or(or).to_string();
        let (prefix, suffix) = (get("prefix", "<"), get("suffix", ">"));
        let out = redact(text, &all, (&prefix, &suffix), || Ok(())).unwrap_or_else(|e| panic!("{}", e.reason));
        out.unwrap_or_else(|| text.to_string())
    }

    #[test]
    fn what_is_found_is_replaced_by_its_name() {
        let two = json!({"patterns": ["%{IP:client}", "%{EMAILADDRESS:EMAIL}"]});
        for (text, want) in [
            (
                "55.3.244.1 GET /index.html 15824 0.043",
                "<client> GET /index.html 15824 0.043",
            ),
            ("al@b.com and c.d@e.org, 10.0.0.1", "<EMAIL> and <EMAIL>, <client>"),
            (
                "from fe80::1ff:fe23:4567:890a, 2001:db8::1:2",
                "from <client>, <client>",
            ),
            ("2001:db8:85a3::8a2e:370:7334 ::1 a::", "<client> <client> <client>"),
            (
                "64:ff9b::1.2.3.4 ::ffff:1.2.3.4 1:2:3:4:5:6:7:8",
                // (as Elasticsearch: a shorter form of an address is tried first)
                "<client>.2.3.4 <client>.2.3.4 <client>",
            ),
            (
                "1:2:3:4:5:6:7::, 1:2:3:4:5:6::8, 1:2:3:4:5:6:1.2.3.4",
                "<client>, <client>, <client>",
            ),
            ("nothing", "nothing"),
            ("", ""),
            ("Ж 10.0.0.1 Ж", "Ж <client> Ж"),
        ] {
            assert_eq!(run(two.clone(), text), want);
        }
        let own = json!({
            "patterns": ["%{GITHUB_NAME:NAME}"], "pattern_definitions": {"GITHUB_NAME": "@%{USERNAME}"},
            "prefix": "*", "suffix": ""
        });
        assert_eq!(run(own, "ask @some-one now"), "ask *NAME now");
    }

    #[test]
    fn stretches_that_meet_become_one() {
        // (the longest names it, of equal ones the first pattern)
        let p = |a: &str, b: &str| json!({"patterns": [format!("(?<A>{a})"), format!("(?<B>{b})")]});
        assert_eq!(run(p("ab", "bcd"), "xabcdx"), "x<B>x");
        assert_eq!(run(p("ab", "cd"), "xabcdx"), "x<A>x");
        assert_eq!(run(p("abcdef", "bc"), "xabcdefx"), "x<A>x");
        assert_eq!(run(p("ab", "d"), "abcd"), "<A>c<B>");
        // (one inside a long one, and a third that begins after it and still in the long one)
        let three = json!({"patterns": ["(?<A>abcdef)", "(?<B>bc)", "(?<C>efgh)"]});
        assert_eq!(run(three, "xabcdefghx"), "x<A>x");
    }

    #[test]
    fn empty_matches_end() {
        assert_eq!(run(json!({"patterns": ["(?<X>.*?)"]}), "aЖc"), "<X>a<X>Ж<X>c");
        assert_eq!(run(json!({"patterns": ["(?<X>b*)"]}), "abc"), "<X>a<X>c");
        assert_eq!(run(json!({"patterns": ["(?<X>$)"]}), "abc"), "abc<X>");
        assert_eq!(run(json!({"patterns": ["(?<X>b*)"]}), ""), "<X>");
    }

    #[test]
    fn the_name_is_that_of_the_first_group() {
        assert_eq!(run(json!({"patterns": ["(?<OUT>a%{INT:IN})"]}), "a5"), "<OUT>");
        let nested = json!({"patterns": ["%{P:OUT}"], "pattern_definitions": {"P": "a%{INT:IN}"}});
        assert_eq!(run(nested, "a5"), "<OUT>");
        let all = Grok::list(&json!({"patterns": ["%{IP}"]})).unwrap();
        assert!(redact("10.0.0.1", &all, ("<", ">"), || Ok(())).is_err());
        assert_eq!(redact("none", &all, ("<", ">"), || Ok(())).unwrap(), None);
    }

    #[test]
    fn wrong_patterns_are_refused_and_time_ends_it() {
        for (cfg, want) in [
            (json!({"patterns": []}), "[patterns] List of patterns must not be empty"),
            (
                json!({"patterns": ["%{IP:a}", "%{NOPE:b}"]}),
                "[patterns] Invalid regex pattern found in: [%{IP:a}, %{NOPE:b}]. Unable to find pattern [NOPE] in Grok's pattern dictionary",
            ),
        ] {
            assert_eq!(Grok::list(&cfg).err().map(|e| e.reason).as_deref(), Some(want));
        }
        let all = Grok::list(&json!({"patterns": ["%{INT:n}"]})).unwrap();
        let late = || Err(EsError::illegal("late"));
        assert_eq!(
            redact("1 2 3", &all, ("<", ">"), late)
                .err()
                .map(|e| e.reason)
                .as_deref(),
            Some("late")
        );
    }

    #[test]
    fn a_pipeline_redacts() {
        let s = crate::oracle::server();
        let run = |cfg: J, doc: J| {
            let body = json!({"pipeline": {"processors": [{"redact": cfg}]}, "docs": [{"_source": doc}]});
            let (_, r) = crate::oracle::http(&s, "POST", "/_ingest/pipeline/_simulate", body.to_string().as_bytes());
            r
        };
        let cfg = |more: J| {
            let mut c = json!({"field": "m", "patterns": ["%{IP:IP}"]});
            for (k, v) in more.as_object().unwrap() {
                c[k] = v.clone();
            }
            c
        };
        let r = run(cfg(json!({"trace_redact": true})), json!({"m": "at 10.0.0.1"}));
        assert_eq!(r["docs"][0]["doc"]["_source"], json!({"m": "at <IP>"}), "{r}");
        assert_eq!(
            r["docs"][0]["doc"]["_ingest"]["_redact"],
            json!({"_is_redacted": true}),
            "{r}"
        );
        for (more, m) in [(json!({"trace_redact": true}), "none"), (json!({}), "10.0.0.1")] {
            let r = run(cfg(more), json!({ "m": m }));
            assert!(r["docs"][0]["doc"]["_ingest"].get("_redact").is_none(), "{r}");
        }
        // (a missing field is no error unless it is asked for)
        for doc in [json!({"x": 1}), json!({"m": null})] {
            assert_eq!(run(cfg(json!({})), doc.clone())["docs"][0]["doc"]["_source"], doc);
            let r = run(cfg(json!({"ignore_missing": false})), doc);
            assert_eq!(r["docs"][0]["error"]["reason"], "field [m] is null or missing", "{r}");
        }
        let r = run(cfg(json!({})), json!({"m": 5}));
        let why = "field [m] of type [java.lang.Integer] cannot be cast to [java.lang.String]";
        assert_eq!(r["docs"][0]["error"]["reason"], why, "{r}");
        let r = run(cfg(json!({"skip_if_unlicensed": true})), json!({"m": "10.0.0.1"}));
        assert_eq!(r["docs"][0]["doc"]["_source"]["m"], "<IP>", "{r}");
        for bad in [
            json!({"patterns": []}),
            json!({"zz": 1}),
            json!({"suffix": 1}),
            json!({"trace_redact": "x"}),
        ] {
            assert_eq!(run(cfg(bad.clone()), json!({"m": "a"}))["status"], 400, "{bad}");
        }
    }
}
