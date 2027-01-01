//! Places in a document's JSON text, for the `[line:col]` of the errors Elasticsearch raises while it parses
//! a document: the parser stands on the value that failed (its first token, or the closing bracket of an
//! object or array, which the parser has read through).

use serde_json::Value as J;

/// Line and column.
type Place = (usize, usize);

/// The place of the first value at the dotted `path` (arrays are transparent) that equals `want`: (line and
/// column of where the parser stands after reading it, line and column where it starts
/// (and right after it), line and column where its name starts.
pub fn locate3(raw: &[u8], path: &str, want: &J) -> Option<(Place, Place, Place, Place)> {
    let text = std::str::from_utf8(raw).ok()?;
    let mut s = Scan {
        b: text.as_bytes(),
        i: 0,
        path,
        want,
        found: None,
        key: 0,
    };
    s.ws();
    s.value(Some(0));
    s.found
        .map(|(end, start, after)| (lc(text, end), lc(text, start), lc(text, after), lc(text, s.key)))
}

/// Line and column (from 1, counted in characters) of a byte offset.
fn lc(text: &str, at: usize) -> (usize, usize) {
    let before = &text[..at.min(text.len())];
    let line = 1 + before.matches('\n').count();
    let col = 1 + before.rsplit('\n').next().map_or(0, |l| l.chars().count());
    (line, col)
}

struct Scan<'a> {
    b: &'a [u8],
    i: usize,
    path: &'a str,
    want: &'a J,
    found: Option<(usize, usize, usize)>,
    /// where the last name that completes the path starts
    key: usize,
}

impl Scan<'_> {
    fn ws(&mut self) {
        while self.i < self.b.len() && self.b[self.i].is_ascii_whitespace() {
            self.i += 1;
        }
    }

    fn string(&mut self) -> String {
        let start = self.i;
        self.skip_string();
        crate::jsonin::from_slice::<String>(&self.b[start..self.i.min(self.b.len())]).unwrap_or_default()
    }

    fn skip_string(&mut self) {
        self.i += 1;
        while self.i < self.b.len() {
            match self.b[self.i] {
                b'\\' => self.i += 2,
                b'"' => {
                    self.i += 1;
                    break;
                }
                _ => self.i += 1,
            }
        }
    }

    /// How much of the wanted path a key goes on to, where `at` bytes of it led to the object.
    fn below(&self, at: usize, key: &str) -> Option<usize> {
        let rest = &self.path[at..];
        let rest = if at == 0 { rest } else { rest.strip_prefix('.')? };
        let left = rest.strip_prefix(key)?;
        (left.is_empty() || left.starts_with('.') || at == 0 && key.is_empty()).then(|| self.path.len() - left.len())
    }

    /// Reads one value; `at`: how much of the wanted path leads to it, `None` when it is not on that path. Ends where the
    /// wanted one is found.
    fn value(&mut self, at: Option<usize>) {
        let start = self.i;
        let Some(&c) = self.b.get(self.i) else { return };
        let end;
        match c {
            b'{' => {
                self.i += 1;
                loop {
                    self.ws();
                    match self.b.get(self.i) {
                        Some(b'}') | None => break,
                        Some(b',') => {
                            self.i += 1;
                            continue;
                        }
                        _ => {}
                    }
                    let k = match at {
                        Some(at) => {
                            let start = self.i;
                            let k = self.string();
                            let below = self.below(at, &k);
                            if below == Some(self.path.len()) {
                                self.key = start;
                            }
                            below
                        }
                        None => {
                            self.skip_string();
                            None
                        }
                    };
                    self.ws();
                    self.i += 1; // ':'
                    self.ws();
                    self.value(k);
                    if self.found.is_some() {
                        return;
                    }
                }
                end = self.i;
                self.i += 1;
            }
            b'[' => {
                self.i += 1;
                loop {
                    self.ws();
                    match self.b.get(self.i) {
                        Some(b']') | None => break,
                        Some(b',') => {
                            self.i += 1;
                            continue;
                        }
                        _ => {}
                    }
                    self.value(at);
                    if self.found.is_some() {
                        return;
                    }
                }
                end = self.i;
                self.i += 1;
            }
            b'"' => {
                self.skip_string();
                end = start;
            }
            _ => {
                while self.i < self.b.len()
                    && !matches!(self.b[self.i], b',' | b'}' | b']')
                    && !self.b[self.i].is_ascii_whitespace()
                {
                    self.i += 1;
                }
                end = start;
            }
        }
        // (only what can be equal is read: a value within many arrays would be read for each of them)
        let alike = (c == b'[', c == b'{') == (self.want.is_array(), self.want.is_object());
        if alike && at == Some(self.path.len()) {
            let got: Option<J> = crate::jsonin::from_slice(&self.b[start..self.i.min(self.b.len())]).ok();
            if got.as_ref() == Some(self.want) {
                // (on an object or array the parser stands on its opening bracket)
                let after = if matches!(c, b'{' | b'[') { start + 1 } else { self.i };
                self.found = Some((end, start, after));
            }
        }
    }
}

/// A value as Java prints it (`Object.toString` of what the parser made of it): maps as `{k=v, ...}`, lists
/// as `[a, b]`, doubles with an exponent as `1.5E30`.
pub fn preview(v: &J) -> String {
    match v {
        J::String(s) => s.clone(),
        J::Null => "null".into(),
        J::Bool(b) => b.to_string(),
        J::Number(n) => match (n.as_i64(), n.as_u64(), n.as_f64()) {
            (Some(i), _, _) => i.to_string(),
            (_, Some(u), _) => u.to_string(),
            (_, _, Some(f)) => crate::esql::jd(f),
            _ => n.to_string(),
        },
        J::Array(a) => format!("[{}]", a.iter().map(preview).collect::<Vec<_>>().join(", ")),
        J::Object(o) => format!(
            "{{{}}}",
            o.iter()
                .map(|(k, x)| format!("{k}={}", preview(x)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn places() {
        let at = |raw: &str, p: &str, v: J| locate3(raw.as_bytes(), p, &v).map(|x| x.0);
        assert_eq!(at(r#"{"a":1, "n":"abc"}"#, "n", json!("abc")), Some((1, 13)));
        assert_eq!(at(r#"{"o":{"d":"xx"}}"#, "o.d", json!("xx")), Some((1, 11)));
        assert_eq!(at(r#"{"o.d":"xx"}"#, "o.d", json!("xx")), Some((1, 8)));
        assert_eq!(at(r#"{"n":[1,"x"]}"#, "n", json!("x")), Some((1, 9)));
        assert_eq!(at(r#"{"n":{"x":1}}"#, "n", json!({"x":1})), Some((1, 12)));
        assert_eq!(at("{\n  \"n\": \"abc\"\n}", "n", json!("abc")), Some((2, 8)));
        // (keys are text: a dot in them is as one between them, and what only begins alike is another path)
        assert_eq!(
            at(r#"{"ab":"x","a":{"bc":"x","b":"x"}}"#, "a.b", json!("x")),
            Some((1, 29))
        );
        assert_eq!(
            at(r#"{"a":{"":{"b":"y"}},"a.":{"b":"x"}}"#, "a..b", json!("x")),
            Some((1, 31))
        );
        assert_eq!(preview(&json!({"a": 1, "b": [1, "x"]})), "{a=1, b=[1, x]}");
    }
}
