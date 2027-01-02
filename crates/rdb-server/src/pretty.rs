//! `?pretty`: the text of a JSON answer laid out as Elasticsearch lays it out.
//!
//! The text is copied token by token, so numbers and strings stay as they were written; what is laid out already
//! comes out the same.

use crate::error::EsResult;

/// Whoever takes the laid out text, or only its length.
trait Out {
    fn put(&mut self, b: &[u8]);
    fn line(&mut self, depth: usize);
}

impl Out for usize {
    fn put(&mut self, b: &[u8]) {
        *self = self.saturating_add(b.len());
    }
    fn line(&mut self, depth: usize) {
        *self = self.saturating_add(1 + 2 * depth);
    }
}

impl Out for Vec<u8> {
    fn put(&mut self, b: &[u8]) {
        self.extend_from_slice(b);
    }
    fn line(&mut self, depth: usize) {
        self.push(b'\n');
        self.resize(self.len() + 2 * depth, b' ');
    }
}

fn write(json: &[u8], out: &mut impl Out) {
    let (mut i, mut depth) = (0, 0usize);
    // (a line is begun before the first value of an object or an array, once it is known to have one)
    let mut open = false;
    while let Some(&c) = json.get(i) {
        if c.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if open && !matches!(c, b'}' | b']') {
            out.line(depth);
        }
        let was_open = std::mem::take(&mut open);
        let mut end = i + 1;
        match c {
            b'{' | b'[' => {
                depth += 1;
                open = true;
                out.put(&[c]);
            }
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                match was_open {
                    true => out.put(b" "),
                    false => out.line(depth),
                }
                out.put(&[c]);
            }
            b',' => {
                out.put(b",");
                out.line(depth);
            }
            b':' => out.put(b" : "),
            b'"' => {
                while let Some(&s) = json.get(end) {
                    end += if s == b'\\' { 2 } else { 1 };
                    if s == b'"' {
                        break;
                    }
                }
                end = end.min(json.len());
                out.put(&json[i..end]);
            }
            _ => {
                while json
                    .get(end)
                    .is_some_and(|b| !b.is_ascii_whitespace() && !matches!(b, b',' | b'}' | b']' | b':'))
                {
                    end += 1;
                }
                out.put(&json[i..end]);
            }
        }
        i = end;
    }
    out.put(b"\n");
}

/// How long the text of `json` is laid out.
pub fn len(json: &[u8]) -> usize {
    let mut n = 0usize;
    write(json, &mut n);
    n
}

/// `json` laid out; an error when there is no room for the text, which may be far longer.
pub fn pretty(json: &[u8]) -> EsResult<Vec<u8>> {
    let n = len(json);
    crate::memgov::check_room(n, "<http_response>")?;
    let mut out = Vec::with_capacity(n);
    write(json, &mut out);
    Ok(out)
}

#[cfg(test)]
mod tests {
    #[test]
    fn laid_out_as_elasticsearch_does() {
        let text = r#"{"took":1,"a":{},"b":[],"c":[1,{"x":"q\" { ,"}],"d":-1.50E7,"e":{"f":null}}"#;
        let want = "{\n  \"took\" : 1,\n  \"a\" : { },\n  \"b\" : [ ],\n  \"c\" : [\n    1,\n    {\n      \
                    \"x\" : \"q\\\" { ,\"\n    }\n  ],\n  \"d\" : -1.50E7,\n  \"e\" : {\n    \"f\" : null\n  }\n}\n";
        let once = super::pretty(text.as_bytes()).unwrap();
        assert_eq!(String::from_utf8(once.clone()).unwrap(), want);
        assert_eq!(super::pretty(&once).unwrap(), once);
        // (no text makes it read past the end)
        for bad in ["\"a\\", "{\"a", "]]]", "", "{\"a\":1"] {
            super::pretty(bad.as_bytes()).unwrap();
        }
    }
}
