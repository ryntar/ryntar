//! Reading JSON as Elasticsearch reads it. There `-0` is a whole number, and there is one whole zero; `-0.0` is a double,
//! and another value than `0.0`. `serde_json` takes both texts for the double, and nobody can tell them apart
//! afterwards. (Go, JavaScript and Rust write a negative zero as `-0`.)
//!
//! All JSON of the server is read through here (`everything_is_read_here`).

use serde::de::DeserializeOwned;
use std::borrow::Cow;

/// `serde_json::from_slice`, see the module.
pub fn from_slice<T: DeserializeOwned>(b: &[u8]) -> serde_json::Result<T> {
    serde_json::from_slice(&whole_zeros(b))
}

/// `serde_json::from_str`, see the module.
pub fn from_str<T: DeserializeOwned>(s: &str) -> serde_json::Result<T> {
    from_slice(s.as_bytes())
}

/// Reads what holds parts of the text: commands and files that this server wrote, whose numbers it does not look at.
pub fn borrowed<'a, T: serde::Deserialize<'a>>(b: &'a [u8]) -> serde_json::Result<T> {
    serde_json::from_slice(b)
}

/// The values of a text one after another, or a value read as it comes: the text has gone through [`whole_zeros`].
pub fn reader(b: &[u8]) -> serde_json::Deserializer<serde_json::de::SliceRead<'_>> {
    serde_json::Deserializer::from_slice(b)
}

/// The text with ` 0` in the place of every number `-0`, as long as it was: errors tell the same places.
pub fn whole_zeros(b: &[u8]) -> Cow<'_, [u8]> {
    // (dates have it in every text, a number seldom is one)
    let Some(first) = memchr::memmem::find_iter(b, b"-0").find(|&i| is_whole(b, i)) else {
        return Cow::Borrowed(b);
    };
    let mut out: Option<Vec<u8>> = None;
    let mut at = 0;
    while at < b.len() {
        // (what is in a string stays; a string begins at the next quote)
        let quote = memchr::memchr(b'"', &b[at..]).map_or(b.len(), |n| at + n);
        for i in memchr::memmem::find_iter(&b[at..quote], b"-0").map(|n| at + n) {
            if i >= first && is_whole(b, i) {
                out.get_or_insert_with(|| b.to_vec())[i] = b' ';
            }
        }
        at = quote + 1;
        loop {
            match b.get(at..).and_then(|rest| memchr::memchr2(b'"', b'\\', rest)) {
                // (a string without an end)
                None => at = b.len(),
                Some(n) if b[at + n] == b'\\' => {
                    at += n + 2;
                    continue;
                }
                Some(n) => at += n + 1,
            }
            break;
        }
    }
    out.map_or(Cow::Borrowed(b), Cow::Owned)
}

/// Whether the `-0` at `i` is a number by itself, if it is in no string.
fn is_whole(b: &[u8], i: usize) -> bool {
    let ends = |c: Option<&u8>| c.is_none_or(|c| b",]} \t\r\n".contains(c));
    let begins = |c: Option<&u8>| c.is_none_or(|c| b",[: \t\r\n".contains(c));
    ends(b.get(i + 2)) && begins(i.checked_sub(1).and_then(|p| b.get(p)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value as J;

    #[test]
    fn a_zero_with_a_sign_is_whole_unless_it_has_a_point() {
        for (text, now) in [
            ("-0", " 0"),
            ("[-0,-0, -0 ,\n-0]", "[ 0, 0,  0 ,\n 0]"),
            (r#"{"a":-0,"b":{"c":-0}}"#, r#"{"a": 0,"b":{"c": 0}}"#),
            // (other numbers)
            (
                "[-0.0,-0e1,-0E1,-01,1-0,-0x,10,-10]",
                "[-0.0,-0e1,-0E1,-01,1-0,-0x,10,-10]",
            ),
            // (texts)
            (
                r#"{"d":"2024-01-05","-0":"x: -0 , -0"}"#,
                r#"{"d":"2024-01-05","-0":"x: -0 , -0"}"#,
            ),
            (r#"["\\",-0,"\" -0 ",-0]"#, r#"["\\", 0,"\" -0 ", 0]"#),
            (r#"[-0,"é -0 "#, r#"[ 0,"é -0 "#),
            (r#"[-0,"\"#, r#"[ 0,"\"#),
            (r#"[-0,""#, r#"[ 0,""#),
            ("", ""),
        ] {
            assert_eq!(String::from_utf8_lossy(&whole_zeros(text.as_bytes())), now, "{text}");
        }
        let v: J = from_str("[-0, -0.0, -0e0, 0]").unwrap();
        assert!(v[0].is_u64() && v[0] == v[3]);
        assert!(v[1].is_f64() && v[1].as_f64().unwrap().is_sign_negative());
        assert!(v[2].is_f64());
        assert_eq!(from_str::<J>("[-0, }").unwrap_err().column(), 6);
    }

    #[test]
    fn everything_is_read_here() {
        let direct = regex::Regex::new(r"serde_json::(from_(slice|str|reader)|Deserializer::from_)").unwrap();
        // (whole files of this server, larger than what is kept in memory)
        let files = [
            "api.rs: let mut d = serde_json::Deserializer::from_reader(file);",
            "index.rs: let mut d = serde_json::Deserializer::from_reader(StoredFile::open(storage, path)?);",
        ];
        let mut dirs = vec![std::path::PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/src"))];
        let mut wrong = Vec::new();
        while let Some(d) = dirs.pop() {
            for f in std::fs::read_dir(d).unwrap().map(|f| f.unwrap().path()) {
                let name = f.file_name().unwrap().to_string_lossy().into_owned();
                if f.is_dir() {
                    dirs.push(f);
                } else if name.ends_with(".rs") && name != "jsonin.rs" {
                    let text = std::fs::read_to_string(&f).unwrap();
                    wrong.extend(
                        text.lines()
                            .filter(|l| direct.is_match(l))
                            .map(|l| format!("{name}: {}", l.trim())),
                    );
                }
            }
        }
        wrong.retain(|w| !files.contains(&w.as_str()));
        assert!(wrong.is_empty(), "{wrong:#?}");
    }
}
