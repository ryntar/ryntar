//! Text: UTF-8 validation on load, NFC normalization, interfaces for comparison rules and tokenizers.
//! Language-specific tokenizers are not implemented here — only extension points.
use rdb_codec::Bitmap;
use rdb_common::{Error, Result};
use rdb_format::StrVec;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;
use unicode_normalization::{is_nfc_quick, IsNormalized, UnicodeNormalization};

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, Default)]
pub enum Utf8Policy {
    /// Invalid bytes are a load error.
    #[default]
    Reject,
    /// Invalid sequences are replaced with U+FFFD.
    Replace,
}

/// A string as it is stored; an error gives the byte where it stops being UTF-8.
pub fn clean(raw: &[u8], policy: Utf8Policy, nfc: bool) -> std::result::Result<Cow<'_, str>, usize> {
    let text: Cow<'_, str> = match std::str::from_utf8(raw) {
        Ok(s) => Cow::Borrowed(s),
        Err(e) => match policy {
            Utf8Policy::Reject => return Err(e.valid_up_to()),
            Utf8Policy::Replace => String::from_utf8_lossy(raw),
        },
    };
    Ok(if nfc && is_nfc_quick(text.chars()) != IsNormalized::Yes {
        Cow::Owned(text.nfc().collect())
    } else {
        text
    })
}

/// Validate (and if necessary fix/normalize) the strings of a column; `what` is how an error names one of them.
/// Returns `Borrowed` if nothing had to be changed.
pub fn sanitize<'a>(
    values: &'a StrVec,
    validity: Option<&Bitmap>,
    policy: Utf8Policy,
    nfc: bool,
    column: &str,
    what: &str,
) -> Result<Cow<'a, StrVec>> {
    let mut out: Option<StrVec> = None;
    for i in 0..values.len() {
        let raw = values.get(i);
        if validity.is_some_and(|v| !v.get(i)) {
            if let Some(o) = &mut out {
                o.try_push(b"")?;
            }
            continue;
        }
        let text = clean(raw, policy, nfc)
            .map_err(|at| Error::invalid(format!("column '{column}', {what} {i}: invalid UTF-8 at byte {at}")))?;
        match (&mut out, &text) {
            (None, Cow::Borrowed(_)) => {}
            (None, Cow::Owned(s)) => {
                // first modified string: copy everything that came before it
                let mut o = StrVec::with_capacity(values.len(), values.data_len());
                for j in 0..i {
                    o.try_push(values.get(j))?;
                }
                o.try_push(s.as_bytes())?;
                out = Some(o);
            }
            (Some(o), t) => o.try_push(t.as_bytes())?,
        }
    }
    Ok(match out {
        Some(o) => Cow::Owned(o),
        None => Cow::Borrowed(values),
    })
}

/// String comparison rule (collation). By default keyword values are compared bytewise.
pub trait Collation: Send + Sync {
    fn name(&self) -> &str;
    fn compare(&self, a: &str, b: &str) -> Ordering;
    /// Sort key: bytewise comparison of keys must match `compare`.
    fn sort_key(&self, s: &str, out: &mut Vec<u8>);
}

/// Bytewise comparison (for UTF-8 matches code point order).
pub struct ByteCollation;
impl Collation for ByteCollation {
    fn name(&self) -> &str {
        "bytes"
    }
    fn compare(&self, a: &str, b: &str) -> Ordering {
        a.as_bytes().cmp(b.as_bytes())
    }
    fn sort_key(&self, s: &str, out: &mut Vec<u8>) {
        out.extend_from_slice(s.as_bytes());
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Token {
    /// Byte offsets in the source text.
    pub start: usize,
    pub end: usize,
    pub text: String,
}

/// Language tokenizer (Russian, Chinese, Arabic, etc. are plugged in from outside).
pub trait Tokenizer: Send + Sync {
    fn name(&self) -> &str;
    fn tokenize(&self, text: &str, emit: &mut dyn FnMut(Token));
}

/// Registry of pluggable comparison rules and tokenizers.
#[derive(Default)]
pub struct TextRegistry {
    collations: HashMap<String, Arc<dyn Collation>>,
    tokenizers: HashMap<String, Arc<dyn Tokenizer>>,
}

impl TextRegistry {
    pub fn new() -> Self {
        let mut r = TextRegistry::default();
        r.register_collation(Arc::new(ByteCollation));
        r
    }
    pub fn register_collation(&mut self, c: Arc<dyn Collation>) {
        self.collations.insert(c.name().to_string(), c);
    }
    pub fn register_tokenizer(&mut self, t: Arc<dyn Tokenizer>) {
        self.tokenizers.insert(t.name().to_string(), t);
    }
    pub fn collation(&self, name: &str) -> Result<Arc<dyn Collation>> {
        self.collations
            .get(name)
            .cloned()
            .ok_or_else(|| Error::NotFound(format!("collation '{name}'")))
    }
    pub fn tokenizer(&self, name: &str) -> Result<Arc<dyn Tokenizer>> {
        self.tokenizers
            .get(name)
            .cloned()
            .ok_or_else(|| Error::NotFound(format!("tokenizer '{name}'")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MULTI: [&str; 12] = [
        "clinic",
        "Κλινική",
        "κλινική",
        "医院",
        "病院",
        "병원",
        "عيادة",
        "מרפאה",
        "क्लिनिक",
        "คลินิก",
        "Größe",
        "İstanbul 🏥",
    ];

    #[test]
    fn utf8_validation_and_replacement() {
        let mut v = StrVec::from_iter(MULTI.iter().map(|s| s.as_bytes()));
        // valid multilingual strings pass without copying
        assert!(matches!(
            sanitize(&v, None, Utf8Policy::Reject, false, "c", "row").unwrap(),
            Cow::Borrowed(_)
        ));
        v.push(&[b'o', b'k', 0xff, 0xfe, b'!']);
        v.push(&[0xe4, 0xb8]); // truncated sequence
        v.push("μετά".as_bytes());
        let err = sanitize(&v, None, Utf8Policy::Reject, false, "name", "row")
            .unwrap_err()
            .to_string();
        assert!(err.contains("column 'name', row 12") && err.contains("byte 2"), "{err}");
        let fixed = sanitize(&v, None, Utf8Policy::Replace, false, "name", "row").unwrap();
        assert_eq!(fixed.get(12), "ok\u{fffd}\u{fffd}!".as_bytes());
        assert_eq!(fixed.get(13), "\u{fffd}".as_bytes());
        assert_eq!(fixed.get(14), "μετά".as_bytes());
        assert_eq!(fixed.get(3), "医院".as_bytes());
        assert_eq!(fixed.len(), v.len());
        // null strings are not checked
        let valid = Bitmap::from_fn(v.len(), |i| i != 12 && i != 13);
        assert!(sanitize(&v, Some(&valid), Utf8Policy::Reject, false, "c", "row").is_ok());
    }

    #[test]
    fn nfc_normalization() {
        // "ϊ" and "é" in decomposed form (NFD) → composed characters
        let v = StrVec::from_iter([
            "ι\u{308}ωτα".as_bytes(),
            "cafe\u{301}".as_bytes(),
            "한\u{1100}\u{1161}".as_bytes(),
            "plain".as_bytes(),
            "가".as_bytes(),
        ]);
        let n = sanitize(&v, None, Utf8Policy::Reject, true, "c", "row").unwrap();
        assert_eq!(n.get(0), "ϊωτα".as_bytes());
        assert_eq!(n.get(1), "café".as_bytes());
        assert_eq!(n.get(2), "한가".as_bytes());
        assert_eq!(n.get(3), b"plain");
        // without the option strings are unchanged
        assert_eq!(
            sanitize(&v, None, Utf8Policy::Reject, false, "c", "row")
                .unwrap()
                .get(1),
            "cafe\u{301}".as_bytes()
        );
        // already normalized data is not copied
        let ok = StrVec::from_iter(MULTI.iter().map(|s| s.as_bytes()));
        assert!(matches!(
            sanitize(&ok, None, Utf8Policy::Reject, true, "c", "row").unwrap(),
            Cow::Borrowed(_)
        ));
    }

    /// Example pluggable rule: case-insensitive (simple Unicode lowercasing).
    struct CaseInsensitive;
    impl Collation for CaseInsensitive {
        fn name(&self) -> &str {
            "ci"
        }
        fn compare(&self, a: &str, b: &str) -> Ordering {
            a.to_lowercase().cmp(&b.to_lowercase())
        }
        fn sort_key(&self, s: &str, out: &mut Vec<u8>) {
            out.extend_from_slice(s.to_lowercase().as_bytes());
        }
    }

    /// Example pluggable tokenizer: by Unicode whitespace.
    struct Whitespace;
    impl Tokenizer for Whitespace {
        fn name(&self) -> &str {
            "whitespace"
        }
        fn tokenize(&self, text: &str, emit: &mut dyn FnMut(Token)) {
            let mut start = None;
            for (i, ch) in text.char_indices().chain(std::iter::once((text.len(), ' '))) {
                match (ch.is_whitespace(), start) {
                    (false, None) => start = Some(i),
                    (true, Some(s)) => {
                        emit(Token {
                            start: s,
                            end: i,
                            text: text[s..i].to_string(),
                        });
                        start = None;
                    }
                    _ => {}
                }
            }
        }
    }

    #[test]
    fn pluggable_collations_and_tokenizers_on_multilingual_text() {
        let mut reg = TextRegistry::new();
        reg.register_collation(Arc::new(CaseInsensitive));
        reg.register_tokenizer(Arc::new(Whitespace));
        assert!(reg.collation("ru_RU").is_err());
        assert!(reg.tokenizer("kuromoji").is_err());

        // byte order = code point order: Latin < Greek < Hebrew < Arabic < Devanagari < Thai < CJK < Hangul
        let bytes = reg.collation("bytes").unwrap();
        let mut sorted = MULTI.to_vec();
        sorted.sort_by(|a, b| bytes.compare(a, b));
        assert_eq!(
            sorted,
            vec![
                "Größe",
                "clinic",
                "İstanbul 🏥",
                "Κλινική",
                "κλινική",
                "מרפאה",
                "عيادة",
                "क्लिनिक",
                "คลินิก",
                "医院",
                "病院",
                "병원"
            ]
        );
        let mut by_cp = MULTI.to_vec();
        by_cp.sort_by(|a, b| a.chars().cmp(b.chars()));
        assert_eq!(sorted, by_cp);

        // the plugged-in rule changes the order, and sort keys are consistent with compare
        let ci = reg.collation("ci").unwrap();
        assert_eq!(ci.compare("Κλινική", "κλινική"), Ordering::Equal);
        assert_eq!(bytes.compare("Κλινική", "κλινική"), Ordering::Less);
        for a in MULTI {
            for b in MULTI {
                for c in [&bytes, &ci] {
                    let (mut ka, mut kb) = (Vec::new(), Vec::new());
                    c.sort_key(a, &mut ka);
                    c.sort_key(b, &mut kb);
                    assert_eq!(ka.cmp(&kb), c.compare(a, b), "{} {a} {b}", c.name());
                }
            }
        }

        // tokenizer: byte offsets are correct for multibyte characters
        let tok = reg.tokenizer("whitespace").unwrap();
        let text = "Βόρεια κλινική  第一医院\u{3000}عيادة النور 🏥";
        let mut tokens = Vec::new();
        tok.tokenize(text, &mut |t| tokens.push(t));
        assert_eq!(
            tokens.iter().map(|t| t.text.as_str()).collect::<Vec<_>>(),
            vec!["Βόρεια", "κλινική", "第一医院", "عيادة", "النور", "🏥"]
        );
        for t in &tokens {
            assert_eq!(&text[t.start..t.end], t.text);
        }
    }
}
