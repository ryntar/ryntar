//! Bodies of requests read field by field, as the object parsers of Elasticsearch do: an error tells the field and the
//! line and column, and is the cause of one of the field around it.
use crate::error::EsError;
use serde_json::{value::RawValue, Map, Value as J};

/// An object with its keys in order; none is there twice.
pub(crate) struct Pairs<'a>(pub Vec<(String, &'a RawValue)>);

impl<'de: 'a, 'a> serde::Deserialize<'de> for Pairs<'a> {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = Vec<(String, &'de RawValue)>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(self, mut m: A) -> Result<Self::Value, A::Error> {
                let mut all: Vec<(String, &'de RawValue)> = Vec::new();
                let mut seen = std::collections::HashSet::new();
                while let Some(e) = m.next_entry::<String, _>()? {
                    if !seen.insert(e.0.clone()) {
                        let key = crate::util::shortened(&e.0);
                        return Err(serde::de::Error::custom(format!("Duplicate field '{key}'")));
                    }
                    all.push(e);
                }
                Ok(all)
            }
        }
        d.deserialize_map(V).map(Pairs)
    }
}

/// The name of the token a value begins with.
pub(crate) fn token(text: &str) -> &'static str {
    match text.as_bytes().first() {
        Some(b'{') => "START_OBJECT",
        Some(b'[') => "START_ARRAY",
        Some(b']') => "END_ARRAY",
        Some(b'"') => "VALUE_STRING",
        Some(b't' | b'f') => "VALUE_BOOLEAN",
        Some(b'n') => "VALUE_NULL",
        Some(_) => "VALUE_NUMBER",
        None => "null",
    }
}

/// A body of a request, whose errors tell where in it they are.
pub(crate) struct Body<'a>(pub &'a str);

pub(crate) type Cause = Map<String, J>;

/// An error and the part of the body it is at.
pub(crate) type At<'a> = (&'a str, Cause);

/// What is wrong with a field of an object.
pub(crate) enum Fault<'a> {
    Unknown,
    /// The value is of another type.
    Type,
    Inside(At<'a>),
}

/// The closing bracket of an object or a list.
pub(crate) fn last(text: &str) -> &str {
    &text[text.len().saturating_sub(1)..]
}

/// The key of the value `v` of the object `text`, and what follows.
pub(crate) fn key_of<'a>(text: &'a str, v: &str) -> &'a str {
    let before = (v.as_ptr() as usize).saturating_sub(text.as_ptr() as usize);
    let key = text[..before].trim_end().trim_end_matches(':').trim_end();
    let mut start = key.len().saturating_sub(1);
    while start > 0 {
        start = key[..start].rfind('"').unwrap_or(0);
        let escapes = key[..start].bytes().rev().take_while(|c| *c == b'\\').count();
        if escapes % 2 == 0 {
            break;
        }
    }
    &text[start..]
}

impl<'a> Body<'a> {
    /// The line and the column of a part of the body.
    pub fn line_col(&self, part: &str) -> (usize, usize) {
        let at = (part.as_ptr() as usize).saturating_sub(self.0.as_ptr() as usize);
        crate::error::line_col(self.0.as_bytes(), at.min(self.0.len()))
    }

    /// `line:column` of a part of the body.
    pub fn place(&self, part: &str) -> String {
        let (line, col) = self.line_col(part);
        format!("{line}:{col}")
    }

    pub fn cause(&self, at: &str, why: String) -> Cause {
        EsError::x_content(format!("[{}] {why}", self.place(at))).cause()
    }

    pub fn read<T: serde::Deserialize<'a>>(&self, text: &'a str) -> Result<T, Cause> {
        crate::jsonin::borrowed(text.as_bytes()).map_err(|e| {
            let why = format!("[{}:{}] {e}", e.line(), e.column());
            EsError::x_content(why).cause()
        })
    }

    /// The fields `known` of the object `text`, which the parser `name` reads. An error about the value of a field is
    /// one of the key for that parser, and has the place of the value.
    pub fn fields<const N: usize>(
        &self,
        name: &str,
        text: &'a str,
        known: [&str; N],
    ) -> Result<[Option<&'a str>; N], (&'a str, Cause)> {
        let pairs: Pairs = self.read(text).map_err(|e| (text, e))?;
        let mut out = [None; N];
        for (k, v) in pairs.0 {
            let v = v.get();
            let Some(n) = known.iter().position(|x| *x == k) else {
                let why = format!("[{name}] unknown field [{k}]");
                return Err((v, self.cause(key_of(text, v), why)));
            };
            out[n] = Some(v);
        }
        Ok(out)
    }

    pub fn string(&self, name: &str, field: &str, v: &'a str) -> Result<String, (&'a str, Cause)> {
        if !v.starts_with('"') {
            let why = format!("[{name}] {field} doesn't support values of type: {}", token(v));
            return Err((v, self.cause(v, why)));
        }
        self.read(v).map_err(|e| (v, e))
    }

    /// The object the body is.
    pub fn object(&self, name: &str) -> Result<&'a str, Cause> {
        let text = self.0.trim_matches(|c: char| c.is_ascii_whitespace());
        if text.is_empty() {
            let why = format!("[1:0] [{name}] Expected START_OBJECT but was: null");
            return Err(EsError::x_content(why).cause());
        }
        if !text.starts_with('{') {
            let why = format!("[{name}] Expected START_OBJECT but was: {}", token(text));
            return Err(self.cause(text, why));
        }
        Ok(text)
    }

    /// Gives the fields of the object `text`, which the parser `name` reads, to `f`, in their order.
    pub fn each(
        &self,
        name: &str,
        text: &'a str,
        mut f: impl FnMut(&str, &'a str) -> Result<(), Fault<'a>>,
    ) -> Result<(), At<'a>> {
        if !text.starts_with('{') {
            let why = format!("[{name}] Expected START_OBJECT but was: {}", token(text));
            return Err((text, self.cause(text, why)));
        }
        let pairs: Pairs = self.read(text).map_err(|e| (text, e))?;
        crate::memgov::made(pairs.0.len() * 64, "<request>");
        for (k, v) in pairs.0 {
            let v = v.get();
            f(&k, v).map_err(|e| match e {
                Fault::Unknown => {
                    let why = format!("[{name}] unknown field [{k}]");
                    (v, self.cause(key_of(text, v), why))
                }
                Fault::Type => {
                    let why = format!("[{name}] {k} doesn't support values of type: {}", token(v));
                    (v, self.cause(v, why))
                }
                Fault::Inside((at, cause)) => (at, self.within(name, &k, at, cause)),
            })?;
        }
        Ok(())
    }

    /// The error of the parser `name` that its field `key` could not be read, at `at`, because of `cause`.
    pub fn within(&self, name: &str, key: &str, at: &str, cause: Cause) -> Cause {
        let mut all = self.cause(at, format!("[{name}] failed to parse field [{key}]"));
        all.insert("caused_by".into(), cause.into());
        all
    }

    /// The objects of a field that is one or a list of them, each read by `f`.
    pub fn objects(
        &self,
        name: &str,
        v: &'a str,
        mut f: impl FnMut(&'a str) -> Result<(), At<'a>>,
    ) -> Result<(), Fault<'a>> {
        match token(v) {
            "START_OBJECT" => f(v).map_err(Fault::Inside),
            "START_ARRAY" => {
                let list: Vec<&RawValue> = self.read(v).map_err(|e| Fault::Inside((v, e)))?;
                crate::memgov::made(list.len() * 16, "<request>");
                let mut left = list.iter().map(|v| v.get());
                while let Some(x) = left.next() {
                    // (a single value is passed over if an object follows)
                    let x = match token(x) {
                        "START_OBJECT" => x,
                        _ => left.next().unwrap_or(last(v)),
                    };
                    if token(x) != "START_OBJECT" {
                        let why = format!("[{name}] Expected START_OBJECT but was: {}", token(x));
                        return Err(Fault::Inside((x, self.cause(x, why))));
                    }
                    f(x).map_err(Fault::Inside)?;
                }
                Ok(())
            }
            _ => Err(Fault::Type),
        }
    }

    /// The text of a field that takes only text.
    pub fn text(&self, v: &'a str) -> Result<String, Fault<'a>> {
        match token(v) {
            "VALUE_STRING" => self.read(v).map_err(|e| Fault::Inside((v, e))),
            _ => Err(Fault::Type),
        }
    }

    /// A whole number of 32 bits, which may be written as text or with a fraction.
    pub fn int(&self, v: &'a str) -> Result<i32, Fault<'a>> {
        let bad = |typ: &str, why: String| Fault::Inside((v, EsError::new(400, typ, why).cause()));
        let text = match token(v) {
            "VALUE_NUMBER" => v.to_string(),
            "VALUE_STRING" => self.text(v)?,
            _ => return Err(Fault::Type),
        };
        if let Ok(n) = text.parse::<i32>() {
            return Ok(n);
        }
        match text.parse::<f64>() {
            Ok(n) if n.is_finite() && n.trunc() >= i32::MIN as f64 && n.trunc() <= i32::MAX as f64 => Ok(n as i32),
            Ok(_) => {
                let shown = crate::util::shortened(&text);
                let why = format!("Numeric value ({shown}) out of range of int (-2147483648 - 2147483647)");
                Err(bad("x_content_parse_exception", format!("[{}] {why}", self.place(v))))
            }
            Err(_) => {
                let shown = crate::util::shortened(&text);
                Err(bad("number_format_exception", format!("For input string: \"{shown}\"")))
            }
        }
    }

    /// `true` or `false`, which may be written as text.
    pub fn flag(&self, v: &'a str) -> Result<bool, Fault<'a>> {
        let text = match token(v) {
            "VALUE_BOOLEAN" => return Ok(v == "true"),
            "VALUE_STRING" => self.text(v)?,
            _ => return Err(Fault::Type),
        };
        text.parse().map_err(|_| {
            let shown = crate::util::shortened(&text);
            let why = format!("Failed to parse value [{shown}] as only [true] or [false] are allowed.");
            Fault::Inside((v, EsError::illegal(why).cause()))
        })
    }

    /// Refuses an object `text` without the fields of `all` that are not there; known at its closing brace.
    pub fn required(&self, text: &'a str, all: &[(&str, bool)]) -> Result<(), At<'a>> {
        let missing: Vec<&str> = all.iter().filter(|(_, there)| !there).map(|(k, _)| *k).collect();
        match missing.is_empty() {
            true => Ok(()),
            false => {
                let why = format!("Required [{}]", missing.join(", "));
                Err((last(text), EsError::illegal(why).cause()))
            }
        }
    }
}

/// The error of a body whose cause was told by a [`Body`]. Its root is the innermost reason that a parser gives.
pub(crate) fn refused(cause: Cause) -> EsError {
    const PARSERS: [&str; 5] = [
        "named_object_not_found_exception",
        "x_content_parse_exception",
        "parsing_exception",
        "parse_exception",
        "x_content_e_o_f_exception",
    ];
    let typ = |c: &Cause| c.get("type").and_then(J::as_str).unwrap_or("").to_string();
    let mut root = &cause;
    while let Some(next) = root.get("caused_by").and_then(J::as_object) {
        if !PARSERS.contains(&typ(next).as_str()) {
            break;
        }
        root = next;
        if typ(root) == "parsing_exception" {
            break;
        }
    }
    let error = |c: &Cause| {
        let reason = c.get("reason").and_then(J::as_str).unwrap_or("");
        let mut e = EsError::new(400, &typ(c), reason);
        let more = c.iter().filter(|(k, _)| !matches!(k.as_str(), "type" | "reason"));
        e.extra = more.map(|(k, v)| (k.clone(), v.clone())).collect();
        e
    };
    let mut out = error(&cause);
    if !std::ptr::eq(root, &cause) {
        out.inner = Some(Box::new(error(root)));
    }
    out
}
