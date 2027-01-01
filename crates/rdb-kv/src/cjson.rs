//! `cjson.decode`: JSON read straight into values of Lua, as lua-cjson of Redis reads it. A string is bytes, whatever
//! they are; numbers may have the forms of `strtod` (`01`, `0x10`, `inf`, `nan`); the errors have its words. What the
//! values take counts against the memory of scripts as it is read.
use crate::script::{grow, lerr};
use mlua::{Lua, Value};

#[derive(Clone, Copy, PartialEq, Debug)]
enum Tok {
    ObjBegin,
    ObjEnd,
    ArrBegin,
    ArrEnd,
    /// Its text: in the input at these bytes, or in `buf` where it has escapes.
    Str(Option<(usize, usize)>),
    Num(f64),
    Bool(bool),
    Null,
    Colon,
    Comma,
    End,
    Bad(&'static str),
}

impl Tok {
    fn name(self) -> &'static str {
        match self {
            Tok::ObjBegin => "T_OBJ_BEGIN",
            Tok::ObjEnd => "T_OBJ_END",
            Tok::ArrBegin => "T_ARR_BEGIN",
            Tok::ArrEnd => "T_ARR_END",
            Tok::Str(_) => "T_STRING",
            Tok::Num(_) => "T_NUMBER",
            Tok::Bool(_) => "T_BOOLEAN",
            Tok::Null => "T_NULL",
            Tok::Colon => "T_COLON",
            Tok::Comma => "T_COMMA",
            Tok::End => "T_END",
            Tok::Bad(why) => why,
        }
    }
}

struct Decoder<'a> {
    lua: &'a Lua,
    b: &'a [u8],
    /// The next byte, and where the token read last begins.
    at: usize,
    from: usize,
    /// The text of a string with escapes.
    buf: Vec<u8>,
    max: usize,
    any: bool,
}

/// Reads `b`; `max`: the most levels; `any`: also the numbers of `strtod` that are none of JSON.
pub fn decode(lua: &Lua, b: &[u8], max: usize, any: bool) -> mlua::Result<Value> {
    if b.len() >= 2 && (b[0] == 0 || b[1] == 0) {
        return Err(lerr("JSON parser does not support UTF-16 or UTF-32"));
    }
    let mut d = Decoder {
        lua,
        b,
        at: 0,
        from: 0,
        buf: Vec::new(),
        max,
        any,
    };
    let t = d.next()?;
    let v = d.value(t, 0)?;
    match d.next()? {
        Tok::End => Ok(v),
        t => Err(d.not("the end", t)),
    }
}

impl Decoder<'_> {
    fn not(&self, wanted: &str, t: Tok) -> mlua::Error {
        lerr(format!(
            "Expected {wanted} but found {} at character {}",
            t.name(),
            self.from + 1
        ))
    }

    fn value(&mut self, t: Tok, depth: usize) -> mlua::Result<Value> {
        match t {
            Tok::Str(at) => self.string(at).map(Value::String),
            Tok::Num(n) => Ok(Value::Number(n)),
            Tok::Bool(b) => Ok(Value::Boolean(b)),
            Tok::Null => Ok(Value::LightUserData(mlua::LightUserData(std::ptr::null_mut()))),
            Tok::ObjBegin | Tok::ArrBegin if depth >= self.max => {
                Err(lerr(format!("Found too many nested data structures ({})", depth + 1)))
            }
            Tok::ObjBegin => self.object(depth + 1),
            Tok::ArrBegin => self.array(depth + 1),
            t => Err(self.not("value", t)),
        }
    }

    fn object(&mut self, depth: usize) -> mlua::Result<Value> {
        let out = self.lua.create_table()?;
        let mut t = self.next()?;
        if t == Tok::ObjEnd {
            return Ok(Value::Table(out));
        }
        loop {
            let Tok::Str(at) = t else {
                return Err(self.not("object key string", t));
            };
            let k = self.string(at)?;
            t = self.next()?;
            if t != Tok::Colon {
                return Err(self.not("colon", t));
            }
            t = self.next()?;
            out.raw_set(k, self.value(t, depth)?)?;
            t = self.next()?;
            match t {
                Tok::ObjEnd => return Ok(Value::Table(out)),
                Tok::Comma => t = self.next()?,
                t => return Err(self.not("comma or object end", t)),
            }
        }
    }

    fn array(&mut self, depth: usize) -> mlua::Result<Value> {
        let out = self.lua.create_table()?;
        let mut t = self.next()?;
        if t == Tok::ArrEnd {
            return Ok(Value::Table(out));
        }
        for i in 1.. {
            out.raw_set(i, self.value(t, depth)?)?;
            match self.next()? {
                Tok::ArrEnd => break,
                Tok::Comma => t = self.next()?,
                t => return Err(self.not("comma or array end", t)),
            }
        }
        Ok(Value::Table(out))
    }

    fn string(&self, at: Option<(usize, usize)>) -> mlua::Result<mlua::String> {
        self.lua.create_string(match at {
            Some((from, to)) => &self.b[from..to],
            None => &self.buf,
        })
    }

    fn next(&mut self) -> mlua::Result<Tok> {
        while matches!(self.b.get(self.at), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.at += 1;
        }
        self.from = self.at;
        let Some(&c) = self.b.get(self.at) else {
            return Ok(Tok::End);
        };
        let one = match c {
            b'{' => Tok::ObjBegin,
            b'}' => Tok::ObjEnd,
            b'[' => Tok::ArrBegin,
            b']' => Tok::ArrEnd,
            b':' => Tok::Colon,
            b',' => Tok::Comma,
            b'"' => return self.text(),
            _ => {
                let rest = &self.b[self.at..];
                let (t, n) = match c {
                    b't' if rest.starts_with(b"true") => (Tok::Bool(true), 4),
                    b'f' if rest.starts_with(b"false") => (Tok::Bool(false), 5),
                    b'n' if rest.starts_with(b"null") => (Tok::Null, 4),
                    b'-' | b'0'..=b'9' if !self.any && !is_plain(rest) => (Tok::Bad("invalid number"), 0),
                    c if !self.any && !matches!(c, b'-' | b'0'..=b'9') => (Tok::Bad("invalid token"), 0),
                    _ => number(rest),
                };
                self.at += n;
                return Ok(t);
            }
        };
        self.at += 1;
        Ok(one)
    }

    /// A string, from its opening quote on.
    fn text(&mut self) -> mlua::Result<Tok> {
        let from = self.at + 1;
        let end = |b: &[u8], at: usize| b[at..].iter().position(|c| matches!(c, b'"' | b'\\')).map(|n| at + n);
        let Some(mut stop) = end(self.b, from) else {
            return Ok(self.bad(self.b.len(), "unexpected end of string"));
        };
        if self.b[stop] == b'"' {
            self.at = stop + 1;
            return Ok(Tok::Str(Some((from, stop))));
        }
        self.buf.clear();
        let mut at = from;
        loop {
            // (the text up to here, and what an escape stands for)
            grow(&mut self.buf, stop - at + 4)?;
            self.buf.extend_from_slice(&self.b[at..stop]);
            if self.b[stop] == b'"' {
                self.at = stop + 1;
                return Ok(Tok::Str(None));
            }
            at = stop + 2;
            match self.b.get(stop + 1) {
                Some(c @ (b'"' | b'\\' | b'/')) => self.buf.push(*c),
                Some(b'b') => self.buf.push(8),
                Some(b't') => self.buf.push(b'\t'),
                Some(b'n') => self.buf.push(b'\n'),
                Some(b'f') => self.buf.push(12),
                Some(b'r') => self.buf.push(b'\r'),
                Some(b'u') => {
                    let Some((c, n)) = unicode(&self.b[stop..]) else {
                        return Ok(self.bad(stop, "invalid unicode escape code"));
                    };
                    self.buf.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
                    at = stop + n;
                }
                _ => return Ok(self.bad(stop, "invalid escape code")),
            }
            stop = match end(self.b, at) {
                Some(s) => s,
                None => return Ok(self.bad(self.b.len(), "unexpected end of string")),
            };
        }
    }

    fn bad(&mut self, at: usize, why: &'static str) -> Tok {
        self.from = at;
        Tok::Bad(why)
    }
}

/// The character of `\uXXXX` (two of them for one past the first 65536) and the bytes it took.
fn unicode(b: &[u8]) -> Option<(char, usize)> {
    let unit = |at: usize| -> Option<u32> {
        let x = b.get(at..at + 6)?.strip_prefix(b"\\u")?;
        x.iter().try_fold(0, |n, c| Some(n * 16 + char::from(*c).to_digit(16)?))
    };
    let hi = unit(0)?;
    if hi & 0xf800 != 0xd800 {
        return Some((char::from_u32(hi)?, 6));
    }
    let lo = unit(6)?;
    if hi & 0x400 != 0 || lo & 0xfc00 != 0xdc00 {
        return None;
    }
    let c = 0x10000 + ((hi & 0x3ff) << 10) + (lo & 0x3ff);
    Some((char::from_u32(c)?, 12))
}

/// Whether a number of JSON may begin so: with a digit, and no other after a zero, nor the `x` of a hexadecimal one.
fn is_plain(b: &[u8]) -> bool {
    let b = b.strip_prefix(b"-").unwrap_or(b);
    match b.first() {
        Some(b'0') => !matches!(b.get(1), Some(b'0'..=b'9' | b'x' | b'X')),
        c => c.is_some_and(u8::is_ascii_digit),
    }
}

/// The number at the start of `b`, as long as `strtod` reads it.
fn number(b: &[u8]) -> (Tok, usize) {
    let sign = usize::from(matches!(b.first(), Some(b'-' | b'+')));
    let t = &b[sign..];
    let signed = |x: f64| Tok::Num(if b[0] == b'-' { -x } else { x });
    let word = |w: &[u8]| t.get(..w.len()).is_some_and(|x| x.eq_ignore_ascii_case(w));
    for (w, x) in [
        (&b"infinity"[..], f64::INFINITY),
        (b"inf", f64::INFINITY),
        (b"nan", f64::NAN),
    ] {
        if word(w) {
            return (signed(x), sign + w.len());
        }
    }
    let run = |from: usize, is: fn(&u8) -> bool| t[from..].iter().take_while(|c| is(c)).count();
    if word(b"0x") {
        let whole = run(2, u8::is_ascii_hexdigit);
        let mut n = 2 + whole;
        let mut part = 0;
        if t.get(n) == Some(&b'.') {
            part = run(n + 1, u8::is_ascii_hexdigit);
            n += if whole + part > 0 { 1 + part } else { 0 };
        }
        if whole + part > 0 {
            let digits = t[2..n].iter().filter(|c| **c != b'.');
            let digit = |c: &u8| f64::from(char::from(*c).to_digit(16).unwrap_or(0));
            let x = digits.fold(0.0, |x, c| x * 16.0 + digit(c));
            let mut exp = -4 * i32::try_from(part).unwrap_or(i32::MAX / 8);
            if matches!(t.get(n), Some(b'p' | b'P')) {
                let s = usize::from(matches!(t.get(n + 1), Some(b'-' | b'+')));
                let e = run(n + 1 + s, u8::is_ascii_digit);
                if e > 0 {
                    // (past these any number is 0 or infinite)
                    let most = |x: i32, c: &u8| (x * 10 + i32::from(c - b'0')).min(100_000);
                    let by = t[n + 1 + s..n + 1 + s + e].iter().fold(0, most);
                    exp = exp.saturating_add(if t[n + 1] == b'-' { -by } else { by });
                    n += 1 + s + e;
                }
            }
            // (in two steps: one power may be out of reach where the number is not)
            let exp = exp.clamp(-5000, 5000);
            let x = x * 2f64.powi(exp / 2) * 2f64.powi(exp - exp / 2);
            return (signed(x), sign + n);
        }
    }
    let mut n = run(0, u8::is_ascii_digit);
    // (a number may begin with its point, but not a token)
    let bare = sign == 1 && t.first() == Some(&b'.') && t.get(1).is_some_and(u8::is_ascii_digit);
    if n == 0 && !bare {
        let why = if sign == 1 { "invalid number" } else { "invalid token" };
        return (Tok::Bad(why), 0);
    }
    if t.get(n) == Some(&b'.') {
        n += 1 + run(n + 1, u8::is_ascii_digit);
    }
    if matches!(t.get(n), Some(b'e' | b'E')) {
        let s = usize::from(matches!(t.get(n + 1), Some(b'-' | b'+')));
        let e = run(n + 1 + s, u8::is_ascii_digit);
        if e > 0 {
            n += 1 + s + e;
        }
    }
    let x = std::str::from_utf8(&t[..n]).ok().and_then(|x| x.parse().ok());
    (x.map_or(Tok::Bad("invalid number"), signed), sign + n)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn get(x: &[u8]) -> Result<Value, String> {
        thread_local!(static LUA: Lua = Lua::new());
        LUA.with(|l| decode(l, x, 1000, true)).map_err(|e| e.to_string())
    }

    #[test]
    fn strings_are_bytes() {
        for (x, want) in [
            (&b"\"\xff\xfe\""[..], &b"\xff\xfe"[..]),
            (b"\"a\xffb\\n\\u0041\\\"\xc3\"", b"a\xffb\nA\"\xc3"),
            (b"\"\\ud83d\\ude00\"", "\u{1f600}".as_bytes()),
            (b"\"\"", b""),
        ] {
            match get(x) {
                Ok(Value::String(s)) => assert_eq!(&*s.as_bytes(), want),
                v => panic!("{v:?}"),
            }
        }
        for (x, why) in [
            (&b"\"a"[..], "unexpected end of string at character 3"),
            (b"\"a\\", "invalid escape code"),
            (b"\"\\x\"", "invalid escape code"),
            (b"\"\\ud83d\"", "invalid unicode escape code"),
            (b"\"\\u12\"", "invalid unicode escape code"),
        ] {
            let e = get(x).unwrap_err();
            assert!(e.contains(why), "{e}");
        }
    }

    #[test]
    fn numbers_are_those_of_strtod() {
        for (x, want) in [
            ("7", 7.0),
            ("-0.5e3", -500.0),
            ("1.", 1.0),
            ("010", 10.0),
            ("0x1F", 31.0),
            ("-inf", f64::NEG_INFINITY),
            ("1e400", f64::INFINITY),
        ] {
            assert!(
                matches!(get(x.as_bytes()), Ok(Value::Number(n)) if n == want),
                "{x}: {:?}",
                get(x.as_bytes())
            );
        }
        for bad in ["-", ".5", "1e", "1 2", "tru"] {
            assert!(get(bad.as_bytes()).is_err(), "{bad}");
        }
    }

    #[test]
    fn nesting_ends_where_it_is_set_to() {
        let deep = |n: usize| "[".repeat(n) + &"]".repeat(n);
        assert!(get(deep(1000).as_bytes()).is_ok());
        let e = get(deep(1001).as_bytes()).unwrap_err();
        assert!(e.contains("too many nested data structures (1001)"), "{e}");
        for (x, why) in [
            ("[1", "Expected comma or array end but found T_END at character 3"),
            ("{1:2}", "Expected object key string but found T_NUMBER at character 2"),
            ("{\"a\" 2}", "Expected colon but found T_NUMBER"),
            ("{\"a\":2]", "Expected comma or object end but found T_ARR_END"),
            ("[1] 2", "Expected the end but found T_NUMBER"),
            ("", "Expected value but found T_END at character 1"),
            ("[1,]", "Expected value but found T_ARR_END at character 4"),
        ] {
            let e = get(x.as_bytes()).unwrap_err();
            assert!(e.contains(why), "{e}");
        }
    }
}
