//! JSON values for the `JSON.*` commands (as the RedisJSON module has them): a parser that keeps the order
//! of object keys and tells integers from floats, the compact and the indented output, and JSONPath with the
//! legacy path syntax (`.a.b[0]`).
use indexmap::IndexMap;

#[derive(Clone, Debug, PartialEq)]
pub enum J {
    Null,
    Bool(bool),
    Int(i64),
    /// An integer above `i64::MAX`.
    UInt(u64),
    Float(f64),
    Str(String),
    Arr(Vec<J>),
    Obj(IndexMap<String, J>),
}

/// Arrays and objects in each other in a document.
pub const MAX_DEPTH: usize = 128;

impl J {
    /// Levels of arrays and objects.
    pub fn depth(&self) -> usize {
        match self {
            J::Arr(a) => 1 + a.iter().map(J::depth).max().unwrap_or(0),
            J::Obj(m) => 1 + m.values().map(J::depth).max().unwrap_or(0),
            _ => 0,
        }
    }

    /// The type as `JSON.TYPE` names it.
    pub fn type_name(&self) -> &'static str {
        match self {
            J::Null => "null",
            J::Bool(_) => "boolean",
            J::Int(_) | J::UInt(_) => "integer",
            J::Float(_) => "number",
            J::Str(_) => "string",
            J::Arr(_) => "array",
            J::Obj(_) => "object",
        }
    }

    pub fn num(&self) -> Option<f64> {
        match self {
            J::Int(i) => Some(*i as f64),
            J::UInt(i) => Some(*i as f64),
            J::Float(f) => Some(*f),
            _ => None,
        }
    }

    /// Memory, estimated as RedisJSON's `JSON.DEBUG MEMORY` counts it, roughly.
    pub fn mem(&self) -> usize {
        match self {
            J::Null | J::Bool(_) | J::Int(_) | J::UInt(_) | J::Float(_) => 8,
            J::Str(s) => 24 + s.len(),
            J::Arr(a) => 24 + a.iter().map(J::mem).sum::<usize>(),
            J::Obj(o) => 48 + o.iter().map(|(k, v)| 24 + k.len() + v.mem()).sum::<usize>(),
        }
    }

    /// The bytes a copy of the value takes (`mem` tells what RedisJSON counts for it).
    pub fn held(&self) -> usize {
        std::mem::size_of::<J>()
            + match self {
                J::Str(s) => 16 + s.len(),
                J::Arr(a) => 16 + a.iter().map(J::held).sum::<usize>(),
                J::Obj(o) => {
                    let below = |(k, v): (&String, &J)| 16 + k.len() + v.held() - std::mem::size_of::<J>();
                    J::table(o.len()) + o.iter().map(below).sum::<usize>()
                }
                _ => 0,
            }
    }

    /// What the table of an object with `n` keys takes: places for as many as its index has room for, and the smallest one
    /// has it for three.
    pub fn table(n: usize) -> usize {
        if n == 0 {
            return 0;
        }
        let slots = match n {
            1..=3 => 4,
            4..=7 => 8,
            n => (n * 8 / 7 + 1).next_power_of_two(),
        };
        (slots * 7).div_ceil(8) * (std::mem::size_of::<J>() + 32) + slots * 9 + 32
    }

    /// What an item of an array or an object takes there, whatever it is, and the name of one of an object.
    pub const PLACE: usize = std::mem::size_of::<J>();
    pub const NAME: usize = 40;

    /// The memory the value takes beside its own place.
    pub fn below(&self) -> usize {
        match self {
            J::Arr(a) => 24 + a.iter().map(|v| Self::PLACE + v.below()).sum::<usize>(),
            J::Obj(o) => {
                let one = |(k, v): (&String, &J)| Self::PLACE + Self::NAME + k.len() + v.below();
                48 + o.iter().map(one).sum::<usize>()
            }
            J::Str(s) => s.len(),
            _ => 0,
        }
    }

    /// [`J::below`] of a value that holds no others.
    pub fn alone(&self) -> Option<usize> {
        (!matches!(self, J::Arr(_) | J::Obj(_))).then(|| self.below())
    }

    pub fn to_text(&self) -> String {
        let mut o = String::new();
        self.write(&mut o, &Fmt::default(), 0);
        o
    }

    pub fn write(&self, o: &mut impl Out, f: &Fmt, depth: usize) {
        match self {
            J::Null => o.push_str("null"),
            J::Bool(b) => o.push_str(if *b { "true" } else { "false" }),
            J::Int(i) => o.push_str(&i.to_string()),
            J::UInt(i) => o.push_str(&i.to_string()),
            J::Float(x) => o.push_str(&fmt_float(*x)),
            J::Str(s) => quote(o, s),
            J::Arr(a) => {
                o.push('[');
                for (i, v) in a.iter().enumerate() {
                    if i > 0 {
                        o.push(',');
                    }
                    f.line(o, depth + 1);
                    v.write(o, f, depth + 1);
                }
                if !a.is_empty() {
                    f.line(o, depth);
                }
                o.push(']');
            }
            J::Obj(m) => {
                o.push('{');
                for (i, (k, v)) in m.iter().enumerate() {
                    if i > 0 {
                        o.push(',');
                    }
                    f.line(o, depth + 1);
                    quote(o, k);
                    o.push(':');
                    o.push_str(&f.space);
                    v.write(o, f, depth + 1);
                }
                if !m.is_empty() {
                    f.line(o, depth);
                }
                o.push('}');
            }
        }
    }
}

/// Where a text of JSON goes.
pub trait Out {
    fn push(&mut self, c: char);
    fn push_str(&mut self, s: &str);
}

impl Out for String {
    fn push(&mut self, c: char) {
        String::push(self, c);
    }
    fn push_str(&mut self, s: &str) {
        String::push_str(self, s);
    }
}

/// The length of a text.
struct Count(usize);

impl Out for Count {
    fn push(&mut self, c: char) {
        self.0 += c.len_utf8();
    }
    fn push_str(&mut self, s: &str) {
        self.0 += s.len();
    }
}

/// A text that is written as it is made; the first error ends it.
struct Through<'a>(&'a mut dyn std::io::Write, std::io::Result<()>);

impl Out for Through<'_> {
    fn push(&mut self, c: char) {
        self.push_str(c.encode_utf8(&mut [0; 4]));
    }
    fn push_str(&mut self, s: &str) {
        if self.1.is_ok() {
            self.1 = self.0.write_all(s.as_bytes());
        }
    }
}

impl J {
    /// The length of [`J::to_text`].
    pub fn text_len(&self) -> usize {
        let mut n = Count(0);
        self.write(&mut n, &Fmt::default(), 0);
        n.0
    }

    /// Writes [`J::to_text`] without holding it.
    pub fn text_to(&self, w: &mut dyn std::io::Write) -> std::io::Result<()> {
        let mut t = Through(w, Ok(()));
        self.write(&mut t, &Fmt::default(), 0);
        t.1
    }
}

/// `JSON.GET` formatting: INDENT, NEWLINE, SPACE.
#[derive(Default)]
pub struct Fmt {
    pub indent: String,
    pub newline: String,
    pub space: String,
}

impl Fmt {
    /// The bytes this formatting adds to `v`.
    pub fn adds(&self, v: &J, depth: usize) -> usize {
        if self.newline.is_empty() && self.indent.is_empty() && self.space.is_empty() {
            return 0;
        }
        let line = |d: usize| self.newline.len() + d * self.indent.len();
        let all = |n: usize, kids: usize| {
            if n == 0 {
                0
            } else {
                n * line(depth + 1) + line(depth) + kids
            }
        };
        match v {
            J::Arr(a) => all(a.len(), a.iter().map(|x| self.adds(x, depth + 1)).sum()),
            J::Obj(o) => all(
                o.len(),
                o.values().map(|x| self.space.len() + self.adds(x, depth + 1)).sum(),
            ),
            _ => 0,
        }
    }

    fn line(&self, o: &mut impl Out, depth: usize) {
        o.push_str(&self.newline);
        for _ in 0..depth {
            o.push_str(&self.indent);
        }
    }
}

pub fn fmt_float(x: f64) -> String {
    let s = format!("{x:?}");
    // (the shortest form that reads back, as serde_json prints it: 3.0, 1e16, 1.5e-7)
    if let Some((m, e)) = s.split_once('e') {
        if e == "-5" {
            return format!("{x}");
        }
        let m = m.strip_suffix(".0").unwrap_or(m);
        return format!("{m}e{e}");
    }
    s
}

fn quote(o: &mut impl Out, s: &str) {
    o.push('"');
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            '\u{8}' => o.push_str("\\b"),
            '\u{c}' => o.push_str("\\f"),
            c if (c as u32) < 0x20 => o.push_str(&format!("\\u{:04x}", c as u32)),
            c => o.push(c),
        }
    }
    o.push('"');
}

/// Parses a JSON text; the error is in the words of serde_json, which RedisJSON shows.
pub fn parse(t: &[u8]) -> Result<J, String> {
    let s = std::str::from_utf8(t).map_err(|_| "invalid UTF-8".to_string())?;
    let mut p = P {
        s: s.as_bytes(),
        i: 0,
        depth: 0,
    };
    if s.is_empty() {
        return Err("EOF while parsing a value at line 1 column 0".into());
    }
    p.ws();
    let v = p.value()?;
    // (RedisJSON reads one value and ignores what follows it)
    Ok(v)
}

struct P<'a> {
    s: &'a [u8],
    i: usize,
    depth: usize,
}

impl P<'_> {
    fn err(&self, what: &str) -> String {
        let before = &self.s[..self.i.min(self.s.len())];
        let line = before.iter().filter(|&&c| c == b'\n').count() + 1;
        let col = before.iter().rev().take_while(|&&c| c != b'\n').count() + 1;
        format!("{what} at line {line} column {col}")
    }

    /// An error at the end of the text: serde_json gives the column of the last character.
    fn eof(&self, what: &str) -> String {
        let line = self.s.iter().filter(|&&c| c == b'\n').count() + 1;
        let col = self.s.iter().rev().take_while(|&&c| c != b'\n').count();
        format!("{what} at line {line} column {col}")
    }

    fn ident(&mut self, w: &str, v: J) -> Result<J, String> {
        for &c in w.as_bytes() {
            match self.s.get(self.i) {
                None => return Err(self.eof("EOF while parsing a value")),
                Some(&x) if x == c => self.i += 1,
                Some(_) => return Err(self.err("expected ident")),
            }
        }
        Ok(v)
    }

    fn ws(&mut self) {
        while self.i < self.s.len() && matches!(self.s[self.i], b' ' | b'\t' | b'\n' | b'\r') {
            self.i += 1;
        }
    }

    fn eat(&mut self, w: &str) -> bool {
        if self.s[self.i..].starts_with(w.as_bytes()) {
            self.i += w.len();
            true
        } else {
            false
        }
    }

    fn value(&mut self) -> Result<J, String> {
        let Some(&c) = self.s.get(self.i) else {
            return Err(self.eof("EOF while parsing a value"));
        };
        match c {
            b'n' => self.ident("null", J::Null),
            b't' => self.ident("true", J::Bool(true)),
            b'f' => self.ident("false", J::Bool(false)),
            b'"' => Ok(J::Str(self.string()?)),
            b'-' | b'0'..=b'9' => self.number(),
            b'[' => {
                self.nest()?;
                self.i += 1;
                let mut a = Vec::new();
                self.ws();
                if self.eat("]") {
                    self.depth -= 1;
                    return Ok(J::Arr(a));
                }
                loop {
                    self.ws();
                    if !a.is_empty() && self.s.get(self.i) == Some(&b']') {
                        return Err(self.err("trailing comma"));
                    }
                    a.push(self.value()?);
                    self.ws();
                    if self.eat(",") {
                        continue;
                    }
                    if self.eat("]") {
                        break;
                    }
                    if self.i >= self.s.len() {
                        return Err(self.eof("EOF while parsing a list"));
                    }
                    return Err(self.err("expected `,` or `]`"));
                }
                self.depth -= 1;
                Ok(J::Arr(a))
            }
            b'{' => {
                self.nest()?;
                self.i += 1;
                let mut m = IndexMap::new();
                self.ws();
                if self.eat("}") {
                    self.depth -= 1;
                    return Ok(J::Obj(m));
                }
                loop {
                    self.ws();
                    if self.i >= self.s.len() {
                        return Err(self.eof("EOF while parsing an object"));
                    }
                    if !m.is_empty() && self.s.get(self.i) == Some(&b'}') {
                        return Err(self.err("trailing comma"));
                    }
                    if self.s.get(self.i) != Some(&b'"') {
                        return Err(self.err("key must be a string"));
                    }
                    let k = self.string()?;
                    self.ws();
                    if !self.eat(":") {
                        if self.i >= self.s.len() {
                            return Err(self.eof("EOF while parsing an object"));
                        }
                        return Err(self.err("expected `:`"));
                    }
                    self.ws();
                    let v = self.value()?;
                    m.insert(k, v);
                    self.ws();
                    if self.eat(",") {
                        continue;
                    }
                    if self.eat("}") {
                        break;
                    }
                    if self.i >= self.s.len() {
                        return Err(self.eof("EOF while parsing an object"));
                    }
                    return Err(self.err("expected `,` or `}`"));
                }
                self.depth -= 1;
                Ok(J::Obj(m))
            }
            _ => Err(self.err("expected value")),
        }
    }

    fn nest(&mut self) -> Result<(), String> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(self.err("recursion limit exceeded"));
        }
        Ok(())
    }

    fn number(&mut self) -> Result<J, String> {
        let st = self.i;
        if self.s[self.i] == b'-' {
            self.i += 1;
        }
        let digits = |p: &mut Self| {
            let a = p.i;
            while p.i < p.s.len() && p.s[p.i].is_ascii_digit() {
                p.i += 1;
            }
            p.i - a
        };
        let int_start = self.i;
        if self.s.get(int_start) == Some(&b'0') && self.s.get(int_start + 1).is_some_and(|c| c.is_ascii_digit()) {
            self.i = int_start + 1;
            return Err(self.err("invalid number"));
        }
        if digits(self) == 0 {
            if self.i >= self.s.len() {
                return Err(self.eof("EOF while parsing a value"));
            }
            return Err(self.err("invalid number"));
        }
        let mut float = false;
        if self.s.get(self.i) == Some(&b'.') {
            self.i += 1;
            float = true;
            if digits(self) == 0 {
                if self.i >= self.s.len() {
                    return Err(self.eof("EOF while parsing a value"));
                }
                return Err(self.err("invalid number"));
            }
        }
        if matches!(self.s.get(self.i), Some(b'e' | b'E')) {
            self.i += 1;
            float = true;
            if matches!(self.s.get(self.i), Some(b'+' | b'-')) {
                self.i += 1;
            }
            if digits(self) == 0 {
                return Err(self.err("invalid number"));
            }
        }
        let t = std::str::from_utf8(&self.s[st..self.i]).unwrap_or("0");
        // (an integer has no zero below zero)
        if !float && t != "-0" {
            if let Ok(i) = t.parse::<i64>() {
                return Ok(J::Int(i));
            }
            if let Ok(i) = t.parse::<u64>() {
                return Ok(J::UInt(i));
            }
        }
        match t.parse::<f64>() {
            Ok(f) if f.is_finite() => Ok(J::Float(f)),
            _ => Err(self.err("number out of range")),
        }
    }

    fn string(&mut self) -> Result<String, String> {
        self.i += 1;
        let mut o: Vec<u8> = Vec::new();
        loop {
            let Some(&c) = self.s.get(self.i) else {
                return Err(self.eof("EOF while parsing a string"));
            };
            self.i += 1;
            match c {
                b'"' => break,
                b'\\' => {
                    let Some(&e) = self.s.get(self.i) else {
                        return Err(self.err("EOF while parsing a string"));
                    };
                    self.i += 1;
                    match e {
                        b'"' => o.push(b'"'),
                        b'\\' => o.push(b'\\'),
                        b'/' => o.push(b'/'),
                        b'b' => o.push(8),
                        b'f' => o.push(12),
                        b'n' => o.push(b'\n'),
                        b'r' => o.push(b'\r'),
                        b't' => o.push(b'\t'),
                        b'u' => {
                            let mut cp = self.hex4()?;
                            if (0xD800..0xDC00).contains(&cp) {
                                if !self.eat("\\u") {
                                    return Err(self.err("unexpected end of hex escape"));
                                }
                                let lo = self.hex4()?;
                                if !(0xDC00..0xE000).contains(&lo) {
                                    return Err(self.err("lone leading surrogate in hex escape"));
                                }
                                cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                            }
                            let ch = char::from_u32(cp).ok_or_else(|| self.err("invalid unicode code point"))?;
                            let mut b = [0u8; 4];
                            o.extend_from_slice(ch.encode_utf8(&mut b).as_bytes());
                        }
                        _ => return Err(self.err("invalid escape")),
                    }
                }
                c if c < 0x20 => {
                    return Err(self.err("control character (\\u0000-\\u001F) found while parsing a string"))
                }
                c => o.push(c),
            }
        }
        // (it stays as long as the document, and counts by its length: without the room to grow, as much again)
        o.shrink_to_fit();
        String::from_utf8(o).map_err(|_| self.err("invalid unicode"))
    }

    fn hex4(&mut self) -> Result<u32, String> {
        let h = self
            .s
            .get(self.i..self.i + 4)
            .ok_or_else(|| self.err("EOF while parsing a string"))?;
        let v = std::str::from_utf8(h)
            .ok()
            .filter(|h| h.bytes().all(|b| b.is_ascii_hexdigit()))
            .and_then(|h| u32::from_str_radix(h, 16).ok())
            .ok_or_else(|| self.err("invalid escape"))?;
        self.i += 4;
        Ok(v)
    }
}

// ---- paths ----

/// A step from a value to one of its children.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Step {
    Key(String),
    Idx(usize),
}

#[derive(Clone, Debug)]
enum Sel {
    Name(String),
    Index(i64),
    Wild,
    Slice(Option<i64>, Option<i64>, i64),
    Names(Vec<String>),
    Indices(Vec<i64>),
    Filter(Box<Expr>),
}

#[derive(Clone, Debug)]
enum Seg {
    Child(Sel),
    Desc(Sel),
}

#[derive(Clone, Debug)]
enum Expr {
    Or(Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Cmp(Operand, &'static str, Operand),
    Exists(Operand),
}

#[derive(Clone, Debug)]
enum Operand {
    Rel(Vec<Seg>),
    Abs(Vec<Seg>),
    Lit(J),
}

/// A compiled path: JSONPath (`$...`) or the legacy syntax, which gives one value.
#[derive(Clone, Debug)]
pub struct Path {
    segs: Vec<Seg>,
    pub legacy: bool,
    /// The path as `$...`, and as given.
    pub text: String,
    pub orig: String,
}

impl Path {
    pub fn parse(t: &[u8]) -> Result<Path, String> {
        let s = String::from_utf8_lossy(t).to_string();
        let (legacy, body) = if let Some(rest) = s.strip_prefix('$') {
            (false, rest.to_string())
        } else if s == "." {
            (true, String::new())
        } else if s.starts_with('.') || s.starts_with('[') {
            (true, s.clone())
        } else {
            (true, format!(".{s}"))
        };
        let mut q = Q {
            s: body.as_bytes(),
            i: 0,
            depth: 0,
            terms: 0,
        };
        let segs = q.segs(false)?;
        if q.i < q.s.len() {
            return Err(format!("Error occurred on position {}", q.i + 1));
        }
        let text = if legacy { format!("${body}") } else { s.clone() };
        Ok(Path {
            segs,
            legacy,
            text,
            orig: s,
        })
    }

    pub fn root() -> Path {
        Path {
            segs: Vec::new(),
            legacy: true,
            text: "$".into(),
            orig: ".".into(),
        }
    }

    pub fn is_root(&self) -> bool {
        self.segs.is_empty()
    }

    /// The paths of the values it selects, in document order. None of them when that takes more work or memory than a
    /// command may use: see [`too_many`].
    pub fn find(&self, root: &J) -> Vec<Vec<Step>> {
        let mut out = Vec::new();
        FOUND.set(0);
        let max = if self.legacy { 1 } else { usize::MAX };
        walk(root, root, &self.segs, &mut Vec::new(), &mut out, max);
        if LEFT.get() == 0 {
            TOO_MANY.set(true);
            return Vec::new();
        }
        out
    }

    /// The parent path and the name of a key it would add (when the last step names one key).
    pub fn parent_and_key(&self) -> Option<(Path, String)> {
        match self.segs.last()? {
            Seg::Child(Sel::Name(n)) => Some((
                Path {
                    segs: self.segs[..self.segs.len() - 1].to_vec(),
                    legacy: self.legacy,
                    text: String::new(),
                    orig: String::new(),
                },
                n.clone(),
            )),
            _ => None,
        }
    }
}

pub fn at<'a>(root: &'a J, p: &[Step]) -> Option<&'a J> {
    let mut v = root;
    for s in p {
        v = match (s, v) {
            (Step::Key(k), J::Obj(m)) => m.get(k)?,
            (Step::Idx(i), J::Arr(a)) => a.get(*i)?,
            _ => return None,
        };
    }
    Some(v)
}

pub fn at_mut<'a>(root: &'a mut J, p: &[Step]) -> Option<&'a mut J> {
    let mut v = root;
    for s in p {
        v = match (s, v) {
            (Step::Key(k), J::Obj(m)) => m.get_mut(k)?,
            (Step::Idx(i), J::Arr(a)) => a.get_mut(*i)?,
            _ => return None,
        };
    }
    Some(v)
}

/// The work the paths of one command may take together: values looked at, and four for each step of the paths they give.
const WORK: usize = 1 << 26;

thread_local! {
    static LEFT: std::cell::Cell<usize> = const { std::cell::Cell::new(WORK) };
    /// bytes of the paths found so far
    static FOUND: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// how deep [`walk`] is in itself
    static LEVELS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TOO_MANY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// See [`limit_paths`].
    static MOST: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
}

/// How many bytes of paths one path of this thread may give from now on: what fits the memory of the server, and without
/// a limit where a command is run that another server or this one, before it was started again, has answered.
pub fn limit_paths(most: usize) {
    MOST.set(most);
    LEFT.set(if most == usize::MAX { usize::MAX } else { WORK });
}

/// The work begins anew: for a document that is indexed.
pub fn work_anew() {
    LEFT.set(WORK);
}

/// Whether the command has done all the work it may.
pub fn spent() -> bool {
    LEFT.get() == 0
}

/// Whether what a path of this command selected was too much: it is not all there.
pub fn over() -> bool {
    TOO_MANY.get() || spent()
}

/// Work of `n` steps beside that of the paths.
pub fn takes(n: usize) {
    work(n);
}

/// A value that the command goes through once more, or moves: a path may select it a hundred thousand times.
pub fn again(v: &J) {
    let size = match v {
        J::Str(s) => s.len() / 64,
        _ => 0,
    };
    if work(1 + size) {
        match v {
            J::Arr(a) => a.iter().take_while(|_| !spent()).for_each(again),
            J::Obj(m) => m.values().take_while(|_| !spent()).for_each(again),
            _ => {}
        }
    }
}

/// Whether a path of this thread selected too much since the last call (`$..*..*..*`).
pub fn too_many() -> bool {
    TOO_MANY.replace(false) || spent()
}

pub fn too_many_error() -> crate::resp::Reply {
    crate::resp::Reply::err("ERR the path selects too many values")
}

/// The work goes on: false once there was too much of it.
fn work(n: usize) -> bool {
    let l = LEFT.get().saturating_sub(n);
    LEFT.set(l);
    l > 0
}

fn key_len(s: &Step) -> usize {
    match s {
        Step::Key(k) => k.len(),
        Step::Idx(_) => 0,
    }
}

/// `a == b`, its work counted; false once there was too much of it.
fn same(a: &J, b: &J) -> bool {
    let size = match (a, b) {
        (J::Str(x), J::Str(y)) if x.len() == y.len() => x.len() / 64,
        _ => 0,
    };
    if !work(1 + size) {
        return false;
    }
    match (a, b) {
        (J::Arr(x), J::Arr(y)) => x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same(p, q)),
        (J::Obj(x), J::Obj(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, p)| work(k.len() / 16) && y.get(k).is_some_and(|q| same(p, q)))
        }
        _ => a == b,
    }
}

/// The most levels of [`walk`] in one another. A filter in a path walks from the value it is at or from the root again,
/// and has filters of its own: the levels of all of them are on the stack at once.
const MAX_LEVELS: usize = 512;

/// Stops at `max` paths.
fn walk(root: &J, v: &J, segs: &[Seg], cur: &mut Vec<Step>, out: &mut Vec<Vec<Step>>, max: usize) {
    struct Level;
    impl Drop for Level {
        fn drop(&mut self) {
            LEVELS.set(LEVELS.get() - 1);
        }
    }
    LEVELS.set(LEVELS.get() + 1);
    let _level = Level;
    if LEVELS.get() > MAX_LEVELS {
        // (as after too much work: the path is refused)
        LEFT.set(0);
        return;
    }
    let Some((seg, rest)) = segs.split_first() else {
        // (the names in it are copied too)
        let names: usize = cur.iter().map(key_len).sum();
        // (a list of them grows by being copied into one twice as large)
        FOUND.set(FOUND.get() + 48 + cur.len() * std::mem::size_of::<Step>() + names);
        if FOUND.get() > MOST.get() {
            LEFT.set(0);
            return;
        }
        if work(4 * (cur.len() + 1) + names / 4) {
            out.push(cur.clone());
        }
        return;
    };
    match seg {
        Seg::Child(sel) => children(root, v, sel, rest, cur, out, max),
        // (the value itself and every value under it, in pre-order)
        Seg::Desc(sel) => {
            children(root, v, sel, rest, cur, out, max);
            // (each value under it is looked at, also those that have nothing under them)
            let below = match v {
                J::Arr(a) => a.len(),
                J::Obj(m) => m.len(),
                _ => 0,
            };
            if !work(below) {
                return;
            }
            // (`false`: enough)
            let mut under = |st: &dyn Fn() -> Step, c: &J| {
                if matches!(c, J::Arr(_) | J::Obj(_)) {
                    let st = st();
                    if !work(key_len(&st) / 4) {
                        return false;
                    }
                    cur.push(st);
                    walk(root, c, segs, cur, out, max);
                    cur.pop();
                }
                out.len() < max && LEFT.get() > 0
            };
            match v {
                J::Arr(a) => a.iter().enumerate().all(|(i, c)| under(&|| Step::Idx(i), c)),
                J::Obj(m) => m.iter().all(|(k, c)| under(&|| Step::Key(k.clone()), c)),
                _ => true,
            };
        }
    }
}

fn children(root: &J, v: &J, sel: &Sel, rest: &[Seg], cur: &mut Vec<Step>, out: &mut Vec<Vec<Step>>, max: usize) {
    if !work(1) {
        return;
    }
    // (what a list of names or places looks up, whether it is there or not)
    let tried = match sel {
        Sel::Name(n) => n.len() / 16,
        Sel::Names(ns) => ns.iter().map(|n| 1 + n.len() / 4).sum(),
        Sel::Indices(is) => is.len(),
        _ => 0,
    };
    if !work(tried) {
        return;
    }
    let sts = select(root, v, sel);
    if !work(sts.len() + sts.iter().map(key_len).sum::<usize>() / 4) {
        return;
    }
    for st in sts {
        let Some(child) = at(v, std::slice::from_ref(&st)) else {
            continue;
        };
        cur.push(st);
        walk(root, child, rest, cur, out, max);
        cur.pop();
        if out.len() >= max || LEFT.get() == 0 {
            return;
        }
    }
}

fn norm(i: i64, len: usize) -> Option<usize> {
    let j = if i < 0 { len as i64 + i } else { i };
    (0..len as i64).contains(&j).then_some(j as usize)
}

fn select(root: &J, v: &J, sel: &Sel) -> Vec<Step> {
    match (sel, v) {
        (Sel::Name(n), J::Obj(m)) if m.contains_key(n) => vec![Step::Key(n.clone())],
        (Sel::Names(ns), J::Obj(m)) => ns
            .iter()
            .filter(|n| m.contains_key(*n))
            .map(|n| Step::Key(n.clone()))
            .collect(),
        (Sel::Index(i), J::Arr(a)) => norm(*i, a.len()).map(Step::Idx).into_iter().collect(),
        (Sel::Indices(is), J::Arr(a)) => is.iter().filter_map(|i| norm(*i, a.len())).map(Step::Idx).collect(),
        (Sel::Wild, J::Arr(a)) => (0..a.len()).map(Step::Idx).collect(),
        (Sel::Wild, J::Obj(m)) => m.keys().map(|k| Step::Key(k.clone())).collect(),
        (Sel::Slice(s, e, st), J::Arr(a)) => {
            let len = a.len() as i64;
            let fix = |x: i64| if x < 0 { (len + x).max(0) } else { x.min(len) };
            let (s, e) = (fix(s.unwrap_or(0)), fix(e.unwrap_or(len)));
            let step = (*st).max(1);
            (s..e).step_by(step as usize).map(|i| Step::Idx(i as usize)).collect()
        }
        (Sel::Filter(f), J::Arr(a)) => (0..a.len()).filter(|&i| eval(root, &a[i], f)).map(Step::Idx).collect(),
        (Sel::Filter(f), J::Obj(m)) => m
            .iter()
            .filter(|(_, x)| eval(root, x, f))
            .map(|(k, _)| Step::Key(k.clone()))
            .collect(),
        _ => Vec::new(),
    }
}

fn operand<'a>(root: &'a J, cur: &'a J, o: &'a Operand) -> Option<std::borrow::Cow<'a, J>> {
    match o {
        Operand::Lit(j) => Some(std::borrow::Cow::Borrowed(j)),
        Operand::Rel(segs) | Operand::Abs(segs) => {
            let base = if matches!(o, Operand::Rel(_)) { cur } else { root };
            let mut out = Vec::new();
            // (this path goes at once, and there is one for each value the filter looks at)
            let found = FOUND.get();
            walk(root, base, segs, &mut Vec::new(), &mut out, 1);
            FOUND.set(found);
            let p = out.into_iter().next()?;
            at(base, &p).map(std::borrow::Cow::Borrowed)
        }
    }
}

fn eval(root: &J, cur: &J, e: &Expr) -> bool {
    if !work(1) {
        return false;
    }
    match e {
        Expr::Or(a, b) => eval(root, cur, a) || eval(root, cur, b),
        Expr::And(a, b) => eval(root, cur, a) && eval(root, cur, b),
        Expr::Exists(o) => operand(root, cur, o).is_some(),
        Expr::Cmp(a, op, b) => {
            let (Some(x), Some(y)) = (operand(root, cur, a), operand(root, cur, b)) else {
                return *op == "!=";
            };
            let whole = |j: &J| match j {
                J::Int(i) => Some(i128::from(*i)),
                J::UInt(u) => Some(i128::from(*u)),
                _ => None,
            };
            let ord = match (x.num(), y.num()) {
                // (as doubles two large ones may be equal that are not)
                (Some(_), Some(_)) if whole(&x).is_some() && whole(&y).is_some() => whole(&x).partial_cmp(&whole(&y)),
                (Some(p), Some(q)) => p.partial_cmp(&q),
                _ => match (&*x, &*y) {
                    (J::Str(p), J::Str(q)) => work(1 + p.len().min(q.len()) / 64).then(|| p.cmp(q)),
                    (p, q) if same(p, q) => Some(std::cmp::Ordering::Equal),
                    _ => None,
                },
            };
            use std::cmp::Ordering::*;
            match *op {
                "==" => ord == Some(Equal),
                "!=" => ord != Some(Equal),
                "<" => ord == Some(Less),
                "<=" => matches!(ord, Some(Less | Equal)),
                ">" => ord == Some(Greater),
                ">=" => matches!(ord, Some(Greater | Equal)),
                _ => false,
            }
        }
    }
}

struct Q<'a> {
    s: &'a [u8],
    i: usize,
    /// parentheses and filters around this place, and the terms of all filters: reading, evaluating and dropping an
    /// expression recurse
    depth: usize,
    terms: usize,
}

const MAX_FILTER_DEPTH: usize = 64;
const MAX_FILTER_TERMS: usize = 1024;

impl Q<'_> {
    fn bad(&self) -> String {
        format!("Error occurred on position {}", self.i + 1)
    }

    fn peek(&self) -> Option<u8> {
        self.s.get(self.i).copied()
    }

    fn ws(&mut self) {
        while self.peek() == Some(b' ') {
            self.i += 1;
        }
    }

    fn eat(&mut self, w: &str) -> bool {
        if self.s[self.i..].starts_with(w.as_bytes()) {
            self.i += w.len();
            true
        } else {
            false
        }
    }

    /// Segments up to the end, or (inside a filter) up to what is not a path.
    fn segs(&mut self, inner: bool) -> Result<Vec<Seg>, String> {
        let mut v = Vec::new();
        loop {
            match self.peek() {
                Some(b'.') if self.s.get(self.i + 1) == Some(&b'.') => {
                    self.i += 2;
                    if self.peek() == Some(b'[') {
                        let sel = self.bracket()?;
                        v.push(Seg::Desc(sel));
                    } else {
                        let sel = self.dot_name(inner)?;
                        v.push(Seg::Desc(sel));
                    }
                }
                Some(b'.') => {
                    self.i += 1;
                    let sel = self.dot_name(inner)?;
                    v.push(Seg::Child(sel));
                }
                Some(b'[') => {
                    let sel = self.bracket()?;
                    v.push(Seg::Child(sel));
                }
                _ => return Ok(v),
            }
        }
    }

    fn dot_name(&mut self, inner: bool) -> Result<Sel, String> {
        if self.eat("*") {
            return Ok(Sel::Wild);
        }
        let st = self.i;
        while let Some(c) = self.peek() {
            let stop = c == b'.' || c == b'[' || (inner && (c == b' ' || c == b')' || b"=!<>&|".contains(&c)));
            if stop {
                break;
            }
            self.i += 1;
        }
        if self.i == st {
            return Err(self.bad());
        }
        Ok(Sel::Name(String::from_utf8_lossy(&self.s[st..self.i]).to_string()))
    }

    fn int(&mut self) -> Option<i64> {
        let st = self.i;
        if self.peek() == Some(b'-') {
            self.i += 1;
        }
        while self.peek().is_some_and(|c| c.is_ascii_digit()) {
            self.i += 1;
        }
        let r = std::str::from_utf8(&self.s[st..self.i]).ok()?.parse().ok();
        if r.is_none() {
            self.i = st;
        }
        r
    }

    fn quoted(&mut self) -> Result<String, String> {
        let q = self
            .peek()
            .filter(|q| crate::num::of_record() || matches!(q, b'\'' | b'"'));
        let q = q.ok_or_else(|| self.bad())?;
        self.i += 1;
        let mut o = Vec::new();
        loop {
            let c = self.peek().ok_or_else(|| self.bad())?;
            self.i += 1;
            if c == q {
                break;
            }
            if c == b'\\' {
                let e = self.peek().ok_or_else(|| self.bad())?;
                self.i += 1;
                o.push(e);
                continue;
            }
            o.push(c);
        }
        Ok(String::from_utf8_lossy(&o).to_string())
    }

    fn bracket(&mut self) -> Result<Sel, String> {
        self.i += 1;
        self.ws();
        let sel = match self.peek() {
            Some(b'*') => {
                self.i += 1;
                Sel::Wild
            }
            Some(b'\'' | b'"') => {
                let mut ns = vec![self.quoted()?];
                self.ws();
                while self.eat(",") {
                    self.ws();
                    ns.push(self.quoted()?);
                    self.ws();
                }
                if ns.len() == 1 {
                    Sel::Name(ns.pop().unwrap_or_default())
                } else {
                    Sel::Names(ns)
                }
            }
            Some(b'?') => {
                self.i += 1;
                self.ws();
                if !self.eat("(") {
                    return Err(self.bad());
                }
                let e = self.or()?;
                self.ws();
                if !self.eat(")") {
                    return Err(self.bad());
                }
                Sel::Filter(Box::new(e))
            }
            _ => {
                let a = self.int();
                self.ws();
                if self.eat(":") {
                    self.ws();
                    let b = self.int();
                    self.ws();
                    let step = if self.eat(":") {
                        self.ws();
                        let step = self.int().unwrap_or(1);
                        // (RedisJSON has steps forward only)
                        (step > 0 || crate::num::of_record())
                            .then_some(step)
                            .ok_or_else(|| self.bad())?
                    } else {
                        1
                    };
                    Sel::Slice(a, b, step)
                } else {
                    let a = a.ok_or_else(|| self.bad())?;
                    let mut is = vec![a];
                    while self.eat(",") {
                        self.ws();
                        is.push(self.int().ok_or_else(|| self.bad())?);
                        self.ws();
                    }
                    if is.len() == 1 {
                        Sel::Index(a)
                    } else {
                        Sel::Indices(is)
                    }
                }
            }
        };
        self.ws();
        if !self.eat("]") {
            return Err(self.bad());
        }
        Ok(sel)
    }

    fn or(&mut self) -> Result<Expr, String> {
        self.depth += 1;
        if self.depth > MAX_FILTER_DEPTH {
            return Err(self.bad());
        }
        let mut a = self.and()?;
        loop {
            self.ws();
            if self.eat("||") {
                let b = self.and()?;
                a = Expr::Or(Box::new(a), Box::new(b));
            } else {
                self.depth -= 1;
                return Ok(a);
            }
        }
    }

    fn and(&mut self) -> Result<Expr, String> {
        let mut a = self.unary()?;
        loop {
            self.ws();
            if self.eat("&&") {
                let b = self.unary()?;
                a = Expr::And(Box::new(a), Box::new(b));
            } else {
                return Ok(a);
            }
        }
    }

    fn unary(&mut self) -> Result<Expr, String> {
        self.terms += 1;
        if self.terms > MAX_FILTER_TERMS {
            return Err(self.bad());
        }
        self.ws();
        if self.eat("(") {
            let e = self.or()?;
            self.ws();
            if !self.eat(")") {
                return Err(self.bad());
            }
            return Ok(e);
        }
        let a = self.operand()?;
        self.ws();
        for op in ["==", "!=", "<=", ">=", "<", ">"] {
            if self.eat(op) {
                self.ws();
                let b = self.operand()?;
                return Ok(Expr::Cmp(a, op, b));
            }
        }
        Ok(Expr::Exists(a))
    }

    fn operand(&mut self) -> Result<Operand, String> {
        self.ws();
        match self.peek() {
            Some(b'@') => {
                self.i += 1;
                Ok(Operand::Rel(self.segs(true)?))
            }
            Some(b'$') => {
                self.i += 1;
                Ok(Operand::Abs(self.segs(true)?))
            }
            Some(b'\'' | b'"') => Ok(Operand::Lit(J::Str(self.quoted()?))),
            _ => {
                let st = self.i;
                while self
                    .peek()
                    .is_some_and(|c| c.is_ascii_alphanumeric() || b"+-.".contains(&c))
                {
                    self.i += 1;
                }
                // (`parse` ignores what follows a value; what follows one in a list is an error)
                let whole = parse(&[&b"["[..], &self.s[st..self.i], b"]"].concat());
                if whole.is_err() && !crate::num::of_record() {
                    return Err(self.bad());
                }
                parse(&self.s[st..self.i]).map(Operand::Lit).map_err(|_| self.bad())
            }
        }
    }
}

/// RFC 7396 merge patch (`JSON.MERGE`); by how much [`J::below`] of the target changed.
pub fn merge(target: &mut J, patch: &J) -> isize {
    match patch {
        J::Obj(p) => {
            let mut by = 0;
            if !matches!(target, J::Obj(_)) {
                by = 48 - target.below() as isize;
                *target = J::Obj(IndexMap::new());
            }
            if let J::Obj(t) = target {
                for (k, v) in p {
                    let place = (J::PLACE + J::NAME + k.len()) as isize;
                    if *v == J::Null {
                        if let Some(old) = t.swap_remove(k) {
                            by -= place + old.below() as isize;
                        }
                    } else {
                        let e = t.entry(k.clone());
                        if matches!(e, indexmap::map::Entry::Vacant(_)) {
                            by += place;
                        }
                        by += merge(e.or_insert(J::Null), v);
                    }
                }
            }
            by
        }
        _ => {
            let old = target.below() as isize;
            *target = patch.clone();
            target.below() as isize - old
        }
    }
}

/// A document and what it takes ([`J::below`]): whoever changes it says by how much, so that a write into a large one does
/// not walk all of it.
#[derive(Clone, Debug)]
pub struct Doc {
    root: J,
    bytes: usize,
}

impl std::ops::Deref for Doc {
    type Target = J;
    fn deref(&self) -> &J {
        &self.root
    }
}

impl Doc {
    pub fn new(root: J) -> Doc {
        let bytes = root.below();
        Doc { root, bytes }
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Runs a change of the document, which tells by how much [`J::below`] of it changed.
    pub fn change<T>(&mut self, f: impl FnOnce(&mut J) -> (T, isize)) -> T {
        let (r, by) = f(&mut self.root);
        self.bytes = self.bytes.saturating_add_signed(by);
        r
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a merge says of the size is what it is then.
    #[test]
    fn a_merge_tells_what_it_changed() {
        let mut d = Doc::new(p(r#"{"a":{"b":"text","c":[1,2,{"d":"e"}]},"n":1}"#));
        for patch in [
            r#"{"a":{"c":null,"x":{"y":[1,"22"]}}}"#,
            r#"{"n":{"deep":{"er":"v"}}}"#,
            r#"{"none":null,"n":"text"}"#,
            r#"[1,2,"three"]"#,
            r#"{"k":{"l":null}}"#,
        ] {
            let patch = p(patch);
            d.change(|v| ((), merge(v, &patch)));
            assert_eq!(d.bytes(), d.below(), "{}", d.to_text());
        }
    }

    fn p(s: &str) -> J {
        parse(s.as_bytes()).unwrap()
    }

    /// What an earlier version took for a path is refused now, but a record of its journal is still read.
    #[test]
    fn paths_of_old_records_are_read() {
        for path in ["$.a[0:2:0]", "$.a[0:2:-1]", "$.a[?(@.x==1x)]", "$['a',xbx]"] {
            assert!(Path::parse(path.as_bytes()).is_err(), "{path}");
            crate::num::reads_records(true);
            let read = Path::parse(path.as_bytes()).is_ok();
            crate::num::reads_records(false);
            assert!(read, "{path}");
        }
    }

    #[test]
    fn round_trip() {
        let t = r#"{"b":1,"a":[1.5,2.0,"x\n",null,true],"c":{}}"#;
        assert_eq!(p(t).to_text(), t);
        assert_eq!(p("1e3").to_text(), "1000.0");
        assert_eq!(p("12345678901234567890").to_text(), "12345678901234567890");
    }

    /// A filter that compares long strings again and again ends once its work is done.
    #[test]
    fn comparisons_of_strings_are_work() {
        let long = "x".repeat(8 << 20);
        let d = p(&format!(r#"{{"x":[{{"a":"{long}","b":"{long}"}}]}}"#));
        let find = |n: usize| {
            work_anew();
            let terms = vec!["@.a==@.b"; n].join("&&");
            let found = Path::parse(format!("$.x[?({terms})]").as_bytes()).unwrap().find(&d);
            (found.len(), spent())
        };
        assert_eq!(find(2), (1, false));
        assert!(find(1020).1);
        work_anew();
    }

    #[test]
    fn paths() {
        let d = p(r#"{"a":{"b":[1,2,3]},"c":[{"b":4},{"b":5,"x":1}]}"#);
        let got = |s: &str| {
            let path = Path::parse(s.as_bytes()).unwrap();
            path.find(&d)
                .iter()
                .map(|q| at(&d, q).unwrap().to_text())
                .collect::<Vec<_>>()
        };
        assert_eq!(got("$..b"), vec!["[1,2,3]", "4", "5"]);
        assert_eq!(got("$.a.b[-1]"), vec!["3"]);
        assert_eq!(got("$.a.b[0:2]"), vec!["1", "2"]);
        assert_eq!(got("$.c[?(@.b>4)].x"), vec!["1"]);
        assert_eq!(got(".a.b"), vec!["[1,2,3]"]);
        assert_eq!(got("a.b[1]"), vec!["2"]);
        assert_eq!(got("$.c[*].b"), vec!["4", "5"]);
        assert_eq!(got("$['a']['b'][0]"), vec!["1"]);
    }
}
