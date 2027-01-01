//! The Redis protocol: commands in (multibulk and inline), replies out in RESP2 or RESP3.
use crate::num::fmt_f64;

/// A reply. One value serves both protocols: a map is a flat array in RESP2, a double a bulk string.
#[derive(Clone, Debug, PartialEq)]
pub enum Reply {
    Ok,
    Simple(String),
    /// The whole message with its code, e.g. `ERR syntax error`.
    Err(String),
    Int(i64),
    /// `#t` or `#f` in RESP3, 1 or 0 in RESP2.
    Bool(bool),
    Bulk(Vec<u8>),
    /// A missing value: `$-1` in RESP2.
    Nil,
    /// A missing array (`BLPOP` that timed out, `EXEC` aborted by `WATCH`): `*-1` in RESP2.
    NilArray,
    Array(Vec<Reply>),
    Map(Vec<(Reply, Reply)>),
    Set(Vec<Reply>),
    Double(f64),
    /// A double written as given (`GEOPOS`): `,` in RESP3, a bulk string in RESP2.
    DoubleText(String),
    /// An out-of-band message (pub/sub): `>` in RESP3, an array in RESP2.
    Push(Vec<Reply>),
    /// Text of `INFO` and the like: `=` (verbatim, `txt`) in RESP3, a bulk string in RESP2.
    Verbatim(String),
    /// Of a script: text with the three letters of its format, and a number of any length.
    VerbatimAs([u8; 3], Vec<u8>),
    BigNumber(Vec<u8>),
    /// One after another with nothing around them, as `SUBSCRIBE a b` answers.
    Several(Vec<Reply>),
}

impl Reply {
    /// Whether it takes less than `most` bytes to send; looks at no more of it than that.
    pub fn is_below(&self, most: usize) -> bool {
        fn all<'a>(mut i: impl Iterator<Item = &'a Reply>, left: &mut usize) -> bool {
            i.all(|r| one(r, left))
        }
        fn one(r: &Reply, left: &mut usize) -> bool {
            let own = 32
                + match r {
                    Reply::Simple(s) | Reply::Err(s) | Reply::DoubleText(s) | Reply::Verbatim(s) => s.len(),
                    Reply::Bulk(b) | Reply::VerbatimAs(_, b) | Reply::BigNumber(b) => b.len(),
                    _ => 0,
                };
            if own >= *left {
                return false;
            }
            *left -= own;
            match r {
                Reply::Array(a) | Reply::Set(a) | Reply::Push(a) | Reply::Several(a) => all(a.iter(), left),
                Reply::Map(m) => all(m.iter().flat_map(|(k, v)| [k, v]), left),
                _ => true,
            }
        }
        one(self, &mut { most })
    }

    /// About the bytes it takes in memory.
    pub fn mem(&self) -> usize {
        std::mem::size_of::<Reply>()
            + match self {
                Reply::Simple(s) | Reply::Err(s) | Reply::DoubleText(s) | Reply::Verbatim(s) => 16 + s.len(),
                Reply::Bulk(b) | Reply::VerbatimAs(_, b) | Reply::BigNumber(b) => 16 + b.len(),
                Reply::Array(v) | Reply::Set(v) | Reply::Push(v) | Reply::Several(v) => v.iter().map(Reply::mem).sum(),
                Reply::Map(m) => m.iter().map(|(k, v)| k.mem() + v.mem()).sum(),
                _ => 0,
            }
    }

    pub fn is_wrongtype(&self) -> bool {
        matches!(self, Reply::Err(e) if e.starts_with("WRONGTYPE"))
    }
    pub fn err(msg: impl Into<String>) -> Reply {
        Reply::Err(msg.into())
    }
    pub fn bulk(b: impl Into<Vec<u8>>) -> Reply {
        Reply::Bulk(b.into())
    }
    pub fn str(s: &str) -> Reply {
        Reply::Bulk(s.as_bytes().to_vec())
    }
    pub fn opt(b: Option<Vec<u8>>) -> Reply {
        b.map(Reply::Bulk).unwrap_or(Reply::Nil)
    }
    pub fn bulks<I: IntoIterator<Item = Vec<u8>>>(i: I) -> Reply {
        Reply::Array(i.into_iter().map(Reply::Bulk).collect())
    }
    pub fn is_err(&self) -> bool {
        matches!(self, Reply::Err(_))
    }
}

fn one_line(b: u8) -> u8 {
    match b {
        b'\r' | b'\n' => b' ',
        b => b,
    }
}

pub(crate) fn line(out: &mut Vec<u8>, c: u8, s: &[u8]) {
    out.push(c);
    out.extend_from_slice(s);
    out.extend_from_slice(b"\r\n");
}

pub(crate) fn bulk(out: &mut Vec<u8>, b: &[u8]) {
    line(out, b'$', b.len().to_string().as_bytes());
    out.extend_from_slice(b);
    out.extend_from_slice(b"\r\n");
}

fn verbatim(out: &mut Vec<u8>, format: &[u8; 3], b: &[u8], v3: bool) {
    if !v3 {
        return bulk(out, b);
    }
    line(out, b'=', (b.len() + 4).to_string().as_bytes());
    out.extend_from_slice(format);
    out.push(b':');
    out.extend_from_slice(b);
    out.extend_from_slice(b"\r\n");
}

/// Appends `r` to `out` in RESP3 (`v3`) or RESP2.
pub fn write(out: &mut Vec<u8>, r: &Reply, v3: bool) {
    match r {
        Reply::Ok => out.extend_from_slice(b"+OK\r\n"),
        // (nor here: a script chooses what it says)
        Reply::Simple(s) => {
            out.push(b'+');
            out.extend(s.bytes().map(one_line));
            out.extend_from_slice(b"\r\n");
        }
        Reply::Err(s) => {
            // (a line break would end the error early and desynchronize the client)
            out.push(b'-');
            out.extend(s.bytes().map(one_line));
            out.extend_from_slice(b"\r\n");
        }
        Reply::Int(i) => line(out, b':', i.to_string().as_bytes()),
        Reply::Bool(b) if v3 => line(out, b'#', if *b { b"t" } else { b"f" }),
        Reply::Bool(b) => line(out, b':', if *b { b"1" } else { b"0" }),
        Reply::Bulk(b) => bulk(out, b),
        Reply::Nil => out.extend_from_slice(if v3 { b"_\r\n" } else { b"$-1\r\n" }),
        Reply::NilArray => out.extend_from_slice(if v3 { b"_\r\n" } else { b"*-1\r\n" }),
        Reply::Array(a) => {
            line(out, b'*', a.len().to_string().as_bytes());
            for x in a {
                write(out, x, v3);
            }
        }
        Reply::Set(a) => {
            line(out, if v3 { b'~' } else { b'*' }, a.len().to_string().as_bytes());
            for x in a {
                write(out, x, v3);
            }
        }
        Reply::Several(a) => a.iter().for_each(|x| write(out, x, v3)),
        Reply::Push(a) => {
            line(out, if v3 { b'>' } else { b'*' }, a.len().to_string().as_bytes());
            for x in a {
                write(out, x, v3);
            }
        }
        Reply::Map(m) => {
            if v3 {
                line(out, b'%', m.len().to_string().as_bytes());
            } else {
                line(out, b'*', (m.len() * 2).to_string().as_bytes());
            }
            for (k, v) in m {
                write(out, k, v3);
                write(out, v, v3);
            }
        }
        Reply::Double(d) => {
            let s = fmt_f64(*d);
            if v3 {
                line(out, b',', s.as_bytes())
            } else {
                bulk(out, s.as_bytes())
            }
        }
        Reply::DoubleText(s) => {
            if v3 {
                line(out, b',', s.as_bytes())
            } else {
                bulk(out, s.as_bytes())
            }
        }
        Reply::Verbatim(s) => verbatim(out, b"txt", s.as_bytes(), v3),
        Reply::VerbatimAs(f, b) => verbatim(out, f, b, v3),
        Reply::BigNumber(b) if v3 => line(out, b'(', b),
        Reply::BigNumber(b) => bulk(out, b),
    }
}

/// Writes a long reply as it is made: `put` gets one piece after another, and the memory it takes is that of a piece,
/// whatever the reply. `false`: it could not be written.
pub fn write_long(r: &Reply, v3: bool, put: &mut dyn FnMut(&[u8]) -> bool) -> bool {
    const PIECE: usize = 64 << 10;
    // (what it is made of stays as long as it goes out)
    fn text(out: &mut Vec<u8>, s: &str, clean: bool, put: &mut dyn FnMut(&[u8]) -> bool) -> bool {
        let done = s.as_bytes().chunks(PIECE).all(|c| {
            match clean {
                true => out.extend(c.iter().map(|b| one_line(*b))),
                false => out.extend_from_slice(c),
            }
            let done = put(out);
            out.clear();
            done
        });
        out.extend_from_slice(b"\r\n");
        done
    }
    fn part(out: &mut Vec<u8>, r: &Reply, v3: bool, put: &mut dyn FnMut(&[u8]) -> bool) -> bool {
        let whole = match r {
            Reply::Err(s) if s.len() >= PIECE => {
                out.push(b'-');
                text(out, s, true, put)
            }
            Reply::Simple(s) if s.len() >= PIECE => {
                out.push(b'+');
                text(out, s, true, put)
            }
            Reply::Verbatim(s) if s.len() >= PIECE => {
                if v3 {
                    line(out, b'=', (s.len() + 4).to_string().as_bytes());
                    out.extend_from_slice(b"txt:");
                } else {
                    line(out, b'$', s.len().to_string().as_bytes());
                }
                text(out, s, false, put)
            }
            Reply::Bulk(b) if b.len() >= PIECE => {
                line(out, b'$', b.len().to_string().as_bytes());
                let done = put(out) && put(b);
                out.clear();
                out.extend_from_slice(b"\r\n");
                done
            }
            Reply::Array(a) | Reply::Set(a) | Reply::Push(a) => {
                let sign = match r {
                    Reply::Set(_) if v3 => b'~',
                    Reply::Push(_) if v3 => b'>',
                    _ => b'*',
                };
                line(out, sign, a.len().to_string().as_bytes());
                a.iter().all(|x| part(out, x, v3, put))
            }
            Reply::Map(m) => {
                let (sign, n) = if v3 { (b'%', m.len()) } else { (b'*', m.len() * 2) };
                line(out, sign, n.to_string().as_bytes());
                m.iter().all(|(k, v)| part(out, k, v3, put) && part(out, v, v3, put))
            }
            _ => {
                write(out, r, v3);
                true
            }
        };
        if whole && out.len() >= PIECE {
            let done = put(out);
            out.clear();
            return done;
        }
        whole
    }
    let mut out = Vec::new();
    part(&mut out, r, v3, put) && put(&out)
}

/// The largest bulk argument (`proto-max-bulk-len` of Redis).
pub const MAX_BULK: usize = 512 << 20;
/// The most arguments of one command.
pub const MAX_ARGS: usize = 1 << 20;
/// The longest inline command.
pub const MAX_INLINE: usize = 64 << 10;

/// What reading a command from the buffer gave.
#[derive(Debug, PartialEq)]
pub enum Parsed {
    /// A command and the bytes it took.
    Cmd(Vec<Vec<u8>>, usize),
    /// An empty line (inline), to be skipped.
    Skip(usize),
    /// More bytes are needed.
    Incomplete,
    /// The client broke the protocol: the error is sent and the connection closed.
    Error(String),
}

fn find_crlf(b: &[u8], from: usize) -> Option<usize> {
    let mut i = from;
    while let Some(p) = b[i..].iter().position(|&c| c == b'\r') {
        let at = i + p;
        if at + 1 < b.len() {
            if b[at + 1] == b'\n' {
                return Some(at);
            }
            i = at + 1;
        } else {
            return None;
        }
    }
    None
}

fn num(b: &[u8]) -> Option<i64> {
    std::str::from_utf8(b).ok()?.parse().ok()
}

/// The most bytes of one command (the query buffer limit of Redis).
pub const MAX_COMMAND: usize = 1 << 30;

/// Reads the commands of a connection. The arguments of a command that has not come whole are kept here, so the
/// bytes they came in can go and nothing is read twice.
#[derive(Default)]
pub struct Reader {
    args: Vec<Vec<u8>>,
    /// arguments still to come (0: between commands)
    left: usize,
    bytes: usize,
    /// what this server wrote itself is read, see [`MAX_RECORD_BULK`]
    records: bool,
    /// the client is a shard that sends its keys: a value may be longer than an argument of a client
    pub large: bool,
}

impl Reader {
    /// A reader of what another server of the cluster sends.
    pub fn of_records() -> Reader {
        Reader {
            records: true,
            ..Reader::default()
        }
    }

    /// The bytes of the command that has not come whole yet.
    pub fn held(&self) -> usize {
        match self.left {
            0 => 0,
            _ => self.bytes + self.args.capacity() * std::mem::size_of::<Vec<u8>>(),
        }
    }

    /// Whether the next byte is the first of a command.
    pub fn is_between(&self) -> bool {
        self.left == 0
    }

    /// Whether the command being read is one that takes memory to speak of.
    pub fn is_long(&self) -> bool {
        self.bytes > 64 << 10
    }

    /// Whether the command that is read from `b` next may take memory to speak of, by what it becomes: each argument is
    /// a vector of its own, many times as long as the few bytes it may have come in. For one client that is little, but
    /// thousands may be read at the same moment, when what all of them waited for has come.
    pub fn becomes_much(&self, b: &[u8]) -> bool {
        /// (with their vectors they take less than the buffer they come in)
        const FEW: usize = 128;
        if b.len() > 64 << 10 || self.is_long() {
            return true;
        }
        match (self.left, b.first()) {
            // (one digit, as nearly all have)
            (0, Some(b'*')) if b.get(2) == Some(&b'\r') => false,
            // (an error, or one that has not come, takes nothing)
            (0, Some(b'*')) => find_crlf(b, 0)
                .and_then(|e| num(&b[1..e]))
                .is_some_and(|n| n > FEW as i64),
            // (a word has one byte at least, and a space)
            (0, _) => b.len() > 2 * FEW && b.iter().take_while(|&&c| c != b'\n').take(2 * FEW + 1).count() > 2 * FEW,
            (left, _) => self.args.len() + left > FEW,
        }
    }

    /// The next command of `b`, and how many bytes of `b` were used (also when more are needed). A client that has
    /// not signed in may send 10 arguments of 16 KB, as with Redis.
    pub fn next(&mut self, b: &[u8], authed: bool) -> (Parsed, usize) {
        let mut at = 0;
        let error = |e: &str| (Parsed::Error(format!("ERR Protocol error: {e}")), 0);
        let (most, bulk, command) = match self.records {
            true => (i32::MAX as i64, MAX_RECORD_BULK, usize::MAX),
            false if self.large => (MAX_ARGS as i64, MAX_RECORD_BULK, usize::MAX),
            false => (MAX_ARGS as i64, MAX_BULK as i64, MAX_COMMAND),
        };
        if self.left == 0 {
            if b.first() != Some(&b'*') {
                let r = parse(b);
                let n = match &r {
                    Parsed::Cmd(_, n) | Parsed::Skip(n) => *n,
                    _ => 0,
                };
                return (r, n);
            }
            let Some(e) = find_crlf(b, 0) else {
                return if b.len() > MAX_INLINE {
                    error("too big mbulk count string")
                } else {
                    (Parsed::Incomplete, 0)
                };
            };
            let Some(n) = num(&b[1..e]).filter(|&n| n <= most) else {
                return error("invalid multibulk length");
            };
            if n > 10 && !authed {
                return error("unauthenticated multibulk length");
            }
            at = e + 2;
            if n <= 0 {
                return (Parsed::Skip(at), at);
            }
            self.left = n as usize;
            self.bytes = 0;
            self.args = Vec::with_capacity(self.left.min(1024));
        }
        while self.left > 0 {
            if at >= b.len() {
                return (Parsed::Incomplete, at);
            }
            if b[at] != b'$' {
                return error(&format!("expected '$', got '{}'", b[at] as char));
            }
            let Some(e) = find_crlf(&b[..b.len().min(at + MAX_INLINE + 2)], at) else {
                return if b.len() - at > MAX_INLINE {
                    error("too big bulk count string")
                } else {
                    (Parsed::Incomplete, at)
                };
            };
            let Some(len) = num(&b[at + 1..e]).filter(|l| (0..=bulk).contains(l)) else {
                return error("invalid bulk length");
            };
            let len = len as usize;
            if len > 16 << 10 && !authed {
                return error("unauthenticated bulk length");
            }
            if self.bytes.saturating_add(len) > command {
                return error("the command is too big");
            }
            let (start, end) = (e + 2, e + 2 + len);
            if end + 2 > b.len() {
                return (Parsed::Incomplete, at);
            }
            self.args.push(b[start..end].to_vec());
            self.bytes += len + std::mem::size_of::<Vec<u8>>();
            self.left -= 1;
            at = end + 2;
        }
        (Parsed::Cmd(std::mem::take(&mut self.args), at), at)
    }
}

/// Reads one command from the start of `b`, which holds it whole.
pub fn parse(b: &[u8]) -> Parsed {
    parse_up_to(b, MAX_ARGS as i64, MAX_BULK as i64)
}

/// The largest argument of a record: many commands may have made the JSON document in it.
pub const MAX_RECORD_BULK: i64 = 64 << 30;

fn parse_up_to(b: &[u8], max: i64, bulk: i64) -> Parsed {
    if b.is_empty() {
        return Parsed::Incomplete;
    }
    if b[0] != b'*' {
        return inline(b);
    }
    let Some(e) = find_crlf(b, 0) else {
        return if b.len() > MAX_INLINE {
            Parsed::Error("ERR Protocol error: too big mbulk count string".into())
        } else {
            Parsed::Incomplete
        };
    };
    let Some(n) = num(&b[1..e]).filter(|&n| n <= max) else {
        return Parsed::Error("ERR Protocol error: invalid multibulk length".into());
    };
    let mut at = e + 2;
    if n <= 0 {
        return Parsed::Skip(at);
    }
    let mut args = Vec::with_capacity(n.min(1024) as usize);
    for _ in 0..n {
        if at >= b.len() {
            return Parsed::Incomplete;
        }
        if b[at] != b'$' {
            return Parsed::Error(format!("ERR Protocol error: expected '$', got '{}'", b[at] as char));
        }
        let Some(e) = find_crlf(b, at) else {
            return if b.len() - at > MAX_INLINE {
                Parsed::Error("ERR Protocol error: too big bulk count string".into())
            } else {
                Parsed::Incomplete
            };
        };
        let Some(len) = num(&b[at + 1..e]).filter(|l| (0..=bulk).contains(l)) else {
            return Parsed::Error("ERR Protocol error: invalid bulk length".into());
        };
        let start = e + 2;
        let end = start + len as usize;
        if end + 2 > b.len() {
            return Parsed::Incomplete;
        }
        args.push(b[start..end].to_vec());
        at = end + 2;
    }
    Parsed::Cmd(args, at)
}

/// An inline command: words split by spaces, with `"..."` and `'...'` quoting as `redis-cli` writes it.
fn inline(b: &[u8]) -> Parsed {
    let Some(nl) = b.iter().position(|&c| c == b'\n') else {
        return if b.len() > MAX_INLINE {
            Parsed::Error("ERR Protocol error: too big inline request".into())
        } else {
            Parsed::Incomplete
        };
    };
    let mut l = &b[..nl];
    if l.last() == Some(&b'\r') {
        l = &l[..l.len() - 1];
    }
    match split_args(l) {
        Some(a) if a.is_empty() => Parsed::Skip(nl + 1),
        Some(a) => Parsed::Cmd(a, nl + 1),
        None => Parsed::Error("ERR Protocol error: unbalanced quotes in request".into()),
    }
}

/// Splits a line as `sdssplitargs` does: a quote opens quoted text also within a word, which ends with it.
fn split_args(l: &[u8]) -> Option<Vec<Vec<u8>>> {
    let mut out = Vec::new();
    let mut i = 0;
    loop {
        while l.get(i).is_some_and(u8::is_ascii_whitespace) {
            i += 1;
        }
        if i >= l.len() {
            return Some(out);
        }
        let mut cur = Vec::new();
        while let Some(&c) = l.get(i).filter(|c| !c.is_ascii_whitespace()) {
            i += 1;
            if !matches!(c, b'"' | b'\'') {
                cur.push(c);
                continue;
            }
            i = quoted(l, i, c, &mut cur)?;
            // (nothing but a space may follow)
            if l.get(i).is_some_and(|c| !c.is_ascii_whitespace()) {
                return None;
            }
        }
        out.push(cur);
    }
}

/// Reads to `cur` what stands from `i` on up to the quote `q`; the place after it. None: there is none.
fn quoted(l: &[u8], mut i: usize, q: u8, cur: &mut Vec<u8>) -> Option<usize> {
    loop {
        let c = *l.get(i)?;
        i += 1;
        if c == q {
            return Some(i);
        }
        let next = l.get(i).copied();
        match next {
            Some(n) if c == b'\\' && q == b'"' => {
                i += 1;
                let hex = l.get(i..i + 2).filter(|_| n == b'x');
                let hex = hex.filter(|h| h.iter().all(u8::is_ascii_hexdigit));
                let byte = hex
                    .and_then(|h| std::str::from_utf8(h).ok())
                    .and_then(|h| u8::from_str_radix(h, 16).ok());
                cur.push(match n {
                    _ if byte.is_some() => {
                        i += 2;
                        byte.unwrap_or_default()
                    }
                    b'n' => b'\n',
                    b'r' => b'\r',
                    b't' => b'\t',
                    b'b' => 8,
                    b'a' => 7,
                    n => n,
                });
            }
            Some(b'\'') if c == b'\\' => {
                i += 1;
                cur.push(b'\'');
            }
            _ => cur.push(c),
        }
    }
}

/// An argument of a record that is written straight from the value it is of.
pub enum Part<'a> {
    Bytes(&'a [u8]),
    Own(Vec<u8>),
    /// (its text)
    Json(&'a crate::json::J),
    /// (as many arguments as there are items in the packed fields of an entry)
    Packed(&'a [u8]),
}

impl Part<'_> {
    /// The arguments it is.
    pub fn to_args(&self, out: &mut Vec<Vec<u8>>) {
        match self {
            Part::Bytes(b) => out.push(b.to_vec()),
            Part::Own(b) => out.push(b.clone()),
            Part::Json(j) => out.push(j.to_text().into_bytes()),
            Part::Packed(b) => out.extend(crate::stream::items(b).map(<[u8]>::to_vec)),
        }
    }
}

/// Writes a record as [`encode_cmd`] encodes it.
pub fn write_parts(w: &mut dyn std::io::Write, parts: &[Part]) -> std::io::Result<()> {
    let args = |p: &Part| match p {
        Part::Packed(b) => crate::stream::items(b).count(),
        _ => 1,
    };
    write!(w, "*{}\r\n", parts.iter().map(args).sum::<usize>())?;
    for p in parts {
        match p {
            Part::Bytes(b) => write_bulk(w, b)?,
            Part::Own(b) => write_bulk(w, b)?,
            Part::Json(j) => {
                write!(w, "${}\r\n", j.text_len())?;
                j.text_to(w)?;
                w.write_all(b"\r\n")?;
            }
            Part::Packed(b) => crate::stream::items(b).try_for_each(|x| write_bulk(w, x))?,
        }
    }
    Ok(())
}

/// [`encode_cmd`] to a file, or a queue.
pub fn write_cmd(w: &mut dyn std::io::Write, args: &[Vec<u8>]) -> std::io::Result<()> {
    write!(w, "*{}\r\n", args.len())?;
    args.iter().try_for_each(|a| write_bulk(w, a))
}

fn write_bulk(w: &mut dyn std::io::Write, b: &[u8]) -> std::io::Result<()> {
    write!(w, "${}\r\n", b.len())?;
    w.write_all(b)?;
    w.write_all(b"\r\n")
}

/// A command as RESP multibulk (the journal stores commands so).
pub fn encode_cmd<A: AsRef<[u8]>>(out: &mut Vec<u8>, args: &[A]) {
    line(out, b'*', args.len().to_string().as_bytes());
    for a in args {
        bulk(out, a.as_ref());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// (as `sdssplitargs`: a quote opens quoted text within a word, too)
    #[test]
    fn inline_arguments_are_split_as_in_redis() {
        let of = |l: &str| {
            let v = super::split_args(l.as_bytes())?;
            Some(
                v.iter()
                    .map(|a| String::from_utf8_lossy(a).into_owned())
                    .collect::<Vec<_>>(),
            )
        };
        for (line, want) in [
            ("  SET  a\tb ", &["SET", "a", "b"][..]),
            (r#"SET k"a b" 'c d'"#, &["SET", "ka b", "c d"]),
            (r#"a "x\x41\n\q\"" '\'\n'"#, &["a", "xA\nq\"", "'\\n"]),
            (r#""\xZZ" "" it\s"#, &["xZZ", "", "it\\s"]),
            ("", &[]),
        ] {
            assert_eq!(of(line).unwrap(), want, "{line}");
        }
        for line in [r#"a "b"#, r#""a"b"#, "it's", r#"'a'"b""#, r#""a\"#] {
            assert_eq!(of(line), None, "{line}");
        }
    }

    #[test]
    fn a_command_of_many_short_arguments_is_much() {
        let many = |n: usize| format!("*{n}\r\n{}", "$1\r\na\r\n".repeat(n)).into_bytes();
        let much = |b: &[u8]| Reader::default().becomes_much(b);
        assert!(!much(&many(3)) && !much(&many(128)));
        assert!(much(&many(129)) && much(&many(2300)));
        // (many commands together are not one)
        assert!(!much(&many(2).repeat(500)) && !much(&b"PING\r\n".repeat(500)));
        // words of a line, also of one whose end has not come
        assert!(much("a ".repeat(1000).as_bytes()) && much(format!("{}\r\n", "a ".repeat(1000)).as_bytes()));
        assert!(!much(b"") && !much(b"*") && !much(b"*x\r\n") && !much(b"*-1\r\n"));
        // the rest of a command, however little comes at a time
        let (all, mut r) = (many(2300), Reader::default());
        let (_, used) = r.next(&all[..5000], true);
        assert!(r.becomes_much(&all[used..used + 7]));
        r.next(&all[used..], true);
        assert!(!r.becomes_much(&many(3)));
    }

    #[test]
    fn multibulk_and_inline_commands_are_read() {
        let b = b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n";
        assert_eq!(parse(b), Parsed::Cmd(vec![b"GET".to_vec(), b"k".to_vec()], b.len()));
        assert_eq!(parse(&b[..10]), Parsed::Incomplete);
        assert_eq!(parse(b"PING\r\n"), Parsed::Cmd(vec![b"PING".to_vec()], 6));
        assert_eq!(
            parse(b"set k \"a b\"\n"),
            Parsed::Cmd(vec![b"set".to_vec(), b"k".to_vec(), b"a b".to_vec()], 12)
        );
        assert_eq!(parse(b"\r\n"), Parsed::Skip(2));
        assert!(matches!(parse(b"*x\r\n"), Parsed::Error(_)));
    }

    #[test]
    fn replies_differ_by_protocol() {
        let mut o = Vec::new();
        write(&mut o, &Reply::Map(vec![(Reply::str("a"), Reply::Int(1))]), false);
        assert_eq!(o, b"*2\r\n$1\r\na\r\n:1\r\n");
        o.clear();
        write(&mut o, &Reply::Map(vec![(Reply::str("a"), Reply::Int(1))]), true);
        assert_eq!(o, b"%1\r\n$1\r\na\r\n:1\r\n");
        o.clear();
        write(&mut o, &Reply::Double(1.5), false);
        assert_eq!(o, b"$3\r\n1.5\r\n");
        o.clear();
        write(&mut o, &Reply::Nil, true);
        assert_eq!(o, b"_\r\n");
    }
}
