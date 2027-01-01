//! The regular expressions of Java, for `/x/` in a script. A match may read each character of a text so many times only,
//! as in Elasticsearch: one that goes back without end is an error.
use super::fault::thrown;
use super::{check_made, made, made_for_now, work_checked};
use crate::error::EsResult;

/// How often a match may read a text over (`script.painless.regex.limit-factor`).
pub const FACTOR: usize = 6;
/// The most a pattern may be nested, and the most instructions of one.
const DEEPEST: usize = 100;
const LONGEST: usize = 100_000;
/// The places a match may have to go back to.
const MAX_BACK: usize = 2_000_000;

pub const CASE: u32 = 0x02;
pub const COMMENTS: u32 = 0x04;
pub const MULTILINE: u32 = 0x08;
pub const LITERAL: u32 = 0x10;
pub const DOTALL: u32 = 0x20;
pub const UNICODE_CASE: u32 = 0x40;
pub const CANON: u32 = 0x80;
pub const UNICODE: u32 = 0x100;
const UNIX: u32 = 0x01;

#[derive(Debug)]
pub struct Regex {
    pub pattern: Box<str>,
    pub flags: u32,
    code: Vec<I>,
    /// groups, the whole match included
    pub groups: usize,
    counters: usize,
    pub names: Vec<(Box<str>, usize)>,
    /// it was written in the script: such a one is limited
    limited: bool,
}

#[derive(Clone, Debug)]
enum Set {
    Any,
    One(u32),
    Range(u32, u32),
    /// from and to, in their order and apart from each other
    Ranges(Vec<(u32, u32)>),
    /// a class by its name
    Named(Name),
    Not(Box<Set>),
    Or(Vec<Set>),
    And(Vec<Set>),
    /// regardless of case; `true`: of all letters, not those of ASCII only
    Fold(Box<Set>, bool),
}

#[derive(Clone, Copy, Debug)]
enum Name {
    Digit,
    Word,
    Space,
    Blank,
    Vertical,
    Lower,
    Upper,
    Alpha,
    Alnum,
    Punct,
    Graph,
    Print,
    Cntrl,
    Hex,
    Ascii,
    ULower,
    UUpper,
    UTitle,
    UAlpha,
    UDigit,
    UAlnum,
    USpace,
    UWord,
    ULetter,
    UMark,
    UControl,
    Ideographic,
    Latin,
    Cyrillic,
    Greek,
    Arabic,
    Hebrew,
    Han,
    Hiragana,
    Katakana,
    Hangul,
    Thai,
}

#[derive(Clone, Debug)]
enum I {
    Set(Set),
    Lit(u32),
    /// first here, then there
    Split(usize, usize),
    Jump(usize),
    Save(usize),
    /// a counted repetition begins: its counter
    Zero(usize),
    /// `counter, least, most, greedy, body`: what follows it is the way out
    Loop(usize, u32, u32, bool, usize),
    /// where a turn of a loop began: a turn that read nothing ends it
    Mark(usize),
    Moved(usize),
    /// at the beginning, and with `true` at that of each line; whether only a line feed ends one
    Start(bool, bool),
    End(bool, bool),
    /// `\z`
    Last,
    /// whether it is one, and whether it knows the letters of all languages
    Word(bool, bool),
    /// `\G`
    From,
    Back(usize, bool, bool),
    /// a break of a line
    Break,
    /// what is in it holds here (or not), ahead or behind; where it goes on
    Look(bool, Option<(usize, usize)>, usize),
    /// what is in it is matched once and for all
    Atomic(usize),
    Done,
}

enum Node {
    Empty,
    Set(Set),
    Seq(Vec<Node>),
    Alt(Vec<Node>),
    Group(usize, Box<Node>),
    /// least, most, greedy, possessive
    Repeat(Box<Node>, u32, u32, bool, bool),
    Look(bool, bool, Box<Node>),
    Atomic(Box<Node>),
    Inst(I),
}

struct Parser {
    c: Vec<char>,
    i: usize,
    flags: u32,
    groups: usize,
    names: Vec<(Box<str>, usize)>,
    depth: usize,
}

type P<X> = Result<X, String>;

impl Parser {
    /// What is wrong, as `PatternSyntaxException` says it.
    fn bad<X>(&self, what: &str, at: usize) -> P<X> {
        let p: String = self.c.iter().collect();
        let mut out = match at as isize {
            -1 => format!("{what}\n{p}"),
            at => format!("{what} near index {at}\n{p}"),
        };
        if (at as isize) >= 0 && at < self.c.len() {
            out.push('\n');
            out.push_str(&" ".repeat(at));
            out.push('^');
        }
        Err(out)
    }

    fn has(&self, f: u32) -> bool {
        self.flags & f != 0
    }

    fn peek(&mut self) -> Option<char> {
        if self.has(COMMENTS) {
            loop {
                match self.c.get(self.i) {
                    Some('\t'..='\r' | ' ') => self.i += 1,
                    Some('#') => {
                        while self
                            .c
                            .get(self.i)
                            .is_some_and(|c| !ends_line(*c as u32, self.has(UNIX)))
                        {
                            self.i += 1;
                        }
                    }
                    _ => break,
                }
            }
        }
        self.c.get(self.i).copied()
    }

    fn eat(&mut self, c: char) -> bool {
        let there = self.peek() == Some(c);
        self.i += there as usize;
        there
    }

    fn alternatives(&mut self) -> P<Node> {
        self.depth += 1;
        if self.depth > DEEPEST {
            return self.bad("Pattern is nested too deeply", self.i);
        }
        let mut all = vec![self.sequence()?];
        while self.eat('|') {
            all.push(self.sequence()?);
        }
        self.depth -= 1;
        Ok(match all.len() {
            1 => all.remove(0),
            _ => Node::Alt(all),
        })
    }

    fn sequence(&mut self) -> P<Node> {
        let mut all = Vec::new();
        while let Some(c) = self.peek() {
            if matches!(c, '|' | ')') {
                break;
            }
            let atom = self.atom()?;
            all.push(self.repeated(atom)?);
        }
        Ok(match all.len() {
            0 => Node::Empty,
            1 => all.remove(0),
            _ => Node::Seq(all),
        })
    }

    fn repeated(&mut self, atom: Node) -> P<Node> {
        let (least, most) = match self.peek() {
            Some('?') => (0, 1),
            Some('*') => (0, u32::MAX),
            Some('+') => (1, u32::MAX),
            Some('{') => {
                let open = self.i;
                self.i += 1;
                if !self.c.get(self.i).is_some_and(char::is_ascii_digit) {
                    return self.bad("Illegal repetition", open);
                }
                let least = self.number(open)?;
                let mut most = least;
                if self.c.get(self.i) == Some(&',') {
                    self.i += 1;
                    most = match self.c.get(self.i) {
                        Some('}') => u32::MAX,
                        _ => self.number(open)?,
                    };
                }
                if self.c.get(self.i) != Some(&'}') {
                    return self.bad("Unclosed counted closure", self.i);
                }
                if most < least {
                    return self.bad("Illegal repetition range", self.i);
                }
                (least, most)
            }
            _ => return Ok(atom),
        };
        self.i += 1;
        let (mut greedy, mut keeps) = (true, false);
        match self.c.get(self.i) {
            Some('?') => greedy = false,
            Some('+') => keeps = true,
            _ => {}
        }
        self.i += (!greedy || keeps) as usize;
        Ok(Node::Repeat(Box::new(atom), least, most, greedy, keeps))
    }

    fn number(&mut self, at: usize) -> P<u32> {
        let from = self.i;
        while self.c.get(self.i).is_some_and(char::is_ascii_digit) {
            self.i += 1;
        }
        let s: String = self.c[from..self.i].iter().collect();
        match s.parse::<i32>() {
            Ok(n) => Ok(n as u32),
            Err(_) => self.bad("Illegal repetition range", at + 1),
        }
    }

    fn letter(&self, c: u32) -> Node {
        Node::Set(self.folded(Set::One(c)))
    }

    fn folded(&self, s: Set) -> Set {
        match self.has(CASE) {
            true => Set::Fold(Box::new(s), self.has(UNICODE_CASE)),
            false => s,
        }
    }

    /// A letter that is in one of these. The letters and ranges, which are not folded yet, become one table: there may be
    /// as many as the pattern is long, and each letter of a text is looked for.
    fn one_of(&mut self, all: Vec<Set>) -> P<Set> {
        const MOST: usize = 1000;
        let mut plain = Vec::new();
        let mut rest = Vec::new();
        for s in all {
            match s {
                Set::One(c) => plain.push((c, c)),
                Set::Range(a, b) => plain.push((a, b)),
                s => rest.push(s),
            }
        }
        plain.sort_unstable();
        let mut table: Vec<(u32, u32)> = Vec::new();
        for (a, b) in plain {
            match table.last_mut() {
                Some(l) if a <= l.1.saturating_add(1) => l.1 = l.1.max(b),
                _ => table.push((a, b)),
            }
        }
        if !table.is_empty() {
            rest.push(self.folded(Set::Ranges(table)));
        }
        if rest.len() > MOST {
            return self.bad(
                "more classes in a character class than this server looks through",
                self.i - 1,
            );
        }
        Ok(Set::Or(rest))
    }

    fn atom(&mut self) -> P<Node> {
        let Some(c) = self.peek() else { return Ok(Node::Empty) };
        let at = self.i;
        // (a `{` here repeats nothing: `repeated` reads it, or says that it is wrong)
        self.i += (c != '{') as usize;
        Ok(match c {
            '{' => Node::Empty,
            '(' => self.group()?,
            '[' => {
                let set = self.class()?;
                Node::Set(set)
            }
            '.' => Node::Set(match (self.has(DOTALL), self.has(UNIX)) {
                (true, _) => Set::Any,
                (_, true) => Set::Not(Box::new(Set::One('\n' as u32))),
                _ => Set::Not(Box::new(Set::Or(vec![
                    Set::One('\n' as u32),
                    Set::One('\r' as u32),
                    Set::One(0x85),
                    Set::Range(0x2028, 0x2029),
                ]))),
            }),
            '^' => Node::Inst(I::Start(self.has(MULTILINE), self.has(UNIX))),
            '$' => Node::Inst(I::End(self.has(MULTILINE), self.has(UNIX))),
            '*' | '+' | '?' => return self.bad(&format!("Dangling meta character '{c}'"), at),
            '\\' => self.escape()?,
            c => self.letter(c as u32),
        })
    }

    fn name(&mut self) -> P<Box<str>> {
        let from = self.i;
        if !self.c.get(from).is_some_and(char::is_ascii_alphabetic) {
            return self.bad("capturing group name does not start with a Latin letter", from);
        }
        while self.c.get(self.i).is_some_and(char::is_ascii_alphanumeric) {
            self.i += 1;
        }
        let name: String = self.c[from..self.i].iter().collect();
        if self.c.get(self.i) != Some(&'>') {
            return self.bad("named capturing group is missing trailing '>'", self.i);
        }
        self.i += 1;
        Ok(name.into())
    }

    fn group(&mut self) -> P<Node> {
        let outer = self.flags;
        if self.c.get(self.i) != Some(&'?') {
            let n = self.groups;
            self.groups += 1;
            let inner = self.alternatives()?;
            self.closed(outer)?;
            return Ok(Node::Group(n, Box::new(inner)));
        }
        self.i += 1;
        let kind = self.c.get(self.i).copied();
        self.i += 1;
        let out = match (kind, self.c.get(self.i).copied()) {
            (Some(':'), _) => self.alternatives()?,
            (Some('>'), _) => Node::Atomic(Box::new(self.alternatives()?)),
            (Some(k @ ('=' | '!')), _) => Node::Look(k == '=', false, Box::new(self.alternatives()?)),
            (Some('<'), Some(k @ ('=' | '!'))) => {
                self.i += 1;
                let inner = self.alternatives()?;
                if most(&inner).is_none() {
                    return self.bad("Look-behind group does not have an obvious maximum length", self.i - 1);
                }
                Node::Look(k == '=', true, Box::new(inner))
            }
            (Some('<'), _) => {
                let name = self.name()?;
                if self.names.iter().any(|n| n.0 == name) {
                    let what = format!("Named capturing group <{name}> is already defined");
                    return self.bad(&what, self.i - 1);
                }
                let n = self.groups;
                self.groups += 1;
                self.names.push((name, n));
                Node::Group(n, Box::new(self.alternatives()?))
            }
            _ => {
                self.i -= 1;
                let mut on = true;
                loop {
                    let f = match self.c.get(self.i) {
                        Some('i') => CASE,
                        Some('m') => MULTILINE,
                        Some('s') => DOTALL,
                        Some('d') => UNIX,
                        Some('u') => UNICODE_CASE,
                        Some('c') => CANON,
                        Some('x') => COMMENTS,
                        Some('U') => UNICODE | UNICODE_CASE,
                        Some('-') if on => {
                            on = false;
                            0
                        }
                        Some(')') => {
                            // (until the end of the group around it)
                            self.i += 1;
                            return Ok(Node::Empty);
                        }
                        Some(':') => {
                            self.i += 1;
                            break;
                        }
                        _ => return self.bad("Unknown inline modifier", self.i),
                    };
                    match on {
                        true => self.flags |= f,
                        false => self.flags &= !f,
                    }
                    self.i += 1;
                }
                self.alternatives()?
            }
        };
        self.closed(outer)?;
        Ok(out)
    }

    fn closed(&mut self, flags: u32) -> P<()> {
        if !self.eat(')') {
            return self.bad("Unclosed group", self.c.len());
        }
        self.flags = flags;
        Ok(())
    }

    fn escape(&mut self) -> P<Node> {
        let Some(c) = self.c.get(self.i).copied() else {
            return self.bad("Unescaped trailing backslash", self.i);
        };
        self.i += 1;
        Ok(match c {
            'A' => Node::Inst(I::Start(false, false)),
            'z' => Node::Inst(I::Last),
            'Z' => Node::Inst(I::End(false, self.has(UNIX))),
            'b' => Node::Inst(I::Word(true, self.has(UNICODE))),
            'B' => Node::Inst(I::Word(false, self.has(UNICODE))),
            'G' => Node::Inst(I::From),
            'R' => Node::Inst(I::Break),
            'Q' => {
                let mut all = Vec::new();
                while self.i < self.c.len() {
                    if self.c[self.i] == '\\' && self.c.get(self.i + 1) == Some(&'E') {
                        self.i += 2;
                        break;
                    }
                    all.push(self.letter(self.c[self.i] as u32));
                    self.i += 1;
                }
                // (what repeats it repeats its last letter)
                match all.pop() {
                    Some(last) => {
                        let last = self.repeated(last)?;
                        all.push(last);
                        Node::Seq(all)
                    }
                    None => Node::Empty,
                }
            }
            'k' => {
                if self.c.get(self.i) != Some(&'<') {
                    return self.bad("\\k is not followed by '<' for named capturing group", self.i);
                }
                self.i += 1;
                let name = self.name()?;
                match self.names.iter().find(|n| n.0 == name) {
                    Some((_, n)) => Node::Inst(I::Back(*n, self.has(CASE), self.has(UNICODE_CASE))),
                    None => return self.bad(&format!("named capturing group <{name}> does not exist"), self.i - 1),
                }
            }
            '1'..='9' => {
                let mut n = c as usize - '0' as usize;
                while let Some(d) = self.c.get(self.i).and_then(|c| c.to_digit(10)) {
                    let more = n * 10 + d as usize;
                    if more >= self.groups {
                        break;
                    }
                    n = more;
                    self.i += 1;
                }
                Node::Inst(I::Back(n, self.has(CASE), self.has(UNICODE_CASE)))
            }
            c => {
                let set = self.escaped(c)?;
                Node::Set(match set {
                    s @ (Set::One(_) | Set::Named(_) | Set::Not(_)) => self.folded(s),
                    s => s,
                })
            }
        })
    }

    /// What `\c` is in a class too.
    fn escaped(&mut self, c: char) -> P<Set> {
        let uni = self.has(UNICODE);
        let pick = |a: Name, b: Name| Set::Named(if uni { b } else { a });
        let not = |s: Set| Set::Not(Box::new(s));
        Ok(match c {
            'd' => pick(Name::Digit, Name::UDigit),
            'D' => not(pick(Name::Digit, Name::UDigit)),
            'w' => pick(Name::Word, Name::UWord),
            'W' => not(pick(Name::Word, Name::UWord)),
            's' => pick(Name::Space, Name::USpace),
            'S' => not(pick(Name::Space, Name::USpace)),
            'h' => Set::Named(Name::Blank),
            'H' => not(Set::Named(Name::Blank)),
            'v' => Set::Named(Name::Vertical),
            'V' => not(Set::Named(Name::Vertical)),
            'p' | 'P' => {
                let s = self.property()?;
                match c {
                    // (what is folded is the class, not what is left out of it)
                    'P' => not(self.folded(s)),
                    _ => s,
                }
            }
            't' => Set::One(9),
            'n' => Set::One(10),
            'r' => Set::One(13),
            'f' => Set::One(12),
            'a' => Set::One(7),
            'e' => Set::One(27),
            '0' => {
                let mut n = 0;
                let from = self.i;
                while let Some(d) = self.c.get(self.i).and_then(|c| c.to_digit(8)) {
                    if self.i - from == 3 || n * 8 + d > 255 {
                        break;
                    }
                    n = n * 8 + d;
                    self.i += 1;
                }
                if self.i == from {
                    return self.bad("Illegal octal escape sequence", from + 1);
                }
                Set::One(n)
            }
            'x' if self.c.get(self.i) == Some(&'{') => {
                let end = self.c[self.i..].iter().position(|c| *c == '}').map(|e| e + self.i);
                let Some(end) = end else {
                    return self.bad("Unclosed hexadecimal escape sequence", self.i);
                };
                let s: String = self.c[self.i + 1..end].iter().collect();
                self.i = end + 1;
                match u32::from_str_radix(&s, 16) {
                    Ok(n) if n <= 0x10ffff => Set::One(n),
                    _ => return self.bad("Hexadecimal codepoint is too big", self.i),
                }
            }
            'x' => Set::One(self.hex(2, "Illegal hexadecimal escape sequence")?),
            'u' => {
                let mut n = self.hex(4, "Illegal Unicode escape sequence")?;
                if (0xd800..0xdc00).contains(&n) && self.c[self.i..].starts_with(&['\\', 'u']) {
                    let back = self.i;
                    self.i += 2;
                    match self.hex(4, "Illegal Unicode escape sequence")? {
                        low @ 0xdc00..=0xdfff => n = 0x10000 + ((n - 0xd800) << 10) + (low - 0xdc00),
                        _ => self.i = back,
                    }
                }
                Set::One(n)
            }
            'c' => match self.c.get(self.i) {
                Some(c) => {
                    self.i += 1;
                    Set::One(*c as u32 ^ 64)
                }
                None => return self.bad("Illegal control escape sequence", self.i),
            },
            c if c.is_ascii_alphabetic() => return self.bad("Illegal/unsupported escape sequence", self.i - 1),
            c => Set::One(c as u32),
        })
    }

    fn hex(&mut self, n: usize, what: &str) -> P<u32> {
        let mut out = 0;
        for _ in 0..n {
            match self.c.get(self.i).and_then(|c| c.to_digit(16)) {
                Some(d) => out = out * 16 + d,
                None => return self.bad(what, self.i),
            }
            self.i += 1;
        }
        Ok(out)
    }

    fn property(&mut self) -> P<Set> {
        let name: String = match self.c.get(self.i) {
            Some('{') => {
                let end = self.c[self.i..].iter().position(|c| *c == '}').map(|e| e + self.i);
                let Some(end) = end else {
                    return self.bad("Unclosed character family", self.c.len() - 1);
                };
                let s = self.c[self.i + 1..end].iter().collect();
                self.i = end + 1;
                s
            }
            Some(c) => {
                self.i += 1;
                c.to_string()
            }
            None => return self.bad("Illegal/unsupported escape sequence", self.i),
        };
        let uni = self.has(UNICODE);
        let pick = |a: Name, b: Name| if uni { b } else { a };
        let short = name
            .strip_prefix("Is")
            .or(name.strip_prefix("general_category="))
            .or(name.strip_prefix("gc="))
            .or(name.strip_prefix("script="))
            .or(name.strip_prefix("sc="))
            .unwrap_or(&name);
        let punctuation = uni && name == "Punct" || short.eq_ignore_ascii_case("punctuation");
        if let Some(category) = category(if punctuation { "p" } else { short }) {
            return Ok(category);
        }
        Ok(Set::Named(match name.as_str() {
            "Lower" => pick(Name::Lower, Name::ULower),
            "Upper" => pick(Name::Upper, Name::UUpper),
            "Alpha" => pick(Name::Alpha, Name::UAlpha),
            "Digit" => pick(Name::Digit, Name::UDigit),
            "Alnum" => pick(Name::Alnum, Name::UAlnum),
            "Punct" => Name::Punct,
            "Space" => pick(Name::Space, Name::USpace),
            "Graph" => Name::Graph,
            "Print" => Name::Print,
            "Blank" => Name::Blank,
            "Cntrl" => Name::Cntrl,
            "XDigit" => Name::Hex,
            "ASCII" => Name::Ascii,
            "javaLowerCase" => Name::ULower,
            "javaUpperCase" => Name::UUpper,
            "javaWhitespace" | "javaSpaceChar" => Name::USpace,
            "javaLetter" | "javaAlphabetic" => Name::ULetter,
            "javaDigit" => Name::UDigit,
            "javaLetterOrDigit" => Name::UAlnum,
            _ => match short.to_ascii_lowercase().as_str() {
                "letter" => Name::ULetter,
                "lowercase" => Name::ULower,
                "uppercase" => Name::UUpper,
                "titlecase" => Name::UTitle,
                "alphabetic" => Name::UAlpha,
                "digit" => Name::UDigit,
                "control" => Name::UControl,
                "white_space" | "whitespace" => Name::USpace,
                "ideographic" => Name::Ideographic,
                "latin" => Name::Latin,
                "cyrillic" => Name::Cyrillic,
                "greek" => Name::Greek,
                "arabic" => Name::Arabic,
                "hebrew" => Name::Hebrew,
                "han" => Name::Han,
                "hiragana" => Name::Hiragana,
                "katakana" => Name::Katakana,
                "hangul" => Name::Hangul,
                "thai" => Name::Thai,
                _ => {
                    let what = format!("Unknown character property name {{{name}}}");
                    return self.bad(&what, self.i - 1);
                }
            },
        }))
    }

    /// After `[`.
    fn class(&mut self) -> P<Set> {
        self.depth += 1;
        if self.depth > DEEPEST {
            return self.bad("Pattern is nested too deeply", self.i);
        }
        let not = self.c.get(self.i) == Some(&'^');
        self.i += not as usize;
        let mut and: Vec<Set> = Vec::new();
        let mut or: Vec<Set> = Vec::new();
        let mut first = true;
        loop {
            let Some(c) = self.peek() else {
                return self.bad("Unclosed character class", self.c.len() - 1);
            };
            self.i += 1;
            match c {
                ']' if !first => break,
                '[' => {
                    let s = self.class()?;
                    or.push(s);
                }
                '&' if self.c.get(self.i) == Some(&'&') => {
                    while self.c.get(self.i) == Some(&'&') {
                        self.i += 1;
                    }
                    let left = self.one_of(std::mem::take(&mut or))?;
                    and.extend(Some(left).filter(|l| !matches!(l, Set::Or(l) if l.is_empty())));
                }
                c => {
                    let from = match c {
                        '\\' if self.c.get(self.i) == Some(&'Q') => {
                            self.i += 1;
                            while self.i < self.c.len() && !self.c[self.i..].starts_with(&['\\', 'E']) {
                                or.push(Set::One(self.c[self.i] as u32));
                                self.i += 1;
                            }
                            self.i = (self.i + 2).min(self.c.len());
                            first = false;
                            continue;
                        }
                        '\\' => {
                            let Some(c) = self.c.get(self.i).copied() else {
                                return self.bad("Unclosed character class", self.c.len() - 1);
                            };
                            self.i += 1;
                            self.escaped(c)?
                        }
                        c => Set::One(c as u32),
                    };
                    let range =
                        self.c.get(self.i) == Some(&'-') && !matches!(self.c.get(self.i + 1), Some(']' | '[') | None);
                    match from {
                        Set::One(a) if range => {
                            self.i += 1;
                            let c = self.c[self.i];
                            self.i += 1;
                            let to = match c {
                                '\\' => {
                                    let Some(c) = self.c.get(self.i).copied() else {
                                        return self.bad("Unclosed character class", self.c.len() - 1);
                                    };
                                    self.i += 1;
                                    self.escaped(c)?
                                }
                                c => Set::One(c as u32),
                            };
                            match to {
                                Set::One(b) if b >= a => or.push(Set::Range(a, b)),
                                _ => return self.bad("Illegal character range", self.i - 1),
                            }
                        }
                        s @ Set::One(_) => or.push(s),
                        s => or.push(self.folded(s)),
                    }
                }
            }
            first = false;
        }
        self.depth -= 1;
        let last = self.one_of(or)?;
        let all = match and.is_empty() {
            true if matches!(&last, Set::Or(l) if l.is_empty()) => return self.bad("Bad class syntax", self.i - 1),
            true => last,
            false => {
                // (`[a&&]` is `[a]`)
                if !matches!(&last, Set::Or(l) if l.is_empty()) {
                    and.push(last);
                }
                Set::And(and)
            }
        };
        Ok(if not { Set::Not(Box::new(all)) } else { all })
    }
}

/// The least and most units a node reads; `None`: no end is known.
fn most(n: &Node) -> Option<usize> {
    Some(match n {
        Node::Empty | Node::Look(..) => 0,
        Node::Set(_) => 2,
        Node::Seq(l) => l.iter().try_fold(0usize, |all, n| Some(all.saturating_add(most(n)?)))?,
        Node::Alt(l) => l
            .iter()
            .map(most)
            .collect::<Option<Vec<_>>>()?
            .into_iter()
            .max()
            .unwrap_or(0),
        Node::Group(_, n) | Node::Atomic(n) => most(n)?,
        Node::Repeat(n, _, m, ..) if *m < u32::MAX => most(n)?.saturating_mul(*m as usize),
        Node::Inst(I::Break) => 2,
        // (one letter any number of times is taken all the same)
        Node::Repeat(n, ..) => match &**n {
            Node::Set(_) => usize::MAX,
            Node::Group(_, n) if matches!(**n, Node::Set(_)) => usize::MAX,
            _ => return None,
        },
        Node::Inst(I::Back(..)) => return None,
        Node::Inst(_) => 0,
    })
}

fn least(n: &Node) -> usize {
    match n {
        Node::Set(_) | Node::Inst(I::Break) => 1,
        Node::Seq(l) => l.iter().map(least).sum(),
        Node::Alt(l) => l.iter().map(least).min().unwrap_or(0),
        Node::Group(_, n) | Node::Atomic(n) => least(n),
        Node::Repeat(n, m, ..) => least(n).saturating_mul(*m as usize),
        _ => 0,
    }
}

#[derive(Default)]
struct Maker {
    code: Vec<I>,
    counters: usize,
}

impl Maker {
    fn put(&mut self, i: I) -> usize {
        self.code.push(i);
        self.code.len() - 1
    }

    fn node(&mut self, n: &Node) -> P<()> {
        if self.code.len() > LONGEST {
            return Err("Pattern too large".into());
        }
        match n {
            Node::Empty => {}
            Node::Set(Set::One(c)) => drop(self.put(I::Lit(*c))),
            Node::Set(s) => drop(self.put(I::Set(s.clone()))),
            Node::Inst(i) => drop(self.put(i.clone())),
            Node::Seq(l) => l.iter().try_for_each(|n| self.node(n))?,
            Node::Alt(l) => {
                let mut ends = Vec::new();
                for (i, n) in l.iter().enumerate() {
                    if i + 1 == l.len() {
                        self.node(n)?;
                        break;
                    }
                    let split = self.put(I::Done);
                    self.node(n)?;
                    ends.push(self.put(I::Done));
                    self.code[split] = I::Split(split + 1, self.code.len());
                }
                let here = self.code.len();
                ends.into_iter().for_each(|e| self.code[e] = I::Jump(here));
            }
            Node::Group(n, inner) => {
                self.put(I::Save(n * 2));
                self.node(inner)?;
                self.put(I::Save(n * 2 + 1));
            }
            Node::Atomic(inner) => {
                let at = self.put(I::Done);
                self.node(inner)?;
                self.put(I::Done);
                self.code[at] = I::Atomic(self.code.len());
            }
            Node::Look(is, behind, inner) => {
                let at = self.put(I::Done);
                self.node(inner)?;
                self.put(I::Done);
                let far = behind.then(|| (least(inner), most(inner).unwrap_or(usize::MAX)));
                self.code[at] = I::Look(*is, far, self.code.len());
            }
            Node::Repeat(inner, a, b, _, true) => {
                let at = self.put(I::Done);
                self.repeat(inner, *a, *b, true)?;
                self.put(I::Done);
                self.code[at] = I::Atomic(self.code.len());
            }
            Node::Repeat(inner, a, b, greedy, _) => self.repeat(inner, *a, *b, *greedy)?,
        }
        Ok(())
    }

    fn repeat(&mut self, inner: &Node, a: u32, b: u32, greedy: bool) -> P<()> {
        let way = |body: usize, out: usize| {
            if greedy {
                I::Split(body, out)
            } else {
                I::Split(out, body)
            }
        };
        let empty = least(inner) == 0;
        match (a, b) {
            (0 | 1, u32::MAX) => {
                // (`x+` is `x` and back to it)
                let start = self.code.len();
                let split = (a == 0).then(|| self.put(I::Done));
                let body = self.code.len();
                let mark = empty.then(|| {
                    self.counters += 1;
                    self.put(I::Mark(self.counters - 1));
                    self.counters - 1
                });
                self.node(inner)?;
                mark.map(|m| self.put(I::Moved(m)));
                match split {
                    Some(s) => {
                        self.put(I::Jump(start));
                        self.code[s] = way(body, self.code.len());
                    }
                    None => {
                        let here = self.code.len();
                        self.put(way(body, here + 1));
                    }
                }
            }
            (0, 1) => {
                let split = self.put(I::Done);
                self.node(inner)?;
                self.code[split] = way(split + 1, self.code.len());
            }
            _ => {
                let c = self.counters;
                self.counters += 2;
                self.put(I::Zero(c));
                let jump = self.put(I::Done);
                let body = self.code.len();
                if empty {
                    self.put(I::Mark(c + 1));
                }
                self.node(inner)?;
                // (a turn that reads nothing is the last, also of those there have to be: the others may read nothing too)
                if empty {
                    self.put(I::Moved(c + 1));
                }
                self.code[jump] = I::Jump(self.code.len());
                self.put(I::Loop(c, a, b, greedy, body));
            }
        }
        Ok(())
    }
}

impl Name {
    fn has(self, c: u32) -> bool {
        let ch = char::from_u32(c).unwrap_or('\u{fffd}');
        let ascii = c < 128;
        let ranges = |r: &[(u32, u32)]| r.iter().any(|(a, b)| (*a..=*b).contains(&c));
        match self {
            Name::Digit => ch.is_ascii_digit(),
            Name::Word => ch.is_ascii_alphanumeric() || c == '_' as u32,
            Name::Space => matches!(c, 9..=13 | 32),
            Name::Blank => matches!(
                c,
                9 | 32 | 0xa0 | 0x1680 | 0x180e | 0x2000..=0x200a | 0x202f | 0x205f | 0x3000
            ),
            Name::Vertical => matches!(c, 10..=13 | 0x85 | 0x2028 | 0x2029),
            Name::Lower => ch.is_ascii_lowercase(),
            Name::Upper => ch.is_ascii_uppercase(),
            Name::Alpha => ch.is_ascii_alphabetic(),
            Name::Alnum => ch.is_ascii_alphanumeric(),
            Name::Punct => ch.is_ascii_punctuation(),
            Name::Graph => ch.is_ascii_graphic(),
            Name::Print => ch.is_ascii_graphic() || c == 32,
            Name::Cntrl => ascii && ch.is_ascii_control(),
            Name::Hex => ch.is_ascii_hexdigit(),
            Name::Ascii => ascii,
            Name::ULower => ch.is_lowercase(),
            Name::UUpper => ch.is_uppercase(),
            Name::UTitle => matches!(c, 0x1c5 | 0x1c8 | 0x1cb | 0x1f2),
            Name::UAlpha | Name::ULetter => ch.is_alphabetic(),
            Name::UDigit => ascii && ch.is_ascii_digit() || !ascii && crate::painless::text::digit_of(c).is_some(),
            Name::UAlnum => ch.is_alphanumeric(),
            Name::USpace => ch.is_whitespace(),
            Name::UWord => ch.is_alphanumeric() || c == '_' as u32 || Name::UMark.has(c),
            Name::UMark => {
                ranges(&[
                    (0x300, 0x36f),
                    (0x483, 0x489),
                    (0x591, 0x5bd),
                    (0x64b, 0x65f),
                    (0x1ab0, 0x1aff),
                ]) || ranges(&[(0x1dc0, 0x1dff), (0x20d0, 0x20ff), (0xfe20, 0xfe2f)])
            }
            Name::UControl => ch.is_control(),
            Name::Ideographic | Name::Han => {
                ranges(&[(0x2e80, 0x2fd5), (0x3005, 0x3007), (0x3021, 0x3029)])
                    || ranges(&[(0x3400, 0x4dbf), (0x4e00, 0x9fff), (0xf900, 0xfaff), (0x20000, 0x323af)])
            }
            Name::Latin => {
                ch.is_ascii_alphabetic()
                    || matches!(c, 0xaa | 0xba)
                    || ch.is_alphabetic()
                        && ranges(&[(0xc0, 0x2b8), (0x1e00, 0x1eff), (0xff21, 0xff5a), (0x2c60, 0x2c7f)])
            }
            Name::Cyrillic => ranges(&[(0x400, 0x52f), (0x1c80, 0x1c88), (0x2de0, 0x2dff), (0xa640, 0xa69f)]),
            Name::Greek => ranges(&[
                (0x370, 0x373),
                (0x375, 0x377),
                (0x37a, 0x37d),
                (0x384, 0x3ff),
                (0x1f00, 0x1fff),
            ]),
            Name::Arabic => ranges(&[
                (0x600, 0x604),
                (0x606, 0x6ff),
                (0x750, 0x77f),
                (0x8a0, 0x8ff),
                (0xfb50, 0xfdff),
            ]),
            Name::Hebrew => ranges(&[(0x591, 0x5f4), (0xfb1d, 0xfb4f)]),
            Name::Hiragana => ranges(&[(0x3041, 0x3096), (0x309d, 0x309f)]),
            Name::Katakana => ranges(&[(0x30a1, 0x30fa), (0x30fd, 0x30ff), (0x31f0, 0x31ff), (0xff66, 0xff9d)]),
            Name::Hangul => ranges(&[(0x1100, 0x11ff), (0x3131, 0x318e), (0xac00, 0xd7a3)]),
            Name::Thai => ranges(&[(0xe01, 0xe3a), (0xe40, 0xe5b)]),
        }
    }
}

fn lower(c: u32) -> u32 {
    let one = |c: char| {
        let mut l = c.to_lowercase();
        l.next().filter(|_| l.next().is_none()).unwrap_or(c)
    };
    char::from_u32(c).map_or(c, |c| one(c) as u32)
}

/// The letters of a general category of Unicode, by its short name (`Sc`; `L` for all kinds of letters).
fn category(name: &str) -> Option<Set> {
    const ALL: [&str; 37] = [
        "c", "cc", "cf", "cn", "co", "l", "lc", "ll", "lm", "lo", "lt", "lu", "m", "mc", "me", "mn", "n", "nd", "nl",
        "no", "p", "pc", "pd", "pe", "pf", "pi", "po", "ps", "s", "sc", "sk", "sm", "so", "z", "zl", "zp", "zs",
    ];
    type Table = std::sync::OnceLock<Vec<(u32, u32)>>;
    static TABLES: [Table; ALL.len()] = [const { Table::new() }; ALL.len()];
    let i = ALL.iter().position(|c| name.eq_ignore_ascii_case(c))?;
    let made = || {
        let all = match regex_syntax::parse(&format!("\\p{{gc={name}}}")).map(|h| h.into_kind()) {
            Ok(regex_syntax::hir::HirKind::Class(regex_syntax::hir::Class::Unicode(all))) => all,
            _ => return Vec::new(),
        };
        all.ranges()
            .iter()
            .map(|r| (r.start() as u32, r.end() as u32))
            .collect()
    };
    Some(Set::Ranges(TABLES[i].get_or_init(made).clone()))
}

fn upper(c: u32) -> u32 {
    let one = |c: char| {
        let mut l = c.to_uppercase();
        l.next().filter(|_| l.next().is_none()).unwrap_or(c)
    };
    char::from_u32(c).map_or(c, |c| one(c) as u32)
}

/// The other case of a letter of ASCII.
fn other_case(c: u32) -> u32 {
    match c {
        0x41..=0x5a | 0x61..=0x7a => c ^ 32,
        c => c,
    }
}

impl Set {
    fn has(&self, c: u32) -> bool {
        match self {
            Set::Any => true,
            Set::One(x) => *x == c,
            Set::Range(a, b) => (*a..=*b).contains(&c),
            Set::Ranges(l) => l
                .partition_point(|r| r.0 <= c)
                .checked_sub(1)
                .is_some_and(|i| c <= l[i].1),
            Set::Named(n) => n.has(c),
            Set::Not(s) => !s.has(c),
            Set::Or(l) => l.iter().any(|s| s.has(c)),
            Set::And(l) => l.iter().all(|s| s.has(c)),
            Set::Fold(s, all) => {
                s.has(c)
                    || match all {
                        true => {
                            let u = upper(c);
                            s.has(u) || s.has(lower(u))
                        }
                        false => s.has(other_case(c)),
                    }
            }
        }
    }
}

fn ends_line(c: u32, unix: bool) -> bool {
    c == 10 || !unix && matches!(c, 13 | 0x85 | 0x2028 | 0x2029)
}

/// The places of the groups of a match: `usize::MAX` where there is none.
pub type Found = Vec<usize>;

enum Undo {
    /// goes on there
    To(usize, usize),
    Group(usize, usize),
    Open(usize, usize),
    Count(usize, usize),
}

/// A match under way over a text of UTF-16.
pub struct Run<'r> {
    re: &'r Regex,
    s: &'r [u16],
    groups: Found,
    /// where the groups begin that are not at their end yet
    open: Vec<usize>,
    counts: Vec<usize>,
    back: Vec<Undo>,
    /// how much room of it is counted
    room: usize,
    /// where the match before ended
    pub from: usize,
    /// the part of the text it is in
    pub range: (usize, usize),
    read: usize,
    /// the steps of this start that are counted already
    told: usize,
}

impl Regex {
    /// The error is the text of `PatternSyntaxException`.
    pub fn new(pattern: &str, flags: &str, limited: bool) -> Result<Regex, String> {
        let mut f = 0;
        for c in flags.chars() {
            f |= match c {
                'c' => CANON,
                'i' => CASE,
                'l' => LITERAL,
                'm' => MULTILINE,
                's' => DOTALL,
                'U' => UNICODE | UNICODE_CASE,
                'u' => UNICODE_CASE,
                'x' => COMMENTS,
                _ => 0,
            };
        }
        Regex::with(pattern, f, limited)
    }

    pub fn with(pattern: &str, flags: u32, limited: bool) -> Result<Regex, String> {
        let mut p = Parser {
            c: pattern.chars().collect(),
            i: 0,
            flags,
            groups: 1,
            names: Vec::new(),
            depth: 0,
        };
        let tree = match flags & LITERAL != 0 {
            true => Node::Seq(p.c.iter().map(|c| p.letter(*c as u32)).collect()),
            false => {
                let tree = p.alternatives()?;
                if p.i < p.c.len() {
                    return p.bad("Unmatched closing ')'", p.i.wrapping_sub(1));
                }
                tree
            }
        };
        let mut m = Maker::default();
        m.node(&tree)?;
        m.put(I::Done);
        Ok(Regex {
            pattern: pattern.into(),
            flags,
            code: m.code,
            groups: p.groups,
            counters: m.counters,
            names: p.names,
            limited,
        })
    }

    pub fn run<'r>(&'r self, s: &'r [u16]) -> Run<'r> {
        Run {
            re: self,
            s,
            groups: vec![usize::MAX; self.groups * 2],
            open: vec![0; self.groups],
            counts: vec![0; self.counters],
            back: Vec::new(),
            room: 0,
            from: 0,
            range: (0, s.len()),
            read: 0,
            told: 0,
        }
    }
}

impl Run<'_> {
    /// What was read of the text so far, for a next run over it.
    pub fn read(mut self, before: usize) -> Self {
        self.read = before;
        self
    }

    pub fn reads(&self) -> usize {
        self.read
    }

    /// The character at a place and how many units it takes.
    #[inline]
    fn at(&mut self, i: usize) -> EsResult<Option<(u32, usize)>> {
        if i >= self.range.1 {
            return Ok(None);
        }
        self.read += 1;
        if self.re.limited && self.read > FACTOR * self.s.len() {
            return Err(self.too_many());
        }
        let a = self.s[i] as u32;
        if (0xd800..0xdc00).contains(&a) && i + 1 < self.range.1 {
            let b = self.s[i + 1] as u32;
            if (0xdc00..0xe000).contains(&b) {
                return Ok(Some((0x10000 + ((a - 0xd800) << 10) + (b - 0xdc00), 2)));
            }
        }
        Ok(Some((a, 1)))
    }

    fn too_many(&self) -> crate::error::EsError {
        const SHOWN: usize = 64;
        let n = self.s.len();
        let text = |l: &[u16]| String::from_utf16_lossy(l);
        let shown = match n <= SHOWN {
            true => text(self.s),
            false => format!(
                "{}...{}",
                text(&self.s[..SHOWN / 2 - 1]),
                text(&self.s[n - (SHOWN / 2 - 2)..])
            ),
        };
        super::EsError::new(
            429,
            "circuit_breaking_exception",
            format!(
                "[scripting] Regular expression considered too many characters, pattern: [{}], limit factor: [{FACTOR}], \
                 char limit: [{}], count: [{}], wrapped: [{shown}], this limit can be changed by changed by the \
                 [script.painless.regex.limit-factor] setting",
                self.re.pattern,
                FACTOR * n,
                self.read
            ),
        )
    }

    /// The first match from `from` on.
    pub fn find(&mut self, from: usize) -> EsResult<Option<Found>> {
        let mut i = from;
        while i <= self.range.1 {
            // (a first letter that is not there needs no start)
            if let I::Lit(c) = self.re.code[0] {
                match self.at(i)? {
                    None => return Ok(None),
                    Some((x, n)) if x != c => {
                        i += n;
                        work_checked(1)?;
                        continue;
                    }
                    // (it is read again)
                    _ => self.read -= 1,
                }
            }
            if let Some(f) = self.here(i, false)? {
                return Ok(Some(f));
            }
            // (a character of two units is not begun in its middle)
            let of = |at: usize| self.s.get(at).filter(|_| at < self.range.1).copied().unwrap_or(0);
            let pair = (0xD800..0xDC00).contains(&of(i)) && (0xDC00..0xE000).contains(&of(i + 1));
            i += 1 + pair as usize;
        }
        Ok(None)
    }

    /// A match that begins at `from`, and reads all there is if `whole`.
    pub fn here(&mut self, from: usize, whole: bool) -> EsResult<Option<Found>> {
        self.groups.fill(usize::MAX);
        self.back.clear();
        let mut steps = self.listed();
        self.told = 0;
        let end = self.go(0, from, whole.then_some(self.range.1), &mut steps)?;
        work_checked(steps - self.told + 1)?;
        if end.is_some() {
            made(self.groups.len() * 8);
        }
        Ok(end.map(|e| {
            self.groups[0] = from;
            self.groups[1] = e;
            self.groups.clone()
        }))
    }

    /// The steps it is to go over the places of all groups: a pattern may have thousands.
    fn listed(&self) -> usize {
        self.groups.len() / 8
    }

    fn word(&self, i: usize, all: bool) -> bool {
        let is = |c: u16| Name::Word.has(c as u32) || c > 127 && all && Name::UWord.has(c as u32);
        self.s.get(i).is_some_and(|c| is(*c))
    }

    /// Puts back what was changed since there were `n` places to go back to.
    fn undo(&mut self, n: usize) {
        while self.back.len() > n {
            match self.back.pop() {
                Some(Undo::Group(n, v)) => self.groups[n] = v,
                Some(Undo::Open(n, v)) => self.open[n] = v,
                Some(Undo::Count(n, v)) => self.counts[n] = v,
                Some(Undo::To(..)) | None => {}
            }
        }
    }

    /// Runs from an instruction to the [`I::Done`] of its part, which has to be at `end` if one is given; what it could go back to within it is gone then.
    fn go(&mut self, mut pc: usize, mut i: usize, end: Option<usize>, steps: &mut usize) -> EsResult<Option<usize>> {
        let base = self.back.len();
        let (lo, hi) = self.range;
        let re = self.re;
        loop {
            *steps += 1;
            if *steps >= self.told + 4096 {
                work_checked(*steps - self.told)?;
                self.told = *steps;
                if self.back.len() > MAX_BACK {
                    return Err(super::err("the regular expression goes back too far"));
                }
                let room = self.back.capacity();
                if room > self.room {
                    let more = room - std::mem::replace(&mut self.room, room);
                    made_for_now(more * std::mem::size_of::<Undo>())?;
                }
            }
            let on = match &re.code[pc] {
                I::Lit(c) => match self.at(i)? {
                    Some((x, n)) if x == *c => {
                        i += n;
                        true
                    }
                    _ => false,
                },
                I::Set(s) => match self.at(i)? {
                    Some((x, n)) if s.has(x) => {
                        i += n;
                        true
                    }
                    _ => false,
                },
                I::Split(a, b) => {
                    self.back.push(Undo::To(*b, i));
                    pc = *a;
                    continue;
                }
                I::Jump(to) => {
                    pc = *to;
                    continue;
                }
                I::Save(n) => {
                    // (until its end is there, a group is what it was the turn before)
                    let g = *n / 2;
                    if *n % 2 == 0 {
                        self.back.push(Undo::Open(g, self.open[g]));
                        self.open[g] = i;
                    } else {
                        for (k, v) in [(*n - 1, self.open[g]), (*n, i)] {
                            self.back.push(Undo::Group(k, self.groups[k]));
                            self.groups[k] = v;
                        }
                    }
                    true
                }
                I::Zero(c) => {
                    self.back.push(Undo::Count(*c, self.counts[*c]));
                    self.counts[*c] = 0;
                    true
                }
                I::Mark(c) => {
                    self.back.push(Undo::Count(*c, self.counts[*c]));
                    self.counts[*c] = i;
                    true
                }
                I::Moved(c) => {
                    if self.counts[*c] == i {
                        // (out of the loop: past its way back)
                        pc = match re.code[pc + 1] {
                            I::Jump(start) => match re.code[start] {
                                I::Split(a, b) => a.max(b),
                                _ => pc + 2,
                            },
                            _ => pc + 2,
                        };
                        continue;
                    }
                    true
                }
                I::Loop(c, least, most, greedy, body) => {
                    let n = self.counts[*c] as u32;
                    let turn = |run: &mut Self| {
                        run.back.push(Undo::Count(*c, n as usize));
                        run.counts[*c] = n as usize + 1;
                    };
                    if n < *least || n < *most && *greedy {
                        if n >= *least {
                            self.back.push(Undo::To(pc + 1, i));
                        }
                        turn(self);
                        pc = *body;
                        continue;
                    }
                    if n < *most {
                        // (one more turn if what follows fails: by this very instruction)
                        self.back.push(Undo::To(usize::MAX - pc, i));
                    }
                    true
                }
                I::Start(lines, unix) => {
                    // (with `m` it is no match at the end of the text, also when that is empty)
                    i == lo && !(*lines && i == self.s.len())
                        || *lines && i < hi && {
                            let c = self.s[i - 1];
                            ends_line(c as u32, *unix) && !(c == 13 && self.s[i] == 10)
                        }
                }
                I::End(lines, unix) => {
                    let ends = |i: usize| {
                        let c = self.s[i];
                        ends_line(c as u32, *unix) && !(c == 10 && !*unix && i > lo && self.s[i - 1] == 13)
                    };
                    i == hi
                        || *lines && ends(i)
                        || ends(i) && (i + 1 == hi || i + 2 == hi && self.s[i] == 13 && self.s[i + 1] == 10)
                }
                I::Last => i == hi,
                I::Word(is, all) => {
                    let (a, b) = (i > lo && self.word(i - 1, *all), i < hi && self.word(i, *all));
                    (a != b) == *is
                }
                I::From => i == self.from,
                I::Break => match self.at(i)? {
                    Some((13, _)) => {
                        let two = i + 1 < hi && self.s[i + 1] == 10;
                        self.back.extend(two.then_some(Undo::To(pc + 1, i + 1)));
                        i += 1 + two as usize;
                        true
                    }
                    Some((10..=12 | 0x85 | 0x2028 | 0x2029, _)) => {
                        i += 1;
                        true
                    }
                    _ => false,
                },
                I::Back(n, fold, all) => {
                    let (a, b) = (self.groups.get(n * 2), self.groups.get(n * 2 + 1));
                    match (a, b) {
                        (Some(&a), Some(&b)) if a != usize::MAX && b != usize::MAX && i + (b - a) <= hi => {
                            let mut same = true;
                            for k in 0..b - a {
                                self.read += 1;
                                let (x, y) = (self.s[a + k] as u32, self.s[i + k] as u32);
                                same = x == y
                                    || *fold && other_case(x) == y
                                    || *fold && *all && lower(upper(x)) == lower(upper(y));
                                if !same {
                                    break;
                                }
                            }
                            if self.re.limited && self.read > FACTOR * self.s.len() {
                                return Err(self.too_many());
                            }
                            *steps += b - a;
                            i += if same { b - a } else { 0 };
                            same
                        }
                        _ => false,
                    }
                }
                I::Atomic(next) => {
                    super::stack()?;
                    match self.go(pc + 1, i, None, steps)? {
                        Some(end) => {
                            i = end;
                            pc = *next;
                            continue;
                        }
                        None => false,
                    }
                }
                I::Look(is, behind, next) => {
                    super::stack()?;
                    let mut there = false;
                    let before = self.back.len();
                    match behind {
                        None => there = self.go(pc + 1, i, None, steps)?.is_some(),
                        Some((least, most)) => {
                            let last = i.saturating_sub(*most).max(lo);
                            let mut from = i.checked_sub(*least);
                            while let Some(f) = from.filter(|f| *f >= last && !there) {
                                there = self.go(pc + 1, f, Some(i), steps)?.is_some();
                                from = f.checked_sub(1);
                            }
                        }
                    }
                    if !*is {
                        self.undo(before);
                    }
                    if there == *is {
                        pc = *next;
                        continue;
                    }
                    false
                }
                I::Done => {
                    if end.is_none_or(|e| e == i) {
                        // (what was changed is undone if what is around it fails)
                        let mut kept = base;
                        for k in base..self.back.len() {
                            if !matches!(self.back[k], Undo::To(..)) {
                                self.back.swap(kept, k);
                                kept += 1;
                            }
                        }
                        self.back.truncate(kept);
                        return Ok(Some(i));
                    }
                    false
                }
            };
            if on {
                pc += 1;
                continue;
            }
            loop {
                if self.back.len() == base {
                    return Ok(None);
                }
                match self.back.pop() {
                    Some(Undo::To(p, at)) if p > re.code.len() => {
                        let p = usize::MAX - p;
                        if let I::Loop(c, _, _, _, body) = re.code[p] {
                            let n = self.counts[c];
                            self.back.push(Undo::Count(c, n));
                            self.counts[c] = n + 1;
                            (pc, i) = (body, at);
                        }
                        break;
                    }
                    Some(Undo::To(p, at)) => {
                        (pc, i) = (p, at);
                        break;
                    }
                    Some(Undo::Group(n, v)) => self.groups[n] = v,
                    Some(Undo::Open(n, v)) => self.open[n] = v,
                    Some(Undo::Count(n, v)) => self.counts[n] = v,
                    None => return Ok(None),
                }
            }
        }
    }
}

/// A `Matcher`.
#[derive(Debug)]
pub struct Matcher {
    pub re: std::rc::Rc<Regex>,
    pub text: std::rc::Rc<[u16]>,
    /// the match it is at
    pub found: Option<Found>,
    /// where the next one is looked for
    next: usize,
    from: usize,
    range: (usize, usize),
    read: usize,
    /// what `appendReplacement` copied so far
    pub copied: usize,
}

impl Matcher {
    pub fn new(re: std::rc::Rc<Regex>, text: &str) -> EsResult<Matcher> {
        made(text.len() * 2);
        check_made()?;
        let text: std::rc::Rc<[u16]> = text.encode_utf16().collect();
        Ok(Matcher {
            re,
            range: (0, text.len()),
            text,
            found: None,
            next: 0,
            from: 0,
            read: 0,
            copied: 0,
        })
    }

    pub fn reset(&mut self) {
        self.region(0, self.text.len());
    }

    pub fn region(&mut self, from: usize, to: usize) {
        self.range = (from, to);
        (self.next, self.from, self.copied, self.found) = (from, from, 0, None);
    }

    pub fn range(&self) -> (usize, usize) {
        self.range
    }

    pub fn find(&mut self) -> EsResult<bool> {
        if self.next > self.range.1 {
            self.found = None;
            return Ok(false);
        }
        let (re, text) = (self.re.clone(), self.text.clone());
        work_checked((re.groups * 2 + re.counters) / 8)?;
        let mut run = re.run(&text).read(self.read);
        (run.from, run.range) = (self.from, self.range);
        let found = run.find(self.next)?;
        self.read = run.reads();
        self.set(found);
        Ok(self.found.is_some())
    }

    /// `find(at)`: from a place of the text on, whatever was found before.
    pub fn find_from(&mut self, at: usize) -> EsResult<bool> {
        self.reset();
        (self.next, self.from) = (at, at);
        self.find()
    }

    fn set(&mut self, found: Option<Found>) {
        if let Some(f) = &found {
            // (an empty match is not found twice)
            self.next = f[1] + (f[1] == f[0]) as usize;
            self.from = f[1];
        }
        self.found = found;
    }

    /// `matches()`, or `lookingAt()`.
    pub fn at_start(&mut self, whole: bool) -> EsResult<bool> {
        let (re, text) = (self.re.clone(), self.text.clone());
        work_checked((re.groups * 2 + re.counters) / 8)?;
        let mut run = re.run(&text).read(self.read);
        (run.from, run.range) = (self.range.0, self.range);
        let found = run.here(self.range.0, whole)?;
        self.read = run.reads();
        self.set(found);
        Ok(self.found.is_some())
    }

    /// The place of a group of the match; `None`: it is not in it.
    pub fn group(&self, n: i64) -> EsResult<Option<(usize, usize)>> {
        let Some(f) = &self.found else {
            return Err(thrown("illegal_state_exception", "No match found"));
        };
        if n < 0 || n as usize >= self.re.groups {
            return Err(thrown("index_out_of_bounds_exception", format!("No group {n}")));
        }
        let (a, b) = (f[n as usize * 2], f[n as usize * 2 + 1]);
        Ok((a != usize::MAX && b != usize::MAX).then_some((a, b)))
    }

    pub fn named(&self, name: &str) -> EsResult<i64> {
        work_checked(self.re.names.len())?;
        let n = self.re.names.iter().find(|n| *n.0 == *name);
        n.map(|n| n.1 as i64)
            .ok_or_else(|| thrown("illegal_argument_exception", format!("No group with name <{name}>")))
    }

    pub fn piece(&self, a: usize, b: usize) -> String {
        String::from_utf16_lossy(&self.text[a..b])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each as `java.util.regex` has it.
    #[test]
    fn groups_ends_and_flags_are_those_of_java() {
        for (p, flags, s, all) in [
            // a group is what it was the turn before until it ends
            (r"(?:(a|b\1)c)+", "", "acbac", "acbac,ba"),
            (r"(?:(a|b\1)c)+", "", "acbbbb", "ac,a"),
            // a turn of nothing is the last
            ("(a*){2,}", "", "aab", "aa,"),
            (r"(\w*\s?){2,}", "", "foo bar", "foo bar,"),
            ("(a?){3,1000000}", "", "aab", "aa,"),
            // what stands before a place sees what is behind it
            (r"(?<=foo\b)bar", "", "foobar", "none"),
            (r"(?<=foo)bar", "", "foobar", "bar"),
            ("(?<=a$)b", "", "ab", "none"),
            ("(?<=a(?=b))b", "", "ab", "b"),
            ("(?<!a(?=b))b", "", "ab", "none"),
            // flags within an expression
            (r"(?U)\bя", "", "а я", "я"),
            (r"\bя", "", "а я", "none"),
            ("(?d)a$", "", "a\r", "none"),
            ("(?d)a$", "", "a\n", "a"),
            ("(?dm)^b", "", "a\rb", "none"),
            ("(?m)^b", "", "a\rb", "b"),
            ("a\u{b}b", "x", "ab", "ab"),
            ("a#c\rb", "x", "ab", "ab"),
            ("(?d)a#c\rb", "x", "ab", "a"),
        ] {
            let got = found(p, flags, s).map_or("none".into(), |g| g.join(","));
            assert_eq!(got, all, "/{p}/{flags} on {s:?}");
        }
    }

    /// Two hundred thousand places to go back to are some megabytes.
    #[test]
    fn what_a_match_may_go_back_to_is_counted() {
        let text = vec![b'a' as u16; 200_000];
        let re = Regex::new("(?:a|b)*", "", false).unwrap();
        let before = super::super::MADE.get().1;
        assert!(re.run(&text).find(0).unwrap().is_some());
        let more = super::super::MADE.get().1 - before;
        assert!(more >= 200_000 * std::mem::size_of::<Undo>(), "{more}");
    }

    fn found(p: &str, flags: &str, s: &str) -> Option<Vec<String>> {
        let text: Vec<u16> = s.encode_utf16().collect();
        let re = Regex::new(p, flags, false).unwrap();
        let f = re.run(&text).find(0).unwrap()?;
        Some(
            f.chunks(2)
                .map(|g| match g[0] {
                    usize::MAX => "-".into(),
                    a => String::from_utf16_lossy(&text[a..g[1]]),
                })
                .collect(),
        )
    }

    #[test]
    fn it_finds_what_java_does() {
        for (p, flags, s, want) in [
            ("b+", "", "abbbc", Some(&["bbb"][..])),
            ("b+?", "", "abbbc", Some(&["b"])),
            ("(a|ab)(c|bcd)(d*)", "", "abcd", Some(&["abcd", "a", "bcd", ""])),
            (
                "^(\\d{3})-(\\d{2,4})$",
                "",
                "123-4567",
                Some(&["123-4567", "123", "4567"]),
            ),
            ("[a-c&&[^b]]+", "", "bacab", Some(&["aca".split_at(0).1])),
            ("(?i)HeLLo", "", "say hello", Some(&["hello"])),
            ("hello", "i", "say HELLO", Some(&["HELLO"])),
            ("(?<y>\\d+)-\\k<y>", "", "12-13 14-14", Some(&["14-14", "14"])),
            ("(\\w)\\1", "", "abccd", Some(&["cc", "c"])),
            ("\\bcat\\b", "", "concat cat", Some(&["cat"])),
            ("(?<=\\$)\\d+", "", "a1 $23", Some(&["23"])),
            ("(?<=^a+)b", "", "aaab", Some(&["b"])),
            ("(?<!\\$)\\b\\d+", "", "$23 45", Some(&["45"])),
            ("a(?=b)", "", "acab", Some(&["a"])),
            ("a(?!c)", "", "acab", Some(&["a"])),
            ("(?>a+)ab", "", "aaab", None),
            ("a++b", "", "aaab", Some(&["aaab"])),
            ("(a*)*", "", "aab", Some(&["aa", ""])),
            ("(a|b)*c", "", "ababc", Some(&["ababc", "b"])),
            ("^b$", "m", "a\nb\nc", Some(&["b"])),
            ("a.c", "s", "a\nc", Some(&["a\nc"])),
            ("a.c", "", "a\nc", None),
            ("a b # c", "x", "ab", Some(&["ab"])),
            ("\\p{L}+", "", "12 żółw", Some(&["żółw"])),
            ("\\p{Sc}", "", "+^5€", Some(&["€"])),
            ("\\p{Pd}", "", ".,-", Some(&["-"])),
            ("\\p{No}", "", "5½", Some(&["½"])),
            ("\\p{Lo}\\p{Lm}?", "", "aก", Some(&["ก"])),
            ("\\p{LC}+", "", "กaB", Some(&["aB"])),
            ("\\P{IsCn}", "", "x", Some(&["x"])),
            ("[zyxa-cb-f]+", "", "--fxz", Some(&["fxz"])),
            ("[ZYX\\QA-\\E]+", "i", "bzxa-", Some(&["zxa-"])),
            ("[^b-dc]+", "", "bcdaz", Some(&["az"])),
            ("\\Qa.b\\E+", "", "a.bb", Some(&["a.bb"])),
            (".", "", "\u{1f600}x", Some(&["\u{1f600}"])),
            ("(x{2}){2}", "", "xxxxx", Some(&["xxxx", "xx"])),
            ("x{1,3}?y", "", "xxxxy", Some(&["xxxy"])),
        ] {
            let want: Option<Vec<String>> = want.map(|l| l.iter().map(|s| s.to_string()).collect());
            assert_eq!(found(p, flags, s), want, "{p}");
        }
    }

    #[test]
    fn what_is_no_pattern() {
        for (p, want) in [
            ("(", "Unclosed group near index 1"),
            ("[a", "Unclosed character class near index 1"),
            ("*a", "Dangling meta character '*' near index 0"),
            ("a{2", "Unclosed counted closure near index 3"),
            ("a)", "Unmatched closing ')' near index 0"),
            (
                "(?<=(ab)+)b",
                "Look-behind group does not have an obvious maximum length near index 8",
            ),
            ("a**", "Dangling meta character '*' near index 2"),
        ] {
            let e = Regex::new(p, "", true).unwrap_err();
            assert_eq!(e.lines().next().unwrap(), want, "{p}");
        }
    }

    #[test]
    fn one_that_goes_back_without_end_is_stopped() {
        let text: Vec<u16> = "a".repeat(40).encode_utf16().collect();
        let re = Regex::new("(a+)+b", "", true).unwrap();
        let e = re.run(&text).find(0).unwrap_err();
        assert!(e.reason.contains("considered too many characters"), "{}", e.reason);
        // (and one that no limit of characters holds, by the steps of the script)
        let re = Regex::new("(a+)+b", "", false).unwrap();
        let _counted = super::super::Counted::new();
        assert!(re.run(&text).find(0).is_err());
    }

    #[test]
    fn all_a_search_does_is_counted() {
        let cost = |p: &str, s: &str| {
            let text: Vec<u16> = s.encode_utf16().collect();
            let re = Regex::new(p, "", false).unwrap();
            let _counted = super::super::Counted::new();
            let _ = re.run(&text).find(0);
            super::super::WORK.get()
        };
        // each place it may begin at sets all groups back
        let text = "b".repeat(1000);
        let groups = |n: usize| cost(&format!(".a{}", "()".repeat(n)), &text);
        assert!(
            groups(8000) > 10 * groups(100) && groups(8000) > 500_000,
            "{}",
            groups(8000)
        );
        // a step that compares a long group is as many steps as the group is long
        let back = |n: usize| cost("^(a+)(?:\\1)*?c", &format!("{}b", "a".repeat(n)));
        assert!(back(4000) > 8 * back(1000), "{} {}", back(4000), back(1000));
    }
}
