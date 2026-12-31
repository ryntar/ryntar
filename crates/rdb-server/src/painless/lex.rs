//! The words of a script.
use std::rc::Rc;

use super::fault::Fault;

#[derive(Clone, Debug, PartialEq)]
pub enum T {
    /// a whole number as it is written, with the letter of its type
    Int(Box<str>),
    /// one with a point or an exponent
    Dec(Box<str>),
    Str(Rc<str>),
    Id(Rc<str>),
    /// the word of a primitive type, or `def`
    Type(&'static str),
    /// operators, brackets and the words of the language
    Op(&'static str),
    /// a pattern and its flags
    Regex(Box<str>, Box<str>),
    End,
}

#[derive(Clone, Debug)]
pub struct Tok {
    pub t: T,
    /// where it begins, in characters of Java
    pub at: u32,
    /// how it is written
    pub text: Box<str>,
}

const OPS: [&str; 57] = [
    ">>>=", ">>>", "<<=", ">>=", "===", "!==", "==~", "=~", "&=", "|=", "^=", "<<", ">>", "?.", "?:", "::", "->", "++",
    "--", "+=", "-=", "*=", "/=", "%=", "==", "!=", "<=", ">=", "&&", "||", "+", "-", "*", "/", "%", "<", ">", "!",
    "=", "?", ":", ".", ",", ";", "(", ")", "[", "]", "{", "}", "&", "|", "^", "~", "$", "@", "#",
];
const WORDS: [&str; 18] = [
    "if",
    "in",
    "else",
    "while",
    "do",
    "for",
    "continue",
    "break",
    "return",
    "new",
    "try",
    "catch",
    "throw",
    "this",
    "instanceof",
    "true",
    "false",
    "null",
];
const TYPES: [&str; 9] = [
    "def", "boolean", "byte", "short", "char", "int", "long", "float", "double",
];

fn lexer(reason: String, at: u32) -> Box<Fault> {
    // (what is no letter is written as in a script)
    let reason = reason.replace('\n', "\\n").replace('\r', "\\r").replace('\t', "\\t");
    Fault::illegal(reason, at).because("lexer_no_viable_alt_exception", None)
}

/// `free`: also what this node took before it read scripts as Elasticsearch does (see `check::Mode`).
pub fn lex(src: &str, free: bool) -> Result<Vec<Tok>, Box<Fault>> {
    let c: Vec<char> = src.chars().collect();
    let mut out: Vec<Tok> = Vec::with_capacity(c.len() / 3 + 1);
    let (mut i, mut at) = (0usize, 0u32);
    let text = |a: usize, b: usize| c[a..b.min(c.len())].iter().collect::<String>();
    // (a name or number: letters outside of ASCII are none)
    let wordy = |ch: char| ch.is_ascii_alphanumeric() || ch == '_' || (free && (ch == '$' || ch.is_alphanumeric()));
    while i < c.len() {
        let start = i;
        let ch = c[i];
        let peek = |n: usize| c.get(i + n).copied().unwrap_or('\0');
        let after_dot = matches!(
            out.last(),
            Some(Tok {
                t: T::Op("." | "?."),
                ..
            })
        );
        let token = if after_dot && !free && !(ch.is_ascii_alphanumeric() || ch == '_') {
            return Err(lexer(format!("unexpected character [{ch}]."), at));
        } else if matches!(ch, ' ' | '\t' | '\n' | '\r') || free && ch.is_whitespace() {
            i += 1;
            None
        } else if ch == '/' && peek(1) == '/' {
            while i < c.len() && !matches!(c[i], '\n' | '\r') {
                i += 1;
            }
            // (a comment ends with its line, which the last one of a script may not have)
            if i == c.len() && !free {
                let part = value_before(out.last()) as usize;
                return Err(lexer(
                    format!("unexpected character [{}].", text(start + part, i)),
                    at + part as u32,
                ));
            }
            None
        } else if ch == '/' && peek(1) == '*' {
            i += 2;
            while i + 1 < c.len() && !(c[i] == '*' && c[i + 1] == '/') {
                i += 1;
            }
            match regex(&c, start) {
                _ if i + 1 < c.len() || free => {
                    i = (i + 2).min(c.len());
                    None
                }
                // (a comment without an end may be a pattern)
                Ok((t, end)) if !value_before(out.last()) => {
                    i = end;
                    Some(t)
                }
                _ => return Err(lexer(format!("unexpected character [{}].", text(start, c.len())), at)),
            }
        } else if ch.is_ascii_digit() || (free && ch == '.' && peek(1).is_ascii_digit() && !after_dot) {
            Some(number(&c, &mut i, after_dot))
        } else if ch == '\'' || ch == '"' {
            let mut s = String::new();
            i += 1;
            loop {
                match c.get(i) {
                    None => return Err(lexer(format!("unexpected character [{}].", text(start, i)), at)),
                    Some(q) if *q == ch => break,
                    Some('\\') => {
                        i += 1;
                        s.push(match c.get(i) {
                            Some('\\') => '\\',
                            Some(q) if *q == ch => ch,
                            Some('n') if free => '\n',
                            Some('t') if free => '\t',
                            Some('r') if free => '\r',
                            Some(q) if free => *q,
                            _ => {
                                return Err(lexer(
                                    format!(
                                    "unexpected character [{}]. The only valid escape sequences in strings starting \
                                         with [{ch}] are [\\\\] and [\\{ch}].",
                                    text(start, i + 1)
                                ),
                                    at,
                                ))
                            }
                        });
                    }
                    Some(q) => s.push(*q),
                }
                i += 1;
            }
            i += 1;
            Some(T::Str(s.into()))
        } else if ch.is_ascii_alphabetic() || ch == '_' || (free && wordy(ch) && ch != '$') {
            while i < c.len() && wordy(c[i]) {
                i += 1;
            }
            let w = text(start, i);
            let known = |l: &[&'static str]| l.iter().find(|k| ***k == *w).copied().filter(|_| !after_dot);
            Some(match (known(&WORDS), known(&TYPES)) {
                (Some(k), _) => T::Op(k),
                (_, Some(k)) => T::Type(k),
                _ => T::Id(w.into()),
            })
        } else if ch == '/' && !value_before(out.last()) {
            match regex(&c, i) {
                Ok((t, end)) => {
                    i = end;
                    Some(t)
                }
                Err(end) => return Err(lexer(format!("unexpected character [{}].", text(start, end)), at)),
            }
        } else {
            let op = OPS.iter().find(|o| o.chars().enumerate().all(|(n, x)| peek(n) == x));
            match op.filter(|o| !matches!(**o, "@" | "#")) {
                Some(o) => {
                    i += o.len();
                    Some(T::Op(o))
                }
                None => return Err(lexer(format!("unexpected character [{ch}]."), at)),
            }
        };
        if let Some(t) = token {
            out.push(Tok {
                t,
                at,
                text: text(start, i).into(),
            });
        }
        at += c[start..i].iter().map(|x| x.len_utf16() as u32).sum::<u32>();
    }
    out.push(Tok {
        t: T::End,
        at,
        text: "<EOF>".into(),
    });
    Ok(out)
}

fn number(c: &[char], i: &mut usize, after_dot: bool) -> T {
    let start = *i;
    let at = |n: usize| c.get(n).copied().unwrap_or('\0');
    let digits = |mut n: usize, ok: &dyn Fn(char) -> bool| {
        while ok(at(n)) {
            n += 1;
        }
        n
    };
    let dec = |x: char| x.is_ascii_digit();
    let word = |a: usize, b: usize| c[a..b].iter().collect::<String>().into_boxed_str();
    if after_dot {
        *i = if at(*i) == '0' { *i + 1 } else { digits(*i, &dec) };
        return T::Int(word(start, *i));
    }
    if at(*i) == '0' && matches!(at(*i + 1), 'x' | 'X') && at(*i + 2).is_ascii_hexdigit() {
        *i = digits(*i + 2, &|x| x.is_ascii_hexdigit());
        *i += matches!(at(*i), 'l' | 'L') as usize;
        return T::Int(word(start, *i));
    }
    if at(*i) == '0' && matches!(at(*i + 1), '0'..='7') {
        *i = digits(*i + 1, &|x| matches!(x, '0'..='7'));
        *i += matches!(at(*i), 'l' | 'L') as usize;
        return T::Int(word(start, *i));
    }
    *i = if at(*i) == '0' { *i + 1 } else { digits(*i, &dec) };
    let mut whole = true;
    if at(*i) == '.' && dec(at(*i + 1)) {
        *i = digits(*i + 1, &dec);
        whole = false;
    }
    if matches!(at(*i), 'e' | 'E') && (dec(at(*i + 1)) || matches!(at(*i + 1), '+' | '-') && dec(at(*i + 2))) {
        *i = digits(*i + 2, &dec);
        whole = false;
    }
    *i += (matches!(at(*i), 'f' | 'F' | 'd' | 'D') || whole && matches!(at(*i), 'l' | 'L')) as usize;
    let w = word(start, *i);
    match whole {
        true => T::Int(w),
        false => T::Dec(w),
    }
}

/// A slash after a value divides it, any other begins a pattern.
fn value_before(before: Option<&Tok>) -> bool {
    matches!(
        before.map(|t| &t.t),
        Some(T::Op("}" | ")" | "]") | T::Int(_) | T::Dec(_) | T::Id(_))
    )
}

/// The pattern that begins at `start` and where it ends; an error with the end of what is none.
fn regex(c: &[char], start: usize) -> Result<(T, usize), usize> {
    let mut i = start + 1;
    // (a slash that is escaped ends it where no other does)
    let mut escaped = None;
    loop {
        match c.get(i) {
            None | Some('\n') => match escaped {
                Some(end) => {
                    i = end;
                    break;
                }
                None => return Err(i.min(c.len())),
            },
            Some('/') if i > start + 1 => break,
            Some('/') => return Err(i + 1),
            Some('\\') => {
                if c.get(i + 1) == Some(&'/') {
                    escaped = Some(i + 1);
                }
                i += 2;
            }
            Some(_) => i += 1,
        }
    }
    let end = i;
    i += 1;
    while matches!(c.get(i), Some('c' | 'i' | 'l' | 'm' | 's' | 'U' | 'u' | 'x')) {
        i += 1;
    }
    let word = |a: usize, b: usize| c[a..b].iter().collect::<String>().into_boxed_str();
    Ok((T::Regex(word(start + 1, end), word(end + 1, i)), i))
}
