//! `struct.pack`, `struct.unpack` and `struct.size` of scripts, as the library that Redis gives them has them.
use crate::script::{grow, lerr, too_many_results, MAX_RESULTS};
use mlua::{Lua, MultiValue, Table, Value};

/// A format, read letter by letter.
struct Format<'a> {
    f: &'a [u8],
    big: bool,
    align: usize,
}

/// The largest integer, in bytes.
const MOST: usize = 32;

impl<'a> Format<'a> {
    fn new(f: &'a [u8]) -> Format<'a> {
        Format {
            f,
            big: cfg!(target_endian = "big"),
            align: 1,
        }
    }

    fn number(&mut self, otherwise: usize) -> mlua::Result<usize> {
        let digits = self.f.iter().take_while(|c| c.is_ascii_digit()).count();
        if digits == 0 {
            return Ok(otherwise);
        }
        let n = std::str::from_utf8(&self.f[..digits]).ok().and_then(|n| n.parse().ok());
        self.f = &self.f[digits..];
        n.filter(|n| *n <= i32::MAX as usize)
            .ok_or_else(|| lerr("integral size overflow"))
    }

    /// The next letter that stands for a value, its size, and the bytes before it at the place `at`.
    fn next(&mut self, at: usize) -> mlua::Result<Option<(u8, usize, usize)>> {
        while let Some((&c, rest)) = self.f.split_first() {
            self.f = rest;
            let size = match c {
                b' ' => continue,
                b'>' | b'<' => {
                    self.big = c == b'>';
                    continue;
                }
                b'!' => {
                    let n = self.number(8)?;
                    if !n.is_power_of_two() {
                        return Err(lerr(format!("alignment {n} is not a power of 2")));
                    }
                    self.align = n;
                    continue;
                }
                b'b' | b'B' | b'x' => 1,
                b'h' | b'H' => 2,
                b'f' => 4,
                b'l' | b'L' | b'T' | b'd' => 8,
                b'i' | b'I' => {
                    let n = self.number(4)?;
                    if n > MOST {
                        return Err(lerr(format!("integral size {n} is larger than limit of {MOST}")));
                    }
                    n
                }
                b'c' => self.number(1)?,
                b's' => 0,
                c => return Err(lerr(format!("invalid format option '{}'", char::from(c)))),
            };
            let pad = match c {
                b'c' | b's' => 0,
                _ if size == 0 => 0,
                _ => {
                    let to = size.min(self.align);
                    // (a size that is no power of 2 as the library reckons it)
                    to.wrapping_sub(at & (to - 1)) & (to - 1)
                }
            };
            return Ok(Some((c, size, pad)));
        }
        Ok(None)
    }

    fn order(&self, b: &mut [u8]) {
        if !self.big {
            b.reverse();
        }
    }
}

/// `args`: the values, from 1 to `n`.
pub(crate) fn pack(lua: &Lua, f: &[u8], n: usize, args: &Table) -> mlua::Result<Vec<u8>> {
    let mut f = Format::new(f);
    let mut out = Vec::new();
    let mut arg = 0;
    while let Some((c, size, pad)) = f.next(out.len())? {
        grow(&mut out, pad + size.min(MOST) + 1)?;
        out.resize(out.len() + pad, 0);
        if c == b'x' {
            out.push(0);
            continue;
        }
        arg += 1;
        let v = match arg <= n {
            true => args.raw_get::<Value>(arg)?,
            false => Value::Nil,
        };
        let bad = |what: &str| {
            lerr(format!(
                "bad argument #{} to 'pack' ({what} expected, got {})",
                arg + 1,
                v.type_name()
            ))
        };
        if matches!(c, b'c' | b's') {
            let Some(s) = lua.coerce_string(v.clone())? else {
                return Err(bad("string"));
            };
            let s = s.as_bytes();
            let size = if size == 0 { s.len() } else { size };
            if s.len() < size {
                return Err(lerr(format!("bad argument #{} to 'pack' (string too short)", arg + 2)));
            }
            grow(&mut out, size + 1)?;
            out.extend_from_slice(&s[..size]);
            if c == b's' {
                out.push(0);
            }
            continue;
        }
        let Some(x) = lua.coerce_number(v.clone())? else {
            return Err(bad("number"));
        };
        match c {
            b'f' => {
                let mut b = (x as f32).to_be_bytes();
                f.order(&mut b);
                out.extend_from_slice(&b);
            }
            b'd' => {
                let mut b = x.to_be_bytes();
                f.order(&mut b);
                out.extend_from_slice(&b);
            }
            _ => {
                // (eight bytes of the number, and zeros before them where there are more)
                let bits = if x < 0.0 { x as i64 as u64 } else { x as u64 };
                let mut b = [0u8; MOST];
                b[MOST - 8..].copy_from_slice(&bits.to_be_bytes());
                let b = &mut b[MOST - size..];
                f.order(b);
                out.extend_from_slice(b);
            }
        }
    }
    Ok(out)
}

/// The values, and the place after the last of them.
pub(crate) fn unpack(lua: &Lua, f: &[u8], data: &[u8], from: i64) -> mlua::Result<MultiValue> {
    let Some(mut at) = from.checked_sub(1).and_then(|n| usize::try_from(n).ok()) else {
        return Err(lerr("bad argument #3 to 'unpack' (offset must be 1 or greater)"));
    };
    let mut f = Format::new(f);
    let short = || lerr("bad argument #2 to 'unpack' (data string too short)");
    let mut out: Vec<Value> = Vec::new();
    while let Some((c, size, pad)) = f.next(at)? {
        at += pad;
        let rest = data.get(at..).ok_or_else(short)?;
        let of = |n: usize| rest.get(..n).ok_or_else(short);
        if out.len() == MAX_RESULTS {
            return Err(too_many_results());
        }
        match c {
            b'x' => {
                of(1)?;
                at += 1;
            }
            b's' => {
                let n = rest.iter().position(|c| *c == 0);
                let n = n.ok_or_else(|| lerr("unfinished string in data"))?;
                out.push(Value::String(lua.create_string(&rest[..n])?));
                at += n + 1;
            }
            b'c' => {
                let mut size = size;
                if size == 0 {
                    size = match out.pop() {
                        Some(Value::Number(n)) => n as usize,
                        _ => return Err(lerr("format 'c0' needs a previous size")),
                    };
                }
                out.push(Value::String(lua.create_string(of(size)?)?));
                at += size;
            }
            _ => {
                let mut b = [0u8; MOST];
                let b = &mut b[..size];
                b.copy_from_slice(of(size)?);
                f.order(b);
                out.push(Value::Number(match c {
                    b'f' => f32::from_be_bytes([b[0], b[1], b[2], b[3]]) as f64,
                    b'd' => f64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]),
                    c => {
                        let n = b.iter().fold(0u64, |n, x| n << 8 | u64::from(*x));
                        match c.is_ascii_lowercase() && (1..=8).contains(&size) {
                            true => {
                                let up = 64 - 8 * size as u32;
                                ((n << up) as i64 >> up) as f64
                            }
                            false => n as f64,
                        }
                    }
                }));
                at += size;
            }
        }
    }
    out.push(Value::Number((at + 1) as f64));
    Ok(MultiValue::from_iter(out))
}

pub(crate) fn size(f: &[u8]) -> mlua::Result<f64> {
    let mut f = Format::new(f);
    let mut at = 0;
    while let Some((c, size, pad)) = f.next(at)? {
        if c == b's' || c == b'c' && size == 0 {
            let what = if c == b's' { "s" } else { "c0" };
            return Err(lerr(format!(
                "bad argument #1 to 'size' (option '{what}' has no fixed size)"
            )));
        }
        at += pad + size;
    }
    Ok(at as f64)
}
