//! Bits of strings: `SETBIT`, `GETBIT`, `BITCOUNT`, `BITPOS`, `BITOP`, `BITFIELD`, `BITFIELD_RO`, as in Redis
//! (bitops.c): bit 0 is the highest bit of the first byte.
use super::syntax;
use crate::ctx::{note, Ctx};
use crate::num::parse_i64;
use crate::resp::Reply;
use crate::types::{Bytes, Value};

/// The largest string (`proto-max-bulk-len`).
const MAX_BYTES: u64 = 512 << 20;

/// A bit offset; `#n` counts in fields of `bits` bits (BITFIELD).
fn bit_offset(b: &[u8], hash_bits: Option<u64>) -> Result<u64, Reply> {
    let err = || Reply::err("ERR bit offset is not an integer or out of range");
    let (b, mul) = match (b.first(), hash_bits) {
        (Some(b'#'), Some(n)) => (&b[1..], n as i64),
        _ => (b, 1),
    };
    let v = parse_i64(b).ok_or_else(err)?.checked_mul(mul).ok_or_else(err)?;
    if v < 0 || (v as u64 >> 3) >= MAX_BYTES {
        return Err(err());
    }
    Ok(v as u64)
}

/// The string of `key` for reading: None when missing, Err when another type.
fn read<'c>(c: &'c mut Ctx, key: &[u8]) -> Result<Option<&'c Bytes>, Reply> {
    c.str_of(key)
}

/// The string of `key` grown with zero bytes to hold bit `maxbit`; whether it was created or grew.
fn write<'c>(c: &'c mut Ctx, key: &[u8], maxbit: u64) -> Result<(&'c mut Bytes, bool), Reply> {
    let need = (maxbit >> 3) as usize + 1;
    let existed = c.str_of(key)?.map(|s| s.len());
    let s = c.str_grow(key, need)?;
    let grew = existed.is_none_or(|n| n < need);
    if s.len() < need {
        s.resize(need, 0);
    }
    Ok((s, grew))
}

pub fn setbit(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let off = match bit_offset(&a[2], None) {
        Ok(o) => o,
        Err(e) => return e,
    };
    let on = match parse_i64(&a[3]) {
        Some(v @ (0 | 1)) => v as u8,
        _ => return Reply::err("ERR bit is not an integer or out of range"),
    };
    let (byte, bit) = ((off >> 3) as usize, 7 - (off & 7) as u8);
    match read(c, &a[1]) {
        Ok(Some(s)) if s.len() > byte && (s[byte] >> bit) & 1 == on => return Reply::Int(on as i64),
        Ok(_) => {}
        Err(e) => return e,
    }
    let (s, grew) = match write(c, &a[1], off) {
        Ok(x) => x,
        Err(e) => return e,
    };
    let old = (s[byte] >> bit) & 1;
    if grew || old != on {
        s[byte] = (s[byte] & !(1 << bit)) | (on << bit);
        c.notify(note::STRING, "setbit", &a[1]);
    }
    Reply::Int(old as i64)
}

pub fn getbit(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let off = match bit_offset(&a[2], None) {
        Ok(o) => o,
        Err(e) => return e,
    };
    match read(c, &a[1]) {
        Ok(Some(s)) => {
            let byte = (off >> 3) as usize;
            Reply::Int(s.get(byte).map_or(0, |b| (b >> (7 - (off & 7))) & 1) as i64)
        }
        Ok(None) => Reply::Int(0),
        Err(e) => e,
    }
}

/// The range of BITCOUNT and BITPOS: bytes `start..=end` and the masks of the bits of the first and the last
/// byte that are outside (BIT ranges); None when the range is empty.
fn range(len: usize, start: i64, end: i64, bit: bool) -> Option<(usize, usize, u8, u8)> {
    let tot = if bit { (len as i64) << 3 } else { len as i64 };
    let (mut s, mut e) = (start, end);
    if s < 0 {
        s += tot;
    }
    if e < 0 {
        e += tot;
    }
    s = s.max(0);
    e = e.max(0);
    if e >= tot {
        e = tot - 1;
    }
    if s > e {
        return None;
    }
    if bit {
        let first = !((1u16 << (8 - (s & 7))) - 1) as u8;
        let last = ((1u16 << (7 - (e & 7))) - 1) as u8;
        Some(((s >> 3) as usize, (e >> 3) as usize, first, last))
    } else {
        Some((s as usize, e as usize, 0, 0))
    }
}

fn unit(a: &[Bytes], i: usize) -> Result<bool, Reply> {
    match a.get(i).map(|x| String::from_utf8_lossy(x).to_ascii_lowercase()) {
        None => Ok(false),
        Some(x) if x == "byte" => Ok(false),
        Some(x) if x == "bit" => Ok(true),
        Some(_) => Err(syntax()),
    }
}

pub fn bitcount(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (start, end, bit) = match a.len() {
        2 => (0, -1, false),
        4 | 5 => {
            let (Some(s), Some(e)) = (parse_i64(&a[2]), parse_i64(&a[3])) else {
                return super::not_int();
            };
            match unit(a, 4) {
                Ok(b) => (s, e, b),
                Err(e) => return e,
            }
        }
        _ => return syntax(),
    };
    let s = match read(c, &a[1]) {
        Ok(Some(s)) => s,
        Ok(None) => return Reply::Int(0),
        Err(e) => return e,
    };
    if a.len() > 2 && start < 0 && end < 0 && start > end {
        return Reply::Int(0);
    }
    let Some((from, to, first, last)) = range(s.len(), start, end, bit) else {
        return Reply::Int(0);
    };
    let mut n: i64 = s[from..=to].iter().map(|b| b.count_ones() as i64).sum();
    n -= (s[from] & first).count_ones() as i64;
    n -= (s[to] & last).count_ones() as i64;
    Reply::Int(n)
}

/// The position of the first `bit` in `p`, in bits; for 0 past the end when there is none, -1 for 1.
fn first_bit(p: &[u8], bit: u8) -> i64 {
    for (i, &b) in p.iter().enumerate() {
        let x = if bit == 1 { b } else { !b };
        if x != 0 {
            return (i as i64) * 8 + x.leading_zeros() as i64;
        }
    }
    if bit == 1 {
        -1
    } else {
        (p.len() as i64) * 8
    }
}

/// [`first_bit`] without the bits `first` of the first byte and `last` of the last one: they count as the other ones.
fn first_bit_within(p: &[u8], bit: u8, first: u8, last: u8) -> i64 {
    let without = |b: u8, mask: u8| if bit == 1 { b & !mask } else { b | mask };
    let (head, rest, tail) = match p {
        [] => return first_bit(p, bit),
        [b] => return first_bit(&[without(without(*b, first), last)], bit),
        [b, rest @ .., e] => (without(*b, first), rest, without(*e, last)),
    };
    let none = |x: i64, len: usize| x == -1 || x == len as i64 * 8;
    let x = first_bit(&[head], bit);
    if !none(x, 1) {
        return x;
    }
    let x = first_bit(rest, bit);
    if !none(x, rest.len()) {
        return 8 + x;
    }
    match first_bit(&[tail], bit) {
        -1 => -1,
        x => (1 + rest.len() as i64) * 8 + x,
    }
}

pub fn bitpos(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let bit = match parse_i64(&a[2]) {
        Some(b @ (0 | 1)) => b as u8,
        Some(_) => return Reply::err("ERR The bit argument must be 1 or 0."),
        None => return super::not_int(),
    };
    if a.len() > 6 {
        return syntax();
    }
    let start = match a.get(3).map(|x| parse_i64(x)) {
        None => 0,
        Some(Some(v)) => v,
        Some(None) => return super::not_int(),
    };
    let isbit = match unit(a, 5) {
        Ok(b) => b,
        Err(e) => return e,
    };
    let end = match a.get(4).map(|x| parse_i64(x)) {
        None => None,
        Some(Some(v)) => Some(v),
        Some(None) => return super::not_int(),
    };
    let s = match read(c, &a[1]) {
        Ok(Some(s)) => s,
        Ok(None) => return Reply::Int(if bit == 1 { -1 } else { 0 }),
        Err(e) => return e,
    };
    let end_v = end.unwrap_or(if isbit {
        ((s.len() as i64) << 3) + 7
    } else {
        s.len() as i64 - 1
    });
    let Some((from, to, first, last)) = range(s.len(), start, end_v, isbit) else {
        return Reply::Int(-1);
    };
    let p = &s[from..=to];
    let n = p.len();
    let pos = first_bit_within(p, bit, first, last);
    if end.is_some() && bit == 0 && pos == (n as i64) * 8 {
        return Reply::Int(-1);
    }
    Reply::Int(if pos == -1 { -1 } else { pos + (from as i64) * 8 })
}

/// Every key once, in the order they are first named: the same source again changes nothing, but that two of them are none
/// for XOR. (There only the length of a source counts then: `x ^ x ^ x` is `x`, and `x ^ x` zeros as long as `x`.)
fn distinct(keys: &[Bytes], xor: bool) -> Vec<&Bytes> {
    let mut times = std::collections::HashMap::with_capacity(keys.len());
    keys.iter().for_each(|k| *times.entry(k).or_insert(0usize) += 1);
    let mut out = Vec::with_capacity(times.len());
    for k in keys {
        if let Some(n) = times.remove(k) {
            out.push(k);
            if xor && n % 2 == 0 {
                out.push(k);
            }
        }
    }
    out
}

pub fn bitop(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let op = String::from_utf8_lossy(&a[1]).to_ascii_lowercase();
    if !matches!(op.as_str(), "and" | "or" | "xor" | "not") {
        return syntax();
    }
    if op == "not" && a.len() != 4 {
        return Reply::err("ERR BITOP NOT must be called with a single source key.");
    }
    // (one source at a time, none is copied; a shorter one goes on with zero bytes)
    let mut out: Bytes = Vec::new();
    for (i, k) in distinct(&a[3..], op == "xor").into_iter().enumerate() {
        let src: &[u8] = match read(c, k) {
            Ok(v) => v.map_or(&[], |v| v.as_slice()),
            Err(e) => return e,
        };
        if i == 0 {
            out = src.to_vec();
            if op == "not" {
                out.iter_mut().for_each(|x| *x = !*x);
            }
            continue;
        }
        if out.len() < src.len() {
            out.resize(src.len(), 0);
        }
        let (head, tail) = out.split_at_mut(src.len());
        match op.as_str() {
            "and" => {
                head.iter_mut().zip(src).for_each(|(x, y)| *x &= y);
                tail.fill(0);
            }
            "or" => head.iter_mut().zip(src).for_each(|(x, y)| *x |= y),
            _ => head.iter_mut().zip(src).for_each(|(x, y)| *x ^= y),
        }
    }
    let max = out.len();
    let dst = &a[2];
    if max == 0 {
        if c.del(dst) {
            c.notify(note::GENERIC, "del", dst);
        }
        return Reply::Int(0);
    }
    let had = match c.peek(dst).map(|e| &*e.val) {
        Some(Value::Str(s)) => s.len(),
        _ => 0,
    };
    if let Err(e) = c.grow(max.saturating_sub(had)) {
        return e;
    }
    c.del(dst);
    c.put(dst, Value::Str(out), 0);
    c.notify(note::STRING, "set", dst);
    Reply::Int(max as i64)
}

fn get_u(p: &[u8], mut off: u64, bits: u32) -> u64 {
    let mut v = 0u64;
    for _ in 0..bits {
        let b = p.get((off >> 3) as usize).copied().unwrap_or(0);
        v = (v << 1) | ((b >> (7 - (off & 7))) & 1) as u64;
        off += 1;
    }
    v
}

fn get_i(p: &[u8], off: u64, bits: u32) -> i64 {
    let mut v = get_u(p, off, bits) as i64;
    if bits < 64 && v & (1i64 << (bits - 1)) != 0 {
        v |= -1i64 << bits;
    }
    v
}

fn set_u(p: &mut [u8], mut off: u64, bits: u32, v: u64) {
    for j in 0..bits {
        let bv = ((v >> (bits - 1 - j)) & 1) as u8;
        let (byte, bit) = ((off >> 3) as usize, 7 - (off & 7) as u8);
        p[byte] = (p[byte] & !(1 << bit)) | (bv << bit);
        off += 1;
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Ow {
    Wrap,
    Sat,
    Fail,
}

/// The value after adding `incr` to an unsigned field: Ok without overflow, Err(the wrapped or saturated
/// value) with one.
fn add_u(v: u64, incr: i64, bits: u32, ow: Ow) -> Result<u64, u64> {
    let max = if bits == 64 { u64::MAX } else { (1u64 << bits) - 1 };
    let maxincr = max.wrapping_sub(v) as i64;
    let minincr = (v as i64).wrapping_neg();
    let wrap = || {
        let r = v.wrapping_add(incr as u64);
        if bits == 64 {
            r
        } else {
            r & !(u64::MAX << bits)
        }
    };
    if v > max || (incr > 0 && incr > maxincr) {
        return Err(if ow == Ow::Sat { max } else { wrap() });
    }
    if incr < 0 && incr < minincr {
        return Err(if ow == Ow::Sat { 0 } else { wrap() });
    }
    Ok(v.wrapping_add(incr as u64))
}

fn add_i(v: i64, incr: i64, bits: u32, ow: Ow) -> Result<i64, i64> {
    let max = if bits == 64 { i64::MAX } else { (1i64 << (bits - 1)) - 1 };
    let min = -max - 1;
    let maxincr = (max as u64).wrapping_sub(v as u64) as i64;
    let minincr = min.wrapping_sub(v);
    let wrap = || {
        let c = (v as u64).wrapping_add(incr as u64);
        if bits < 64 {
            let mask = u64::MAX << bits;
            if c & (1u64 << (bits - 1)) != 0 {
                (c | mask) as i64
            } else {
                (c & !mask) as i64
            }
        } else {
            c as i64
        }
    };
    if v > max || (bits != 64 && incr > maxincr) || (v >= 0 && incr > 0 && incr > maxincr) {
        return Err(if ow == Ow::Sat { max } else { wrap() });
    }
    if v < min || (bits != 64 && incr < minincr) || (v < 0 && incr < 0 && incr < minincr) {
        return Err(if ow == Ow::Sat { min } else { wrap() });
    }
    Ok(v.wrapping_add(incr))
}

struct Op {
    get: bool,
    incr: bool,
    signed: bool,
    bits: u32,
    off: u64,
    val: i64,
    ow: Ow,
}

pub fn bitfield(c: &mut Ctx, a: &[Bytes]) -> Reply {
    run_bitfield(c, a, false)
}

pub fn bitfield_ro(c: &mut Ctx, a: &[Bytes]) -> Reply {
    run_bitfield(c, a, true)
}

fn run_bitfield(c: &mut Ctx, a: &[Bytes], ro: bool) -> Reply {
    let mut ops = Vec::new();
    let mut ow = Ow::Wrap;
    let mut j = 2;
    let mut maxbit = 0u64;
    while j < a.len() {
        let rem = a.len() - j - 1;
        let sub = String::from_utf8_lossy(&a[j]).to_ascii_lowercase();
        let (get, incr) = match sub.as_str() {
            "get" if rem >= 2 => (true, false),
            "set" if rem >= 3 => (false, false),
            "incrby" if rem >= 3 => (false, true),
            "overflow" if rem >= 1 => {
                ow = match String::from_utf8_lossy(&a[j + 1]).to_ascii_lowercase().as_str() {
                    "wrap" => Ow::Wrap,
                    "sat" => Ow::Sat,
                    "fail" => Ow::Fail,
                    _ => return Reply::err("ERR Invalid OVERFLOW type specified"),
                };
                j += 2;
                continue;
            }
            _ => return syntax(),
        };
        let t = &a[j + 1];
        let bad = || {
            Reply::err(
                "ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.",
            )
        };
        let signed = match t.first() {
            Some(b'i') => true,
            Some(b'u') => false,
            _ => return bad(),
        };
        let bits = match parse_i64(&t[1..]) {
            Some(n) if n >= 1 && ((signed && n <= 64) || (!signed && n <= 63)) => n as u32,
            _ => return bad(),
        };
        let off = match bit_offset(&a[j + 2], Some(bits as u64)) {
            Ok(o) => o,
            Err(e) => return e,
        };
        let mut val = 0;
        if !get {
            maxbit = maxbit.max(off + bits as u64 - 1);
            match parse_i64(&a[j + 3]) {
                Some(v) => val = v,
                None => return super::not_int(),
            }
        }
        ops.push(Op {
            get,
            incr,
            signed,
            bits,
            off,
            val,
            ow,
        });
        j += if get { 3 } else { 4 };
    }
    let writes = ops.iter().any(|o| !o.get);
    if !writes {
        let s = match read(c, &a[1]) {
            Ok(s) => s.map(|s| &s[..]).unwrap_or_default(),
            Err(e) => return e,
        };
        return Reply::Array(
            ops.iter()
                .map(|o| {
                    Reply::Int(if o.signed {
                        get_i(s, o.off, o.bits)
                    } else {
                        get_u(s, o.off, o.bits) as i64
                    })
                })
                .collect(),
        );
    }
    if ro {
        return Reply::err("ERR BITFIELD_RO only supports the GET subcommand");
    }
    let need = (maxbit >> 3) as usize + 1;
    // (only the bytes the operations are about are copied, and put back: a bitmap may be large)
    let from = (ops.iter().map(|o| o.off).min().unwrap_or(0) >> 3) as usize;
    let to = ops.iter().map(|o| (o.off + o.bits as u64 - 1) >> 3).max().unwrap_or(0) as usize + 1;
    let (mut buf, grew, missing) = match read(c, &a[1]) {
        Ok(s) => {
            let len = s.map_or(0, |s| s.len());
            let to = to.min(len.max(need));
            let mut b = s.map(|s| s[from.min(len)..to.min(len)].to_vec()).unwrap_or_default();
            b.resize(to - from, 0);
            (b, len < need, s.is_none())
        }
        Err(e) => return e,
    };
    for o in &mut ops {
        o.off -= (from as u64) << 3;
    }
    let s = &mut buf;
    let mut changes = 0;
    let mut out = Vec::with_capacity(ops.len());
    for o in &ops {
        if o.get {
            out.push(Reply::Int(if o.signed {
                get_i(s, o.off, o.bits)
            } else {
                get_u(s, o.off, o.bits) as i64
            }));
            continue;
        }
        if o.signed {
            let old = get_i(s, o.off, o.bits);
            let (r, ret) = if o.incr {
                let r = add_i(old, o.val, o.bits, o.ow);
                (r, r.unwrap_or_else(|x| x))
            } else {
                (add_i(o.val, 0, o.bits, o.ow).map(|_| o.val), old)
            };
            if r.is_err() && o.ow == Ow::Fail {
                out.push(Reply::Nil);
                continue;
            }
            let new = r.unwrap_or_else(|x| x);
            set_u(s, o.off, o.bits, new as u64);
            out.push(Reply::Int(ret));
            if grew || old != new {
                changes += 1;
            }
        } else {
            let old = get_u(s, o.off, o.bits);
            let (r, ret) = if o.incr {
                let r = add_u(old, o.val, o.bits, o.ow);
                (r, r.unwrap_or_else(|x| x) as i64)
            } else {
                (add_u(o.val as u64, 0, o.bits, o.ow).map(|_| o.val as u64), old as i64)
            };
            if r.is_err() && o.ow == Ow::Fail {
                out.push(Reply::Nil);
                continue;
            }
            let new = r.unwrap_or_else(|x| x);
            set_u(s, o.off, o.bits, new);
            out.push(Reply::Int(ret));
            if grew || old != new {
                changes += 1;
            }
        }
    }
    // (a missing key is created even when every operation failed, as in Redis; a longer one is grown)
    if changes > 0 || grew || missing {
        match c.str_grow(&a[1], need) {
            Ok(d) => {
                if d.len() < need {
                    d.resize(need, 0);
                }
                d[from..from + buf.len()].copy_from_slice(&buf);
            }
            Err(e) => return e,
        }
    }
    if changes > 0 {
        c.notify(note::STRING, "setbit", &a[1]);
    }
    Reply::Array(out)
}
