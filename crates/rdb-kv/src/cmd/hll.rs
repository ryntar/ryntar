//! HyperLogLog: `PFADD`, `PFCOUNT`, `PFMERGE`, `PFDEBUG`, `PFSELFTEST`, in the string format of Redis
//! (hyperloglog.c), so values move between the two with `GET`/`SET`: a 16-byte header
//! ("HYLL", encoding, 3 unused, cached count) and 16384 6-bit registers, sparse or dense.
use crate::ctx::{note, Ctx};
use crate::resp::Reply;
use crate::types::{Bytes, Value};
use std::sync::atomic::{AtomicUsize, Ordering};

const P: u32 = 14;
const Q: u32 = 64 - P;
const REGS: usize = 1 << P;
const HDR: usize = 16;
const DENSE_SIZE: usize = HDR + (REGS * 6).div_ceil(8);
const DENSE: u8 = 0;
const SPARSE: u8 = 1;
const VAL_MAX_VALUE: u8 = 32;
const VAL_MAX_LEN: usize = 4;
const ZERO_MAX_LEN: usize = 64;
const XZERO_MAX_LEN: usize = 16384;
const ALPHA_INF: f64 = 0.721_347_520_444_481_7;

/// `hll-sparse-max-bytes`.
pub static SPARSE_MAX: AtomicUsize = AtomicUsize::new(3000);

fn invalid() -> Reply {
    Reply::err("INVALIDOBJ Corrupted HLL object detected")
}

fn not_hll() -> Reply {
    Reply::err("WRONGTYPE Key is not a valid HyperLogLog string value.")
}

pub fn murmur64a(key: &[u8], seed: u64) -> u64 {
    const M: u64 = 0xc6a4_a793_5bd1_e995;
    const R: u32 = 47;
    let mut h = seed ^ (key.len() as u64).wrapping_mul(M);
    let mut chunks = key.chunks_exact(8);
    for c in &mut chunks {
        let mut k = u64::from_le_bytes(c.try_into().unwrap());
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h ^= k;
        h = h.wrapping_mul(M);
    }
    let rest = chunks.remainder();
    if !rest.is_empty() {
        for (i, &b) in rest.iter().enumerate() {
            h ^= (b as u64) << (8 * i);
        }
        h = h.wrapping_mul(M);
    }
    h ^= h >> R;
    h = h.wrapping_mul(M);
    h ^= h >> R;
    h
}

/// The register of an element and the length of its run of zeros plus one.
fn pat_len(ele: &[u8]) -> (usize, u8) {
    let mut h = murmur64a(ele, 0xadc8_3b19);
    let idx = (h & (REGS as u64 - 1)) as usize;
    h >>= P;
    h |= 1u64 << Q;
    (idx, h.trailing_zeros() as u8 + 1)
}

fn dense_get(r: &[u8], i: usize) -> u8 {
    let byte = i * 6 / 8;
    let fb = (i * 6) & 7;
    let b0 = r[byte] as u32;
    let b1 = r.get(byte + 1).copied().unwrap_or(0) as u32;
    (((b0 >> fb) | (b1 << (8 - fb))) & 63) as u8
}

fn dense_put(r: &mut [u8], i: usize, v: u8) {
    let byte = i * 6 / 8;
    let fb = (i * 6) & 7;
    let v = v as u32;
    r[byte] &= !((63u32 << fb) as u8);
    r[byte] |= (v << fb) as u8;
    if byte + 1 < r.len() {
        r[byte + 1] &= !((63u32 >> (8 - fb)) as u8);
        r[byte + 1] |= (v >> (8 - fb)) as u8;
    }
}

fn dense_set(r: &mut [u8], i: usize, v: u8) -> bool {
    if v > dense_get(r, i) {
        dense_put(r, i, v);
        true
    } else {
        false
    }
}

fn is_zero(b: u8) -> bool {
    b & 0xc0 == 0
}
fn is_xzero(b: u8) -> bool {
    b & 0xc0 == 0x40
}
fn zero_len(b: u8) -> usize {
    (b & 0x3f) as usize + 1
}
fn xzero_len(p: &[u8], i: usize) -> usize {
    ((((p[i] & 0x3f) as usize) << 8) | p.get(i + 1).copied().unwrap_or(0) as usize) + 1
}
fn val_value(b: u8) -> u8 {
    ((b >> 2) & 0x1f) + 1
}
fn val_len(b: u8) -> usize {
    (b & 3) as usize + 1
}
fn val(v: u8, len: usize) -> u8 {
    (((v - 1) << 2) | (len as u8 - 1)) | 0x80
}
fn push_zero(n: &mut Vec<u8>, len: usize) {
    if len > ZERO_MAX_LEN {
        let l = len - 1;
        n.push((l >> 8) as u8 | 0x40);
        n.push((l & 0xff) as u8);
    } else {
        n.push(len as u8 - 1);
    }
}

fn invalidate(s: &mut [u8]) {
    s[15] |= 0x80;
}

/// A new empty HLL (sparse).
fn create() -> Bytes {
    let mut s = vec![0u8; HDR];
    s[..4].copy_from_slice(b"HYLL");
    s[4] = SPARSE;
    let mut aux = REGS;
    while aux > 0 {
        let x = aux.min(XZERO_MAX_LEN);
        let l = x - 1;
        s.push((l >> 8) as u8 | 0x40);
        s.push((l & 0xff) as u8);
        aux -= x;
    }
    s
}

fn check(s: &[u8]) -> Result<(), Reply> {
    if s.len() < HDR || &s[..4] != b"HYLL" || s[4] > SPARSE || (s[4] == DENSE && s.len() != DENSE_SIZE) {
        return Err(not_hll());
    }
    // (each step of the sparse form is of two bytes at most and tells of one register at least)
    if s[4] == SPARSE && s.len() > HDR + 2 * REGS {
        return Err(not_hll());
    }
    Ok(())
}

/// Whether the steps of the sparse form tell of all registers, and of no more.
fn adds_up(s: &[u8]) -> bool {
    let (mut idx, mut p) = (0usize, HDR);
    while s[4] == SPARSE && p < s.len() {
        let b = s[p];
        let (n, step) = if is_zero(b) {
            (zero_len(b), 1)
        } else if is_xzero(b) {
            (xzero_len(s, p), 2)
        } else {
            (val_len(b), 1)
        };
        idx += n;
        p += step;
    }
    s[4] == DENSE || idx == REGS
}

/// Sparse to dense, in place; Err when the sparse form is broken.
fn to_dense(s: &mut Bytes) -> Result<(), ()> {
    if s[4] == DENSE {
        return Ok(());
    }
    let mut d = vec![0u8; DENSE_SIZE];
    d[..HDR].copy_from_slice(&s[..HDR]);
    d[4] = DENSE;
    let (mut idx, mut p) = (0usize, HDR);
    while p < s.len() {
        let b = s[p];
        if is_zero(b) {
            idx += zero_len(b);
            p += 1;
        } else if is_xzero(b) {
            idx += xzero_len(s, p);
            p += 2;
        } else {
            let (n, v) = (val_len(b), val_value(b));
            if n + idx > REGS {
                break;
            }
            for _ in 0..n {
                dense_put(&mut d[HDR..], idx, v);
                idx += 1;
            }
            p += 1;
        }
    }
    if idx != REGS {
        return Err(());
    }
    *s = d;
    Ok(())
}

/// Sets a register of a sparse HLL if `count` is larger: 1 changed, 0 not, -1 broken.
fn sparse_set(s: &mut Bytes, index: usize, count: u8) -> i32 {
    let max_bytes = SPARSE_MAX.load(Ordering::Relaxed);
    if count > VAL_MAX_VALUE {
        return promote(s, index, count);
    }
    let end = s.len();
    let (mut p, mut first, mut span) = (HDR, 0usize, 0usize);
    let mut prev: Option<usize> = None;
    while p < end {
        let b = s[p];
        let mut oplen = 1;
        span = if is_zero(b) {
            zero_len(b)
        } else if b & 0x80 != 0 {
            val_len(b)
        } else {
            oplen = 2;
            xzero_len(s, p)
        };
        if index < first + span {
            break;
        }
        prev = Some(p);
        p += oplen;
        first += span;
    }
    if span == 0 || p >= end {
        return -1;
    }
    let b = s[p];
    let (zero, xzero, isval) = (is_zero(b), is_xzero(b), b & 0x80 != 0);
    let runlen = if zero {
        zero_len(b)
    } else if xzero {
        xzero_len(s, p)
    } else {
        val_len(b)
    };
    let mut done = false;
    if isval {
        if val_value(b) >= count {
            return 0;
        }
        if runlen == 1 {
            s[p] = val(count, 1);
            done = true;
        }
    }
    if !done && zero && runlen == 1 {
        s[p] = val(count, 1);
        done = true;
    }
    if !done {
        let last = first + span - 1;
        let mut seq = Vec::with_capacity(5);
        if zero || xzero {
            if index != first {
                push_zero(&mut seq, index - first);
            }
            seq.push(val(count, 1));
            if index != last {
                push_zero(&mut seq, last - index);
            }
        } else {
            let cur = val_value(b);
            if index != first {
                seq.push(val(cur, index - first));
            }
            seq.push(val(count, 1));
            if index != last {
                seq.push(val(cur, last - index));
            }
        }
        let oldlen = if xzero { 2 } else { 1 };
        if p + oldlen > s.len() {
            return -1;
        }
        if seq.len() > oldlen && s.len() + seq.len() - oldlen > max_bytes {
            return promote(s, index, count);
        }
        s.splice(p..p + oldlen, seq);
    }
    // merge adjacent equal values, up to 5 opcodes from the previous one
    let mut p = prev.unwrap_or(HDR);
    let mut scan = 5;
    while p < s.len() && scan > 0 {
        scan -= 1;
        let b = s[p];
        if is_xzero(b) {
            p += 2;
            continue;
        } else if is_zero(b) {
            p += 1;
            continue;
        }
        if p + 1 < s.len() && s[p + 1] & 0x80 != 0 {
            let (v1, v2) = (val_value(b), val_value(s[p + 1]));
            if v1 == v2 {
                let len = val_len(b) + val_len(s[p + 1]);
                if len <= VAL_MAX_LEN {
                    s[p + 1] = val(v1, len);
                    s.remove(p);
                    continue;
                }
            }
        }
        p += 1;
    }
    invalidate(s);
    1
}

fn promote(s: &mut Bytes, index: usize, count: u8) -> i32 {
    if to_dense(s).is_err() {
        return -1;
    }
    dense_set(&mut s[HDR..], index, count);
    1
}

fn add(s: &mut Bytes, ele: &[u8]) -> i32 {
    let (i, n) = pat_len(ele);
    match s[4] {
        DENSE => dense_set(&mut s[HDR..], i, n) as i32,
        SPARSE => sparse_set(s, i, n),
        _ => -1,
    }
}

/// A register of a HLL; None when it is broken before that.
fn register(s: &[u8], index: usize) -> Option<u8> {
    if s[4] == DENSE {
        return Some(dense_get(&s[HDR..], index));
    }
    let (mut first, mut p) = (0usize, HDR);
    while p < s.len() {
        let b = s[p];
        let (span, v, oplen) = if is_zero(b) {
            (zero_len(b), 0, 1)
        } else if is_xzero(b) {
            (xzero_len(s, p), 0, 2)
        } else {
            (val_len(b), val_value(b), 1)
        };
        first += span;
        if index < first {
            return Some(v);
        }
        p += oplen;
    }
    None
}

/// max[i] = max(max[i], the registers of `s`); Err when broken.
fn merge(max: &mut [u8], s: &[u8]) -> Result<(), ()> {
    if s[4] == DENSE {
        for (i, m) in max.iter_mut().enumerate() {
            *m = (*m).max(dense_get(&s[HDR..], i));
        }
        return Ok(());
    }
    let (mut i, mut p) = (0usize, HDR);
    while p < s.len() {
        let b = s[p];
        if is_zero(b) {
            i += zero_len(b);
            p += 1;
        } else if is_xzero(b) {
            i += xzero_len(s, p);
            p += 2;
        } else {
            let (n, v) = (val_len(b), val_value(b));
            if n + i > REGS {
                break;
            }
            for _ in 0..n {
                max[i] = max[i].max(v);
                i += 1;
            }
            p += 1;
        }
    }
    if i != REGS {
        return Err(());
    }
    Ok(())
}

fn sigma(mut x: f64) -> f64 {
    if x == 1.0 {
        return f64::INFINITY;
    }
    let (mut y, mut z) = (1.0, x);
    loop {
        x *= x;
        let zp = z;
        z += x * y;
        y += y;
        if zp == z {
            return z;
        }
    }
}

fn tau(mut x: f64) -> f64 {
    if x == 0.0 || x == 1.0 {
        return 0.0;
    }
    let (mut y, mut z) = (1.0, 1.0 - x);
    loop {
        x = x.sqrt();
        let zp = z;
        y *= 0.5;
        z -= (1.0 - x).powi(2) * y;
        if zp == z {
            return z / 3.0;
        }
    }
}

fn estimate(h: &[u32; 64]) -> u64 {
    let m = REGS as f64;
    let mut z = m * tau((m - h[Q as usize + 1] as f64) / m);
    for j in (1..=Q as usize).rev() {
        z += h[j] as f64;
        z *= 0.5;
    }
    z += m * sigma(h[0] as f64 / m);
    (ALPHA_INF * m * m / z).round() as u64
}

/// The count of one HLL; Err when the sparse form is broken.
fn count(s: &[u8]) -> Result<u64, ()> {
    let mut h = [0u32; 64];
    if s[4] == DENSE {
        for i in 0..REGS {
            h[dense_get(&s[HDR..], i) as usize] += 1;
        }
    } else {
        let (mut idx, mut p) = (0usize, HDR);
        while p < s.len() {
            let b = s[p];
            let (n, v, step) = if is_zero(b) {
                (zero_len(b), 0, 1)
            } else if is_xzero(b) {
                (xzero_len(s, p), 0, 2)
            } else {
                (val_len(b), val_value(b) as usize, 1)
            };
            idx += n;
            h[v] += n as u32;
            p += step;
        }
        if idx != REGS {
            return Err(());
        }
    }
    Ok(estimate(&h))
}

fn raw_count(regs: &[u8]) -> u64 {
    let mut h = [0u32; 64];
    for &r in regs {
        h[(r & 63) as usize] += 1;
    }
    estimate(&h)
}

/// The HLL of `key` for writing; it is created when missing. Err on another type or not a HLL.
fn hll_mut<'c>(c: &'c mut Ctx, key: &[u8]) -> Result<(&'c mut Bytes, bool), Reply> {
    let created = match c.str_of(key)? {
        None => {
            c.put(key, Value::Str(create()), 0);
            true
        }
        Some(s) => {
            check(s)?;
            false
        }
    };
    match c.str_mut(key, false)? {
        Some(s) => Ok((s, created)),
        None => Err(not_hll()),
    }
}

pub fn pfadd(c: &mut Ctx, a: &[Bytes]) -> Reply {
    // (look first: elements that raise no register are no write)
    if let Some(Value::Str(s)) = c.peek(&a[1]).map(|e| &*e.val) {
        if let Err(e) = check(s) {
            return e;
        }
        // (an element may be told of before the place that is broken, and the next after it: nothing is changed then. A
        // record was accepted)
        if !adds_up(s) && !crate::num::of_record() {
            return invalid();
        }
        let mut raises = false;
        // (a sparse one is read from its start for each element: one that is longer than those made here, once)
        let mut whole = None;
        if s[4] == SPARSE && s.len() > HDR + SPARSE_MAX.load(Ordering::Relaxed) && a.len() > 34 {
            let mut d = s.clone();
            if to_dense(&mut d).is_err() {
                return invalid();
            }
            whole = Some(d);
        }
        let s = whole.as_ref().unwrap_or(s);
        for e in &a[2..] {
            let (i, n) = pat_len(e);
            match register(s, i) {
                None => return invalid(),
                Some(had) if n > had => {
                    raises = true;
                    break;
                }
                Some(_) => {}
            }
        }
        if !raises {
            return Reply::Int(0);
        }
    }
    let (s, created) = match hll_mut(c, &a[1]) {
        Ok(x) => x,
        Err(e) => return e,
    };
    let mut updated = created as usize;
    if s[4] == SPARSE && s.len() > HDR + SPARSE_MAX.load(Ordering::Relaxed) && to_dense(s).is_err() {
        return invalid();
    }
    for e in &a[2..] {
        match add(s, e) {
            1 => updated += 1,
            -1 => return invalid(),
            _ => {}
        }
    }
    if updated > 0 {
        invalidate(s);
        c.notify(note::STRING, "pfadd", &a[1]);
    }
    Reply::Int((updated > 0) as i64)
}

pub fn pfcount(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if a.len() > 2 {
        let mut max = vec![0u8; REGS];
        let mut seen = std::collections::HashSet::new();
        for k in a[1..].iter().filter(|k| seen.insert(*k)) {
            match c.str_of(k) {
                Ok(None) => continue,
                Ok(Some(s)) => {
                    if let Err(e) = check(s) {
                        return e;
                    }
                    if merge(&mut max, s).is_err() {
                        return invalid();
                    }
                }
                Err(e) => return e,
            }
        }
        return Reply::Int(raw_count(&max) as i64);
    }
    match c.str_of(&a[1]) {
        Ok(None) => return Reply::Int(0),
        Ok(Some(s)) => {
            if let Err(e) = check(s) {
                return e;
            }
            if s[15] & 0x80 == 0 {
                return Reply::Int(u64::from_le_bytes(s[8..16].try_into().unwrap()) as i64);
            }
        }
        Err(e) => return e,
    }
    // compute and cache: a write of the value, as in Redis
    let Ok(Some(s)) = c.str_mut(&a[1], false) else {
        return Reply::Int(0);
    };
    let Ok(n) = count(s) else {
        return invalid();
    };
    s[8..16].copy_from_slice(&n.to_le_bytes());
    Reply::Int(n as i64)
}

pub fn pfmerge(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let mut max = vec![0u8; REGS];
    let mut dense = false;
    let mut seen = std::collections::HashSet::new();
    for k in a[1..].iter().filter(|k| seen.insert(*k)) {
        match c.str_of(k) {
            Ok(None) => continue,
            Ok(Some(s)) => {
                if let Err(e) = check(s) {
                    return e;
                }
                dense |= s[4] == DENSE;
                if merge(&mut max, s).is_err() {
                    return invalid();
                }
            }
            Err(e) => return e,
        }
    }
    let (s, _) = match hll_mut(c, &a[1]) {
        Ok(x) => x,
        Err(e) => return e,
    };
    if dense && to_dense(s).is_err() {
        return invalid();
    }
    for (j, &m) in max.iter().enumerate() {
        if m == 0 {
            continue;
        }
        if s[4] == DENSE {
            dense_set(&mut s[HDR..], j, m);
        } else {
            sparse_set(s, j, m);
        }
    }
    invalidate(s);
    c.notify(note::STRING, "pfadd", &a[1]);
    Reply::Ok
}

pub fn pfdebug(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let sub = String::from_utf8_lossy(&a[1]).to_ascii_lowercase();
    let s = match c.str_of(&a[2]) {
        Ok(None) => return Reply::err("ERR The specified key does not exist"),
        Ok(Some(s)) => s,
        Err(e) => return e,
    };
    if let Err(e) = check(s) {
        return e;
    }
    let known = matches!(sub.as_str(), "getreg" | "todense" | "decode" | "encoding");
    if known && a.len() != 3 {
        return Reply::err(format!(
            "ERR Wrong number of arguments for the '{}' subcommand",
            String::from_utf8_lossy(&a[1])
        ));
    }
    match sub.as_str() {
        "getreg" | "todense" => {
            let Ok(Some(s)) = c.str_mut(&a[2], false) else {
                return Reply::Nil;
            };
            let conv = s[4] == SPARSE;
            if conv && to_dense(s).is_err() {
                return invalid();
            }
            if sub == "todense" {
                return Reply::Int(conv as i64);
            }
            Reply::Array((0..REGS).map(|i| Reply::Int(dense_get(&s[HDR..], i) as i64)).collect())
        }
        "decode" => {
            if s[4] != SPARSE {
                return Reply::err("ERR HLL encoding is not sparse");
            }
            let mut out = Vec::new();
            let (mut idx, mut p) = (0, HDR);
            // (a value of any length may say that it is one of these: its registers end where they do)
            while p < s.len() && idx <= REGS {
                let b = s[p];
                if is_zero(b) {
                    out.push(format!("z:{}", zero_len(b)));
                    idx += zero_len(b);
                    p += 1;
                } else if is_xzero(b) {
                    out.push(format!("Z:{}", xzero_len(s, p)));
                    idx += xzero_len(s, p);
                    p += 2;
                } else {
                    out.push(format!("v:{},{}", val_value(b), val_len(b)));
                    idx += val_len(b);
                    p += 1;
                }
            }
            if idx != REGS {
                return invalid();
            }
            Reply::Bulk(out.join(" ").into_bytes())
        }
        "encoding" => Reply::Simple(if s[4] == DENSE { "dense" } else { "sparse" }.into()),
        _ => Reply::err(format!(
            "ERR Unknown PFDEBUG subcommand '{}'",
            String::from_utf8_lossy(&a[1])
        )),
    }
}

pub fn pfselftest(_c: &mut Ctx, _a: &[Bytes]) -> Reply {
    // the register packing both ways, and sparse against dense for the same elements
    let mut d = vec![0u8; DENSE_SIZE - HDR];
    for i in 0..REGS {
        dense_put(&mut d, i, (i % 64) as u8);
    }
    if (0..REGS).any(|i| dense_get(&d, i) != (i % 64) as u8) {
        return Reply::err("ERR TESTFAILED Register error");
    }
    let mut s = create();
    for i in 0..1000u32 {
        add(&mut s, &i.to_le_bytes());
    }
    let sparse = count(&s);
    let _ = to_dense(&mut s);
    if sparse != count(&s) {
        return Reply::err("ERR TESTFAILED sparse and dense counts differ");
    }
    Reply::Ok
}
