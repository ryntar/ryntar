//! `DUMP` and `RESTORE`. The payload is the commands that make the value again (as the snapshots hold it),
//! framed as Redis frames its own: the body, the 2-byte format version and a CRC64 (Jones) of both. Payloads
//! of this server go between its instances; those of Redis are refused as a bad format.
use super::{eq, syntax};
use crate::ctx::{note, Ctx};
use crate::num::parse_i64;
use crate::resp::Reply;
use crate::types::Bytes;

const MAGIC: &[u8; 4] = b"RYKV";
/// The RDB version of Redis 7.4, which the frame carries.
const VERSION: u16 = 12;

/// What a byte does to the CRC, with 0 to 7 bytes after it.
static TABLE: [[u64; 256]; 8] = {
    const POLY: u64 = 0x95ac_9329_ac4b_c9b5;
    let mut t = [[0u64; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u64;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 != 0 { (crc >> 1) ^ POLY } else { crc >> 1 };
            bit += 1;
        }
        t[0][i] = crc;
        i += 1;
    }
    let mut n = 1;
    while n < 8 {
        let mut i = 0;
        while i < 256 {
            let before = t[n - 1][i];
            t[n][i] = (before >> 8) ^ t[0][(before & 0xff) as usize];
            i += 1;
        }
        n += 1;
    }
    t
};

/// CRC64 with the Jones polynomial, reflected, as `crc64` of Redis: eight bytes at a time.
pub fn crc64(mut crc: u64, data: &[u8]) -> u64 {
    let (eights, rest) = data.as_chunks::<8>();
    for x in eights {
        let x = (crc ^ u64::from_le_bytes(*x)).to_le_bytes();
        crc = 0;
        for (i, b) in x.iter().enumerate() {
            crc ^= TABLE[7 - i][*b as usize];
        }
    }
    for b in rest {
        crc = (crc >> 8) ^ TABLE[0][((crc ^ u64::from(*b)) & 0xff) as usize];
    }
    crc
}

/// Whether the end of a payload tells a version known here and the checksum of the rest.
pub(crate) fn whole(p: &[u8]) -> bool {
    let Some((rest, crc)) = p.split_last_chunk::<8>() else {
        return false;
    };
    let Some((_, ver)) = rest.split_last_chunk::<2>() else {
        return false;
    };
    u16::from_le_bytes(*ver) <= VERSION && crc64(0, rest) == u64::from_le_bytes(*crc)
}

fn put(o: &mut Vec<u8>, b: &[u8]) {
    o.extend_from_slice(&(b.len() as u32).to_le_bytes());
    o.extend_from_slice(b);
}

/// The position of the key in a record of `records_of`.
fn key_pos(rec: &[Bytes]) -> usize {
    if rec[0] == b"XGROUP" {
        2
    } else {
        1
    }
}

/// Whether a record is one `records_of` writes, with its key where it belongs: a payload comes from a client, and
/// what it holds is run as commands.
fn makes_value(rec: &[Bytes], key: usize) -> bool {
    let known = match rec[0].as_slice() {
        b"SET" => rec.len() == 3,
        b"JSON.SET" => rec.len() == 4,
        // (with its whole id: one made here would be another one on each replica)
        b"XADD" => rec
            .get(2)
            .is_some_and(|id| id.contains(&b'-') && id.iter().all(|c| c.is_ascii_digit() || *c == b'-')),
        b"RPUSH" | b"HSET" | b"SADD" | b"ZADD" | b"RYNTAR.XNEW" | b"XSETID" | b"RYNTAR.XPEL" => true,
        b"XGROUP" => matches!(rec[1].as_slice(), b"CREATE" | b"CREATECONSUMER"),
        _ => false,
    };
    known && key == key_pos(rec) && super::lookup(&rec[0]).is_some_and(|s| crate::arity_ok(s, rec.len()))
}

pub fn dump(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let Some(e) = c.peek(&a[1]) else {
        return Reply::Nil;
    };
    let mut e = e.clone();
    e.exp = 0;
    // (looked at as the records are made: each holds a part of the value)
    let (mut recs, mut room, mut large) = (Vec::new(), super::Room::new(), None);
    let _ = crate::aof::each_record_of(&e, &mut |r| {
        let mut args = Vec::with_capacity(r.len());
        r.iter().for_each(|p| p.to_args(&mut args));
        if let Err(e) = room.take(args.iter().map(|x| x.len() + 4).sum()) {
            large = Some(e);
            return Err(std::io::ErrorKind::Other.into());
        }
        recs.push(args);
        Ok(())
    });
    large.unwrap_or_else(|| Reply::Bulk(payload(&recs)))
}

/// Gives the payloads that make the value of `e` again, each of about `most` bytes, to `f`: RESTORE of the first, and
/// [`MORE`] of the others. (A payload may not be longer than an argument, and a value may.) With each, whether it is the last.
pub(crate) fn payloads(
    e: &crate::db::Entry,
    most: usize,
    f: &mut dyn FnMut(Bytes, bool) -> Result<(), Reply>,
) -> Result<(), Reply> {
    let mut e = e.clone();
    e.exp = 0;
    let (mut recs, mut bytes, mut failed) = (Vec::new(), 0, None);
    crate::log::read_failed();
    let _ = crate::aof::each_record_of(&e, &mut |r| {
        if bytes >= most {
            if let Err(e) = f(payload(&std::mem::take(&mut recs)), false) {
                failed = Some(e);
                return Err(std::io::ErrorKind::Other.into());
            }
            bytes = 0;
        }
        let mut args = Vec::with_capacity(r.len());
        r.iter().for_each(|p| p.to_args(&mut args));
        bytes += args.iter().map(Vec::len).sum::<usize>();
        recs.push(args);
        Ok(())
    });
    match failed {
        Some(e) => Err(e),
        None if crate::log::read_failed() => Err(Reply::err("ERR an entry of the stream cannot be read from its file")),
        None => f(payload(&recs), true),
    }
}

/// The option of RESTORE between the shards of a cluster: the payload goes on with the value that is there.
pub(crate) const MORE: &str = "ryntar.more";

fn payload(recs: &[Vec<Bytes>]) -> Bytes {
    let mut o = MAGIC.to_vec();
    o.extend_from_slice(&(recs.len() as u32).to_le_bytes());
    for r in recs {
        let p = key_pos(r);
        o.extend_from_slice(&(r.len() as u32).to_le_bytes());
        o.extend_from_slice(&(p as u32).to_le_bytes());
        for (i, x) in r.iter().enumerate() {
            if i != p {
                put(&mut o, x);
            }
        }
    }
    o.extend_from_slice(&VERSION.to_le_bytes());
    let crc = crc64(0, &o);
    o.extend_from_slice(&crc.to_le_bytes());
    o
}

/// The records of a payload that is [`whole`], with `key` in them; Err with the reply when it is not good.
fn parse(p: &[u8], key: &[u8]) -> Result<Vec<Vec<Bytes>>, Reply> {
    let body = &p[..p.len().saturating_sub(10)];
    let fmt = || Reply::err("ERR Bad data format");
    if body.len() < 8 || &body[..4] != MAGIC {
        return Err(fmt());
    }
    let mut at = 4;
    let u32_at = |at: &mut usize| -> Result<usize, Reply> {
        let v = body.get(*at..*at + 4).ok_or_else(fmt)?;
        *at += 4;
        Ok(u32::from_le_bytes(v.try_into().unwrap()) as usize)
    };
    let n = u32_at(&mut at)?;
    let mut out = Vec::with_capacity(n.min(1 << 16));
    for _ in 0..n {
        let len = u32_at(&mut at)?;
        let kp = u32_at(&mut at)?;
        // (each takes four bytes at least)
        if len < 2 || kp >= len || len > body.len() / 4 {
            return Err(fmt());
        }
        let mut r = Vec::with_capacity(len);
        for i in 0..len {
            if i == kp {
                r.push(key.to_vec());
                continue;
            }
            let l = u32_at(&mut at)?;
            let x = body.get(at..).and_then(|b| b.get(..l)).ok_or_else(fmt)?;
            at += l;
            r.push(x.to_vec());
        }
        if !makes_value(&r, kp) {
            return Err(fmt());
        }
        out.push(r);
    }
    if at != body.len() {
        return Err(fmt());
    }
    Ok(out)
}

pub fn restore(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let key = &a[1];
    let Some(ttl) = parse_i64(&a[2]) else {
        return super::not_int();
    };
    let (mut replace, mut absttl, mut more) = (false, false, false);
    let (mut idle, mut freq): (Option<i64>, Option<i64>) = (None, None);
    let mut i = 4;
    while i < a.len() {
        if eq(&a[i], "replace") {
            replace = true;
        } else if eq(&a[i], MORE) {
            more = true;
        } else if eq(&a[i], "absttl") {
            absttl = true;
        } else if eq(&a[i], "idletime") && i + 1 < a.len() && freq.is_none() {
            match parse_i64(&a[i + 1]) {
                Some(v) if v >= 0 => idle = Some(v),
                Some(_) => return Reply::err("ERR Invalid IDLETIME value, must be >= 0"),
                None => return super::not_int(),
            }
            i += 1;
        } else if eq(&a[i], "freq") && i + 1 < a.len() && idle.is_none() {
            match parse_i64(&a[i + 1]) {
                Some(v) if (0..=255).contains(&v) => freq = Some(v),
                Some(_) => return Reply::err("ERR Invalid FREQ value, must be >= 0 and <= 255"),
                None => return super::not_int(),
            }
            i += 1;
        } else {
            return syntax();
        }
        i += 1;
    }
    if more && !c.exists(key) {
        return Reply::err("ERR the value to go on with is gone");
    }
    if !replace && !more && c.exists(key) {
        return Reply::err("BUSYKEY Target key name already exists.");
    }
    if ttl < 0 {
        return Reply::err("ERR Invalid TTL value, must be >= 0");
    }
    if !c.payload_whole.unwrap_or_else(|| whole(&a[3])) {
        return Reply::err("ERR DUMP payload version or checksum are wrong");
    }
    let recs = match parse(&a[3], key) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let exp = match (ttl, absttl) {
        (0, _) => 0,
        (t, true) => t,
        (t, false) => c.now.saturating_add(t),
    };
    crate::refuse::records(&recs);
    c.custom_journal = true;
    // (put back when the payload turns out to be bad)
    // (a part of a value is not: what it goes on with is worth nothing without it, and a copy would be kept for each)
    let old = c.peek(key).filter(|_| !more).cloned();
    let existed = !more && c.del(key);
    if exp != 0 && exp <= c.now && !c.loading {
        // (already expired: not stored; an existing key that REPLACE named goes)
        if existed {
            c.journal(vec![b"DEL".to_vec(), key.clone()]);
            c.notify(note::GENERIC, "del", key);
        }
        return Reply::Ok;
    }
    let (base, notes) = (c.fx.journal.len(), c.fx.notes.len());
    let (mut ok, mut short) = (true, None);
    for r in &recs {
        let Some(spec) = super::lookup(&r[0]) else {
            ok = false;
            break;
        };
        // (it may take many times the bytes of its record: refused, the old value is put back)
        let done = c.step(|c| {
            // (a command asks for what it copies before it runs, and this is one)
            crate::refuse::copies(r.len(), r.iter().map(Vec::len).sum());
            (spec.f)(c, r)
        });
        // (nobody is told of these: the key is restored)
        c.fx.journal.truncate(base);
        c.fx.notes.truncate(notes);
        match done {
            Ok(r) if !r.is_err() => {}
            Ok(_) => ok = false,
            Err(e) => short = Some(e),
        }
        if !ok || short.is_some() {
            break;
        }
    }
    if !ok || short.is_some() || !c.exists(key) {
        if c.del(key) && more {
            // (its first parts are written down, and with the replicas)
            c.journal(vec![b"DEL".to_vec(), key.to_vec()]);
        }
        if let Some(e) = old {
            c.put_entry(key, e);
        }
        if let Some(e) = short {
            return e;
        }
        return Reply::err("ERR Bad data format");
    }
    if exp != 0 {
        c.set_exp(key, exp);
    }
    if let Some(e) = {
        let h = c.kv.db.hash(key);
        c.lk.shard(h).get_mut(h, key)
    } {
        if let Some(s) = idle {
            let now_s = (c.now / 1000) as u32;
            e.lru = now_s.saturating_sub(u32::try_from(s).unwrap_or(u32::MAX));
        }
        if let Some(f) = freq {
            e.freq = f as u8;
        }
    }
    if !more {
        c.journal(vec![b"DEL".to_vec(), key.clone()]);
    }
    for r in recs {
        c.journal(r);
    }
    if exp != 0 {
        c.journal(vec![b"PEXPIREAT".to_vec(), key.clone(), exp.to_string().into_bytes()]);
    }
    c.notify(note::GENERIC, "restore", key);
    Reply::Ok
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_checksum_is_that_of_redis() {
        assert_eq!(crc64(0, b"123456789"), 0xe9c6_d914_c4b8_d9ca);
        // (whatever is left after the last eight bytes, and in however many pieces)
        let x: Vec<u8> = (0..1000u32).map(|i| ((i * 7919) >> 3) as u8).collect();
        let slow = |d: &[u8]| {
            d.iter().fold(0u64, |crc, b| {
                (0..8).fold(crc ^ u64::from(*b), |c, _| {
                    (c >> 1) ^ if c & 1 != 0 { 0x95ac_9329_ac4b_c9b5 } else { 0 }
                })
            })
        };
        for n in [0, 1, 7, 8, 9, 63, 64, 65, 1000] {
            assert_eq!(crc64(0, &x[..n]), slow(&x[..n]), "{n}");
            assert_eq!(crc64(crc64(0, &x[..n / 3]), &x[n / 3..n]), slow(&x[..n]), "{n}");
        }
    }
}
