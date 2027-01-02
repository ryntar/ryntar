//! `SORT` and `SORT_RO`: the elements of a list, set or sorted set, ordered by their numeric value, as strings
//! (`ALPHA`) or by the values of other keys (`BY`), with the values of other keys in their place (`GET`).
//! Patterns take the element in place of the first `*`; `key->field` reads a field of a hash.
use super::{parse_f64, syntax};
use crate::ctx::{note, wrongtype, Ctx};
use crate::resp::Reply;
use crate::types::{Bytes, List, Value};

pub fn sort(c: &mut Ctx, a: &[Bytes]) -> Reply {
    run(c, a, false)
}

pub fn sort_ro(c: &mut Ctx, a: &[Bytes]) -> Reply {
    run(c, a, true)
}

/// The value a pattern names for an element: None when the key or field is not there (or holds another type).
fn lookup(c: &mut Ctx, pat: &[u8], elem: &[u8]) -> Option<Bytes> {
    lookup_ref(c, pat, elem).map(<[u8]>::to_vec)
}

/// The longest pattern of `BY` and `GET`: it is put together with each element, and no key is meant to be that long.
const MAX_PATTERN: usize = 64 << 10;

/// The longest text of a number to sort by.
const MAX_NUMBER: usize = 1024;

/// What `strtod` reads, whole: spaces before it are passed, and no text at all is 0.
fn number(v: &[u8]) -> Option<f64> {
    if v.is_empty() {
        return Some(0.0);
    }
    let v = Some(v).filter(|v| v.len() <= MAX_NUMBER)?;
    // (a record of a version that passed the spaces after it instead)
    let end = if crate::num::of_record() { v.trim_ascii_end() } else { v };
    parse_f64(crate::num::after_spaces(end))
}

/// [`lookup`], where it is.
fn lookup_ref<'x>(c: &'x mut Ctx, pat: &[u8], elem: &'x [u8]) -> Option<&'x [u8]> {
    if pat == b"#" {
        return Some(elem);
    }
    let star = pat.iter().position(|&b| b == b'*')?;
    let rest = &pat[star + 1..];
    let (mid, field) = match rest.windows(2).position(|w| w == b"->") {
        Some(i) if i + 2 < rest.len() => (&rest[..i], Some(&rest[i + 2..])),
        _ => (rest, None),
    };
    let mut key = pat[..star].to_vec();
    key.extend_from_slice(elem);
    key.extend_from_slice(mid);
    let key = crate::dbs::key(c.db, &key);
    match (c.get(&key), field) {
        (Some(Value::Str(s)), None) => Some(s),
        (Some(Value::Hash(h)), Some(f)) => h.map().get(f).map(|v| v.as_slice()),
        _ => None,
    }
}

fn run(c: &mut Ctx, a: &[Bytes], read_only: bool) -> Reply {
    let mut by: Option<&[u8]> = None;
    let mut gets: Vec<&[u8]> = Vec::new();
    let (mut desc, mut alpha) = (false, false);
    let mut limit: Option<(i64, i64)> = None;
    let mut store: Option<&Bytes> = None;
    let mut i = 2;
    while i < a.len() {
        let w = String::from_utf8_lossy(&a[i]).to_ascii_lowercase();
        let more = a.len() - i - 1;
        match w.as_str() {
            "asc" => desc = false,
            "desc" => desc = true,
            "alpha" => alpha = true,
            "limit" if more >= 2 => {
                let (Some(o), Some(n)) = (crate::num::parse_i64(&a[i + 1]), crate::num::parse_i64(&a[i + 2])) else {
                    return super::not_int();
                };
                limit = Some((o, n));
                i += 2;
            }
            "store" if more >= 1 && !read_only => {
                store = Some(&a[i + 1]);
                i += 1;
            }
            "by" if more >= 1 => {
                by = Some(&a[i + 1]);
                i += 1;
            }
            "get" if more >= 1 => {
                gets.push(&a[i + 1]);
                i += 1;
            }
            _ => return syntax(),
        }
        i += 1;
    }
    if by.iter().chain(&gets).any(|p| p.len() > MAX_PATTERN) {
        return Reply::err(format!(
            "ERR a pattern of SORT is longer than the limit of {MAX_PATTERN} bytes"
        ));
    }
    // (a BY pattern without `*` names one key for every element: nothing to sort by; but a script gets the
    // elements of a set in order, as from Redis, whose sets have no order of their own)
    let mut dont_sort = by.is_some_and(|p| !p.contains(&b'*'));
    let in_script = c.script;
    let mut elems: Vec<Bytes> = match c.get(&a[1]) {
        None => Vec::new(),
        Some(Value::List(l)) => l.iter().cloned().collect(),
        Some(Value::Set(s)) => {
            if dont_sort && (in_script || store.is_some()) {
                dont_sort = false;
                alpha = true;
                by = None;
            }
            s.members()
        }
        Some(Value::ZSet(z)) => {
            let mut v: Vec<Bytes> = z.iter().map(|(m, _)| m.clone()).collect();
            if dont_sort && desc {
                v.reverse();
            }
            v
        }
        Some(_) => return wrongtype(),
    };
    // (what BY and GET copy: one large value may stand for every element)
    let mut room = super::Room::of_write(c);
    let mut copied = |v: Option<Bytes>| -> Result<Option<Bytes>, Reply> {
        room.take(48 + v.as_ref().map_or(0, |v| v.len()))?;
        Ok(v)
    };
    if !dont_sort {
        if alpha {
            let mut keyed: Vec<(Option<Bytes>, Bytes)> = Vec::with_capacity(elems.len());
            for e in elems {
                match copied(by.map_or_else(|| Some(e.clone()), |p| lookup(c, p, &e))) {
                    Ok(v) => keyed.push((v, e)),
                    Err(x) => return x,
                }
            }
            keyed.sort_by(|x, y| {
                let o = x.0.cmp(&y.0);
                if desc {
                    o.reverse()
                } else {
                    o
                }
            });
            elems = keyed.into_iter().map(|(_, e)| e).collect();
        } else {
            let mut keyed = Vec::with_capacity(elems.len());
            for e in elems {
                let v = match by {
                    Some(p) => lookup_ref(c, p, &e),
                    None => Some(e.as_slice()),
                };
                let score = match v {
                    None => 0.0,
                    Some(v) => match number(v) {
                        Some(x) if !x.is_nan() => x,
                        _ => return Reply::err("ERR One or more scores can't be converted into double"),
                    },
                };
                keyed.push((score, e));
            }
            // (equal scores go by the elements, so that the order is always the same)
            keyed.sort_by(|x, y| {
                let o = x.0.total_cmp(&y.0).then_with(|| x.1.cmp(&y.1));
                if desc {
                    o.reverse()
                } else {
                    o
                }
            });
            elems = keyed.into_iter().map(|(_, e)| e).collect();
        }
    }
    if let Some((off, n)) = limit {
        let start = (off.max(0) as usize).min(elems.len());
        let end = if n < 0 {
            elems.len()
        } else {
            start.saturating_add(n as usize).min(elems.len())
        };
        elems = elems[start..end].to_vec();
    }
    let out: Vec<Option<Bytes>> = if gets.is_empty() {
        let bytes = elems.iter().map(Vec::len).sum();
        if let Err(e) = super::Room::of_write(c).many(elems.len(), if store.is_none() { bytes } else { 0 }) {
            return e;
        }
        elems.into_iter().map(Some).collect()
    } else {
        let mut out = Vec::new();
        for e in &elems {
            for g in &gets {
                match copied(lookup(c, g, e)) {
                    Ok(v) => out.push(v),
                    Err(x) => return x,
                }
            }
        }
        out
    };
    // (the destination is a key of the command: `dbs::map` gave it its stored name already)
    match store {
        None => Reply::Array(out.into_iter().map(Reply::opt).collect()),
        Some(dst) => {
            let n = out.len();
            // (journaled as what it wrote: BY and GET read keys of the client's database)
            let mut recs = vec![vec![b"DEL".to_vec(), dst.clone()]];
            for ch in out.chunks(256) {
                let mut r = vec![b"RPUSH".to_vec(), dst.clone()];
                r.extend(ch.iter().map(|x| x.clone().unwrap_or_default()));
                recs.push(r);
            }
            if n == 0 {
                c.journals(recs);
                if c.del(dst) {
                    c.notify(note::GENERIC, "del", dst);
                }
            } else {
                let mut l = List::from(
                    out.into_iter()
                        .map(|x| x.unwrap_or_default())
                        .collect::<std::collections::VecDeque<_>>(),
                );
                l.reencode(true);
                c.journals(recs);
                c.del(dst);
                c.put(dst, Value::List(l), 0);
                c.notify(note::LIST, "sortstore", dst);
            }
            Reply::Int(n as i64)
        }
    }
}
