//! Streams and consumer groups.
use super::{eq, int, syntax, wrong_args};
use crate::ctx::{note, Ctx};
use crate::resp::Reply;
use crate::stream::pending_record;
use crate::stream::{Group, Sid, Stream, INVALID};
use crate::types::Bytes;

fn bad_id() -> Reply {
    Reply::err("ERR Invalid stream ID specified as stream command argument")
}

fn entry(id: Sid, f: Option<&[u8]>) -> Reply {
    match f {
        Some(f) => {
            let v: Vec<Reply> = crate::stream::items(f).map(|x| Reply::Bulk(x.to_vec())).collect();
            Reply::Array(vec![Reply::Bulk(id.fmt()), Reply::Array(v)])
        }
        None => Reply::Array(vec![Reply::Bulk(id.fmt()), Reply::NilArray]),
    }
}

/// The bytes [`entry`] takes in memory, without making it.
fn entry_mem(id: Sid, f: &[u8]) -> usize {
    const EACH: usize = std::mem::size_of::<Reply>() + 16;
    3 * EACH - 32 + id.fmt().len() + crate::stream::items(f).map(|x| EACH + x.len()).sum::<usize>()
}

fn num(n: impl ToString) -> Bytes {
    n.to_string().into_bytes()
}

/// What XADD and XTRIM say of trimming.
struct Trim {
    maxlen: Option<usize>,
    minid: Option<Sid>,
    approx: bool,
    limit: usize,
}

/// The options of XADD (up to the id) and of XTRIM (all there is), from `a[i]`: how to trim, NOMKSTREAM, and where they
/// end.
fn options(a: &[Bytes], mut i: usize, add: bool) -> Result<(Option<Trim>, bool, usize), Reply> {
    let mut nomk = false;
    let mut trim: Option<Trim> = None;
    let mut limit = None;
    while i < a.len() {
        let more = a.len() - i - 1;
        let (by_len, by_id) = (eq(&a[i], "maxlen"), eq(&a[i], "minid"));
        if (by_len || by_id) && more > 0 {
            if trim.is_some() {
                return Err(Reply::err(
                    "ERR syntax error, MAXLEN and MINID options at the same time are not compatible",
                ));
            }
            i += 1;
            let mut approx = false;
            if more > 1 && (a[i] == b"~" || a[i] == b"=") {
                approx = a[i] == b"~";
                i += 1;
            }
            let (mut maxlen, mut minid) = (None, None);
            if by_len {
                let n = int(&a[i])?;
                if n < 0 {
                    return Err(Reply::err("ERR The MAXLEN argument must be >= 0."));
                }
                maxlen = Some(n as usize);
            } else {
                minid = Some(Sid::parse(&a[i], 0).ok_or_else(bad_id)?);
            }
            trim = Some(Trim {
                maxlen,
                minid,
                approx,
                // (not given: the default of Redis, see Stream::trim)
                limit: usize::MAX,
            });
        } else if eq(&a[i], "limit") && more > 0 {
            i += 1;
            let l = int(&a[i])?;
            if l < 0 {
                return Err(Reply::err("ERR The LIMIT argument must be >= 0."));
            }
            limit = Some(l as usize);
        } else if add && eq(&a[i], "nomkstream") {
            nomk = true;
        } else if add {
            break;
        } else {
            return Err(syntax());
        }
        i += 1;
    }
    if let Some(l) = limit {
        let Some(t) = &mut trim else {
            return Err(Reply::err(
                "ERR syntax error, LIMIT cannot be used without specifying a trimming strategy",
            ));
        };
        if !t.approx {
            return Err(Reply::err(
                "ERR syntax error, LIMIT cannot be used without the special ~ option",
            ));
        }
        t.limit = l;
    }
    Ok((trim, nomk, i))
}

pub fn xadd(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (trim, nomk, i) = match options(a, 2, true) {
        Ok(x) => x,
        Err(e) => return e,
    };
    if i >= a.len() || !(a.len() - i - 1).is_multiple_of(2) || a.len() - i - 1 == 0 {
        return wrong_args("xadd");
    }
    let idarg = &a[i];
    let fields = crate::stream::Fields::of(&a[i + 1..]);
    // the id: `*`, `ms-*` or `ms-seq`
    enum Want {
        Auto,
        AutoSeq(u64),
        Exact(Sid),
    }
    let want = if idarg == b"*" {
        Want::Auto
    } else if let Some(ms) = idarg.strip_suffix(b"-*") {
        match Sid::parse(ms, 0) {
            Some(s) if ms.iter().all(|c| c.is_ascii_digit()) => Want::AutoSeq(s.ms),
            _ => return bad_id(),
        }
    } else {
        match Sid::parse(idarg, 0) {
            Some(s) => Want::Exact(s),
            None => return bad_id(),
        }
    };
    if let Want::Exact(s) = want {
        if s.is_zero() {
            return Reply::err("ERR The ID specified in XADD must be greater than 0-0");
        }
    }
    let now = c.now as u64;
    let kv = c.kv;
    let none = Stream::default();
    // (the id is found before the key is touched: one that is refused leaves it as it was)
    let st = match c.stream_of(&a[1]) {
        Ok(None) if nomk => return Reply::Nil,
        Ok(st) => st.map_or(&none, |st| st),
        Err(e) => return e,
    };
    if st.last == Sid::MAX {
        return Reply::err("ERR The stream has exhausted the last possible ID, unable to add more items");
    }
    let id = match want {
        Want::Auto => st.next_id(now, None),
        Want::AutoSeq(ms) => {
            if ms == 0 && st.last.is_zero() {
                Some(Sid::new(0, 1))
            } else {
                st.next_id(now, Some(ms))
            }
        }
        Want::Exact(s) => (s > st.last).then_some(s),
    };
    let Some(id) = id else {
        return Reply::err("ERR The ID specified in XADD is equal or smaller than the target stream top item");
    };
    let Ok(Some(st)) = c.stream_mut(&a[1], true) else {
        return syntax();
    };
    // the journal gets the id that was made, and a trim by the result
    let mut rec = vec![b"XADD".to_vec(), a[1].clone(), id.fmt()];
    rec.extend(a[i + 1..].iter().cloned());
    st.add(id, fields);
    st.entries.spill(&kv.spill);
    let trimmed = trim
        .as_ref()
        .is_some_and(|t| st.trim(t.maxlen, t.minid, t.approx, t.limit) > 0);
    let cut = trim_record(&a[1], st);
    c.journal(rec);
    if trimmed {
        c.fx.journal.push(cut);
    }
    c.notify(note::STREAM, "xadd", &a[1]);
    if trimmed {
        c.notify(note::STREAM, "xtrim", &a[1]);
    }
    Reply::Bulk(id.fmt())
}

/// The journal record of a trim: what is left, from its first entry (or nothing).
fn trim_record(key: &Bytes, st: &Stream) -> Vec<Bytes> {
    if st.is_empty() {
        vec![b"XTRIM".to_vec(), key.clone(), b"MAXLEN".to_vec(), b"0".to_vec()]
    } else {
        vec![b"XTRIM".to_vec(), key.clone(), b"MINID".to_vec(), st.first().fmt()]
    }
}

pub fn xlen(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.stream_of(&a[1]) {
        Ok(s) => Reply::Int(s.map(|s| s.len()).unwrap_or(0) as i64),
        Err(e) => e,
    }
}

fn range_bound(b: &[u8], start: bool) -> Result<Sid, Reply> {
    if b == b"-" {
        return Ok(Sid::MIN);
    }
    if b == b"+" {
        return Ok(Sid::MAX);
    }
    if let Some(r) = b.strip_prefix(b"(") {
        let s = Sid::parse(r, if start { 0 } else { u64::MAX }).ok_or_else(bad_id)?;
        let v = if start { s.next() } else { s.prev() };
        return v.ok_or_else(|| {
            Reply::err(format!(
                "ERR invalid {} ID for the interval",
                if start { "start" } else { "end" }
            ))
        });
    }
    Sid::parse(b, if start { 0 } else { u64::MAX }).ok_or_else(bad_id)
}

fn xrange_generic(c: &mut Ctx, a: &[Bytes], rev: bool) -> Reply {
    let (lo, hi) = if rev { (&a[3], &a[2]) } else { (&a[2], &a[3]) };
    let (s, e) = match (range_bound(lo, true), range_bound(hi, false)) {
        (Ok(s), Ok(e)) => (s, e),
        (Err(x), _) | (_, Err(x)) => return x,
    };
    let mut n = usize::MAX;
    if a.len() > 4 {
        if a.len() != 6 || !eq(&a[4], "count") {
            return syntax();
        }
        n = match int(&a[5]) {
            Ok(v) if v < 0 => 0,
            Ok(v) => v as usize,
            Err(e) => return e,
        };
    }
    let st = match c.stream_of(&a[1]) {
        Ok(Some(st)) => st,
        Ok(None) => return Reply::Array(vec![]),
        Err(e) => return e,
    };
    if n == 0 {
        return Reply::NilArray;
    }
    if s > e || n == 0 {
        return Reply::Array(vec![]);
    }
    let r = st.entries.range(s..=e);
    let mut room = super::Room::new();
    if rev {
        super::array(r.rev().take(n).map(|(id, f)| room.fit(entry(id, Some(&f[..])))))
    } else {
        super::array(r.take(n).map(|(id, f)| room.fit(entry(id, Some(&f[..])))))
    }
}

/// The entries as a reader of a stream gets them. When they are more than a reply may be it gets those that fit, one
/// at least, as with a smaller COUNT: it asks for the rest after the last of these.
/// About what an entry takes that waits for its acknowledgement, at the group and at its consumer.
const PENDING: usize = 200;

fn some_entries<F: std::ops::Deref<Target = [u8]>>(
    room: &mut super::Room,
    any: bool,
    it: impl Iterator<Item = (Sid, Option<F>)>,
) -> Vec<Reply> {
    let mut v = Vec::new();
    for (id, f) in it {
        // (before it is copied: a large one may be asked for under many names)
        let f = f.as_deref();
        if room.take(f.map_or(64, |f| entry_mem(id, f))).is_err() {
            if any || !v.is_empty() {
                break;
            }
            // (the first one goes whatever its size, and alone)
            room.spend();
        }
        v.push(entry(id, f));
    }
    v
}

pub fn xrange(c: &mut Ctx, a: &[Bytes]) -> Reply {
    xrange_generic(c, a, false)
}

pub fn xrevrange(c: &mut Ctx, a: &[Bytes]) -> Reply {
    xrange_generic(c, a, true)
}

pub fn xdel(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let mut ids = Vec::new();
    for b in &a[2..] {
        match Sid::parse(b, 0) {
            Some(s) => ids.push(s),
            None => return bad_id(),
        }
    }
    match c.stream_of(&a[1]) {
        Ok(Some(s)) if ids.iter().any(|i| s.entries.contains_key(i)) => {}
        Ok(_) => return Reply::Int(0),
        Err(e) => return e,
    }
    c.own_entries(&a[1], &ids);
    let Ok(Some(st)) = c.stream_mut(&a[1], false) else {
        return Reply::Int(0);
    };
    let n = st.delete_all(ids);
    c.notify(note::STREAM, "xdel", &a[1]);
    Reply::Int(n as i64)
}

pub fn xtrim(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let t = match options(a, 2, false) {
        Ok((Some(t), ..)) => t,
        Ok(_) => return syntax(),
        Err(e) => return e,
    };
    match c.stream_of(&a[1]) {
        Ok(Some(_)) => {}
        Ok(None) => return Reply::Int(0),
        Err(e) => return e,
    }
    // (how many go is known once they have gone; where none do the key is as it was)
    let Some(crate::types::Value::Stream(st)) = c.quiet_mut(&a[1]) else {
        return Reply::Int(0);
    };
    let n = st.trim(t.maxlen, t.minid, t.approx, t.limit);
    let cut = trim_record(&a[1], st);
    if n > 0 {
        c.touch(&a[1]);
        c.journal(cut);
        c.notify(note::STREAM, "xtrim", &a[1]);
    } else {
        c.custom_journal = true;
    }
    Reply::Int(n as i64)
}

/// The streams part of XREAD and XREADGROUP: keys and ids after `STREAMS`.
fn streams_args<'b>(a: &'b [Bytes], cmd: &str) -> Result<(&'b [Bytes], &'b [Bytes]), Reply> {
    let Some(p) = super::streams_at(a) else {
        return Err(syntax());
    };
    let rest = &a[p + 1..];
    if rest.is_empty() || !rest.len().is_multiple_of(2) {
        return Err(Reply::err(format!(
            "ERR Unbalanced '{cmd}' list of streams: for each stream key an ID or '{}' must be specified.",
            if cmd == "xread" { "$" } else { ">" }
        )));
    }
    let n = rest.len() / 2;
    Ok((&rest[..n], &rest[n..]))
}

fn read_reply(c: &Ctx, out: Vec<(Bytes, Vec<Reply>)>) -> Reply {
    if c.v3 {
        Reply::Map(
            out.into_iter()
                .map(|(k, v)| (Reply::Bulk(k), Reply::Array(v)))
                .collect(),
        )
    } else {
        Reply::Array(
            out.into_iter()
                .map(|(k, v)| Reply::Array(vec![Reply::Bulk(k), Reply::Array(v)]))
                .collect(),
        )
    }
}

/// COUNT and BLOCK before STREAMS (and GROUP, NOACK for XREADGROUP).
struct ReadOpts {
    count: usize,
    block: Option<i64>,
    group: Option<(Bytes, Bytes)>,
    noack: bool,
}

fn read_opts(a: &[Bytes], group: bool) -> Result<ReadOpts, Reply> {
    let mut o = ReadOpts {
        count: usize::MAX,
        block: None,
        group: None,
        noack: false,
    };
    let mut i = 1;
    while i < a.len() && !eq(&a[i], "streams") {
        if eq(&a[i], "count") && i + 1 < a.len() {
            let n = int(&a[i + 1])?;
            o.count = if n <= 0 { usize::MAX } else { n as usize };
            i += 2;
        } else if eq(&a[i], "block") && i + 1 < a.len() {
            let n = int(&a[i + 1])?;
            if n < 0 {
                return Err(Reply::err("ERR timeout is negative"));
            }
            o.block = Some(n);
            i += 2;
        } else if !group && (eq(&a[i], "group") && i + 2 < a.len() || eq(&a[i], "noack")) {
            return Err(Reply::err(format!(
                "ERR The {} option is only supported by XREADGROUP. You called XREAD instead.",
                String::from_utf8_lossy(&a[i]).to_uppercase()
            )));
        } else if group && eq(&a[i], "group") && i + 2 < a.len() {
            o.group = Some((a[i + 1].clone(), a[i + 2].clone()));
            i += 3;
        } else if group && eq(&a[i], "noack") {
            o.noack = true;
            i += 1;
        } else {
            return Err(syntax());
        }
    }
    if group && o.group.is_none() {
        return Err(Reply::err("ERR Missing GROUP option for XREADGROUP"));
    }
    Ok(o)
}

pub fn xread(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let o = match read_opts(a, false) {
        Ok(o) => o,
        Err(e) => return e,
    };
    let (keys, ids) = match streams_args(a, "xread") {
        Ok(x) => x,
        Err(e) => return e,
    };
    // `$` is the last id now; `+` the last entry
    let mut after = Vec::new();
    let mut resolved = false;
    for (k, id) in keys.iter().zip(ids) {
        let st = match c.stream_of(k) {
            Ok(s) => s,
            Err(e) => return e,
        };
        if id == b"$" {
            after.push((st.map(|s| s.last).unwrap_or_default(), false));
            resolved = true;
        } else if id == b"+" {
            match st.and_then(|s| s.entries.last_id()) {
                Some(last) => after.push((last.prev().unwrap_or(Sid::MIN), true)),
                None => after.push((Sid::MIN, false)),
            }
        } else if id == b">" {
            return Reply::err(
                "ERR The > ID can be specified only when calling XREADGROUP using the GROUP <group> <consumer> option.",
            );
        } else {
            match Sid::parse(id, 0) {
                Some(s) => after.push((s, false)),
                None => return bad_id(),
            }
        }
    }
    let mut out = Vec::new();
    let mut room = super::Room::new();
    for (k, (from, last_only)) in keys.iter().zip(&after) {
        let Ok(Some(st)) = c.stream_of(k) else { continue };
        let Some(start) = from.next() else { continue };
        let take = if *last_only { 1 } else { o.count };
        let v = some_entries(
            &mut room,
            !out.is_empty(),
            st.entries.range(start..).take(take).map(|(id, f)| (id, Some(f))),
        );
        if !v.is_empty() {
            out.push((k.clone(), v));
        }
    }
    if !out.is_empty() {
        return read_reply(c, out);
    }
    if o.block.is_some() && !c.no_block {
        c.would_block = true;
        if resolved {
            let mut r = a.to_vec();
            let p = a.len() - ids.len();
            for (j, (s, _)) in after.iter().enumerate().filter(|(j, _)| ids[*j] == b"$") {
                r[p + j] = s.fmt();
            }
            c.retry_as = Some(r);
        }
    }
    Reply::NilArray
}

fn nogroup(key: &[u8], g: &[u8], cmd: &str) -> Reply {
    Reply::err(format!(
        "NOGROUP No such key '{}' or consumer group '{}'{}",
        String::from_utf8_lossy(crate::dbs::user(key)),
        String::from_utf8_lossy(g),
        if cmd.is_empty() {
            String::new()
        } else {
            format!(" in {cmd} with GROUP option")
        }
    ))
}

/// The group of an `XREADGROUP`.
pub fn group_of(a: &[Bytes]) -> &[u8] {
    let i = a.iter().position(|w| super::eq(w, "group"));
    i.and_then(|i| a.get(i + 1)).map_or(b"", |g| g)
}

pub fn xreadgroup(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let o = match read_opts(a, true) {
        Ok(o) => o,
        Err(e) => return e,
    };
    let (keys, ids) = match streams_args(a, "xreadgroup") {
        Ok(x) => x,
        Err(e) => return e,
    };
    let Some((g, cons)) = o.group.clone() else {
        return syntax();
    };
    let mut wants = Vec::new();
    for (k, id) in keys.iter().zip(ids) {
        match c.stream_of(k) {
            Ok(Some(st)) if st.groups.contains_key(&g) => {}
            Ok(_) => return nogroup(k, &g, "XREADGROUP"),
            Err(e) => return e,
        }
        if id == b">" {
            wants.push(None);
        } else if id == b"$" || id == b"+" {
            let id = String::from_utf8_lossy(id);
            return Reply::err(format!(
                "ERR The {id} ID is meaningless in the context of XREADGROUP: you want to read the history of this consumer by specifying a proper ID, or use the > ID to get new messages. The {id} ID would just return an empty result set."
            ));
        } else {
            match Sid::parse(id, 0) {
                Some(s) => wants.push(Some(s)),
                None => return bad_id(),
            }
        }
    }
    let now = c.now;
    let mut out = Vec::new();
    let mut room = super::Room::new();
    let mut recs: Vec<Vec<Bytes>> = Vec::new();
    let mut new_consumers: Vec<Bytes> = Vec::new();

    /// What is given to the consumer from one stream.
    struct Part {
        key: usize,
        /// nothing: it is only seen
        idle: bool,
        ids: Vec<Sid>,
        /// where the group is after new entries were given
        to: Option<(Sid, i64)>,
    }
    let mut from = 0;
    while from < keys.len() {
        // (all of it is read, and its records are made, before anything changes; a stream that is named twice is read
        // again after the first time)
        let mut named = rustc_hash::FxHashSet::default();
        let to = (from..keys.len())
            .find(|&i| !named.insert(&keys[i]))
            .unwrap_or(keys.len());
        drop(named);
        let (told, made) = (out.len(), recs.len());
        // (each time may be refused by itself, then the reply has what the times before it gave)
        let done = c.step(|c| {
            let mut parts: Vec<Part> = Vec::new();
            let mut news = Vec::new();
            let first = recs.len();
            for key in from..to {
                let (k, want) = (&keys[key], &wants[key]);
                if want.is_none() && !(c.no_block || c.kv.blk.first(k, c.client, crate::block::Line::group(&g))) {
                    continue;
                }
                let Some(crate::types::Value::Stream(st)) = c.peek(k).map(|e| &*e.val) else {
                    continue;
                };
                let Some(grp) = st.groups.get(&g) else { continue };
                let known = grp.consumers.get(&cons);
                // (nothing new and a consumer it knows: the key does not change, so that WATCH and the caches of clients
                // do not see a change at every try of one that waits)
                if want.is_none() && known.is_some() && st.entries.last_id().is_none_or(|e| e <= grp.last) {
                    parts.push(Part {
                        key,
                        idle: true,
                        ids: vec![],
                        to: None,
                    });
                    continue;
                }
                if known.is_none() {
                    recs.push(vec![
                        b"XGROUP".to_vec(),
                        b"CREATECONSUMER".to_vec(),
                        k.clone(),
                        g.clone(),
                        cons.clone(),
                    ]);
                    news.push(k.clone());
                }
                let mut ids: Vec<Sid> = match want {
                    // the consumer's own pending entries after `after`
                    Some(after) => known
                        .map(|cc| {
                            cc.pel
                                .range(after.next().unwrap_or(Sid::MAX)..)
                                .take(o.count)
                                .copied()
                                .collect()
                        })
                        .unwrap_or_default(),
                    None => st
                        .entries
                        .ids(grp.last.next().unwrap_or(Sid::MAX)..)
                        .take(o.count)
                        .collect(),
                };
                let v = some_entries(
                    &mut room,
                    !out.is_empty(),
                    ids.iter().map(|id| (*id, st.entries.get(id))),
                );
                // (no entries at all say that nothing is pending any more: a stream that did not fit is left out)
                let cut = v.is_empty() && !ids.is_empty();
                ids.truncate(v.len());
                let mut moved = None;
                if want.is_some() {
                    // (nothing was delivered of an entry that is deleted)
                    ids.retain(|id| st.entries.contains_key(id));
                    // (a delivery again: its time and count change, as in Redis)
                    for id in &ids {
                        if let Some(p) = grp.pel.get(id) {
                            pending_record(&mut recs, [k, &g, &cons], *id, now, once_more(p.count));
                        }
                    }
                    if !cut {
                        out.push((k.clone(), v));
                    }
                } else if !v.is_empty() {
                    let mut at = Group {
                        last: grp.last,
                        read: grp.read,
                        ..Group::default()
                    };
                    for id in &ids {
                        st.advance(&mut at, *id);
                        if !o.noack {
                            pending_record(&mut recs, [k, &g, &cons], *id, now, 1);
                        }
                    }
                    recs.push(vec![
                        b"XGROUP".to_vec(),
                        b"SETID".to_vec(),
                        k.clone(),
                        g.clone(),
                        at.last.fmt(),
                        b"ENTRIESREAD".to_vec(),
                        num(at.read),
                    ]);
                    moved = Some((at.last, at.read));
                    out.push((k.clone(), v));
                }
                parts.push(Part {
                    key,
                    idle: false,
                    ids,
                    to: moved,
                });
            }
            crate::refuse::records(&recs[first..]);
            crate::refuse::room(parts.iter().map(|p| p.ids.len() * PENDING).sum());
            for p in &parts {
                c.prepare(&keys[p.key]);
            }
            for p in parts {
                let k = &keys[p.key];
                if p.idle {
                    if let Some(crate::types::Value::Stream(st)) = c.quiet_mut(k) {
                        let mut grp = st.groups.get_mut(&g);
                        if let Some(cc) = grp.as_mut().and_then(|grp| grp.consumers.get_mut(&cons)) {
                            cc.seen = now;
                        }
                    }
                    continue;
                }
                let Ok(Some(st)) = c.stream_mut(k, false) else { continue };
                let Some(mut grp) = st.groups.get_mut(&g) else { continue };
                grp.consumer(&cons, now);
                if wants[p.key].is_some() {
                    for id in &p.ids {
                        if let Some(x) = grp.pel.get_mut(id) {
                            x.time = now;
                            x.count = once_more(x.count);
                        }
                    }
                } else if let Some((last, read)) = p.to {
                    (grp.last, grp.read) = (last, read);
                    if !o.noack {
                        for id in &p.ids {
                            grp.assign(*id, &cons, now, 1);
                        }
                    }
                    if let Some(cc) = grp.consumers.get_mut(&cons) {
                        cc.active = now;
                    }
                }
            }
            new_consumers.append(&mut news);
        });
        if let Err(e) = done {
            if from == 0 {
                return e;
            }
            out.truncate(told);
            recs.truncate(made);
            break;
        }
        from = to;
    }
    for k in &new_consumers {
        c.notify(note::STREAM, "xgroup-createconsumer", k);
    }

    c.custom_journal = true;
    c.fx.journal.extend(recs);
    let history = wants.iter().any(|w| w.is_some());
    if !out.is_empty() || history {
        return read_reply(c, out);
    }
    if o.block.is_some() && !c.no_block {
        c.would_block = true;
    }
    Reply::NilArray
}

fn group_mut<'c>(st: &'c mut Stream, g: &[u8]) -> Option<crate::stream::GroupMut<'c>> {
    st.groups.get_mut(g)
}

fn no_group(key: &[u8], g: &[u8]) -> Reply {
    Reply::err(format!(
        "NOGROUP No such consumer group '{}' for key name '{}'",
        String::from_utf8_lossy(g),
        String::from_utf8_lossy(crate::dbs::user(key))
    ))
}

fn needs_key() -> Reply {
    Reply::err("ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.")
}

pub fn xgroup(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let sub = String::from_utf8_lossy(&a[1]).to_ascii_lowercase();
    if sub == "help" && a.len() != 2 {
        return Reply::err("ERR wrong number of arguments for 'xgroup|help' command");
    }
    if sub == "help" {
        return Reply::Array(
            [
                "XGROUP <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "CREATE <key> <groupname> <id|$> [option]",
                "    Create a new consumer group. Options are:",
                "    * MKSTREAM",
                "      Create the empty stream if it does not exist.",
                "    * ENTRIESREAD entries_read",
                "      Set the group's entries_read counter (internal use).",
                "CREATECONSUMER <key> <groupname> <consumer>",
                "    Create a new consumer in the specified group.",
                "DELCONSUMER <key> <groupname> <consumer>",
                "    Remove the specified consumer.",
                "DESTROY <key> <groupname>",
                "    Remove the specified group.",
                "SETID <key> <groupname> <id|$> [ENTRIESREAD entries_read]",
                "    Set the current group ID and entries_read counter.",
                "HELP",
                "    Print this help.",
            ]
            .iter()
            .map(|s| Reply::Simple(s.to_string()))
            .collect(),
        );
    }
    let arity_ok = match sub.as_str() {
        "create" => a.len() >= 5,
        "setid" => a.len() >= 5,
        "destroy" => a.len() == 4,
        "createconsumer" | "delconsumer" => a.len() == 5,
        _ => {
            return Reply::err(format!(
                "ERR unknown subcommand '{}'. Try XGROUP HELP.",
                String::from_utf8_lossy(&a[1])
            ))
        }
    };
    if !arity_ok {
        return wrong_args(&format!("xgroup|{sub}"));
    }
    let other = || {
        Reply::err(format!(
            "ERR unknown subcommand or wrong number of arguments for '{}'. Try XGROUP HELP.",
            String::from_utf8_lossy(&a[1])
        ))
    };
    if matches!(sub.as_str(), "create" | "createconsumer")
        && !c.loading
        && c.kv.policy() == crate::Policy::NoEviction
        && c.kv.over_limit()
    {
        return crate::oom();
    }
    let (key, g) = (&a[2], &a[3]);
    let now = c.now;
    match sub.as_str() {
        "create" => {
            let (mut mk, mut read) = (false, INVALID);
            let mut i = 5;
            while i < a.len() {
                if eq(&a[i], "mkstream") {
                    mk = true;
                    i += 1;
                } else if eq(&a[i], "entriesread") && i + 1 < a.len() {
                    match counter(c, &a[i + 1]) {
                        Ok(n) if n >= -1 => read = n,
                        Ok(_) => return Reply::err("ERR value for ENTRIESREAD must be positive or -1"),
                        Err(e) => return e,
                    }
                    i += 2;
                } else {
                    return other();
                }
            }
            // (all that may be wrong is seen before the key is made, or touched)
            let there = match c.stream_of(key) {
                Ok(None) if !mk => return needs_key(),
                Ok(st) => st.is_some_and(|st| st.groups.contains_key(g)),
                Err(e) => return e,
            };
            let at = match &a[4][..] {
                b"$" => None,
                id => match Sid::parse(id, 0) {
                    Some(s) => Some(s),
                    None => return bad_id(),
                },
            };
            if there {
                return Reply::err("BUSYGROUP Consumer Group name already exists");
            }
            let Ok(Some(st)) = c.stream_mut(key, true) else {
                return syntax();
            };
            let id = at.unwrap_or(st.last);
            st.groups.insert(
                g.clone(),
                Group {
                    last: id,
                    read,
                    ..Default::default()
                },
            );
            c.journal(vec![
                b"XGROUP".to_vec(),
                b"CREATE".to_vec(),
                key.clone(),
                g.clone(),
                id.fmt(),
                b"MKSTREAM".to_vec(),
                b"ENTRIESREAD".to_vec(),
                num(read),
            ]);
            c.notify(note::STREAM, "xgroup-create", key);
            Reply::Ok
        }
        "setid" => {
            let mut read = INVALID;
            if a.len() > 5 {
                if a.len() != 7 || !eq(&a[5], "entriesread") {
                    return other();
                }
                read = match counter(c, &a[6]) {
                    Ok(n) if n >= -1 => n,
                    Ok(_) => return Reply::err("ERR value for ENTRIESREAD must be positive or -1"),
                    Err(e) => return e,
                };
            }
            let (last, there) = match c.stream_of(key) {
                Ok(None) => return needs_key(),
                Ok(Some(st)) => (st.last, st.groups.contains_key(g)),
                Err(e) => return e,
            };
            let id = if a[4] == b"$" {
                last
            } else {
                match Sid::parse_loose(&a[4], 0) {
                    Some(s) => s,
                    None => return bad_id(),
                }
            };
            if !there {
                return no_group(key, g);
            }
            let Ok(Some(st)) = c.stream_mut(key, false) else {
                return needs_key();
            };
            let Some(mut grp) = group_mut(st, g) else {
                return no_group(key, g);
            };
            grp.last = id;
            grp.read = read;
            drop(grp);
            c.journal(vec![
                b"XGROUP".to_vec(),
                b"SETID".to_vec(),
                key.clone(),
                g.clone(),
                id.fmt(),
                b"ENTRIESREAD".to_vec(),
                num(read),
            ]);
            c.notify(note::STREAM, "xgroup-setid", key);
            Reply::Ok
        }
        "destroy" => {
            match c.stream_of(key) {
                Ok(None) => return needs_key(),
                Err(e) => return e,
                Ok(Some(st)) if !st.groups.contains_key(g) => return Reply::Int(0),
                _ => {}
            }
            if let Ok(Some(st)) = c.stream_mut(key, false) {
                st.groups.remove(g);
            }
            c.notify(note::STREAM, "xgroup-destroy", key);
            Reply::Int(1)
        }
        "createconsumer" | "delconsumer" => {
            let cons = &a[4];
            let known = match c.stream_of(key) {
                Ok(None) => return needs_key(),
                Ok(Some(st)) => match st.groups.get(g) {
                    None => return no_group(key, g),
                    Some(grp) => grp.consumers.contains_key(cons),
                },
                Err(e) => return e,
            };
            // (there is nothing to do: the key is not touched)
            if known == (sub == "createconsumer") {
                return Reply::Int(0);
            }
            let Ok(Some(st)) = c.stream_mut(key, false) else {
                return needs_key();
            };
            let Some(mut grp) = group_mut(st, g) else {
                return Reply::Int(0);
            };
            if sub == "createconsumer" {
                grp.consumer(cons, now);
                drop(grp);
                c.notify(note::STREAM, "xgroup-createconsumer", key);
                Reply::Int(1)
            } else {
                let pending: Vec<Sid> = grp
                    .consumers
                    .get(cons)
                    .map(|cc| cc.pel.iter().copied().collect())
                    .unwrap_or_default();
                for id in &pending {
                    grp.pel.remove(id);
                }
                grp.remove_consumer(cons);
                drop(grp);
                c.notify(note::STREAM, "xgroup-delconsumer", key);
                Reply::Int(pending.len() as i64)
            }
        }
        _ => syntax(),
    }
}

pub fn xack(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let mut ids = Vec::new();
    for b in &a[3..] {
        match Sid::parse(b, 0) {
            Some(s) => ids.push(s),
            None => return bad_id(),
        }
    }
    match c.stream_of(&a[1]) {
        Ok(Some(st))
            if st
                .groups
                .get(&a[2])
                .map(|g| ids.iter().any(|i| g.pel.contains_key(i)))
                .unwrap_or(false) => {}
        Ok(_) => return Reply::Int(0),
        Err(e) => return e,
    }
    let Ok(Some(st)) = c.stream_mut(&a[1], false) else {
        return Reply::Int(0);
    };
    let Some(mut g) = group_mut(st, &a[2]) else {
        return Reply::Int(0);
    };
    Reply::Int(ids.iter().filter(|i| g.ack(**i)).count() as i64)
}

pub fn xpending(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let now = c.now;
    let (key, gname) = (&a[1], &a[2]);
    let st = match c.stream_of(key) {
        Ok(Some(st)) => st,
        Ok(None) => return nogroup(key, gname, ""),
        Err(e) => return e,
    };
    let Some(g) = st.groups.get(gname) else {
        return nogroup(key, gname, "");
    };
    if a.len() == 3 {
        if g.pel.is_empty() {
            return Reply::Array(vec![Reply::Int(0), Reply::Nil, Reply::Nil, Reply::NilArray]);
        }
        let min = g.pel.keys().next().copied().unwrap_or_default();
        let max = g.pel.keys().next_back().copied().unwrap_or_default();
        let mut room = super::Room::new();
        let per = super::array(
            sorted(g.consumers.iter())
                .into_iter()
                .filter(|(_, cc)| !cc.pel.is_empty())
                .map(|(n, cc)| {
                    room.fit(Reply::Array(vec![
                        Reply::Bulk(n.clone()),
                        Reply::Bulk(num(cc.pel.len())),
                    ]))
                }),
        );
        if per.is_err() {
            return per;
        }
        return Reply::Array(vec![
            Reply::Int(g.pel.len() as i64),
            Reply::Bulk(min.fmt()),
            Reply::Bulk(max.fmt()),
            per,
        ]);
    }
    let mut i = 3;
    let mut idle = 0i64;
    if eq(&a[i], "idle") {
        if a.len() < 8 {
            return syntax();
        }
        idle = match int(&a[i + 1]) {
            Ok(n) => n,
            Err(e) => return e,
        };
        i += 2;
    }
    if a.len() < i + 3 || a.len() > i + 4 {
        return syntax();
    }
    let (s, e) = match (range_bound(&a[i], true), range_bound(&a[i + 1], false)) {
        (Ok(s), Ok(e)) => (s, e),
        (Err(x), _) | (_, Err(x)) => return x,
    };
    let n = match int(&a[i + 2]) {
        Ok(n) if n < 0 => 0,
        Ok(n) => n as usize,
        Err(e) => return e,
    };
    let who = a.get(i + 3);
    if s > e {
        return Reply::Array(vec![]);
    }
    let mut room = super::Room::new();
    // (those of one consumer are in a list of its own)
    let own = who.map(|w| g.consumers.get(w).into_iter().flat_map(|c| c.pel.range(s..=e)));
    let own = own.map(|ids| ids.filter_map(|id| g.pel.get_key_value(id)));
    let all = who.is_none().then(|| g.pel.range(s..=e));
    super::array(
        own.into_iter()
            .flatten()
            .chain(all.into_iter().flatten())
            .filter(|(_, p)| idle == 0 || now - p.time >= idle)
            .take(n)
            .map(|(id, p)| {
                room.take(p.consumer.len())?;
                room.fit(Reply::Array(vec![
                    Reply::Bulk(id.fmt()),
                    Reply::Bulk(p.consumer.to_vec()),
                    Reply::Int((now - p.time).max(0)),
                    Reply::Int(p.count as i64),
                ]))
            }),
    )
}

pub fn xclaim(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (key, gname, cons) = (&a[1], &a[2], &a[3]);
    let min_idle = match int(&a[4]) {
        Ok(n) => n.max(0),
        Err(_) => return Reply::err("ERR Invalid min-idle-time argument for XCLAIM"),
    };
    let now = c.now;
    let mut ids = Vec::new();
    let mut i = 5;
    while i < a.len() {
        match Sid::parse(&a[i], 0) {
            Some(s) => ids.push(s),
            None => break,
        }
        i += 1;
    }
    let (mut time, mut retry, mut force, mut justid, mut lastid) = (None, None, false, false, None);
    while i < a.len() {
        let o = &a[i];
        if eq(o, "force") {
            force = true;
        } else if eq(o, "justid") {
            justid = true;
        } else if (eq(o, "idle") || eq(o, "time") || eq(o, "retrycount")) && i + 1 < a.len() {
            let v = match int(&a[i + 1]) {
                Ok(v) => v,
                Err(_) => {
                    return Reply::err(format!(
                        "ERR Invalid {} option argument for XCLAIM",
                        String::from_utf8_lossy(o).to_ascii_uppercase()
                    ))
                }
            };
            if eq(o, "idle") {
                time = Some(now.saturating_sub(v));
            } else if eq(o, "time") {
                time = Some(v);
            } else {
                // (a negative one is as good as none, as in Redis)
                retry = u64::try_from(v).ok();
            }
            i += 1;
        } else if eq(o, "lastid") && i + 1 < a.len() {
            match Sid::parse(&a[i + 1], 0) {
                Some(s) => lastid = Some(s),
                None => return bad_id(),
            }
            i += 1;
        } else {
            return Reply::err(format!(
                "ERR Unrecognized XCLAIM option '{}'",
                String::from_utf8_lossy(o)
            ));
        }
        i += 1;
    }
    let time = time.filter(|t| (0..=now).contains(t)).unwrap_or(now);
    let mut room = super::Room::of_write(c);
    let mut takes = ids.len() * (PENDING + 4 * (key.len() + gname.len() + cons.len()) + 2000);
    match c.stream_of(key) {
        // (before anything changes)
        Ok(Some(st)) if st.groups.contains_key(gname) => {
            // (of those that are claimed: another may be as large as it likes)
            let claimed = |id: &&Sid| match st.groups[gname].pel.get(id) {
                Some(p) => min_idle == 0 || now - p.time >= min_idle,
                None => force,
            };
            for id in ids.iter().filter(|_| !justid).filter(claimed) {
                let size = st.entries.get(id).map_or(0, |f| entry_mem(*id, &f));
                if let Err(e) = room.take(size) {
                    return e;
                }
                takes += size;
            }
        }
        Ok(_) => return nogroup(key, gname, ""),
        Err(e) => return e,
    }
    crate::refuse::room(takes);
    let Some(crate::types::Value::Stream(st)) = c.quiet_mut(key) else {
        return nogroup(key, gname, "");
    };
    let st: &mut Stream = st;
    let Some(mut g) = st.groups.get_mut(gname) else {
        return nogroup(key, gname, "");
    };
    let mut recs = Vec::new();
    let created = g.consumer(cons, now).1;
    if created {
        recs.push(vec![
            b"XGROUP".to_vec(),
            b"CREATECONSUMER".to_vec(),
            key.clone(),
            gname.clone(),
            cons.clone(),
        ]);
    }
    if let Some(l) = lastid {
        if l > g.last {
            g.last = l;
            recs.push(vec![
                b"XGROUP".to_vec(),
                b"SETID".to_vec(),
                key.clone(),
                gname.clone(),
                l.fmt(),
                b"ENTRIESREAD".to_vec(),
                num(g.read),
            ]);
        }
    }
    let mut out = Vec::new();
    for id in ids {
        let exists = st.entries.contains_key(&id);
        let pend = g.pel.get(&id).cloned();
        // (an entry that was not pending has no idle time to wait for)
        let new = pend.is_none();
        let pend = match pend {
            Some(p) => p,
            None if force && exists => crate::stream::Pend {
                consumer: cons.as_slice().into(),
                time: now,
                count: 0,
            },
            None => continue,
        };
        if !exists {
            // a deleted entry leaves the pending list
            g.ack(id);
            recs.push(vec![b"XACK".to_vec(), key.clone(), gname.clone(), id.fmt()]);
            continue;
        }
        if !new && min_idle > 0 && now - pend.time < min_idle {
            continue;
        }
        let count = retry.unwrap_or(if justid { pend.count } else { once_more(pend.count) });
        g.assign(id, cons, time, count);
        pending_record(&mut recs, [key, gname, cons], id, time, count);
        if let Some(cc) = g.consumers.get_mut(cons) {
            cc.active = now;
        }
        out.push(if justid {
            Reply::Bulk(id.fmt())
        } else {
            entry(id, st.entries.get(&id).as_deref())
        });
    }
    drop(g);
    // (nothing claimed: when the consumer was last seen is no change of the key)
    if !recs.is_empty() {
        c.touch(key);
    }
    if created {
        c.notify(note::STREAM, "xgroup-createconsumer", key);
    }
    c.custom_journal = true;
    c.fx.journal.extend(recs);
    Reply::Array(out)
}

pub fn xautoclaim(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (key, gname, cons) = (&a[1], &a[2], &a[3]);
    let min_idle = match int(&a[4]) {
        Ok(n) => n.max(0),
        Err(_) => return Reply::err("ERR Invalid min-idle-time argument for XAUTOCLAIM"),
    };
    let start = match range_bound(&a[5], true) {
        Ok(s) => s,
        Err(e) => return e,
    };
    let (mut n, mut justid) = (100usize, false);
    let mut i = 6;
    while i < a.len() {
        if eq(&a[i], "count") && i + 1 < a.len() {
            n = match int(&a[i + 1]) {
                Ok(v) if (1..=i64::MAX / 10).contains(&v) => v as usize,
                _ => return Reply::err("ERR COUNT must be > 0"),
            };
            i += 2;
        } else if eq(&a[i], "justid") {
            justid = true;
            i += 1;
        } else {
            return syntax();
        }
    }
    let now = c.now;
    match c.stream_of(key) {
        Ok(Some(st)) if st.groups.contains_key(gname) => {}
        Ok(_) => return nogroup(key, gname, ""),
        Err(e) => return e,
    }
    // (all of it is found, and its records are made, before anything changes)
    let Some(crate::types::Value::Stream(st)) = c.peek(key).map(|e| &*e.val) else {
        return nogroup(key, gname, "");
    };
    let Some(g) = st.groups.get(gname) else {
        return nogroup(key, gname, "");
    };
    let mut recs = Vec::new();
    let created = !g.consumers.contains_key(cons);
    if created {
        recs.push(vec![
            b"XGROUP".to_vec(),
            b"CREATECONSUMER".to_vec(),
            key.clone(),
            gname.clone(),
            cons.clone(),
        ]);
    }
    // as Redis: `n` bounds the reply, deleted entries included; at most 10 PEL entries are looked at per one
    let mut attempts = n.saturating_mul(10);
    let mut budget = n;
    let (mut out, mut deleted) = (Vec::new(), Vec::new());
    // the count of each that is claimed; none: it is gone from the stream
    let mut found: Vec<(Sid, Option<u64>)> = Vec::new();
    let mut room = super::Room::new();
    let mut left = None;
    let mut it = g.pel.range(start..).peekable();
    while attempts > 0 && budget > 0 {
        let Some((&id, p)) = it.next() else { break };
        attempts -= 1;
        if !st.entries.contains_key(&id) {
            recs.push(vec![b"XACK".to_vec(), key.clone(), gname.clone(), id.fmt()]);
            deleted.push(Reply::Bulk(id.fmt()));
            found.push((id, None));
            budget -= 1;
            continue;
        }
        if min_idle > 0 && now - p.time < min_idle {
            continue;
        }
        let claimed = if justid {
            Reply::Bulk(id.fmt())
        } else {
            // (only what is claimed is read: it may be large, and in a file)
            let f = st.entries.get(&id);
            // (as many as fit; the next call goes on from there)
            let size = f.as_ref().map_or(0, |f| entry_mem(id, f));
            if room.take(size).is_err() {
                if !out.is_empty() {
                    left = Some(id);
                    break;
                }
                room.spend();
            }
            entry(id, f.as_deref())
        };
        let count = if justid { p.count } else { once_more(p.count) };
        pending_record(&mut recs, [key, gname, cons], id, now, count);
        found.push((id, Some(count)));
        out.push(claimed);
        budget -= 1;
    }
    let next = left.or(it.peek().map(|(i, _)| **i)).unwrap_or(Sid::MIN);
    drop(it);
    crate::refuse::records(&recs);
    crate::refuse::room(found.len() * PENDING);
    c.fx.journal.reserve(recs.len());
    // (nothing claimed: when the consumer was last seen is no change of the key)
    let v = match recs.is_empty() {
        true => c.quiet_mut(key),
        false => c.get_mut(key),
    };
    let Some(crate::types::Value::Stream(st)) = v else {
        return nogroup(key, gname, "");
    };
    let Some(mut g) = st.groups.get_mut(gname) else {
        return nogroup(key, gname, "");
    };
    g.consumer(cons, now);
    for (id, count) in found {
        let Some(count) = count else {
            g.ack(id);
            continue;
        };
        g.assign(id, cons, now, count);
        if let Some(cc) = g.consumers.get_mut(cons) {
            cc.active = now;
        }
    }
    drop(g);
    if created {
        c.notify(note::STREAM, "xgroup-createconsumer", key);
    }
    c.custom_journal = true;
    c.fx.journal.extend(recs);
    Reply::Array(vec![Reply::Bulk(next.fmt()), Reply::Array(out), Reply::Array(deleted)])
}

pub fn xinfo(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let sub = String::from_utf8_lossy(&a[1]).to_ascii_lowercase();
    if sub == "help" && a.len() != 2 {
        return Reply::err("ERR wrong number of arguments for 'xinfo|help' command");
    }
    if sub == "help" {
        return Reply::Array(
            [
                "XINFO <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "CONSUMERS <key> <groupname>",
                "    Show consumers of <groupname>.",
                "GROUPS <key>",
                "    Show the stream consumer groups.",
                "STREAM <key> [FULL [COUNT <count>]",
                "    Show information about the stream.",
                "HELP",
                "    Print this help.",
            ]
            .iter()
            .map(|s| Reply::Simple(s.to_string()))
            .collect(),
        );
    }
    if !matches!(sub.as_str(), "stream" | "groups" | "consumers") {
        return Reply::err(format!(
            "ERR unknown subcommand '{}'. Try XINFO HELP.",
            String::from_utf8_lossy(&a[1])
        ));
    }
    if a.len() < 3 || (sub == "consumers" && a.len() != 4) || (sub == "groups" && a.len() != 3) {
        return wrong_args(&format!("xinfo|{sub}"));
    }
    let now = c.now;
    let st = match c.stream_of(&a[2]) {
        Ok(Some(st)) => st,
        Ok(None) => return Reply::err("ERR no such key"),
        Err(e) => return e,
    };
    let s = |x: &str| Reply::str(x);
    // XINFO STREAM key FULL [COUNT n]
    let mut full = None;
    if sub == "stream" && a.len() > 3 {
        let syntax_err = || {
            Reply::err(format!(
                "ERR unknown subcommand or wrong number of arguments for '{}'. Try XINFO HELP.",
                String::from_utf8_lossy(&a[1])
            ))
        };
        if (a.len() != 4 && a.len() != 6) || !eq(&a[3], "full") || (a.len() == 6 && !eq(&a[4], "count")) {
            return syntax_err();
        }
        let mut n = 10i64;
        if a.len() == 6 {
            n = match int(&a[5]) {
                Ok(v) if v < 0 => 10,
                Ok(v) => v,
                Err(e) => return e,
            };
        }
        full = Some(n as usize);
    }
    match sub.as_str() {
        "stream" if full.is_some() => {
            let n = full.unwrap_or(10);
            // (the names of the consumers again for each pending entry, and the entries)
            let mut room = super::Room::new();
            let lim0 = |len: usize| if n == 0 { len } else { n.min(len) };
            // (the parts of the reply that are there for each group, and for each of its consumers)
            const EACH: usize = 14 * std::mem::size_of::<Reply>() + 256;
            for (name, g) in st.groups.iter() {
                if let Err(e) = room.take(EACH + name.len()) {
                    return e;
                }
                for (name, cc) in g.consumers.iter() {
                    if let Err(e) = room.take(EACH + name.len() + 200 * lim0(cc.pel.len())) {
                        return e;
                    }
                }
                for p in g.pel.values().take(lim0(g.pel.len())) {
                    if let Err(e) = room.take(320 + p.consumer.len()) {
                        return e;
                    }
                }
            }
            for (_, f) in st.entries.range(..).take(lim0(st.entries.len())) {
                if let Err(e) = room.take(128 + f.len() + 48 * crate::stream::items(&f).count()) {
                    return e;
                }
            }
            let lim = |len: usize| if n == 0 { len } else { n.min(len) };
            let nodes = st.nodes.len() as i64;
            let mut names: Vec<&Bytes> = st.groups.keys().collect();
            names.sort();
            let groups = names
                .into_iter()
                .map(|gn| {
                    let g = &st.groups[gn];
                    let pend = g
                        .pel
                        .iter()
                        .take(lim(g.pel.len()))
                        .map(|(id, p)| {
                            Reply::Array(vec![
                                Reply::Bulk(id.fmt()),
                                Reply::Bulk(p.consumer.to_vec()),
                                Reply::Int(p.time),
                                Reply::Int(p.count as i64),
                            ])
                        })
                        .collect();
                    let mut cn: Vec<&Bytes> = g.consumers.keys().collect();
                    cn.sort();
                    let consumers = cn
                        .into_iter()
                        .map(|name| {
                            let cc = &g.consumers[name];
                            let cp = cc
                                .pel
                                .iter()
                                .take(lim(cc.pel.len()))
                                .map(|id| {
                                    let p = g.pel.get(id);
                                    Reply::Array(vec![
                                        Reply::Bulk(id.fmt()),
                                        Reply::Int(p.map_or(0, |p| p.time)),
                                        Reply::Int(p.map_or(0, |p| p.count as i64)),
                                    ])
                                })
                                .collect();
                            Reply::Map(vec![
                                (s("name"), Reply::Bulk(name.clone())),
                                (s("seen-time"), Reply::Int(cc.seen)),
                                (s("active-time"), Reply::Int(cc.active)),
                                (s("pel-count"), Reply::Int(cc.pel.len() as i64)),
                                (s("pending"), Reply::Array(cp)),
                            ])
                        })
                        .collect();
                    Reply::Map(vec![
                        (s("name"), Reply::Bulk(gn.clone())),
                        (s("last-delivered-id"), Reply::Bulk(g.last.fmt())),
                        (
                            s("entries-read"),
                            if g.read == INVALID {
                                Reply::Nil
                            } else {
                                Reply::Int(g.read)
                            },
                        ),
                        (s("lag"), st.lag(g).map(Reply::Int).unwrap_or(Reply::Nil)),
                        (s("pel-count"), Reply::Int(g.pel.len() as i64)),
                        (s("pending"), Reply::Array(pend)),
                        (s("consumers"), Reply::Array(consumers)),
                    ])
                })
                .collect();
            let entries = st
                .entries
                .range(..)
                .take(lim(st.entries.len()))
                .map(|(i, f)| entry(i, Some(&f)))
                .collect();
            Reply::Map(vec![
                (s("length"), Reply::Int(st.len() as i64)),
                (s("radix-tree-keys"), Reply::Int(nodes)),
                (s("radix-tree-nodes"), Reply::Int(nodes + 1)),
                (s("last-generated-id"), Reply::Bulk(st.last.fmt())),
                (s("max-deleted-entry-id"), Reply::Bulk(st.max_deleted.fmt())),
                (s("entries-added"), Reply::Int(st.added as i64)),
                (s("recorded-first-entry-id"), Reply::Bulk(st.first().fmt())),
                (s("entries"), Reply::Array(entries)),
                (s("groups"), Reply::Array(groups)),
            ])
        }
        "stream" => {
            let first = st
                .entries
                .range(..)
                .next()
                .map(|(i, f)| entry(i, Some(&f)))
                .unwrap_or(Reply::Nil);
            let last = st
                .entries
                .range(..)
                .next_back()
                .map(|(i, f)| entry(i, Some(&f)))
                .unwrap_or(Reply::Nil);
            let nodes = st.nodes.len() as i64;
            Reply::Map(vec![
                (s("length"), Reply::Int(st.len() as i64)),
                (s("radix-tree-keys"), Reply::Int(nodes)),
                (s("radix-tree-nodes"), Reply::Int(nodes + 1)),
                (s("last-generated-id"), Reply::Bulk(st.last.fmt())),
                (s("max-deleted-entry-id"), Reply::Bulk(st.max_deleted.fmt())),
                (s("entries-added"), Reply::Int(st.added as i64)),
                (s("recorded-first-entry-id"), Reply::Bulk(st.first().fmt())),
                (s("groups"), Reply::Int(st.groups.len() as i64)),
                (s("first-entry"), first),
                (s("last-entry"), last),
            ])
        }
        // (by name: Redis keeps groups and consumers in a radix tree)
        "groups" => {
            let mut room = super::Room::new();
            super::array(sorted(st.groups.iter()).into_iter().map(|(n, g)| {
                room.fit(Reply::Map(vec![
                    (s("name"), Reply::Bulk(n.clone())),
                    (s("consumers"), Reply::Int(g.consumers.len() as i64)),
                    (s("pending"), Reply::Int(g.pel.len() as i64)),
                    (s("last-delivered-id"), Reply::Bulk(g.last.fmt())),
                    (
                        s("entries-read"),
                        if g.read == INVALID {
                            Reply::Nil
                        } else {
                            Reply::Int(g.read)
                        },
                    ),
                    (s("lag"), st.lag(g).map(Reply::Int).unwrap_or(Reply::Nil)),
                ]))
            }))
        }
        _ => {
            let Some(g) = st.groups.get(&a[3]) else {
                return no_group(&a[2], &a[3]);
            };
            let mut room = super::Room::new();
            super::array(sorted(g.consumers.iter()).into_iter().map(|(n, cc)| {
                room.fit(Reply::Map(vec![
                    (s("name"), Reply::Bulk(n.clone())),
                    (s("pending"), Reply::Int(cc.pel.len() as i64)),
                    (s("idle"), Reply::Int((now - cc.seen).max(0))),
                    (
                        s("inactive"),
                        Reply::Int(if cc.active < 0 { -1 } else { (now - cc.active).max(0) }),
                    ),
                ]))
            }))
        }
    }
}

pub fn xsetid(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let Some(id) = Sid::parse(&a[2], 0) else {
        return bad_id();
    };
    let (mut added, mut maxdel) = (None, None);
    // (what an earlier version took it has written down)
    let old = c.loading || c.fed || c.restores;
    let mut i = 3;
    while i < a.len() {
        if eq(&a[i], "entriesadded") && i + 1 < a.len() {
            match counter(c, &a[i + 1]) {
                Ok(n) if n >= 0 => added = Some(n as u64),
                Ok(_) => return Reply::err("ERR entries_added must be positive"),
                Err(e) => return e,
            }
            i += 2;
        } else if eq(&a[i], "maxdeletedid") && i + 1 < a.len() {
            match Sid::parse(&a[i + 1], 0) {
                // (none was deleted: as if it was not given)
                Some(s) => maxdel = Some(s).filter(|s| !s.is_zero() || old),
                None => return bad_id(),
            }
            i += 2;
        } else {
            return syntax();
        }
    }
    if maxdel.is_some_and(|m| id < m) {
        return Reply::err("ERR The ID specified in XSETID is smaller than the provided max_deleted_entry_id");
    }
    let st = match c.stream_of(&a[1]) {
        Ok(Some(st)) => st,
        Ok(None) => return Reply::err("ERR no such key"),
        Err(e) => return e,
    };
    if id < st.max_deleted && !(old && maxdel.is_some()) {
        return Reply::err("ERR The ID specified in XSETID is smaller than current max_deleted_entry_id");
    }
    if let Some(n) = added {
        if (st.len() as u64) > n {
            return Reply::err("ERR The entries_added specified in XSETID is smaller than the target stream length");
        }
    }
    if let Some(top) = st.entries.last_id() {
        if id < top {
            return Reply::err("ERR The ID specified in XSETID is smaller than the target stream top item");
        }
    }
    let Ok(Some(st)) = c.stream_mut(&a[1], false) else {
        return Reply::err("ERR no such key");
    };
    st.last = id;
    // (the nodes stay in the order of their last ids: the ids of deleted entries may come again)
    if let Some(n) = st.nodes.back_mut() {
        n.last = n.last.min(id);
    }
    if let Some(n) = added {
        st.added = n;
    }
    if let Some(m) = maxdel {
        st.max_deleted = m;
    }
    c.notify(note::STREAM, "xsetid", &a[1]);
    Reply::Ok
}

/// The count of the deliveries of an entry after one more.
fn once_more(n: u64) -> u64 {
    n.saturating_add(1).min(i64::MAX as u64)
}

/// A counter of a stream. Records of versions before 1.5.3 may have one that had gone over the end of an `i64`: refused,
/// everything after it would be missing.
fn counter(c: &Ctx, b: &[u8]) -> Result<i64, Reply> {
    let old = c.loading || c.fed || c.restores;
    match int(b) {
        // (from there it went on; the least one that means something is -1)
        Ok(n) if old && n < INVALID => Ok(i64::MAX),
        Err(_) if old && std::str::from_utf8(b).is_ok_and(|s| s.parse::<u64>().is_ok()) => Ok(i64::MAX),
        r => r,
    }
}

/// `RYNTAR.XPEL key group consumer id time count [id time count ...]`: pending entries, as the journal records
/// deliveries and claims.
pub fn xpel(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let mut all = Vec::new();
    for e in a[4..].chunks(3) {
        let [id, time, count] = e else { return syntax() };
        let (Some(id), Ok(time), Ok(count)) = (Sid::parse(id, 0), int(time), counter(c, count)) else {
            return syntax();
        };
        all.push((id, time, count));
    }
    let Ok(Some(st)) = c.stream_mut(&a[1], false) else {
        return Reply::Ok;
    };
    if let Some(mut g) = st.groups.get_mut(&a[2]) {
        for (id, time, count) in all {
            g.assign(id, &a[3], time, count.max(0) as u64);
            if let Some(cc) = g.consumers.get_mut(&a[3]) {
                cc.active = cc.active.max(time);
            }
        }
    }
    Reply::Ok
}

/// `RYNTAR.XNEW key`: an empty stream (a snapshot of one that has no entries).
pub fn xnew(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match c.stream_mut(&a[1], true) {
        Ok(_) => Reply::Ok,
        Err(e) => e,
    }
}

/// The entries of a map of groups or consumers by name, as Redis's radix tree lists them.
fn sorted<'a, V>(it: impl Iterator<Item = (&'a Bytes, &'a V)>) -> Vec<(&'a Bytes, &'a V)> {
    let mut v: Vec<_> = it.collect();
    v.sort_by(|a, b| a.0.cmp(b.0));
    v
}
