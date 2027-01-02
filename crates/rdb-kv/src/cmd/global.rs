//! Commands over the whole keyspace; they hold every shard, but for `SCAN`.
use super::{cursor, eq, scan_opts, syntax};
use crate::ctx::Ctx;
use crate::db::{Db, Shard, SHARDS, SHARD_BITS};
use crate::dbs;
use crate::glob;
use crate::resp::Reply;
use crate::types::Bytes;
use std::sync::atomic::Ordering;

pub fn keys(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let now = c.now;
    let db = c.db;
    let all = a[1] == b"*";
    let (mut out, mut work, mut room) = (Vec::new(), glob::Work::default(), super::Room::new());
    for g in c.lk.shards() {
        for e in g.all() {
            if e.expired(now) || !dbs::is_of(db, &e.key) {
                continue;
            }
            let k = dbs::user(&e.key);
            if all || work.matches(&a[1], k) {
                match room.copy(k) {
                    Ok(k) => out.push(k),
                    Err(e) => return e,
                }
            }
        }
    }
    match work.done() {
        Ok(()) => Reply::Array(out),
        Err(e) => e,
    }
}

/// `SCAN`: a shard at a time, as a step needs one or two of them. Where all are held already (a transaction, a script) they
/// are not taken again.
pub fn scan(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let cur = match cursor(&a[1]) {
        Ok(x) => x,
        Err(e) => return e,
    };
    let o = match scan_opts(&a[2..], "scan") {
        Ok(o) => o,
        Err(e) => return e,
    };
    let now = c.now;
    let db = c.db;
    let (mut out, mut work, mut room) = (Vec::new(), glob::Work::default(), super::Room::new());
    let mut visited = 0usize;
    let first = Db::shard_of(cur);
    // (where the next step goes on, once this one has enough)
    let mut step = |i: usize, g: &Shard| -> Result<Option<u64>, Reply> {
        let from = if i == first {
            cur
        } else {
            (i as u64) << (64 - SHARD_BITS)
        };
        let mut last_h = None;
        for (h, e) in g.from(from) {
            // whole buckets: entries of one hash come in the same reply
            if visited >= o.count && last_h != Some(h) {
                return Ok(Some(h));
            }
            visited += 1;
            last_h = Some(h);
            if e.expired(now) || !dbs::is_of(db, &e.key) {
                continue;
            }
            let k = dbs::user(&e.key);
            if let Some(p) = &o.pattern {
                if !work.matches(p, k) {
                    continue;
                }
            }
            if let Some(t) = &o.type_ {
                if !e.val.type_name().eq_ignore_ascii_case(t) {
                    continue;
                }
            }
            out.push(room.copy(k)?);
        }
        Ok(None)
    };
    let found = match c.lk.all() {
        true => (c.lk.shards().enumerate().skip(first)).find_map(|(i, g)| step(i, g).transpose()),
        false => (first..SHARDS).find_map(|i| step(i, &c.kv.db.shard(i)).transpose()),
    };
    let next = match found.transpose() {
        Ok(next) => next.unwrap_or(0),
        Err(e) => return e,
    };
    if let Err(e) = work.done() {
        return e;
    }
    Reply::Array(vec![Reply::Bulk(next.to_string().into_bytes()), Reply::Array(out)])
}

pub fn dbsize(c: &mut Ctx, _a: &[Bytes]) -> Reply {
    // (as the shards count them, expired ones that nothing looked at since included, as in Redis)
    let db = c.db;
    Reply::Int(c.lk.shards().map(|g| g.keys_of(db).0).sum::<usize>() as i64)
}

pub fn randomkey(c: &mut Ctx, _a: &[Bytes]) -> Reply {
    let (now, db, used) = (c.now, c.db, dbs::used());
    let there = |g: &crate::db::Shard| if used { g.keys_of(db).0 } else { g.count };
    let total: usize = c.lk.shards().map(|g| there(g)).sum();
    if total == 0 {
        return Reply::Nil;
    }
    let mine = |e: &&crate::db::Entry| !e.expired(now) && (!used || dbs::of(&e.key) == db);
    // (a shard as often as it has keys)
    for _ in 0..20 {
        let mut at = crate::rand_below(total);
        let g = c.lk.shards().find(|g| match at.checked_sub(there(g)) {
            Some(left) => {
                at = left;
                false
            }
            None => true,
        });
        let Some(g) = g else { break };
        // (those of the other databases, and the expired ones, are passed)
        if let Some(e) = g.from_random(crate::rand_u64()).take(1000).find(mine) {
            return Reply::bulk(dbs::user(&e.key));
        }
    }
    // (nearly all have expired)
    let e =
        c.lk.shards()
            .filter(|g| there(g) > 0)
            .find_map(|g| g.all().find(mine).map(|e| dbs::user(&e.key).to_vec()));
    Reply::opt(e)
}

/// The hash of this key leaves its index. What went made room for less than a copy of its key takes, where the keys are
/// long: so it is the key that was in the entry, or in its record.
///
/// `now`: nothing can undo it, and the indexes are told a part at a time: a list of all of them would be one more copy.
fn gone(kv: &crate::Kv, hashes: &mut Vec<crate::ctx::HashChange>, key: Bytes, now: bool) {
    // (a replica tells no index, see `tell_hashes`)
    if kv.repl.replica.load(std::sync::atomic::Ordering::Relaxed) {
        return;
    }
    let mut of = kv.indices_of(&key);
    let last = of.pop();
    let mut tell = |index, key| {
        hashes.push(crate::ctx::HashChange { index, key, gone: true });
        if now && hashes.len() >= 1000 {
            kv.tell_hashes(std::mem::take(hashes));
        }
    };
    for index in of {
        tell(index, key.clone());
    }
    if let Some(index) = last {
        tell(index, key);
    }
}

pub fn flushdb(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match a.len() {
        1 => {}
        2 if eq(&a[1], "async") || eq(&a[1], "sync") => {}
        _ => return syntax(),
    }
    let one = dbs::used() && eq(&a[0], "flushdb");
    if one && !c.alone {
        // (the records of all of it wait for the end of the transaction, and are copied for the journal and the replicas)
        let db = c.db;
        let of = |e: &&crate::db::Entry| dbs::of(&e.key) == db;
        let bytes = c.lk.shards().flat_map(|g| g.all().filter(of).map(|e| e.key.len() + 32));
        let bytes: usize = bytes.sum();
        crate::refuse::room(bytes.saturating_mul(4));
    }
    // (it makes room: it is not refused for want of it)
    crate::refuse::commit();
    if one {
        // one database: its keys go one by one, journaled as DEL
        let db = c.db;
        // (the records take the keys out of the entries that go: there is no copy of them beside the values)
        let mut rec = vec![b"DEL".to_vec()];
        // (what goes to the journal at once goes to its file and is not kept, see `Aof::append`)
        const PART: usize = 5 << 20;
        let (mut bytes, mut waits) = (0, 0);
        for g in c.lk.shards() {
            let hs: Vec<u64> = g
                .from(0)
                .filter(|(_, e)| dbs::of(&e.key) == db)
                .map(|(h, _)| h)
                .collect();
            for h in hs {
                while let Some(e) = g.remove_any(h, |k| dbs::of(k) == db) {
                    bytes += e.key.len();
                    waits += e.key.len() + 16;
                    rec.push(e.key);
                    if rec.len() > 256 || bytes > PART {
                        c.fx.journal.push(std::mem::replace(&mut rec, vec![b"DEL".to_vec()]));
                        bytes = 0;
                    }
                    if c.alone && waits > PART && bytes == 0 {
                        // (the last ones are written by whoever ran the command, and waited for)
                        c.kv.journal(&c.fx.journal);
                        for key in c.fx.journal.drain(..).flat_map(|rec| rec.into_iter().skip(1)) {
                            gone(c.kv, &mut c.fx.hashes, key, true);
                        }
                        waits = 0;
                    }
                }
            }
        }
        if rec.len() > 1 {
            c.fx.journal.push(rec);
        }
        if c.kv.has_indices() {
            for key in c.fx.journal.iter().flat_map(|rec| rec.iter().skip(1)) {
                gone(c.kv, &mut c.fx.hashes, key.clone(), c.alone);
            }
        }
        c.custom_journal = true;
        c.fx.wake = true;
        c.fx.flushed = true;
        // (the indexes are over the keys of database 0)
        if c.db == 0 {
            crate::cmd::search::drop_all(c);
        }
        return Reply::Ok;
    }
    c.fx.flushed = true;
    crate::cmd::search::drop_all(c);
    // (what there was is freed by one thread: the other clients wait for the locks meanwhile)
    const MUCH: usize = 10_000;
    if c.kv.has_indices() {
        let mut long = Vec::new();
        for g in c.lk.shards() {
            g.clear_into(|e| {
                if matches!(&*e.val, crate::types::Value::Hash(_)) {
                    gone(c.kv, &mut c.fx.hashes, e.key, c.alone);
                }
                if e.mem > super::keys::LONG {
                    long.push(e.val);
                }
            });
        }
        let much = !long.is_empty();
        crate::db::free(long, much);
    } else {
        let old: Vec<_> = c.lk.shards().map(|g| g.clear()).collect();
        let much = old.iter().map(|o| o.len()).sum::<usize>() > MUCH;
        crate::db::free(old, much);
    }
    c.kv.db.used.store(0, Ordering::Relaxed);
    c.journal(vec![b"FLUSHALL".to_vec()]);
    c.fx.wake = true;
    Reply::Ok
}
