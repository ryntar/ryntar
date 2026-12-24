//! Commands over the whole keyspace; they hold every shard.
use super::{cursor, eq, scan_opts, syntax};
use crate::ctx::Ctx;
use crate::db::{Db, SHARDS, SHARD_BITS};
use crate::dbs;
use crate::glob;
use crate::resp::Reply;
use crate::types::Bytes;
use std::sync::atomic::Ordering;

pub fn keys(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let now = c.now;
    let db = c.db;
    let all = a[1] == b"*";
    let mut out = Vec::new();
    for g in c.lk.shards() {
        for e in g.all() {
            if e.expired(now) || !dbs::is_of(db, &e.key) {
                continue;
            }
            let k = dbs::user(&e.key);
            if all || glob::matches(&a[1], k) {
                out.push(Reply::Bulk(k.to_vec()));
            }
        }
    }
    Reply::Array(out)
}

pub fn scan(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let cur = match cursor(&a[1]) {
        Ok(x) => x,
        Err(e) => return e,
    };
    let o = match scan_opts(&a[2..], true) {
        Ok(o) => o,
        Err(e) => return e,
    };
    let now = c.now;
    let db = c.db;
    let mut out = Vec::new();
    let mut visited = 0usize;
    let mut next = 0u64;
    let first = Db::shard_of(cur);
    'shards: for (i, g) in c.lk.shards().enumerate() {
        if i < first {
            continue;
        }
        let from = if i == first {
            cur
        } else {
            (i as u64) << (64 - SHARD_BITS)
        };
        let mut last_h = None;
        for (h, e) in g.from(from) {
            // whole buckets: entries of one hash come in the same reply
            if visited >= o.count && last_h != Some(h) {
                next = h;
                break 'shards;
            }
            visited += 1;
            last_h = Some(h);
            if e.expired(now) || !dbs::is_of(db, &e.key) {
                continue;
            }
            let k = dbs::user(&e.key);
            if let Some(p) = &o.pattern {
                if !glob::matches(p, k) {
                    continue;
                }
            }
            if let Some(t) = &o.type_ {
                if e.val.type_name() != t {
                    continue;
                }
            }
            out.push(Reply::Bulk(k.to_vec()));
        }
        if i + 1 == SHARDS {
            next = 0;
        }
    }
    Reply::Array(vec![Reply::Bulk(next.to_string().into_bytes()), Reply::Array(out)])
}

pub fn dbsize(c: &mut Ctx, _a: &[Bytes]) -> Reply {
    if dbs::used() {
        let (db, now) = (c.db, c.now);
        return Reply::Int(
            c.lk.shards()
                .map(|g| g.all().filter(|e| dbs::of(&e.key) == db && !e.expired(now)).count())
                .sum::<usize>() as i64,
        );
    }
    Reply::Int(c.lk.shards().map(|g| g.count).sum::<usize>() as i64)
}

pub fn randomkey(c: &mut Ctx, _a: &[Bytes]) -> Reply {
    let now = c.now;
    if dbs::used() {
        // (a random key of this database: one of them, picked from a list)
        let db = c.db;
        let ks: Vec<Bytes> =
            c.lk.shards()
                .flat_map(|g| {
                    g.all()
                        .filter(|e| dbs::of(&e.key) == db && !e.expired(now))
                        .map(|e| dbs::user(&e.key).to_vec())
                        .collect::<Vec<_>>()
                })
                .collect();
        if ks.is_empty() {
            return Reply::Nil;
        }
        return Reply::Bulk(ks[(crate::rand_u64() % ks.len() as u64) as usize].clone());
    }
    let total: usize = c.lk.shards().map(|g| g.count).sum();
    if total == 0 {
        return Reply::Nil;
    }
    for _ in 0..100 {
        let r = crate::rand_u64();
        let i = Db::shard_of(r);
        let g = c.lk.shards().nth(i);
        let Some(g) = g else { continue };
        if g.count == 0 {
            continue;
        }
        if let Some(e) = g.at_or_after(r) {
            if !e.expired(now) {
                return Reply::Bulk(e.key.clone());
            }
        }
    }
    Reply::Nil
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
    if let Some(index) = kv.index_of(&key) {
        hashes.push(crate::ctx::HashChange { index, key, gone: true });
        if now && hashes.len() >= 1000 {
            kv.tell_hashes(std::mem::take(hashes));
        }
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
        c.kv.db.epoch.fetch_add(1, Ordering::Relaxed);
        c.fx.wake = true;
        c.fx.flushed = true;
        crate::cmd::search::drop_all(c);
        return Reply::Ok;
    }
    c.fx.flushed = true;
    crate::cmd::search::drop_all(c);
    let any = c.kv.has_indices();
    for g in c.lk.shards() {
        if any {
            g.clear_into(|e| {
                if matches!(&*e.val, crate::types::Value::Hash(_)) {
                    gone(c.kv, &mut c.fx.hashes, e.key, c.alone);
                }
            });
        } else {
            g.clear();
        }
    }
    c.kv.db.epoch.fetch_add(1, Ordering::Relaxed);
    c.kv.db.used.store(0, Ordering::Relaxed);
    c.journal(vec![b"FLUSHALL".to_vec()]);
    c.fx.wake = true;
    Reply::Ok
}
