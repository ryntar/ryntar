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

pub fn flushdb(c: &mut Ctx, a: &[Bytes]) -> Reply {
    match a.len() {
        1 => {}
        2 if eq(&a[1], "async") || eq(&a[1], "sync") => {}
        _ => return syntax(),
    }
    // (it makes room: it is not refused for want of it)
    crate::refuse::commit();
    if dbs::used() && eq(&a[0], "flushdb") {
        // one database: its keys go one by one, journaled as DEL
        let db = c.db;
        let ks: Vec<Bytes> =
            c.lk.shards()
                .flat_map(|g| {
                    g.all()
                        .filter(|e| dbs::of(&e.key) == db)
                        .map(|e| e.key.clone())
                        .collect::<Vec<_>>()
                })
                .collect();
        for ch in ks.chunks(256) {
            for k in ch {
                c.del(k);
            }
            let mut rec = vec![b"DEL".to_vec()];
            rec.extend(ch.iter().cloned());
            c.journal(rec);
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
    let mut gone = Vec::new();
    let indexed = c.kv.has_indices();
    for g in c.lk.shards() {
        if indexed {
            gone.extend(g.all().map(|e| e.key.clone()));
        }
        g.clear();
    }
    for k in gone {
        if let Some(ix) = c.kv.index_of(&k) {
            c.fx.hashes.push(crate::ctx::HashChange {
                index: ix,
                key: k,
                ver: c.kv.db.next_ver(),
                gone: true,
            });
        }
    }
    c.kv.db.epoch.fetch_add(1, Ordering::Relaxed);
    c.kv.db.used.store(0, Ordering::Relaxed);
    c.journal(vec![b"FLUSHALL".to_vec()]);
    c.fx.wake = true;
    Reply::Ok
}
