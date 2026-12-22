//! Slots moving from one shard to another (resharding). The cluster asks the primary of the shard that has a
//! range of slots to copy its keys to the primary of the shard that will have it (`RYNTAR.MIGRATE`); writes
//! to the range answer `TRYAGAIN` meanwhile, as Redis does while a slot moves, and Redis Cluster clients retry.
//! Once the cluster gave the range to the new shard, `RYNTAR.DROPSLOTS` deletes the keys here and ends the
//! block; `RYNTAR.UNBLOCK` ends it without deleting (a copy that failed). Only the cluster's own user may
//! call these.
use crate::resp::Reply;
use crate::types::Bytes;
use crate::Kv;
use std::sync::atomic::Ordering::AcqRel;
use std::sync::Arc;
use std::time::{Duration, Instant};

impl Kv {
    /// Whether a write to slot `s` must wait: the slot is being copied to another shard.
    pub fn slot_moving(&self, s: u16) -> bool {
        let m = self.moving.read().unwrap_or_else(|p| p.into_inner());
        !m.is_empty() && m.iter().any(|&(a, b)| a <= s && s <= b)
    }

    fn block(&self, from: u16, to: u16) {
        {
            let mut m = self.moving.write().unwrap_or_else(|p| p.into_inner());
            if !m.contains(&(from, to)) {
                m.push((from, to));
            }
        }
        self.copied(from, to, false);
        self.slots_gen.fetch_add(1, AcqRel);
        // (writes that were let in before run to their end here; those that still wait for a lock see that the
        // slots changed: `Opts::slots`)
        drop(self.db.lock_all());
    }

    fn copied(&self, from: u16, to: u16, done: bool) {
        let mut c = self.copied.lock().unwrap_or_else(|p| p.into_inner());
        c.retain(|x| x.0 != (from, to));
        if done {
            c.push(((from, to), Instant::now()));
        }
    }

    fn unblock(&self, from: u16, to: u16) {
        self.moving
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|&r| r != (from, to));
        self.copied(from, to, false);
        self.slots_gen.fetch_add(1, AcqRel);
    }

    fn mine(&self, from: u16) -> bool {
        self.cluster()
            .is_some_and(|v| v.owner(from).is_some_and(|o| o.nodes().any(|(n, _)| n.id == v.me)))
    }

    /// Ends moves that nobody ended: the leader of the masters that ran them is gone, or could not reach this node.
    /// Called now and then on the primary of a shard.
    pub fn settle_moves(self: &Arc<Self>) {
        let c = self.copied.lock().unwrap_or_else(|p| p.into_inner()).clone();
        for ((from, to), at) in c {
            if !self.mine(from) {
                if at.elapsed() > Duration::from_secs(10) {
                    delete(self, from, to);
                    self.unblock(from, to);
                }
            // (long after the leader may still give the slots away)
            } else if at.elapsed() > Duration::from_secs(120) {
                self.unblock(from, to);
            }
        }
    }

    /// A node that is no primary moves nothing.
    pub fn forget_moves(&self) {
        self.moving.write().unwrap_or_else(|p| p.into_inner()).clear();
        self.copied.lock().unwrap_or_else(|p| p.into_inner()).clear();
        self.slots_gen.fetch_add(1, AcqRel);
    }
}

fn num(b: &[u8]) -> Option<u16> {
    std::str::from_utf8(b).ok()?.parse().ok()
}

fn range(a: &[Bytes]) -> Option<(u16, u16)> {
    let (f, t) = (num(a.get(1)?)?, num(a.get(2)?)?);
    (f <= t && t < crate::cluster::SLOTS).then_some((f, t))
}

fn run(kv: &Arc<Kv>, argv: Vec<Bytes>) -> Reply {
    kv.run(&argv, &crate::Opts::default()).reply
}

/// `RYNTAR.MIGRATE <host:port> <from> <to>`: blocks writes to the slots and copies their keys, with their
/// time to live, to `host:port` (replacing keys there); the number of keys copied.
pub fn migrate(kv: &Arc<Kv>, a: &[Bytes]) -> Reply {
    let (Some(addr), Some((from, to))) = (
        a.get(1).map(|x| String::from_utf8_lossy(x).to_string()),
        a.get(1..).and_then(range),
    ) else {
        return Reply::err("ERR RYNTAR.MIGRATE <host:port> <from> <to>");
    };
    kv.block(from, to);
    let r = copy(kv, &addr, from, to);
    if r.is_err() {
        kv.unblock(from, to);
    } else {
        kv.copied(from, to, true);
    }
    r
}

fn copy(kv: &Arc<Kv>, addr: &str, from: u16, to: u16) -> Reply {
    let mut ups = crate::proxy::Upstreams::default();
    // (what an earlier copy that failed left there: keys deleted here since would come back)
    let clear = vec![
        b"RYNTAR.CLEARSLOTS".to_vec(),
        from.to_string().into_bytes(),
        to.to_string().into_bytes(),
    ];
    match ups.call(kv, addr, false, &[clear]) {
        Ok(r) if r[0].first() != Some(&b'-') => {}
        Ok(r) => return Reply::err(format!("ERR copy to {addr}: {}", String::from_utf8_lossy(&r[0]).trim())),
        Err(e) => return Reply::err(format!("ERR copy to {addr}: {e}")),
    }
    let mut n = 0i64;
    for chunk in kv.keys_in_slots(from, to).chunks(256) {
        let mut cmds = Vec::with_capacity(chunk.len());
        for k in chunk {
            let Reply::Bulk(payload) = run(kv, vec![b"DUMP".to_vec(), k.clone()]) else {
                // (gone meanwhile: expired)
                continue;
            };
            let ttl = match run(kv, vec![b"PTTL".to_vec(), k.clone()]) {
                Reply::Int(t) if t > 0 => t,
                Reply::Int(-2) => continue,
                _ => 0,
            };
            cmds.push(vec![
                b"RESTORE".to_vec(),
                k.clone(),
                ttl.to_string().into_bytes(),
                payload,
                b"REPLACE".to_vec(),
            ]);
        }
        if cmds.is_empty() {
            continue;
        }
        // (the shard that takes the keys does not own their slots yet)
        cmds.insert(0, vec![b"RYNTAR.IMPORTING".to_vec()]);
        match ups.call(kv, addr, false, &cmds) {
            Ok(rs) => {
                if let Some(e) = rs.iter().find(|r| r.first() == Some(&b'-')) {
                    return Reply::err(format!("ERR copy to {addr}: {}", String::from_utf8_lossy(e).trim()));
                }
                n += cmds.len() as i64 - 1;
            }
            Err(e) => return Reply::err(format!("ERR copy to {addr}: {e}")),
        }
    }
    Reply::Int(n)
}

fn delete(kv: &Arc<Kv>, from: u16, to: u16) -> i64 {
    let mut n = 0i64;
    for chunk in kv.keys_in_slots(from, to).chunks(512) {
        let mut argv = vec![b"DEL".to_vec()];
        argv.extend(chunk.iter().cloned());
        if let Reply::Int(d) = run(kv, argv) {
            n += d;
        }
    }
    n
}

/// `RYNTAR.CLEARSLOTS <from> <to>`: deletes the keys of slots that belong to another shard, before they are copied
/// here; the number deleted.
pub fn clear_slots(kv: &Arc<Kv>, a: &[Bytes]) -> Reply {
    let Some((from, to)) = range(a) else {
        return Reply::err("ERR RYNTAR.CLEARSLOTS <from> <to>");
    };
    let mine = |v: &crate::cluster::View| {
        (from..=to).any(|s| v.owner(s).is_some_and(|o| o.nodes().any(|(n, _)| n.id == v.me)))
    };
    if kv.cluster().is_none_or(|v| mine(&v)) {
        return Reply::err("ERR this node has the slots");
    }
    Reply::Int(delete(kv, from, to))
}

/// `RYNTAR.DROPSLOTS <from> <to>`: deletes the keys of the slots and ends their block; the number deleted.
pub fn drop_slots(kv: &Arc<Kv>, a: &[Bytes]) -> Reply {
    let Some((from, to)) = range(a) else {
        return Reply::err("ERR RYNTAR.DROPSLOTS <from> <to>");
    };
    // (writes stay blocked until this node knows the new owner: before, it would take them for keys it drops)
    let t0 = Instant::now();
    while kv.cluster().is_some() && kv.mine(from) {
        if t0.elapsed() > Duration::from_secs(30) {
            return Reply::err("ERR this node still has the slots: try again");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    if kv.repl.replica.load(std::sync::atomic::Ordering::Relaxed) {
        return Reply::err("READONLY this node is no longer the primary of the shard");
    }
    let n = delete(kv, from, to);
    kv.unblock(from, to);
    Reply::Int(n)
}

/// `RYNTAR.UNBLOCK <from> <to>`.
pub fn unblock(kv: &Arc<Kv>, a: &[Bytes]) -> Reply {
    let Some((from, to)) = range(a) else {
        return Reply::err("ERR RYNTAR.UNBLOCK <from> <to>");
    };
    kv.unblock(from, to);
    Reply::Ok
}
