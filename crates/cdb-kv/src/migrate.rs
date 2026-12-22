//! Slots moving from one shard to another (resharding). The cluster asks the primary of the shard that has a
//! range of slots to copy its keys to the primary of the shard that will have it (`RYNTAR.MIGRATE`); writes
//! to the range answer `TRYAGAIN` meanwhile, as Redis does while a slot moves, and Redis Cluster clients retry.
//! Once the cluster gave the range to the new shard, `RYNTAR.DROPSLOTS` deletes the keys here and ends the
//! block; `RYNTAR.UNBLOCK` ends it without deleting (a copy that failed). Only the cluster's own user may
//! call these.
use crate::resp::Reply;
use crate::types::Bytes;
use crate::Kv;
use std::sync::atomic::Ordering::{AcqRel, Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Slots on their way to another shard. Each move has a token of the leader that asked for it: a call of a former
/// leader that arrives late ends or drops nothing of a later move.
#[derive(Clone, Debug)]
pub struct Move {
    from: u16,
    to: u16,
    token: Bytes,
    state: State,
}

#[derive(Clone, Debug, PartialEq)]
enum State {
    Copying,
    /// It was called off: the copy stops when it sees this.
    Off,
    Copied(Instant),
}

impl Move {
    pub fn has(&self, s: u16) -> bool {
        self.from <= s && s <= self.to
    }

    fn is(&self, from: u16, to: u16, token: &[u8]) -> bool {
        (self.from, self.to) == (from, to) && self.token == token
    }
}

/// Who has slots, as this node sees it now.
#[derive(PartialEq)]
enum Owner {
    Me,
    Other,
    /// This node is in no shard of the view (the cluster took it for dead), or a slot has no owner.
    Unknown,
}

impl Kv {
    pub(crate) fn moves(&self) -> Vec<Move> {
        self.moving.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    fn moves_mut(&self) -> std::sync::RwLockWriteGuard<'_, Vec<Move>> {
        self.moving.write().unwrap_or_else(|p| p.into_inner())
    }

    /// Whether a write to slot `s` must wait: the slot is being copied to another shard.
    pub fn slot_moving(&self, s: u16) -> bool {
        let m = self.moving.read().unwrap_or_else(|p| p.into_inner());
        !m.is_empty() && m.iter().any(|m| m.has(s))
    }

    /// Only the leader of the masters moves slots, one range at a time: a move that is there is of a leader before it.
    /// The same slots are taken over once they are copied; a copy that still runs is called off, so that the next try
    /// gets in. False then, and when the other move has more slots than this one (their writes must go on waiting).
    fn block(&self, from: u16, to: u16, token: &[u8]) -> bool {
        // (keys that another shard has by now are deleted first: `settle_moves`)
        let gone = self.owner_of(from, to) == Owner::Other;
        {
            let mut m = self.moves_mut();
            let mut free = true;
            for m in m.iter_mut().filter(|m| m.from <= to && from <= m.to) {
                match m.state {
                    State::Copied(_) if !gone && from <= m.from && m.to <= to => {}
                    State::Copied(_) => free = false,
                    _ => (m.state, free) = (State::Off, false),
                }
            }
            if !free {
                return false;
            }
            m.retain(|m| m.to < from || to < m.from);
            m.push(Move {
                from,
                to,
                token: token.to_vec(),
                state: State::Copying,
            });
        }
        self.slots_gen.fetch_add(1, AcqRel);
        // (writes that were let in before run to their end here; those that still wait for a lock see that the
        // slots changed: `Opts::slots`)
        drop(self.db.lock_all());
        true
    }

    fn unblock(&self, from: u16, to: u16, token: &[u8]) {
        self.moves_mut().retain(|m| !m.is(from, to, token));
        self.slots_gen.fetch_add(1, AcqRel);
    }

    /// Whether the copy of a move goes on.
    fn goes_on(&self, from: u16, to: u16, token: &[u8]) -> bool {
        // (another node may be the primary by now, with newer values)
        if self.no_writes().is_some() || self.repl.replica.load(Relaxed) {
            return false;
        }
        self.moves()
            .iter()
            .any(|m| m.is(from, to, token) && m.state == State::Copying)
    }

    fn owner_of(&self, from: u16, to: u16) -> Owner {
        let Some(v) = self.cluster() else { return Owner::Unknown };
        let Some(mine) = v.mine() else { return Owner::Unknown };
        if (from..=to).any(|s| mine.owns(s)) {
            Owner::Me
        } else if (from..=to).all(|s| v.owner(s).is_some()) {
            Owner::Other
        } else {
            Owner::Unknown
        }
    }

    /// Ends moves that nobody ended: the leader of the masters that ran them is gone, or could not reach this node.
    /// Called now and then on the primary of a shard.
    pub fn settle_moves(self: &Arc<Self>) {
        for m in self.moves() {
            let State::Copied(at) = m.state else { continue };
            // (only another shard that has them makes the keys here useless)
            match self.owner_of(m.from, m.to) {
                Owner::Other if at.elapsed() > Duration::from_secs(10) => {
                    delete(self, m.from, m.to);
                    self.unblock(m.from, m.to, &m.token);
                }
                // (long after the leader may still give the slots away)
                Owner::Me if at.elapsed() > Duration::from_secs(120) => self.unblock(m.from, m.to, &m.token),
                _ => {}
            }
        }
    }

    /// A node that is no primary moves nothing.
    pub fn forget_moves(&self) {
        self.moves_mut().clear();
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

/// The token of a move (none: a leader of a version without them).
fn token(a: &[Bytes], at: usize) -> &[u8] {
    a.get(at).map_or(&[], |x| x.as_slice())
}

/// `RYNTAR.MIGRATE <host:port> <from> <to> [token]`: blocks writes to the slots and copies their keys, with their
/// time to live, to `host:port` (replacing keys there); the number of keys copied. Refused while some of the slots
/// are copied already.
pub fn migrate(kv: &Arc<Kv>, a: &[Bytes]) -> Reply {
    let (Some(addr), Some((from, to))) = (
        a.get(1).map(|x| String::from_utf8_lossy(x).to_string()),
        a.get(1..).and_then(range),
    ) else {
        return Reply::err("ERR RYNTAR.MIGRATE <host:port> <from> <to> [token]");
    };
    let token = token(a, 4);
    if !kv.block(from, to, token) {
        return Reply::err("ERR some of the slots are being moved already");
    }
    let r = copy(kv, &addr, (from, to), token);
    let mut done = false;
    if !r.is_err() {
        if let Some(m) = kv.moves_mut().iter_mut().find(|m| m.is(from, to, token)) {
            if m.state == State::Copying {
                m.state = State::Copied(Instant::now());
                done = true;
            }
        }
    }
    if done {
        return r;
    }
    kv.unblock(from, to, token);
    if r.is_err() {
        r
    } else {
        Reply::err("ERR the move was called off")
    }
}

fn copy(kv: &Arc<Kv>, addr: &str, (from, to): (u16, u16), token: &[u8]) -> Reply {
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
        if !kv.goes_on(from, to, token) {
            return Reply::err("ERR the move was called off");
        }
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
    // (a node that does not know its shard now may well have them)
    if kv.owner_of(from, to) != Owner::Other {
        return Reply::err("ERR this node has the slots");
    }
    kv.import_at.store(crate::now_ms(), Relaxed);
    Reply::Int(delete(kv, from, to))
}

/// `RYNTAR.DROPSLOTS <from> <to> [token]`: deletes the keys of the slots and ends their block; the number deleted.
pub fn drop_slots(kv: &Arc<Kv>, a: &[Bytes]) -> Reply {
    let Some((from, to)) = range(a) else {
        return Reply::err("ERR RYNTAR.DROPSLOTS <from> <to> [token]");
    };
    let token = token(a, 3);
    // (writes stay blocked until this node knows the new owner: before, it would take them for keys it drops)
    let t0 = Instant::now();
    while kv.cluster().is_some() && kv.owner_of(from, to) != Owner::Other {
        if t0.elapsed() > Duration::from_secs(30) {
            return Reply::err("ERR this node still has the slots: try again");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    if kv.repl.replica.load(Relaxed) {
        return Reply::err("READONLY this node is no longer the primary of the shard");
    }
    // (a node that restarted meanwhile knows no move, and drops what is left of it unless the slots come back)
    let known = kv.moves().iter().any(|m| m.is(from, to, token));
    let quiet = kv.moves().is_empty() && crate::now_ms() - kv.import_at.load(Relaxed) > 600_000;
    if !known && !quiet {
        return Reply::err("ERR no such move");
    }
    let n = delete(kv, from, to);
    kv.unblock(from, to, token);
    Reply::Int(n)
}

/// `RYNTAR.UNBLOCK <from> <to> [token]`: ends a move without deleting. One that copies still stops first.
pub fn unblock(kv: &Arc<Kv>, a: &[Bytes]) -> Reply {
    let Some((from, to)) = range(a) else {
        return Reply::err("ERR RYNTAR.UNBLOCK <from> <to> [token]");
    };
    let token = token(a, 3);
    if let Some(m) = kv.moves_mut().iter_mut().find(|m| m.is(from, to, token)) {
        if m.state == State::Copying {
            m.state = State::Off;
            return Reply::Ok;
        }
    }
    kv.unblock(from, to, token);
    Reply::Ok
}
