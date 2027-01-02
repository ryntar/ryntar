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
#[derive(Clone, Debug, PartialEq)]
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

/// The shards, where there are any, and the slots that move.
pub(crate) type Places = Option<(Arc<crate::cluster::View>, Vec<Move>)>;

/// How long the leader has to say itself that the keys of a move go.
const SETTLE: Duration = Duration::from_secs(if cfg!(test) { 0 } else { 10 });

impl Move {
    pub fn has(&self, s: u16) -> bool {
        self.from <= s && s <= self.to
    }

    fn is(&self, from: u16, to: u16, token: &[u8]) -> bool {
        (self.from, self.to) == (from, to) && self.token == token
    }
}

/// Slots that are copied here, and the copy that may do it: the last one that had them cleared (`RYNTAR.CLEARSLOTS`).
/// The former primary of a shard may be cut off from its cluster while it copies: what it sent before arrives when the
/// new primary has copied newer values, and would replace them.
#[derive(Debug)]
pub(crate) struct Import {
    from: u16,
    to: u16,
    id: Bytes,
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
            self.slots_gen.fetch_add(1, AcqRel);
        }
        // (writes that were let in before run to their end here; those that still wait for a lock see that the
        // slots changed: `Opts::slots`)
        drop(self.db.lock_all());
        true
    }

    fn unblock(&self, from: u16, to: u16, token: &[u8]) {
        let mut m = self.moves_mut();
        m.retain(|m| !m.is(from, to, token));
        self.slots_gen.fetch_add(1, AcqRel);
    }

    /// The shards and the moves as they are now, and the state of the slots ([`Kv::slots_gen`]) they are of: the moves
    /// change together with it.
    pub(crate) fn places(&self) -> (Places, u64) {
        let v = self.cluster();
        let m = self.moving.read().unwrap_or_else(|p| p.into_inner());
        let gen = self.slots_gen.load(std::sync::atomic::Ordering::Acquire);
        (v.map(|v| (v, m.clone())), gen)
    }

    /// Whether the copy of a move goes on.
    fn goes_on(&self, from: u16, to: u16, token: &[u8]) -> bool {
        // (another node may be the primary by now, with newer values)
        if self.no_writes().is_some() || self.repl.replica.load(Relaxed) {
            return false;
        }
        // (the slots may have gone already, with a leader that is no more: the values there are newer)
        if self.owner_of(from, to) == Owner::Other {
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
            // (only another shard that has them makes the keys here useless, and only while it does not send them back:
            // `import` ends the move)
            let useless = || self.moves().contains(&m) && self.owner_of(m.from, m.to) == Owner::Other;
            match self.owner_of(m.from, m.to) {
                Owner::Other if at.elapsed() > SETTLE => match delete(self, m.from, m.to, &useless) {
                    Ok(_) => self.unblock(m.from, m.to, &m.token),
                    // (tried again soon)
                    Err(e) => crate::rdb_log(&format!("kv: keys of slots that moved away are not deleted yet: {e:?}")),
                },
                // (long after the leader may still give the slots away)
                Owner::Me if at.elapsed() > Duration::from_secs(120) => self.unblock(m.from, m.to, &m.token),
                _ => {}
            }
        }
    }

    /// The copy `id` writes to the slots from now on, and none before it.
    fn import(&self, from: u16, to: u16, id: &[u8]) {
        {
            // (keys of these slots that went away and were not deleted here yet: this copy deletes them first, and what
            // comes with it is not to be taken for them. The rest of such a move is left to `settle_moves`)
            let mut moves = self.moves_mut();
            let (over, mut rest): (Vec<Move>, Vec<Move>) = moves.drain(..).partition(|m| m.from <= to && from <= m.to);
            for m in over.into_iter().filter(|m| matches!(m.state, State::Copied(_))) {
                let part = |from, to| Move { from, to, ..m.clone() };
                if m.from < from {
                    rest.push(part(m.from, from - 1));
                }
                if to < m.to {
                    rest.push(part(to + 1, m.to));
                }
            }
            *moves = rest;
            let mut all = self.imports.lock().unwrap_or_else(|p| p.into_inner());
            all.retain(|i| i.to < from || to < i.from);
            all.push(Import {
                from,
                to,
                id: id.to_vec(),
            });
            self.slots_gen.fetch_add(1, AcqRel);
        }
        // (as in `block`: writes of another copy that were let in before end here, the others see the change)
        drop(self.db.lock_all());
    }

    /// Why the copy `id` may not write to the slots, if so.
    pub(crate) fn not_imported(&self, id: &[u8], slots: &[u16]) -> Option<Reply> {
        let all = self.imports.lock().unwrap_or_else(|p| p.into_inner());
        let known = |s: &u16| all.iter().any(|i| i.from <= *s && *s <= i.to && i.id == id);
        if !slots.iter().all(known) {
            return Some(Reply::err(
                "ERR another copy of the slots has begun, or none is known here",
            ));
        }
        drop(all);
        let mine = |s: &u16| self.owner_of(*s, *s) == Owner::Me;
        slots
            .iter()
            .any(mine)
            .then(|| Reply::err("ERR this node has the slots"))
    }

    /// A node that is no primary moves nothing.
    pub fn forget_moves(&self) {
        let mut m = self.moves_mut();
        m.clear();
        self.imports.lock().unwrap_or_else(|p| p.into_inner()).clear();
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
    // (nobody makes this node talk to others than those)
    if !kv.cluster().is_some_and(|v| v.knows(&addr)) {
        return Reply::err(format!("ERR {addr} is not a node of the cluster"));
    }
    let token = token(a, 4);
    if !kv.block(from, to, token) {
        return Reply::err("ERR some of the slots are being moved already");
    }
    let r = copy(kv, &addr, (from, to), token).map_or_else(|e| e, Reply::Int);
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

fn copy(kv: &Arc<Kv>, addr: &str, (from, to): (u16, u16), token: &[u8]) -> Result<i64, Reply> {
    let mut ups = crate::proxy::Upstreams::default();
    // (a leader may ask twice, and the primary may change between: each copy is told from the others)
    let id = [token, b"-", crate::repl::new_id().as_bytes()].concat();
    // (what an earlier copy that failed left there: keys deleted here since would come back)
    let clear = vec![
        b"RYNTAR.CLEARSLOTS".to_vec(),
        from.to_string().into_bytes(),
        to.to_string().into_bytes(),
        id.clone(),
    ];
    match ups.call(kv, addr, false, &[clear]) {
        Ok(r) if r[0].first() != Some(&b'-') => {}
        Ok(r) => {
            return Err(Reply::err(format!(
                "ERR copy to {addr}: {}",
                String::from_utf8_lossy(&r[0]).trim()
            )))
        }
        Err(e) => return Err(Reply::err(format!("ERR copy to {addr}: {e}"))),
    }
    // (the shard that takes the keys does not own their slots yet)
    let first = || vec![vec![b"RYNTAR.IMPORTING".to_vec(), id.clone()]];
    // (a new shard has none of the libraries, and scripts are called where the keys are. One that is there stays)
    for (_, code) in kv.meta_of(crate::script::LIB_PREFIX) {
        let load = vec![b"FUNCTION".to_vec(), b"LOAD".to_vec(), code.to_vec()];
        let failed = match ups.call(kv, addr, false, &[load]) {
            Ok(r) if r[0].first() != Some(&b'-') => continue,
            Ok(r) => String::from_utf8_lossy(&r[0]).trim().to_string(),
            Err(e) => e.to_string(),
        };
        if !failed.contains("already exists") {
            return Err(Reply::err(format!("ERR copy of a library to {addr}: {failed}")));
        }
    }
    let mut send = |cmds: &[Vec<Bytes>]| match ups.call(kv, addr, false, cmds) {
        Ok(rs) => match rs.iter().find(|r| r.first() == Some(&b'-')) {
            Some(e) => Err(Reply::err(format!(
                "ERR copy to {addr}: {}",
                String::from_utf8_lossy(e).trim()
            ))),
            None => Ok(()),
        },
        Err(e) => Err(Reply::err(format!("ERR copy to {addr}: {e}"))),
    };
    let mut n = 0i64;
    let (mut cmds, mut bytes) = (first(), 0);
    for part in 0..crate::db::SHARDS {
        for k in kv.keys_in_slots(part, from, to) {
            if cmds.len() == 1 && !kv.goes_on(from, to, token) {
                return Err(Reply::err("ERR the move was called off"));
            }
            // (a key that was not read for want of memory, say, is an error of the move: not copied, it would be deleted
            // here after it)
            let Some(e) = entry(kv, &k) else { continue };
            let exp = e.exp;
            let mut part = 0;
            crate::refuse::run(|| {
                crate::cmd::dump::payloads(&e, PART_BYTES, &mut |p, last| {
                    // (the value is whole before it may expire)
                    let ttl = if last && exp != 0 {
                        (exp - crate::now_ms()).max(1)
                    } else {
                        0
                    };
                    let how: &[u8] = if part == 0 {
                        b"REPLACE"
                    } else {
                        crate::cmd::dump::MORE.as_bytes()
                    };
                    part += 1;
                    bytes += p.len();
                    cmds.push(vec![
                        b"RESTORE".to_vec(),
                        k.clone(),
                        ttl.to_string().into_bytes(),
                        p,
                        how.to_vec(),
                    ]);
                    if !last {
                        send(&cmds)?;
                        (cmds, bytes) = (first(), 0);
                    }
                    Ok(())
                })
            })??;
            n += 1;
            // (what waits is in memory a second time)
            if cmds.len() > PART_KEYS || bytes >= PART_BYTES {
                send(&cmds)?;
                (cmds, bytes) = (first(), 0);
            }
        }
    }
    if cmds.len() > 1 {
        send(&cmds)?;
    }
    // (the keys are deleted here after this: by then they are on the disk there, and on the replicas)
    let settle = vec![b"RYNTAR.SETTLE".to_vec()];
    match ups.call(kv, addr, false, &[settle]) {
        // (a node of a version that does not know it)
        Ok(r) if r[0].first() != Some(&b'-') || r[0].starts_with(b"-ERR unknown command") => Ok(n),
        Ok(r) => Err(Reply::err(format!(
            "ERR copy to {addr}: {}",
            String::from_utf8_lossy(&r[0]).trim()
        ))),
        Err(e) => Err(Reply::err(format!("ERR copy to {addr}: {e}"))),
    }
}

/// `RYNTAR.SETTLE`: answers once all that was written here is on the disk and on every replica that follows.
pub fn settle(kv: &Arc<Kv>) -> Reply {
    if let Some(Err(e)) = kv.aof.as_ref().map(|a| a.flush(true)) {
        return Reply::err(format!("ERR the journal cannot be written: {e}"));
    }
    if let Some(e) = kv.no_role() {
        return e;
    }
    let took = kv
        .repl
        .wait_for_those(kv.repl.end(), usize::MAX, Duration::from_secs(30));
    if took == crate::repl::Took::Late {
        return Reply::err("ERR a replica does not keep up");
    }
    Reply::Ok
}

/// How much is sent to the other shard at once.
const PART_KEYS: usize = 256;
const PART_BYTES: usize = 4 << 20;

/// The value of a key as it is now, shared with it; None when it is gone meanwhile (expired).
fn entry(kv: &Arc<Kv>, k: &Bytes) -> Option<crate::db::Entry> {
    let now = crate::now_ms();
    // (only looked at: an expired one is deleted, and that written down, by who comes across it in a command)
    let mut lk = kv.db.lock(std::iter::once(k.as_slice()));
    let h = kv.db.hash(k);
    lk.shard(h).get(h, k).filter(|e| !e.expired(now)).cloned()
}

/// Deletes the keys of slots while they are `useless` here, which is looked at again before each step whenever the slots
/// changed: from then on newer ones may be under the same names.
fn delete(kv: &Arc<Kv>, from: u16, to: u16, useless: &dyn Fn() -> bool) -> Result<i64, Reply> {
    let mut n = 0i64;
    let mut del = |keys: &[Bytes]| {
        let mut argv = vec![b"DEL".to_vec()];
        argv.extend(keys.iter().cloned());
        loop {
            let o = crate::Opts {
                slots: Some(kv.slots_gen.load(std::sync::atomic::Ordering::Acquire)),
                leaves: true,
                ..Default::default()
            };
            if !useless() {
                return Err(Reply::err("ERR the slots changed meanwhile"));
            }
            match kv.run(&argv, &o).reply {
                Reply::Int(d) => {
                    n += d;
                    return Ok(());
                }
                Reply::Err(e) if e.starts_with("TRYAGAIN") => {}
                r => return Err(r),
            }
        }
    };
    for part in 0..crate::db::SHARDS {
        for chunk in kv.keys_in_slots(part, from, to).chunks(512) {
            // (one by one they need no room, however short memory is)
            if del(chunk).is_err() {
                chunk.iter().try_for_each(|k| del(std::slice::from_ref(k)))?;
            }
        }
    }
    Ok(n)
}

/// `RYNTAR.REINDEX <key> ...`: the indexes look at these keys again, as they are here. Another shard asks for it, which had
/// changes of them that its index did not have yet when their slots came here: a key that was deleted there was not copied,
/// and nothing here says that its document has to go.
pub fn reindex(kv: &Arc<Kv>, a: &[Bytes]) -> Reply {
    if let Some(e) = kv.no_role() {
        return e;
    }
    if !a[1..].iter().all(|k| kv.holds(k)) {
        return Reply::err("TRYAGAIN the keys are in another shard");
    }
    let of = |k: &Bytes| {
        let key = k.clone();
        let change = move |index| crate::HashChange {
            index,
            key: key.clone(),
            gone: true,
        };
        kv.indices_of(k).into_iter().map(change)
    };
    kv.tell_hashes(a[1..].iter().flat_map(of).collect());
    Reply::Int(a.len() as i64 - 1)
}

impl Kv {
    /// Tells the shards that have these keys now to look at them again (see [`reindex`]); those that were not told.
    pub fn pass_on(self: &Arc<Self>, changes: Vec<crate::HashChange>) -> Vec<crate::HashChange> {
        let mut by: rdb_common::btree::BTreeMap<String, Vec<crate::HashChange>> = Default::default();
        let mut left = Vec::new();
        let Some(v) = self.cluster() else { return changes };
        for c in changes {
            match v.route(&[crate::cluster::slot(&c.key)], true, false) {
                crate::cluster::Route::Moved(_, addr) => by.entry(addr).or_default().push(c),
                _ => left.push(c),
            }
        }
        let mut ups = crate::proxy::Upstreams::default();
        for (addr, mut of) in by {
            while !of.is_empty() {
                let rest = of.split_off(of.len().min(500));
                let mut argv = vec![b"RYNTAR.REINDEX".to_vec()];
                argv.extend(of.iter().map(|c| c.key.clone()));
                match ups.call(self, &addr, false, &[argv]) {
                    // (a node of a version that does not know it: its index keeps what it has)
                    Ok(r) if r[0].first() != Some(&b'-') || r[0].starts_with(b"-ERR unknown command") => {}
                    _ => left.append(&mut of),
                }
                of = rest;
            }
        }
        left
    }
}

/// `RYNTAR.CLEARSLOTS <from> <to> [id]`: deletes the keys of slots that belong to another shard, before they are copied
/// here by `id`; the number deleted.
pub fn clear_slots(kv: &Arc<Kv>, a: &[Bytes]) -> Reply {
    let Some((from, to)) = range(a) else {
        return Reply::err("ERR RYNTAR.CLEARSLOTS <from> <to> [id]");
    };
    // (a node that does not know its shard now may well have them)
    if kv.owner_of(from, to) != Owner::Other {
        return Reply::err("ERR this node has the slots");
    }
    kv.import_at.store(crate::now_ms(), Relaxed);
    let id = token(a, 3);
    kv.import(from, to, id);
    let useless = || {
        let all = kv.imports.lock().unwrap_or_else(|p| p.into_inner());
        let last = all.iter().any(|i| (i.from, i.to) == (from, to) && i.id == id);
        drop(all);
        last && kv.owner_of(from, to) == Owner::Other
    };
    delete(kv, from, to, &useless).map_or_else(|e| e, Reply::Int)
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
    let known = || {
        let moves = kv.moves();
        let quiet = || moves.is_empty() && crate::now_ms() - kv.import_at.load(Relaxed) > 600_000;
        moves.iter().any(|m| m.is(from, to, token)) || quiet()
    };
    if !known() {
        return Reply::err("ERR no such move");
    }
    let useless = || known() && (kv.cluster().is_none() || kv.owner_of(from, to) == Owner::Other);
    let n = match delete(kv, from, to, &useless) {
        Ok(n) => n,
        // (the slots stay blocked: `settle_moves` tries again)
        Err(e) => return e,
    };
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{Node, Shard, View};

    /// Keys that went away and come back are not taken for those the first move left.
    #[test]
    fn a_move_back_ends_the_one_before() {
        let s = crate::Server::start(crate::Config {
            addr: "127.0.0.1:0".into(),
            ..Default::default()
        })
        .unwrap();
        let kv = &s.kv;
        let node = |id: &str| Node {
            id: id.into(),
            host: "h".into(),
            port: 1,
            offset: 0,
        };
        let shard = |slots, id| Shard {
            slots: vec![slots],
            primary: Some(node(id)),
            replicas: vec![],
        };
        let view = |cut: u16| View {
            shards: vec![shard((0, cut), "a"), shard((cut + 1, 16383), "b")],
            me: "a".into(),
            epoch: 1,
            extra: vec![],
        };
        let v = |a: &[&str]| a.iter().map(|x| x.as_bytes().to_vec()).collect::<Vec<_>>();
        kv.set_cluster(Some(view(8191)));
        // ("bar" is in slot 5061)
        let set = |k: &str| kv.run(&v(&["SET", k, "1"]), &crate::Opts::default());
        set("bar");
        assert!(kv.block(4000, 8000, b"t"));
        kv.moves_mut()[0].state = State::Copied(Instant::now());
        kv.set_cluster(Some(view(3999)));
        assert!(matches!(
            clear_slots(kv, &v(&["RYNTAR.CLEARSLOTS", "5000", "6000", "id"])),
            Reply::Int(1)
        ));
        set("bar");
        // (what is left of the first move goes on, beside the slots that come back)
        let parts: Vec<_> = kv.moves().iter().map(|m| (m.from, m.to)).collect();
        assert_eq!(parts, [(4000, 4999), (6001, 8000)]);
        kv.settle_moves();
        assert!(kv.moves().is_empty());
        assert!(matches!(kv.call(v(&["GET", "bar"])), Reply::Bulk(_)));
        // a deletion that is under way ends when the slots change
        let r = delete(kv, 5000, 6000, &|| false);
        assert!(r.is_err());
        assert!(matches!(kv.call(v(&["GET", "bar"])), Reply::Bulk(_)));
        s.stop();
    }
}
