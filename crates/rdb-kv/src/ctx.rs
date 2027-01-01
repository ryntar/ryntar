//! What a command works with: the keys of the shards it holds, and the effects it leaves for after the locks
//! (journal records are written while the locks are held, so that the journal has each key's changes in order).
use crate::db::{Entry, Locked};
use crate::resp::Reply;
use crate::stream::Stream;
use crate::types::{Bytes, Hash, Set, Value, ZSet};
use crate::Kv;
use std::sync::Arc;

/// Classes of keyspace notifications (`notify-keyspace-events`).
pub mod note {
    pub const KEYSPACE: u32 = 1;
    pub const KEYEVENT: u32 = 2;
    pub const GENERIC: u32 = 4;
    pub const STRING: u32 = 8;
    pub const LIST: u32 = 16;
    pub const SET: u32 = 32;
    pub const HASH: u32 = 64;
    pub const ZSET: u32 = 128;
    pub const EXPIRED: u32 = 256;
    pub const EVICTED: u32 = 512;
    pub const STREAM: u32 = 1024;
    pub const MISS: u32 = 2048;
    pub const NEW: u32 = 4096;
    pub const ALL: u32 = GENERIC | STRING | LIST | SET | HASH | ZSET | EXPIRED | EVICTED | STREAM;

    pub fn parse(s: &str) -> Option<u32> {
        let mut f = 0;
        for c in s.chars() {
            f |= match c {
                'A' => ALL,
                'g' => GENERIC,
                '$' => STRING,
                'l' => LIST,
                's' => SET,
                'h' => HASH,
                'z' => ZSET,
                'x' => EXPIRED,
                'e' => EVICTED,
                'K' => KEYSPACE,
                'E' => KEYEVENT,
                't' => STREAM,
                'm' => MISS,
                'n' => NEW,
                // (module events: none here)
                'd' => 0,
                _ => return None,
            };
        }
        Some(f)
    }

    pub fn format(f: u32) -> String {
        let mut s = String::new();
        if f & ALL == ALL {
            s.push('A');
        } else {
            for (b, c) in [
                (GENERIC, 'g'),
                (STRING, '$'),
                (LIST, 'l'),
                (SET, 's'),
                (HASH, 'h'),
                (ZSET, 'z'),
                (EXPIRED, 'x'),
                (EVICTED, 'e'),
                (STREAM, 't'),
            ] {
                if f & b != 0 {
                    s.push(c);
                }
            }
        }
        for (b, c) in [(KEYSPACE, 'K'), (KEYEVENT, 'E'), (MISS, 'm'), (NEW, 'n')] {
            if f & b != 0 {
                s.push(c);
            }
        }
        s
    }
}

pub const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

pub fn wrongtype() -> Reply {
    Reply::err(WRONGTYPE)
}

/// A hash under the prefix of a declared index changed: its document is made when it is indexed
/// ([`crate::Kv::hash_doc`]), so that a queue of changes holds keys only.
#[derive(Clone, Debug)]
pub struct HashChange {
    pub index: Arc<str>,
    pub key: Bytes,
    /// The key went.
    pub gone: bool,
}

#[derive(Default)]
pub struct Effects {
    /// Records for the journal, in order.
    pub journal: Vec<Vec<Bytes>>,
    /// Keyspace notifications: class, event, key.
    pub notes: Vec<(u32, &'static str, Bytes)>,
    pub hashes: Vec<HashChange>,
    /// Keys written while clients are blocked: those that wait for them try again.
    pub woken: Vec<Bytes>,
    /// Every blocked client tries again.
    pub wake: bool,
    /// Keys written or gone, for clients that track them (only while some client tracks).
    pub modified: Vec<Bytes>,
    /// Every key went (`FLUSHALL`, `FLUSHDB`, `SWAPDB`).
    pub flushed: bool,
    /// The client that ran the command.
    pub by: u64,
}

pub struct Ctx<'a> {
    pub kv: &'a Kv,
    pub lk: Locked<'a>,
    /// Milliseconds since the epoch, fixed for the command (as Redis fixes it per command).
    pub now: i64,
    /// Replaying the journal: nothing expires, nothing is journaled.
    pub loading: bool,
    /// The keys it removes are in another shard now, see [`crate::Opts::leaves`].
    pub leaves: bool,
    /// The keys of a snapshot are put in place of all others, see [`crate::Opts::over_limit`]: they may be of an older
    /// version.
    pub restores: bool,
    /// A record of the primary is applied, see `fed`.
    pub fed: bool,
    /// Inside `EXEC`, or not allowed to wait: blocking commands answer at once.
    pub no_block: bool,
    /// Set by a blocking command that found nothing and may wait.
    pub would_block: bool,
    /// The client running the command (fair order of blocked clients).
    pub client: u64,
    /// The client speaks RESP3 (a few replies have another shape there).
    pub v3: bool,
    /// The command, rewritten for its next try (`XREAD ... $` waits for what comes after the ids seen first).
    pub retry_as: Option<Vec<Bytes>>,
    /// The command wrote its own journal records: the command itself is not journaled.
    pub custom_journal: bool,
    /// Called from a Lua script (SORT orders what it would leave unordered, as Redis does there).
    pub script: bool,
    /// The keys it reads count as found or missing ones (`keyspace_hits`): not those a command looks at to change them, as in
    /// Redis.
    pub(crate) counts: bool,
    /// The script or the transaction has changed something: what the server is short of (memory under `maxmemory`, replicas)
    /// does not stop it in the middle any more, as in Redis.
    pub wrote: bool,
    /// Nothing else is in this transaction: a command that makes many records may write them as it makes them.
    pub alone: bool,
    /// The database of the client (`SELECT`): the keys in `argv` are already its stored names.
    pub db: u32,
    /// What came out of the checksum of a RESTORE, when it was made before the locks were taken.
    pub payload_whole: Option<bool>,
    pub fx: Effects,
    touched: Vec<Bytes>,
    touched_set: rustc_hash::FxHashSet<Bytes>,
    /// Bytes of [`Ctx::grow`] that are not counted as used yet.
    growing: usize,
    /// The most items the command adds to a value.
    items: usize,
    /// bytes of the records of the script or transaction so far, which are journaled and sent to the replicas at its end
    owed: usize,
    /// Where the slots are for the scripts of a transaction, which has had its locks since; None: no transaction.
    pub(crate) places: Option<crate::migrate::Places>,
    /// What is left of the time to build search indexes with all keys locked.
    pub(crate) ft_left: std::time::Duration,
}

impl Drop for Ctx<'_> {
    fn drop(&mut self) {
        self.grown();
    }
}

impl<'a> Ctx<'a> {
    pub fn new(kv: &'a Kv, lk: Locked<'a>, now: i64) -> Ctx<'a> {
        Ctx {
            kv,
            lk,
            now,
            loading: false,
            fed: false,
            restores: false,
            no_block: true,
            would_block: false,
            client: 0,
            v3: false,
            retry_as: None,
            custom_journal: false,
            script: false,
            counts: true,
            wrote: false,
            alone: false,
            leaves: false,
            db: 0,
            payload_whole: None,
            places: None,
            fx: Effects::default(),
            touched: Vec::new(),
            touched_set: Default::default(),
            growing: 0,
            items: 0,
            owed: 0,
            ft_left: crate::cmd::search::QUERY_TIME,
        }
    }

    /// Counts the records from the `from`th on, those of the command that ran last.
    pub(crate) fn owe(&mut self, from: usize) {
        let new = self.fx.journal.get(from..).unwrap_or_default();
        self.owed += new.iter().flatten().map(|x| x.len() + 32).sum::<usize>();
    }

    /// Before `spec` runs with `argv`: room for what it copies of them.
    pub(crate) fn begin(&mut self, writes: bool, argv: &[Bytes]) {
        self.items = argv.len().saturating_sub(2);
        if writes {
            // (one copy of the records so far for the journal, one for the replicas, beside what this command takes)
            crate::refuse::room(self.owed.saturating_mul(2));
            let bytes = argv.iter().map(Vec::len).sum::<usize>();
            crate::refuse::copies(argv.len(), bytes);
            // (and for the search indexes)
            if self.kv.ft_on.load(std::sync::atomic::Ordering::Acquire) {
                crate::refuse::room(bytes.saturating_mul(2).saturating_add(argv.len() * 200));
            }
            // (its keys are kept for the clients that track, and are in two messages for them)
            if self.kv.ctl.tracks() {
                crate::refuse::room(bytes.saturating_mul(3));
            }
        }
    }

    /// Before a short command makes a value `bytes` longer: refuses it when they do not fit under `maxmemory`, with
    /// those of the commands that run beside it. (The memory in use is looked at before a command, and is what it
    /// was until the command ends.)
    pub fn grow(&mut self, bytes: usize) -> Result<(), crate::resp::Reply> {
        use std::sync::atomic::Ordering::Relaxed;
        const SMALL: usize = 1 << 20;
        if !self.loading {
            crate::refuse::room(bytes);
        }
        let max = self.kv.maxmemory();
        if bytes < SMALL || max == 0 || self.loading || self.wrote || self.kv.repl.replica.load(Relaxed) {
            return Ok(());
        }
        let all = self.kv.growing.fetch_add(bytes, Relaxed) + bytes;
        self.growing += bytes;
        // (with a policy that evicts, the next command makes room)
        let used = match self.kv.policy() {
            // (what searches built goes before a write is refused: with the next command)
            crate::Policy::NoEviction => self.kv.db.used.load(Relaxed),
            _ => 0,
        };
        if used + all > max {
            self.grown();
            return Err(crate::oom());
        }
        Ok(())
    }

    fn grown(&mut self) {
        let n = std::mem::take(&mut self.growing);
        if n > 0 {
            self.kv.growing.fetch_sub(n, std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn clock(&self) -> u32 {
        (self.now / 1000) as u32
    }

    /// Removes `key` if it expired; false when it is not there afterwards.
    fn live(&mut self, h: u64, key: &[u8]) -> bool {
        let now = self.now;
        let loading = self.loading;
        let sh = self.lk.shard(h);
        match sh.get(h, key) {
            None => false,
            // (a replica removes nothing itself: the primary may have given the key more time)
            Some(e)
                if !loading && e.expired(now) && self.kv.repl.replica.load(std::sync::atomic::Ordering::Relaxed) =>
            {
                false
            }
            Some(e) if !loading && e.expired(now) => {
                // (a command that only reads may still be ended after this)
                let _firm = rdb_common::sync::Firm::new();
                sh.remove(h, key);
                self.expired(key);
                false
            }
            Some(_) => true,
        }
    }

    /// Effects of a key removed by its expiry.
    pub fn expired(&mut self, key: &[u8]) {
        self.kv.stats.expired.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self.kv.ctl.tracks() {
            self.fx.modified.push(key.to_vec());
        }
        self.fx.journal.push(vec![b"DEL".to_vec(), key.to_vec()]);
        // (XREADGROUP waits for the stream to go, too)
        if self.kv.blk.count.load(std::sync::atomic::Ordering::Relaxed) > 0 {
            self.fx.woken.push(key.to_vec());
        }
        if self.kv.ft_on.load(std::sync::atomic::Ordering::Acquire) {
            // (search indexes drop it at their next query)
            let mut ft = self.kv.ft.lock().unwrap_or_else(|p| p.into_inner());
            ft.touched(self.kv, &[key.to_vec()], |_| false);
        }
        self.notify(note::EXPIRED, "expired", key);
        self.hash_gone(key);
    }

    fn hash_gone(&mut self, key: &[u8]) {
        if self.leaves {
            return;
        }
        for ix in self.kv.indices_of(key) {
            self.fx.hashes.push(HashChange {
                index: ix,
                key: key.to_vec(),
                gone: true,
            });
        }
    }

    pub fn notify(&mut self, class: u32, event: &'static str, key: &[u8]) {
        let f = self.kv.notify_flags();
        if !self.loading && f & class != 0 && f & (note::KEYSPACE | note::KEYEVENT) != 0 {
            self.fx.notes.push((class, event, key.to_vec()));
        }
    }

    /// Marks `key` modified: a new version, memory counted again, empty aggregates removed (in `finish`).
    pub fn touch(&mut self, key: &[u8]) {
        touch_key(self.kv, &mut self.touched, &mut self.touched_set, &mut self.fx, key);
    }

    /// The entry, to be changed: its value is this key's own, and has room for `more` items. What that takes can still
    /// be refused; from here on nothing is.
    fn change(&mut self, key: &[u8], more: usize, quiet: bool) -> Option<&mut Entry> {
        let h = self.kv.db.hash(key);
        if !self.live(h, key) {
            return None;
        }
        let clock = self.clock();
        let lfu = self.kv.lfu();
        let e = self.lk.shard(h).get_mut(h, key)?;
        // (a snapshot or a copy of the key has it too)
        if Arc::strong_count(&e.val) > 1 {
            let own = Value::clone(&e.val);
            e.val = Arc::new(own);
        }
        if more > 0 {
            Arc::make_mut(&mut e.val).reserve(more);
        }
        crate::refuse::commit();
        if !quiet {
            touch_key(self.kv, &mut self.touched, &mut self.touched_set, &mut self.fx, key);
            touch_access(e, clock, lfu);
        }
        Some(e)
    }

    /// Runs a step of a command that has changed something already, or takes care of what it had: the step may be refused
    /// until it changes something itself. What was accepted before is not refused.
    pub fn step<T>(&mut self, f: impl FnOnce(&mut Self) -> T) -> Result<T, Reply> {
        if self.loading {
            return Ok(f(self));
        }
        crate::refuse::run(|| f(self))
    }

    /// Before a command changes another key and then this one: what [`Ctx::change`] does to it before the change.
    pub fn prepare(&mut self, key: &[u8]) {
        let h = self.kv.db.hash(key);
        if !self.live(h, key) {
            return;
        }
        let more = self.items;
        let Some(e) = self.lk.shard(h).get_mut(h, key) else {
            return;
        };
        if Arc::strong_count(&e.val) > 1 {
            let own = Value::clone(&e.val);
            e.val = Arc::new(own);
        }
        Arc::make_mut(&mut e.val).reserve(more);
    }

    /// [`Ctx::prepare`] before these entries of a stream are changed: the parts of it that hold them may be shared, too.
    pub fn own_entries(&mut self, key: &[u8], ids: &[crate::stream::Sid]) {
        self.prepare(key);
        let h = self.kv.db.hash(key);
        if let Some(Value::Stream(s)) = self.lk.shard(h).get_mut(h, key).map(|e| Arc::make_mut(&mut e.val)) {
            s.entries.own(ids.iter());
        }
    }

    /// The string of `key`, made if there is none, with room for `len` bytes and one more.
    pub fn str_grow(&mut self, key: &[u8], len: usize) -> Result<&mut Bytes, Reply> {
        let had = match self.peek(key).map(|e| &*e.val) {
            None => None,
            Some(Value::Str(s)) => Some((s.len(), s.capacity())),
            Some(_) => return Err(wrongtype()),
        };
        let (old, room) = had.unwrap_or_default();
        // (a snapshot or a copy of the key has it too: the copy this one gets has no room to spare by itself. A snapshot
        // gets it only when somebody is about to change it, as here)
        let h = self.kv.db.hash(key);
        let shared = had.is_some()
            && self
                .lk
                .shard(h)
                .get_mut(h, key)
                .is_some_and(|e| Arc::strong_count(&e.val) > 1);
        let len = len.max(old);
        self.grow(len - old)?;
        // (that room is taken here, before the change)
        crate::refuse::taken(len - old);
        // (raw, as Redis leaves a string it changed in place, see Value::encoding: there is always a byte to spare)
        if had.is_none() {
            let s = Vec::with_capacity(len + 1);
            self.insert(key, Value::Str(s), 0);
        } else if room <= len || shared {
            // (twice as long, so that many short appends copy it a few times only; a long one by an eighth)
            let more = if old < 1 << 20 { old } else { old / 8 };
            let want = (len + 1).max(old + more);
            if let Some(e) = self.lk.shard(h).get_mut(h, key) {
                if let Some(Value::Str(s)) = Arc::get_mut(&mut e.val) {
                    s.reserve_exact(want - old);
                } else if let Value::Str(s) = &*e.val {
                    let mut own = Vec::with_capacity(want);
                    own.extend_from_slice(s);
                    e.val = Arc::new(Value::Str(own));
                }
            }
        }
        match self.get_mut(key) {
            Some(Value::Str(s)) => Ok(s),
            _ => Err(wrongtype()),
        }
    }
}

/// See [`Ctx::touch`].
fn touch_key(
    kv: &Kv,
    touched: &mut Vec<Bytes>,
    touched_set: &mut rustc_hash::FxHashSet<Bytes>,
    fx: &mut Effects,
    key: &[u8],
) {
    // (few keys as a rule; a set of them once there are more)
    const FEW: usize = 16;
    let new = if touched.len() < FEW {
        !touched.iter().any(|k| k == key)
    } else {
        if touched_set.is_empty() {
            *touched_set = touched.iter().cloned().collect();
        }
        !touched_set.contains(key)
    };
    if new {
        if touched.len() >= FEW {
            touched_set.insert(key.to_vec());
        }
        touched.push(key.to_vec());
        if kv.blk.count.load(std::sync::atomic::Ordering::Relaxed) > 0 {
            fx.woken.push(key.to_vec());
        }
    }
}

impl Ctx<'_> {
    pub fn dirty(&self) -> bool {
        !self.touched.is_empty()
    }

    pub fn entry(&mut self, key: &[u8]) -> Option<&Entry> {
        let h = self.kv.db.hash(key);
        if !self.live(h, key) {
            return None;
        }
        let clock = self.clock();
        let lfu = self.kv.lfu();
        let e = self.lk.shard(h).accessed(h, key)?;
        touch_access(e, clock, lfu);
        Some(e)
    }

    /// The entry without counting an access (`TTL`, `TYPE` count it in Redis too, but `OBJECT` does not).
    pub fn peek(&mut self, key: &[u8]) -> Option<&Entry> {
        let h = self.kv.db.hash(key);
        if !self.live(h, key) {
            return None;
        }
        self.lk.shard(h).get(h, key)
    }

    /// The version `WATCH` compares.
    pub fn watched(&mut self, key: &[u8]) -> u64 {
        let h = self.kv.db.hash(key);
        let now = self.now;
        self.lk.shard(h).watched(h, key, now)
    }

    pub fn exists(&mut self, key: &[u8]) -> bool {
        self.peek(key).is_some()
    }

    pub fn get(&mut self, key: &[u8]) -> Option<&Value> {
        let (kv, counts) = (self.kv, self.counts);
        let hit = self.entry(key).map(|e| &*e.val);
        let st = &kv.stats;
        if !counts {
            return hit;
        }
        if hit.is_some() {
            st.hits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        } else {
            st.misses.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        hit
    }

    /// The value itself, not a copy: a command may go on with it while it changes other keys.
    pub fn shared(&mut self, key: &[u8]) -> Option<Arc<Value>> {
        self.get(key)?;
        self.peek(key).map(|e| e.val.clone())
    }

    /// The entry, to be modified (marks it touched).
    pub fn entry_mut(&mut self, key: &[u8]) -> Option<&mut Entry> {
        self.change(key, 0, false)
    }

    /// `get_mut` for what is no change of the key to anyone (when a consumer was last seen).
    pub fn quiet_mut(&mut self, key: &[u8]) -> Option<&mut Value> {
        self.change(key, 0, true).map(|e| Arc::make_mut(&mut e.val))
    }

    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut Value> {
        self.entry_mut(key).map(|e| Arc::make_mut(&mut e.val))
    }

    /// Puts `v` under `key` in place of what was there, with expiry `exp` (0: none).
    pub fn put(&mut self, key: &[u8], mut v: Value, exp: i64) {
        // (a new string has no room to spare: int or embstr, as in Redis; see Value::encoding)
        if let Value::Str(b) = &mut v {
            b.shrink_to_fit();
        }
        self.insert(key, v, exp);
    }

    fn insert(&mut self, key: &[u8], v: Value, exp: i64) {
        crate::refuse::commit();
        let h = self.kv.db.hash(key);
        let e = Entry::new(key.to_vec(), v, exp, self.kv.db.next_ver(), self.clock());
        self.replace(h, key, e);
    }

    /// The entry of the key from now on. A hash that gives its place to a value of another type leaves its index.
    fn replace(&mut self, h: u64, key: &[u8], mut e: Entry) {
        // (a new value is one use more of the key, not a new key)
        if self.kv.lfu() {
            if let Some(o) = self.peek(key) {
                (e.freq, e.lru) = (o.freq, o.lru);
            }
            touch_access(&mut e, (self.now / 1000) as u32, true);
        }
        let hash = matches!(&*e.val, Value::Hash(_));
        let old = self.lk.shard(h).insert(h, e);
        self.touch(key);
        if !hash && old.is_some_and(|o| matches!(&*o.val, Value::Hash(_))) {
            self.hash_gone(key);
        }
    }

    /// Replaces the value and keeps the expiry.
    pub fn put_keep_ttl(&mut self, key: &[u8], mut v: Value) {
        // (a new string has no room to spare: int or embstr, as in Redis; see Value::encoding)
        if let Value::Str(b) = &mut v {
            b.shrink_to_fit();
        }
        let exp = self.peek(key).map(|e| e.exp).unwrap_or(0);
        self.put(key, v, exp);
    }

    pub fn del(&mut self, key: &[u8]) -> bool {
        let h = self.kv.db.hash(key);
        if !self.live(h, key) {
            return false;
        }
        crate::refuse::commit();
        let gone = self.lk.shard(h).remove(h, key).is_some();
        if gone {
            self.touch(key);
            self.hash_gone(key);
        }
        gone
    }

    /// Takes the entry out (`RENAME`, `MOVE`-like commands).
    pub fn take(&mut self, key: &[u8]) -> Option<Entry> {
        let h = self.kv.db.hash(key);
        if !self.live(h, key) {
            return None;
        }
        crate::refuse::commit();
        let e = self.lk.shard(h).remove(h, key);
        if e.is_some() {
            self.touch(key);
            self.hash_gone(key);
        }
        e
    }

    /// Puts a whole entry back under `key` (a new version).
    pub fn put_entry(&mut self, key: &[u8], mut e: Entry) {
        crate::refuse::commit();
        let h = self.kv.db.hash(key);
        e.key = key.to_vec();
        e.ver = self.kv.db.next_ver();
        e.mem = key.len() + 96 + e.val.mem();
        self.replace(h, key, e);
    }

    /// Sets or clears the expiry of an existing key; false when the key is not there.
    pub fn set_exp(&mut self, key: &[u8], exp: i64) -> bool {
        let h = self.kv.db.hash(key);
        if !self.live(h, key) {
            return false;
        }
        crate::refuse::commit();
        let sh = self.lk.shard(h);
        let Some(e) = sh.get_mut(h, key) else { return false };
        let old = e.exp;
        e.exp = exp;
        let m = e.mem;
        sh.account(key, m, m, old, exp);
        self.touch(key);
        true
    }

    /// Keys this command (or transaction, or script) changed so far.
    pub fn pending(&self) -> &[Bytes] {
        &self.touched
    }

    /// Applies what the touched keys need: versions, memory, removal of empty aggregates, index updates.
    pub fn finish(&mut self) {
        let touched = std::mem::take(&mut self.touched);
        self.touched_set.clear();
        self.fx.by = self.client;
        if self.kv.ctl.tracks() {
            self.fx.modified.extend(touched.iter().cloned());
        }
        for key in &touched {
            let h = self.kv.db.hash(key);
            let ver = self.kv.db.next_ver();
            let sh = self.lk.shard(h);
            let Some(e) = sh.get_mut(h, key) else { continue };
            if e.val.is_empty_aggregate() {
                sh.remove(h, key);
                self.hash_gone(key);
                self.notify(note::GENERIC, "del", key);
                continue;
            }
            e.ver = ver;
            if let Value::List(l) = &*e.val {
                let quick = l.quick_after(false);
                // (one that is shared was not changed: only its settings were)
                if quick != l.quick && Arc::strong_count(&e.val) == 1 {
                    if let Value::List(l) = Arc::make_mut(&mut e.val) {
                        l.quick = quick;
                    }
                }
            }
            if e.val.roomy() {
                if let Some(v) = Arc::get_mut(&mut e.val) {
                    v.fit();
                }
            }
            let (old, exp) = (e.mem, e.exp);
            e.mem = key.len() + 96 + e.val.mem();
            let new = e.mem;
            let ix = match &*e.val {
                Value::Hash(_) => self.kv.indices_for(key),
                _ => Vec::new(),
            };
            sh.account(key, old, new, exp, exp);
            for ix in ix {
                self.fx.hashes.push(HashChange {
                    index: ix,
                    key: key.clone(),
                    gone: false,
                });
            }
        }
        if self.kv.ft_on.load(std::sync::atomic::Ordering::Acquire) && !touched.is_empty() {
            let (kv, lk) = (self.kv, &mut self.lk);
            let there = |k: &[u8]| {
                let h = kv.db.hash(k);
                lk.shard(h).get(h, k).is_some()
            };
            let mut ft = kv.ft.lock().unwrap_or_else(|p| p.into_inner());
            ft.touched(kv, &touched, there);
        }
        self.lk.settle(&self.kv.db.used);
        self.grown();
    }

    /// [`Ctx::journal`] for several records, made before anything is changed.
    pub fn journals(&mut self, recs: Vec<Vec<Bytes>>) {
        if self.loading {
            crate::refuse::commit();
            self.custom_journal = true;
            return;
        }
        crate::refuse::records(&recs);
        self.fx.journal.reserve(recs.len());
        crate::refuse::commit();
        self.custom_journal = true;
        self.fx.journal.extend(recs);
    }

    /// The journal record of this command, written in place of the command itself.
    pub fn journal(&mut self, rec: Vec<Bytes>) {
        if self.loading {
            crate::refuse::commit();
            self.custom_journal = true;
            return;
        }
        crate::refuse::records(std::slice::from_ref(&rec));
        crate::refuse::commit();
        self.custom_journal = true;
        self.fx.journal.push(rec);
    }
}

fn touch_access(e: &mut Entry, clock: u32, lfu: bool) {
    if lfu {
        let min = clock / 60;
        e.freq = e.freq_at(min);
        e.lru = min;
        if e.freq < 255 {
            let base = e.freq.saturating_sub(5) as f64;
            let p = 1.0 / (base * 10.0 + 1.0);
            if crate::rand_f64() < p {
                e.freq += 1;
            }
        }
    } else {
        e.lru = clock;
    }
}

/// Typed access: `Ok(None)` when the key is missing, `Err` (`WRONGTYPE`) when it holds another type.
macro_rules! typed {
    ($get:ident, $get_mut:ident, $variant:ident, $t:ty, $new:expr) => {
        impl<'a> Ctx<'a> {
            pub fn $get(&mut self, key: &[u8]) -> Result<Option<&$t>, Reply> {
                match self.get(key) {
                    None => Ok(None),
                    Some(Value::$variant(x)) => Ok(Some(x)),
                    Some(_) => Err(wrongtype()),
                }
            }
            /// With `create`, a missing key gets an empty value (removed again if it stays empty).
            pub fn $get_mut(&mut self, key: &[u8], create: bool) -> Result<Option<&mut $t>, Reply> {
                match self.peek(key).map(|e| matches!(&*e.val, Value::$variant(_))) {
                    Some(false) => return Err(wrongtype()),
                    None if !create => return Ok(None),
                    None => self.put(key, Value::$variant($new), 0),
                    Some(true) => {}
                }
                let more = if create { self.items } else { 0 };
                match self.change(key, more, false).map(|e| Arc::make_mut(&mut e.val)) {
                    Some(Value::$variant(x)) => Ok(Some(x)),
                    _ => Ok(None),
                }
            }
        }
    };
}

typed!(str_of, str_mut, Str, Bytes, Vec::new());
typed!(
    list_of,
    list_mut,
    List,
    crate::types::List,
    crate::types::List::default()
);
typed!(hash_of, hash_mut, Hash, Hash, Hash::new());
typed!(set_of, set_mut, Set, Set, Set::new());
typed!(zset_of, zset_mut, ZSet, ZSet, ZSet::default());
typed!(stream_of, stream_mut, Stream, Box<Stream>, Box::default());
