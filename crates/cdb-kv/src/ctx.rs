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
    pub index: String,
    pub key: Bytes,
    pub ver: u64,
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
    /// The database of the client (`SELECT`): the keys in `argv` are already its stored names.
    pub db: u32,
    pub fx: Effects,
    touched: Vec<Bytes>,
    touched_set: rustc_hash::FxHashSet<Bytes>,
    /// Bytes of [`Ctx::grow`] that are not counted as used yet.
    growing: usize,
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
            no_block: true,
            would_block: false,
            client: 0,
            v3: false,
            retry_as: None,
            custom_journal: false,
            script: false,
            db: 0,
            fx: Effects::default(),
            touched: Vec::new(),
            touched_set: Default::default(),
            growing: 0,
        }
    }

    /// Before a short command makes a value `bytes` longer: refuses it when they do not fit under `maxmemory`, with
    /// those of the commands that run beside it. (The memory in use is looked at before a command, and is what it
    /// was until the command ends.)
    pub fn grow(&mut self, bytes: usize) -> Result<(), crate::resp::Reply> {
        use std::sync::atomic::Ordering::Relaxed;
        const SMALL: usize = 1 << 20;
        let max = self.kv.maxmemory();
        if bytes < SMALL || max == 0 || self.loading || self.kv.repl.replica.load(Relaxed) {
            return Ok(());
        }
        let all = self.kv.growing.fetch_add(bytes, Relaxed) + bytes;
        self.growing += bytes;
        // (with a policy that evicts, the next command makes room)
        let used = match self.kv.policy() {
            crate::Policy::NoEviction => self.kv.used_memory(),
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
                let _firm = cdb_common::sync::Firm::new();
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
        if self.kv.ft_on.load(std::sync::atomic::Ordering::Acquire) {
            // (search indexes drop it at their next query)
            self.kv
                .ft
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .touched(&[key.to_vec()]);
        }
        self.notify(note::EXPIRED, "expired", key);
        self.hash_gone(key);
    }

    fn hash_gone(&mut self, key: &[u8]) {
        if let Some(ix) = self.kv.index_of(key) {
            self.fx.hashes.push(HashChange {
                index: ix,
                key: key.to_vec(),
                ver: self.kv.db.next_ver(),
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
        // (few keys as a rule; a set of them once there are more)
        const FEW: usize = 16;
        let new = if self.touched.len() < FEW {
            !self.touched.iter().any(|k| k == key)
        } else {
            if self.touched_set.is_empty() {
                self.touched_set = self.touched.iter().cloned().collect();
            }
            !self.touched_set.contains(key)
        };
        if new {
            if self.touched.len() >= FEW {
                self.touched_set.insert(key.to_vec());
            }
            self.touched.push(key.to_vec());
            if self.kv.blk.count.load(std::sync::atomic::Ordering::Relaxed) > 0 {
                self.fx.woken.push(key.to_vec());
            }
        }
    }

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
        let e = self.lk.shard(h).get_mut(h, key)?;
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
        let kv = self.kv;
        let hit = self.entry(key).map(|e| &*e.val);
        let st = &kv.stats;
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
        let h = self.kv.db.hash(key);
        if !self.live(h, key) {
            return None;
        }
        crate::refuse::commit();
        self.touch(key);
        let clock = self.clock();
        let lfu = self.kv.lfu();
        let e = self.lk.shard(h).get_mut(h, key)?;
        touch_access(e, clock, lfu);
        Some(e)
    }

    /// `get_mut` for what is no change of the key to anyone (when a consumer was last seen).
    pub fn quiet_mut(&mut self, key: &[u8]) -> Option<&mut Value> {
        let h = self.kv.db.hash(key);
        if !self.live(h, key) {
            return None;
        }
        crate::refuse::commit();
        self.lk.shard(h).get_mut(h, key).map(|e| Arc::make_mut(&mut e.val))
    }

    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut Value> {
        self.entry_mut(key).map(|e| Arc::make_mut(&mut e.val))
    }

    /// Puts `v` under `key` in place of what was there, with expiry `exp` (0: none).
    pub fn put(&mut self, key: &[u8], mut v: Value, exp: i64) {
        crate::refuse::commit();
        // (a new string has no room to spare: int or embstr, as in Redis; see Value::encoding)
        if let Value::Str(b) = &mut v {
            b.shrink_to_fit();
        }
        let h = self.kv.db.hash(key);
        let e = Entry::new(key.to_vec(), v, exp, self.kv.db.next_ver(), self.clock());
        self.lk.shard(h).insert(h, e);
        self.touch(key);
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
        self.lk.shard(h).insert(h, e);
        self.touch(key);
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
        sh.account(m, m, old, exp);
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
        if self.kv.ft_on.load(std::sync::atomic::Ordering::Acquire) && !touched.is_empty() {
            self.kv.ft.lock().unwrap_or_else(|p| p.into_inner()).touched(&touched);
        }
        if self.kv.ctl.tracks() {
            self.fx.modified.extend(touched.iter().cloned());
        }
        for key in touched {
            let h = self.kv.db.hash(&key);
            let ver = self.kv.db.next_ver();
            let sh = self.lk.shard(h);
            let Some(e) = sh.get_mut(h, &key) else { continue };
            if e.val.is_empty_aggregate() {
                sh.remove(h, &key);
                self.hash_gone(&key);
                self.notify(note::GENERIC, "del", &key);
                continue;
            }
            e.ver = ver;
            if let Value::List(l) = &*e.val {
                let quick = l.quick_after(false);
                if quick != l.quick {
                    if let Value::List(l) = Arc::make_mut(&mut e.val) {
                        l.quick = quick;
                    }
                }
            }
            let (old, exp) = (e.mem, e.exp);
            e.mem = key.len() + 96 + e.val.mem();
            let new = e.mem;
            let ix = match &*e.val {
                Value::Hash(_) => self.kv.index_of(&key),
                _ => None,
            };
            sh.account(old, new, exp, exp);
            if let Some(ix) = ix {
                self.fx.hashes.push(HashChange {
                    index: ix,
                    key: key.clone(),
                    ver,
                    gone: false,
                });
            }
        }
        self.lk.settle(&self.kv.db.used);
        self.grown();
    }

    /// The journal record of this command, written in place of the command itself.
    pub fn journal(&mut self, rec: Vec<Bytes>) {
        crate::refuse::commit();
        self.custom_journal = true;
        self.fx.journal.push(rec);
    }
}

fn touch_access(e: &mut Entry, clock: u32, lfu: bool) {
    if lfu {
        let min = clock / 60;
        let periods = min.saturating_sub(e.lru);
        e.freq = e.freq.saturating_sub(periods.min(255) as u8);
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
                match self.get_mut(key) {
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
