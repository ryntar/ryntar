//! Pub/Sub: channels and patterns, and the connections messages are written to.
use crate::glob;
use crate::resp::{self, Reply};
use crate::types::Bytes;
use std::collections::HashMap;
use std::io::Write;
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// The writing side of a client connection: replies and pushed messages go through it, one at a time.
pub struct Conn {
    pub id: u64,
    w: Mutex<Option<TcpStream>>,
    pub v3: AtomicBool,
    dead: AtomicBool,
}

impl Conn {
    pub fn new(id: u64, s: Option<TcpStream>) -> Conn {
        Conn {
            id,
            w: Mutex::new(s),
            v3: AtomicBool::new(false),
            dead: AtomicBool::new(false),
        }
    }

    pub fn v3(&self) -> bool {
        self.v3.load(Ordering::Relaxed)
    }

    pub fn is_dead(&self) -> bool {
        self.dead.load(Ordering::Relaxed)
    }

    /// Writes `b` whole; a client that does not read is disconnected (the socket has a write timeout).
    pub fn send(&self, b: &[u8]) -> bool {
        if self.is_dead() || b.is_empty() {
            return !self.is_dead();
        }
        let mut g = self.w.lock().unwrap_or_else(|p| p.into_inner());
        let Some(s) = g.as_mut() else { return true };
        if s.write_all(b).is_err() {
            self.kill_locked(s);
            return false;
        }
        true
    }

    fn kill_locked(&self, s: &TcpStream) {
        self.dead.store(true, Ordering::Relaxed);
        let _ = s.shutdown(Shutdown::Both);
    }

    pub fn kill(&self) {
        self.dead.store(true, Ordering::Relaxed);
        if let Some(s) = self.w.lock().unwrap_or_else(|p| p.into_inner()).as_ref() {
            let _ = s.shutdown(Shutdown::Both);
        }
    }

    pub fn push(&self, items: Vec<Reply>) -> bool {
        let mut out = Vec::new();
        resp::write(&mut out, &Reply::Push(items), self.v3());
        self.send(&out)
    }
}

#[derive(Default)]
pub struct PubSub {
    channels: Mutex<HashMap<Bytes, Vec<Arc<Conn>>>>,
    patterns: Mutex<Vec<(Bytes, Arc<Conn>)>>,
}

impl PubSub {
    pub fn subscribe(&self, ch: &[u8], c: &Arc<Conn>) {
        let mut m = self.channels.lock().unwrap_or_else(|p| p.into_inner());
        let v = m.entry(ch.to_vec()).or_default();
        if !v.iter().any(|x| x.id == c.id) {
            v.push(c.clone());
        }
    }
    pub fn unsubscribe(&self, ch: &[u8], id: u64) {
        let mut m = self.channels.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(v) = m.get_mut(ch) {
            v.retain(|x| x.id != id);
            if v.is_empty() {
                m.remove(ch);
            }
        }
    }
    pub fn psubscribe(&self, pat: &[u8], c: &Arc<Conn>) {
        let mut v = self.patterns.lock().unwrap_or_else(|p| p.into_inner());
        if !v.iter().any(|(p, x)| x.id == c.id && p == pat) {
            v.push((pat.to_vec(), c.clone()));
        }
    }
    pub fn punsubscribe(&self, pat: &[u8], id: u64) {
        let mut v = self.patterns.lock().unwrap_or_else(|p| p.into_inner());
        v.retain(|(p, x)| !(x.id == id && p == pat));
    }

    /// Sends `msg` to the subscribers of `ch`; returns how many got it.
    pub fn publish(&self, ch: &[u8], msg: &[u8]) -> i64 {
        let direct: Vec<Arc<Conn>> = self
            .channels
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(ch)
            .cloned()
            .unwrap_or_default();
        let pats: Vec<(Bytes, Arc<Conn>)> = {
            let v = self.patterns.lock().unwrap_or_else(|p| p.into_inner());
            v.iter().filter(|(p, _)| glob::matches(p, ch)).cloned().collect()
        };
        let mut n = 0;
        for c in direct {
            c.push(vec![
                Reply::str("message"),
                Reply::bulk(ch.to_vec()),
                Reply::bulk(msg.to_vec()),
            ]);
            n += 1;
        }
        for (p, c) in pats {
            c.push(vec![
                Reply::str("pmessage"),
                Reply::Bulk(p),
                Reply::bulk(ch.to_vec()),
                Reply::bulk(msg.to_vec()),
            ]);
            n += 1;
        }
        n
    }

    /// Channels with subscribers, matching `pat` when given.
    pub fn channels(&self, pat: Option<&[u8]>) -> Vec<Bytes> {
        let m = self.channels.lock().unwrap_or_else(|p| p.into_inner());
        let mut v: Vec<Bytes> = m
            .keys()
            .filter(|k| pat.map(|p| glob::matches(p, k)).unwrap_or(true))
            .cloned()
            .collect();
        v.sort();
        v
    }
    pub fn numsub(&self, ch: &[u8]) -> i64 {
        self.channels
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(ch)
            .map(|v| v.len())
            .unwrap_or(0) as i64
    }
    pub fn numpat(&self) -> i64 {
        let v = self.patterns.lock().unwrap_or_else(|p| p.into_inner());
        let mut u: Vec<&Bytes> = v.iter().map(|(p, _)| p).collect();
        u.sort();
        u.dedup();
        u.len() as i64
    }
    pub fn channel_count(&self) -> usize {
        self.channels.lock().unwrap_or_else(|p| p.into_inner()).len()
    }
}
