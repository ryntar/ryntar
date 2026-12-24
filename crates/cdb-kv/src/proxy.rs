//! A node of the cluster that holds no keys (a coordinator) answers clients that do not speak Redis Cluster:
//! a command with keys goes to the primary of the shard of its slot, over a connection of this client's own
//! (so blocking commands, `WATCH` and transactions keep their meaning), and the reply comes back as it is.
//! Commands without keys run here, but those about all keys: `FLUSHALL`, `FLUSHDB`, `FUNCTION` and `SCRIPT
//! LOAD` go to every primary, `DBSIZE` and `KEYS` add up their answers.
use crate::cluster::View;
use crate::resp::Reply;
use crate::types::Bytes;
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// Finds the end of a RESP value in a buffer that grows: what was looked at once is not looked at again.
#[derive(Default)]
struct Scan {
    /// Where the next value of those `left` begins.
    at: usize,
    left: u64,
    begun: bool,
}

impl Scan {
    /// The length of the first whole value of `b`; None: not all there yet.
    fn end(&mut self, b: &[u8]) -> Option<usize> {
        if !self.begun {
            (self.begun, self.left, self.at) = (true, 1, 0);
        }
        while self.left > 0 {
            let line = b.get(self.at..)?;
            let e = line.windows(2).position(|w| w == b"\r\n")?;
            let n = || std::str::from_utf8(&line[1..e]).ok()?.parse::<i64>().ok();
            let mut next = self.at + e + 2;
            let mut more = 0u64;
            match line[0] {
                b'+' | b'-' | b':' | b',' | b'#' | b'_' | b'(' => {}
                b'$' | b'=' | b'!' => {
                    if let Ok(n) = usize::try_from(n()?) {
                        next += n + 2;
                        if b.len() < next {
                            return None;
                        }
                    }
                }
                b'*' | b'~' | b'>' => more = n()?.max(0) as u64,
                b'%' => more = 2 * n()?.max(0) as u64,
                // (attributes come before the value they describe)
                b'|' => more = 2 * n()?.max(0) as u64 + 1,
                _ => return None,
            }
            self.at = next;
            self.left = self.left - 1 + more;
        }
        self.begun = false;
        Some(self.at)
    }
}

/// The length of the first whole RESP value in `b`; None: not all there yet.
pub fn value_len(b: &[u8]) -> Option<usize> {
    Scan::default().end(b)
}

/// A whole RESP2 value as a reply.
pub fn reply(b: &[u8]) -> Option<Reply> {
    fn value(b: &[u8], at: &mut usize) -> Option<Reply> {
        let from = *at;
        let e = from + b.get(from..)?.windows(2).position(|w| w == b"\r\n")?;
        let line = std::str::from_utf8(b.get(from + 1..e)?);
        let text = || String::from_utf8_lossy(&b[from + 1..e]).into_owned();
        *at = e + 2;
        let n = || line.ok()?.parse::<i64>().ok();
        Some(match b[from] {
            b'+' if &b[from + 1..e] == b"OK" => Reply::Ok,
            b'+' => Reply::Simple(text()),
            b'-' => Reply::Err(text()),
            b':' => Reply::Int(n()?),
            b'$' => match usize::try_from(n()?) {
                Ok(n) => {
                    let v = b.get(*at..*at + n)?.to_vec();
                    *at += n + 2;
                    Reply::Bulk(v)
                }
                Err(_) => Reply::Nil,
            },
            b'*' => match usize::try_from(n()?) {
                Ok(n) => Reply::Array((0..n).map(|_| value(b, at)).collect::<Option<_>>()?),
                Err(_) => Reply::NilArray,
            },
            _ => return None,
        })
    }
    value(b, &mut 0)
}

struct Up {
    id: u64,
    s: TcpStream,
    buf: Vec<u8>,
    scan: Scan,
}

impl Up {
    /// `n` replies, however long they take, unless `gone` says that nobody waits for them any more.
    fn read_values(&mut self, n: usize, gone: &dyn Fn() -> bool) -> io::Result<Vec<Vec<u8>>> {
        let mut out = Vec::with_capacity(n);
        let mut tmp = [0u8; 16 << 10];
        while out.len() < n {
            if let Some(l) = self.scan.end(&self.buf) {
                // (a long one is not there twice)
                out.push(match l == self.buf.len() {
                    true => std::mem::take(&mut self.buf),
                    false => self.buf.drain(..l).collect(),
                });
                continue;
            }
            let r = match self.s.read(&mut tmp) {
                Ok(r) => r,
                Err(e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut) => {
                    if gone() {
                        return Err(io::ErrorKind::ConnectionAborted.into());
                    }
                    continue;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            if r == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            self.buf.extend_from_slice(&tmp[..r]);
        }
        Ok(out)
    }
}

/// A peer that vanished without a word is noticed by the system, within half a minute: when it answers no probe, and
/// (on Linux) when it takes nothing of what was sent.
fn keep_alive(s: &TcpStream) {
    use std::os::fd::AsRawFd;
    let set = |level: libc::c_int, name: libc::c_int, v: libc::c_int| {
        // SAFETY: an open descriptor, and a pointer to an int with its size.
        unsafe {
            libc::setsockopt(
                s.as_raw_fd(),
                level,
                name,
                (&raw const v).cast(),
                std::mem::size_of_val(&v) as libc::socklen_t,
            );
        }
    };
    set(libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1);
    #[cfg(target_os = "linux")]
    {
        set(libc::IPPROTO_TCP, libc::TCP_KEEPIDLE, 10);
        set(libc::IPPROTO_TCP, libc::TCP_USER_TIMEOUT, 20_000);
    }
    #[cfg(target_os = "macos")]
    set(libc::IPPROTO_TCP, libc::TCP_KEEPALIVE, 10);
    set(libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, 5);
    set(libc::IPPROTO_TCP, libc::TCP_KEEPCNT, 3);
}

/// How long a node may be missing from the cluster before what waits for its replies gives up.
const AWAY: Duration = Duration::from_secs(5);

/// The connections of one client to the primaries.
#[derive(Default)]
pub struct Upstreams {
    conns: HashMap<String, Up>,
    v3: bool,
    /// How many connections were made.
    made: u64,
}

impl Upstreams {
    fn conn(&mut self, kv: &crate::Kv, addr: &str, v3: bool) -> io::Result<&mut Up> {
        if self.v3 != v3 {
            self.conns.clear();
            self.v3 = v3;
        }
        if !self.conns.contains_key(addr) {
            let sa = std::net::ToSocketAddrs::to_socket_addrs(addr)?
                .next()
                .ok_or(io::ErrorKind::AddrNotAvailable)?;
            let s = TcpStream::connect_timeout(&sa, Duration::from_secs(2))?;
            let _ = s.set_nodelay(true);
            s.set_read_timeout(Some(Duration::from_millis(250)))?;
            keep_alive(&s);
            self.made += 1;
            let mut up = Up {
                id: self.made,
                s,
                buf: Vec::new(),
                scan: Scan::default(),
            };
            let mut b = Vec::new();
            let mut n = 1;
            if let Some((u, p)) = kv.cluster_auth.lock().unwrap_or_else(|p| p.into_inner()).clone() {
                crate::resp::encode_cmd(&mut b, &[b"AUTH".to_vec(), u.into_bytes(), p.into_bytes()]);
                n += 1;
            }
            if v3 {
                crate::resp::encode_cmd(&mut b, &[b"HELLO".to_vec(), b"3".to_vec()]);
                n += 1;
            }
            // (a node of an older version does not know this one: its answer, the last, is not looked at)
            crate::resp::encode_cmd(&mut b, &[b"RYNTAR.PROXY".to_vec()]);
            up.s.write_all(&b)?;
            let t = std::time::Instant::now();
            for r in &up.read_values(n, &|| t.elapsed() > Duration::from_secs(5))?[..n - 1] {
                if r.first() == Some(&b'-') {
                    return Err(io::Error::other(String::from_utf8_lossy(r).trim().to_string()));
                }
            }
            self.conns.insert(addr.to_string(), up);
        }
        self.conns.get_mut(addr).ok_or(io::ErrorKind::NotConnected.into())
    }

    /// The number of the connection to `addr`, if there is one.
    /// (None as well where the next command makes a new one, as the client speaks another version of the protocol now)
    pub fn conn_id(&self, addr: &str, v3: bool) -> Option<u64> {
        self.conns.get(addr).filter(|_| self.v3 == v3).map(|u| u.id)
    }

    /// Sends `cmds` to `addr` and returns their replies, as they came.
    pub fn call(&mut self, kv: &crate::Kv, addr: &str, v3: bool, cmds: &[Vec<Bytes>]) -> io::Result<Vec<Vec<u8>>> {
        self.call_for(kv, addr, v3, cmds, &crate::time_is_up)
    }

    /// [`Upstreams::call`] for a client: when it is `gone`, the connection is closed, so that a command that waits
    /// there (`BLPOP`) takes nothing for it.
    pub fn call_for(
        &mut self,
        kv: &crate::Kv,
        addr: &str,
        v3: bool,
        cmds: &[Vec<Bytes>],
        gone: &dyn Fn() -> bool,
    ) -> io::Result<Vec<Vec<u8>>> {
        // (the cluster took the node for dead: its replies do not come)
        let since = std::cell::Cell::new(None::<std::time::Instant>);
        let away = || {
            let known = kv.cluster().is_none_or(|v| v.knows(addr));
            match since.get() {
                _ if known => since.set(None),
                None => since.set(Some(std::time::Instant::now())),
                Some(t) => return t.elapsed() > AWAY,
            }
            false
        };
        let r = (|| {
            let up = self.conn(kv, addr, v3)?;
            // (long ones are not in memory once more)
            let bytes: u64 = cmds.iter().map(|c| crate::repl::encoded_len(c)).sum();
            let mut w = io::BufWriter::with_capacity(bytes.min(64 << 10) as usize, &mut up.s);
            for c in cmds {
                crate::resp::write_cmd(&mut w, c)?;
            }
            w.flush()?;
            drop(w);
            up.read_values(cmds.len(), &|| {
                gone() || kv.stop.load(std::sync::atomic::Ordering::Relaxed) || away()
            })
        })();
        if r.is_err() {
            // (a broken connection is made again by the next command)
            self.conns.remove(addr);
        }
        r
    }

    /// `UNWATCH` on every connection there is, unless the client is `gone`.
    pub fn unwatch(&mut self, kv: &crate::Kv, gone: &dyn Fn() -> bool) {
        let addrs: Vec<String> = self.conns.keys().cloned().collect();
        for a in addrs {
            let _ = self.call_for(kv, &a, self.v3, &[vec![b"UNWATCH".to_vec()]], gone);
        }
    }
}

/// The primaries of all shards.
pub fn primaries(v: &View) -> Vec<String> {
    v.shards
        .iter()
        .filter_map(|s| s.primary.as_ref().map(|p| p.addr()))
        .collect()
}

/// An error reply, as RESP.
pub fn err(e: impl std::fmt::Display) -> Vec<u8> {
    format!("-{}\r\n", e.to_string().replace(['\r', '\n'], " ")).into_bytes()
}

#[cfg(test)]
mod tests {
    use super::{reply, value_len, Reply};

    #[test]
    fn replies_are_read_back() {
        let r = Reply::Array(vec![
            Reply::Ok,
            Reply::Simple("PONG".into()),
            Reply::Int(-7),
            Reply::Bulk(b"a\r\nb".to_vec()),
            Reply::Nil,
            Reply::Array(vec![Reply::Err("ERR no".into())]),
        ]);
        let mut b = Vec::new();
        crate::resp::write(&mut b, &r, false);
        assert_eq!(format!("{:?}", reply(&b)), format!("{:?}", Some(r)));
        assert!(reply(b"$5\r\nab\r\n").is_none());
    }

    #[test]
    fn values_are_found_whole() {
        assert_eq!(value_len(b"+OK\r\n+x"), Some(5));
        assert_eq!(value_len(b"$3\r\nabc\r\n"), Some(9));
        assert_eq!(value_len(b"$3\r\nab"), None);
        assert_eq!(value_len(b"$-1\r\n"), Some(5));
        assert_eq!(value_len(b"*2\r\n:1\r\n$1\r\nx\r\n:9"), Some(15));
        assert_eq!(value_len(b"*2\r\n:1\r\n"), None);
        assert_eq!(value_len(b"%1\r\n+a\r\n:1\r\n"), Some(12));
        assert_eq!(value_len(b"*-1\r\n"), Some(5));
        assert_eq!(value_len(b"|1\r\n+k\r\n+v\r\n:5\r\n"), Some(16));
    }
}
