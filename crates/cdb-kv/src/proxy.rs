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

/// The length of the first whole RESP value in `b`; None: not all there yet.
pub fn value_len(b: &[u8]) -> Option<usize> {
    let line = |at: usize| -> Option<(usize, &[u8])> {
        let e = b[at..].windows(2).position(|w| w == b"\r\n")?;
        Some((at + e + 2, &b[at + 1..at + e]))
    };
    let num = |s: &[u8]| std::str::from_utf8(s).ok()?.parse::<i64>().ok();
    fn many(b: &[u8], mut at: usize, n: i64) -> Option<usize> {
        for _ in 0..n.max(0) {
            at += value_len(&b[at..])?;
        }
        Some(at)
    }
    let t = *b.first()?;
    let (end, body) = line(0)?;
    match t {
        b'+' | b'-' | b':' | b',' | b'#' | b'_' | b'(' => Some(end),
        b'$' | b'=' | b'!' => {
            let n = num(body)?;
            if n < 0 {
                return Some(end);
            }
            let e = end + n as usize + 2;
            (b.len() >= e).then_some(e)
        }
        b'*' | b'~' | b'>' => many(b, end, num(body)?),
        b'%' => many(b, end, num(body)? * 2),
        b'|' => {
            // (attributes come before the value they describe)
            let at = many(b, end, num(body)? * 2)?;
            Some(at + value_len(&b[at..])?)
        }
        _ => None,
    }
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
    s: TcpStream,
    buf: Vec<u8>,
}

impl Up {
    /// `n` replies, however long they take, unless `gone` says that nobody waits for them any more.
    fn read_values(&mut self, n: usize, gone: &dyn Fn() -> bool) -> io::Result<Vec<Vec<u8>>> {
        let mut out = Vec::with_capacity(n);
        let mut tmp = [0u8; 16 << 10];
        while out.len() < n {
            if let Some(l) = value_len(&self.buf) {
                out.push(self.buf.drain(..l).collect());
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

/// A peer that vanished without a word is noticed by the system.
fn keep_alive(s: &TcpStream) {
    use std::os::fd::AsRawFd;
    let on: libc::c_int = 1;
    // SAFETY: an open descriptor, and a pointer to an int with its size.
    unsafe {
        libc::setsockopt(
            s.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_KEEPALIVE,
            (&raw const on).cast(),
            std::mem::size_of_val(&on) as libc::socklen_t,
        );
    }
}

/// The connections of one client to the primaries.
#[derive(Default)]
pub struct Upstreams {
    conns: HashMap<String, Up>,
    v3: bool,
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
            let mut up = Up { s, buf: Vec::new() };
            let mut b = Vec::new();
            let mut n = 0;
            if let Some((u, p)) = kv.cluster_auth.lock().unwrap_or_else(|p| p.into_inner()).clone() {
                crate::resp::encode_cmd(&mut b, &[b"AUTH".to_vec(), u.into_bytes(), p.into_bytes()]);
                n += 1;
            }
            if v3 {
                crate::resp::encode_cmd(&mut b, &[b"HELLO".to_vec(), b"3".to_vec()]);
                n += 1;
            }
            if n > 0 {
                up.s.write_all(&b)?;
                let t = std::time::Instant::now();
                for r in up.read_values(n, &|| t.elapsed() > Duration::from_secs(5))? {
                    if r.first() == Some(&b'-') {
                        return Err(io::Error::other(String::from_utf8_lossy(&r).trim().to_string()));
                    }
                }
            }
            self.conns.insert(addr.to_string(), up);
        }
        self.conns.get_mut(addr).ok_or(io::ErrorKind::NotConnected.into())
    }

    /// Sends `cmds` to `addr` and returns their replies, as they came.
    pub fn call(&mut self, kv: &crate::Kv, addr: &str, v3: bool, cmds: &[Vec<Bytes>]) -> io::Result<Vec<Vec<u8>>> {
        self.call_for(kv, addr, v3, cmds, &|| false)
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
        let r = (|| {
            let up = self.conn(kv, addr, v3)?;
            let mut b = Vec::new();
            for c in cmds {
                crate::resp::encode_cmd(&mut b, c);
            }
            up.s.write_all(&b)?;
            up.read_values(cmds.len(), &|| {
                gone() || kv.stop.load(std::sync::atomic::Ordering::Relaxed)
            })
        })();
        if r.is_err() {
            // (a broken connection is made again by the next command)
            self.conns.remove(addr);
        }
        r
    }

    /// `UNWATCH` on every connection there is.
    pub fn unwatch(&mut self, kv: &crate::Kv) {
        let addrs: Vec<String> = self.conns.keys().cloned().collect();
        for a in addrs {
            let _ = self.call(kv, &a, self.v3, &[vec![b"UNWATCH".to_vec()]]);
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
