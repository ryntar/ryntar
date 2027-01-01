//! A client and a server for the tests over a socket.
#![allow(dead_code)]
use rdb_kv::aof::Fsync;
use rdb_kv::{Config, Server};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::time::Duration;

/// How many times as slow as usual the program under test may be: `RDB_TEST_SLOW` (a sanitizer makes it ten times as slow).
pub fn slow() -> u64 {
    std::env::var("RDB_TEST_SLOW").map_or(1, |v| v.parse().unwrap())
}

/// A limit of time: so many seconds, or more where all is [`slow`].
pub fn secs(n: u64) -> Duration {
    Duration::from_secs(n * slow())
}

#[derive(Debug, Clone, PartialEq)]
pub enum V {
    S(String),
    E(String),
    I(i64),
    B(Vec<u8>),
    Nil,
    A(Vec<V>),
    M(Vec<(V, V)>),
    D(String),
    P(Vec<V>),
}

pub fn b(s: &str) -> V {
    V::B(s.as_bytes().to_vec())
}

pub fn arr(v: &[&str]) -> V {
    V::A(v.iter().map(|s| b(s)).collect())
}

pub struct Cli {
    pub r: BufReader<TcpStream>,
    pub w: TcpStream,
}

impl Cli {
    pub fn new(addr: std::net::SocketAddr) -> Cli {
        let s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(secs(10))).unwrap();
        Cli {
            r: BufReader::new(s.try_clone().unwrap()),
            w: s,
        }
    }
    pub fn send(&mut self, args: &[&str]) {
        let mut o = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            o.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            o.extend_from_slice(a.as_bytes());
            o.extend_from_slice(b"\r\n");
        }
        self.w.write_all(&o).unwrap();
    }
    pub fn cmdb(&mut self, args: &[&[u8]]) -> V {
        let mut o = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            o.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            o.extend_from_slice(a);
            o.extend_from_slice(b"\r\n");
        }
        self.raw(&o);
        self.read()
    }
    pub fn raw(&mut self, b: &[u8]) {
        self.w.write_all(b).unwrap();
    }
    pub fn read(&mut self) -> V {
        let mut l = String::new();
        self.r.read_line(&mut l).unwrap();
        let l = l.trim_end_matches("\r\n");
        let (t, rest) = l.split_at(1);
        match t {
            "+" => V::S(rest.into()),
            "-" => V::E(rest.into()),
            ":" => V::I(rest.parse().unwrap()),
            "," => V::D(rest.into()),
            "_" => V::Nil,
            "#" => V::S(format!("#{rest}")),
            "$" | "=" => {
                let n: i64 = rest.parse().unwrap();
                if n < 0 {
                    return V::Nil;
                }
                let mut v = vec![0; n as usize + 2];
                self.r.read_exact(&mut v).unwrap();
                v.truncate(n as usize);
                V::B(v)
            }
            "*" | "~" | ">" => {
                let n: i64 = rest.parse().unwrap();
                if n < 0 {
                    return V::Nil;
                }
                let v = (0..n).map(|_| self.read()).collect();
                if t == ">" {
                    V::P(v)
                } else {
                    V::A(v)
                }
            }
            "%" => {
                let n: usize = rest.parse().unwrap();
                V::M((0..n).map(|_| (self.read(), self.read())).collect())
            }
            _ => panic!("unexpected reply line {l:?}"),
        }
    }
    pub fn cmd(&mut self, args: &[&str]) -> V {
        self.send(args);
        self.read()
    }
}

pub fn start(dir: Option<PathBuf>) -> Server {
    let cfg = Config {
        addr: "127.0.0.1:0".into(),
        dir,
        fsync: Fsync::Always,
        ..Default::default()
    };
    Server::start(cfg).unwrap()
}

pub fn tmpdir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("rdb-kv-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}
