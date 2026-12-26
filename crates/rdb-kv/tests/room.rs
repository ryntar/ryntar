//! A start of a server that has as much as clients may send it. A test binary of its own: how memory is refused is told to the
//! process once.
use rdb_kv::aof::Fsync;
use rdb_kv::refuse::{self, Refuser};
use rdb_kv::{Config, Server};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};

/// Whether there is no room for what clients send.
static FULL: AtomicBool = AtomicBool::new(false);

/// Whether what is on the disk is being loaded.
static LOADS: AtomicBool = AtomicBool::new(false);

fn run(work: &mut dyn FnMut()) {
    work();
}

fn load(work: &mut dyn FnMut()) {
    LOADS.store(true, Ordering::Relaxed);
    work();
    LOADS.store(false, Ordering::Relaxed);
}

fn is_full() -> bool {
    FULL.load(Ordering::Relaxed) && !LOADS.load(Ordering::Relaxed)
}

#[test]
fn a_server_that_is_full_starts_again() {
    refuse::set(Refuser {
        begin: || {},
        run: |work| {
            work();
            None
        },
        commit: || {},
        room: |_| {},
        taken: |_| {},
        asks: |_| is_full().then(|| "there is no room".to_string()),
        left: || match is_full() {
            true => 0,
            false => usize::MAX,
        },
        short: |_| false,
        takes: |_, _| true,
        found: |_| {},
        inner: run,
        accepted: run,
        stored: load,
        whole: run,
    });
    let dir = std::env::temp_dir().join(format!("rdb-kv-room-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let start = || {
        Server::start(Config {
            addr: "127.0.0.1:0".into(),
            dir: Some(dir.clone()),
            fsync: Fsync::Always,
            ..Default::default()
        })
    };
    let ask = |s: &Server, commands: &str| {
        let mut c = TcpStream::connect(s.addr).unwrap();
        c.write_all(format!("{commands}QUIT\r\n").as_bytes()).unwrap();
        let mut out = String::new();
        c.read_to_string(&mut out).unwrap();
        out
    };
    let long = "v".repeat(1 << 20);
    let bulk = |a: &str| format!("${}\r\n{a}\r\n", a.len());
    let s = start().unwrap();
    let set = format!("*3\r\n{}{}{}", bulk("SET"), bulk("k"), bulk(&long));
    let add = format!("*3\r\n{}{}{}", bulk("SADD"), bulk("s"), bulk(&long));
    assert_eq!(ask(&s, &(set + &add)), "+OK\r\n:1\r\n+OK\r\n");
    s.stop();
    FULL.store(true, Ordering::Relaxed);
    let s = start().expect("a start with the values it had");
    assert_eq!(ask(&s, "STRLEN k\r\nSCARD s\r\n"), ":1048576\r\n:1\r\n+OK\r\n");
    s.stop();
    let _ = std::fs::remove_dir_all(&dir);
}
