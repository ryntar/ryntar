//! A start while the memory was measured a moment ago. A test binary of its own: how memory is refused is told to the
//! process once.
use rdb_kv::aof::Fsync;
use rdb_kv::refuse::{self, Refuser};
use rdb_kv::{Config, Server};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};

/// Whether the last measurement tells of no room, while a new one would.
static STALE: AtomicBool = AtomicBool::new(false);

fn run(work: &mut dyn FnMut()) {
    work();
}

#[test]
fn a_journal_waits_for_room_for_its_values() {
    refuse::set(Refuser {
        begin: || {},
        run: |work| {
            work();
            None
        },
        commit: || {},
        room: |_| {},
        taken: |_| {},
        asks: |_| None,
        left: || match STALE.load(Ordering::Relaxed) {
            true => 0,
            false => usize::MAX,
        },
        short: |_| false,
        takes: |_, _| true,
        found: |_| {},
        inner: run,
        accepted: run,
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
    STALE.store(true, Ordering::Relaxed);
    let s = start().expect("a start with the values it had");
    assert_eq!(ask(&s, "STRLEN k\r\nSCARD s\r\n"), ":1048576\r\n:1\r\n+OK\r\n");
    s.stop();
    let _ = std::fs::remove_dir_all(&dir);
}
