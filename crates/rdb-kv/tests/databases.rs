//! Numbered databases after a restart. A test binary of its own: whether a database other than 0 is in use is
//! remembered for the process.
use rdb_kv::aof::Fsync;
use rdb_kv::{Config, Server};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;

const DIR: &str = "RDB_KV_DATABASES_DIR";

fn start(dir: PathBuf) -> Server {
    Server::start(Config {
        addr: "127.0.0.1:0".into(),
        dir: Some(dir),
        fsync: Fsync::Always,
        ..Default::default()
    })
    .unwrap()
}

/// Sends inline commands and `QUIT`; everything the server answers.
fn run(s: &Server, commands: &str) -> String {
    let mut c = TcpStream::connect(s.addr).unwrap();
    c.write_all(format!("{commands}QUIT\r\n").as_bytes()).unwrap();
    let mut out = String::new();
    c.read_to_string(&mut out).unwrap();
    out
}

/// Writes into databases 0 and 1; run by the test below in a process of its own.
#[test]
#[ignore]
fn child_writes() {
    let s = start(std::env::var_os(DIR).unwrap().into());
    let save = std::env::var_os("RDB_KV_SAVE").is_some();
    let r = run(
        &s,
        &format!(
            "SET a 0\r\nSELECT 1\r\nSET a 1\r\n{}",
            if save { "SAVE\r\n" } else { "" }
        ),
    );
    assert!(!r.contains('-'), "{r}");
    s.stop();
}

/// Flushes database 0 of a store it did not write; run by the test below in a process of its own.
#[test]
#[ignore]
fn child_flushes() {
    let s = start(std::env::var_os(DIR).unwrap().into());
    assert_eq!(run(&s, "DBSIZE\r\nFLUSHDB\r\nDBSIZE\r\n"), ":1\r\n+OK\r\n:0\r\n+OK\r\n");
    assert_eq!(run(&s, "SELECT 1\r\nGET a\r\n"), "+OK\r\n$1\r\n1\r\n+OK\r\n");
    s.stop();
}

#[test]
fn flushdb_of_database_0_leaves_the_others_after_a_restart() {
    // (from a snapshot and from the journal)
    for save in [true, false] {
        let d = std::env::temp_dir().join(format!("rdb-kv-databases-{}-{save}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        for name in ["child_writes", "child_flushes"] {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child.args(["--exact", name, "--ignored"]).env(DIR, &d);
            if save {
                child.env("RDB_KV_SAVE", "1");
            }
            assert!(child.status().unwrap().success(), "{name}, save: {save}");
        }
        let _ = std::fs::remove_dir_all(&d);
    }
}
