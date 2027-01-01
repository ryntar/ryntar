//! The limit of a reply. A test binary of its own: the limit is one for the process.
mod common;

use common::*;

#[test]
fn no_reply_is_larger_than_the_limit() {
    // (a quarter of it, which is the least there is: 16 MB)
    rdb_kv::cmd::limit_replies(64 << 20);
    let s = start(None);
    let mut c = Cli::new(s.addr);
    let long = |i: usize| format!("{i:02}{}", "x".repeat(1 << 20));
    for i in 0..20 {
        let x = long(i);
        c.cmd(&["HSET", "h", &format!("f{i}"), &x]);
        c.cmd(&["HSET", "hk", &x, "1"]);
        c.cmd(&["SADD", "s", &x]);
        c.cmd(&["RPUSH", "l", &x]);
        c.cmd(&["ZADD", "z", &i.to_string(), &x]);
        c.cmd(&["GEOADD", "g", "1", "1", &x]);
        c.cmd(&["SET", &x, "1"]);
    }
    let array = format!("[{}]", vec![format!("\"{}\"", "y".repeat(1 << 20)); 20].join(","));
    c.cmd(&["JSON.SET", "j", "$", &array]);
    let want = V::E("ERR the reply would be larger than 16MB".into());
    for command in [
        "HGETALL h",
        "HVALS h",
        "HKEYS hk",
        "HSCAN h 0 COUNT 100",
        "HRANDFIELD h 100 WITHVALUES",
        "SMEMBERS s",
        "SINTER s",
        "SUNION s none",
        "SDIFF s none",
        "SSCAN s 0 COUNT 100",
        "SRANDMEMBER s 100",
        "SPOP s 100",
        "LRANGE l 0 -1",
        "LPOP l 100",
        "RPOP l 20",
        "LMPOP 1 l LEFT COUNT 100",
        "SORT l ALPHA",
        "SORT l BY none",
        "ZRANGE z 0 -1",
        "ZRANGE z - + BYLEX",
        "ZREVRANGEBYSCORE z +inf -inf",
        "ZUNION 1 z",
        "ZRANDMEMBER z 100",
        "ZSCAN z 0",
        "ZPOPMAX z 100",
        "ZMPOP 1 z MIN COUNT 100",
        "GEORADIUS g 1 1 10 km",
        "KEYS *",
        "SCAN 0 COUNT 10000",
        "DUMP l",
        "JSON.RESP j",
    ] {
        let got = c.cmd(&command.split(' ').collect::<Vec<_>>());
        assert!(
            got == want,
            "{command}: {}",
            format!("{got:?}").chars().take(200).collect::<String>()
        );
    }
    // (what was refused took nothing, and a part of it is given)
    for (command, n) in [("LLEN l", 20), ("SCARD s", 20), ("ZCARD z", 20)] {
        assert_eq!(c.cmd(&command.split(' ').collect::<Vec<_>>()), V::I(n), "{command}");
    }
    assert!(matches!(c.cmd(&["LPOP", "l", "10"]), V::A(v) if v.len() == 10));
    assert!(matches!(c.cmd(&["HKEYS", "h"]), V::A(v) if v.len() == 20));
    // (an entry that is longer than all there is room for comes alone)
    for x in [17, 1, 1] {
        c.cmd(&["XADD", "x", "*", "f", &"x".repeat(x << 20)]);
    }
    c.cmd(&["XGROUP", "CREATE", "x", "g", "0"]);
    for ask in ["XREAD STREAMS x 0", "XREADGROUP GROUP g a STREAMS x >"] {
        let V::A(of) = c.cmd(&ask.split(' ').collect::<Vec<_>>()) else {
            panic!("{ask}")
        };
        assert!(
            matches!(&of[0], V::A(x) if matches!(&x[1], V::A(entries) if entries.len() == 1)),
            "{ask}"
        );
    }
    // (consumers with long names, and nothing read)
    c.cmd(&["XGROUP", "CREATE", "c", "g", "0", "MKSTREAM"]);
    for i in 0..20 {
        c.cmd(&["XGROUP", "CREATECONSUMER", "c", "g", &long(i)]);
    }
    let got = c.cmd(&["XINFO", "STREAM", "c", "FULL"]);
    assert!(
        got == want,
        "{}",
        format!("{got:?}").chars().take(200).collect::<String>()
    );
    // (what is stored is no reply)
    assert_eq!(c.cmd(&["SUNIONSTORE", "s2", "s"]), V::I(20));
    assert_eq!(c.cmd(&["SINTERCARD", "2", "s", "s2", "LIMIT", "3"]), V::I(3));
    s.stop();
}
