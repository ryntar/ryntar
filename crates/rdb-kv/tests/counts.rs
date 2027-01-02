//! What is counted of all commands. A test binary of its own: the counts are those of the process.
mod common;

use common::*;

#[test]
fn commands_outside_of_the_table_are_counted() {
    let s = start(None);
    let mut c = Cli::new(s.addr);
    c.cmd(&["CONFIG", "RESETSTAT"]);
    c.cmd(&["MULTI"]);
    c.cmd(&["SET", "a", "1"]);
    c.cmd(&["EXEC"]);
    lua(&mut c, "return redis.call('SET', 'b', 1)");
    assert!(info(&mut c, "cmdstat_set").starts_with("calls=2,"));
    assert!(info(&mut c, "cmdstat_eval").starts_with("calls=1,"));
    c.cmd(&["GET"]);
    for i in 0..140 {
        lua(&mut c, &format!("return redis.error_reply('E{i} x')"));
    }
    let errors: u64 = info(&mut c, "total_error_replies").parse().unwrap();
    c.cmd(&["LPUSH", "a", "1"]);
    assert_eq!(info(&mut c, "total_error_replies"), (errors + 1).to_string());
    // a slow command
    check(
        &mut c,
        &[
            ("SLOWLOG RESET", "OK"),
            ("CONFIG SET slowlog-log-slower-than 20000", "OK"),
        ],
    );
    lua(&mut c, "local t = os.clock() while os.clock() - t < 0.03 do end");
    check(&mut c, &[("SLOWLOG LEN", ":1"), ("SLOWLOG GET 0", "[]")]);
    let V::A(all) = c.cmd(&["SLOWLOG", "GET"]) else {
        panic!()
    };
    assert!(show(&all[0]).contains("[EVAL local t"), "{}", show(&all[0]));
    check(
        &mut c,
        &[
            ("CONFIG SET slowlog-log-slower-than 10000", "OK"),
            ("SLOWLOG GET -2", "-ERR count should be greater than or equal to -1"),
            ("SLOWLOG RESET", "OK"),
            ("SLOWLOG LEN", ":0"),
        ],
    );
    s.stop();
}
