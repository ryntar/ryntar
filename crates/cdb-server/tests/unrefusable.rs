//! Every place of the server whose allocations cannot be refused.
//!
//! What serves a client may be ended at any allocation that does not fit (`memgov`, `cdb_kv::refuse`): that is how it is
//! unless a place says otherwise. Those that do are in [`PLACES`], each with what keeps its memory small. A text a client
//! has sent, or as many things as it likes, has no business there: room for it is asked for before, or the work is left
//! to run outside. A new place fails this test until it is looked at and written down here.
//!
//! Two more kinds of work are not refused: what a request does after it began to change something (`commit`), which
//! `accounted.rs` holds against what was asked for, and the threads that serve no request and run no `memgov::job`. Those
//! are in [`THREADS`].
use cdb_common::btree::BTreeMap;
use std::path::Path;

/// File, what makes the place, how many there are, and why they take little or what they take was asked for before.
const PLACES: &[(&str, &str, usize, &str)] = &[
    // locks and drops of the common crate
    ("cdb-common/src/sync.rs", "Firm::new(", 9, "the guards of the locks themselves, and what runs once"),
    ("cdb-common/src/sync.rs", "firm(", 1, "a value that is made once"),
    ("cdb-common/src/btree.rs", "firm(", 6, "one node; the nodes of a copy are asked for before (`many`)"),
    // kv
    ("cdb-kv/src/ctx.rs", "Firm::new(", 1, "an expired key is removed: its record was asked for with the command"),
    (
        "cdb-kv/src/lib.rs",
        "Firm::new(",
        10,
        "records of a change into the journal, asked for by `refuse::copies` (`accounted.rs` holds the two against each \
         other); flags, hashes and wakes after it; one key is evicted. Notifications are made outside, each on its own",
    ),
    ("cdb-kv/src/lib.rs", "refuse::whole(", 1, "the keys of a snapshot in the place of others: one record at a time"),
    ("cdb-kv/src/lib.rs", "accepted(", 1, "records of a primary: they were accepted there"),
    ("cdb-kv/src/replica.rs", "accepted(", 1, "the copy of a primary"),
    ("cdb-kv/src/script.rs", "Firm::new(", 1, "the records of a script, as in `lib.rs`"),
    (
        "cdb-kv/src/script.rs",
        "refuse::whole(",
        5,
        "nothing is thrown through Lua: it has a limit of its own, texts leave it by `taken` and `said`, its replies by \
         `from_lua`, lists of those by `more_room`",
    ),
    ("cdb-kv/src/sentinel.rs", "Firm::new(", 1, "a thread is noted"),
    // server
    ("cdb-server/src/byquery.rs", "unstoppable(", 5, "the numbers of an answer, a refresh, one error"),
    ("cdb-server/src/embed.rs", "unstoppable(", 1, "code of the program; its requests run on their own"),
    ("cdb-server/src/http.rs", "unstoppable(", 1, "a part of an answer is compressed, in a buffer of its size"),
    ("cdb-server/src/http.rs", "Firm::new(", 1, "the times of an answer"),
    ("cdb-server/src/kvglue.rs", "unstoppable(", 1, "`refuse::whole`"),
    ("cdb-server/src/kvglue.rs", "accepted(", 1, "`refuse::accepted`"),
    (
        "cdb-server/src/mcp.rs",
        "unstoppable(",
        2,
        "nothing is thrown through the interpreter: it has a limit of its own, for which there was room when it began \
         (`memory_for`), the length of a program too, and all texts that leave it are measured in its prelude",
    ),
    ("cdb-server/src/pools.rs", "unstoppable(", 1, "threads are started"),
    ("cdb-server/src/analysis.rs", "acknowledged(", 1, "a text of a stored document, one at a time in the process"),
    ("cdb-server/src/api.rs", "acknowledged(", 1, "the catalog at the start"),
    (
        "cdb-server/src/cluster.rs",
        "acknowledged(",
        4,
        "indices of the cluster state, the journal at the start, an operation that is done",
    ),
    (
        "cdb-server/src/cluster.rs",
        "Firm::new(",
        6,
        "a shard is published or reset; operations that are done go to the replicas, asked for in `shard_bulk`; the ids \
         of contexts",
    ),
    ("cdb-server/src/index.rs", "accepted(", 1, "a stored document"),
    (
        "cdb-server/src/index.rs",
        "acknowledged(",
        2,
        "the journal of a single node at the start: batch by batch, and the buffers are written out as they fill",
    ),
    ("cdb-server/src/journal.rs", "step(", 1, "a sync of what is in the queue of the journal"),
    ("cdb-server/src/index.rs", "Firm::new(", 5, "a segment that is there, or one that failed: the names of its files"),
    ("cdb-server/src/util.rs", "firm(", 3, "the tables of one regular expression, which has a limit"),
    ("cdb-server/src/snapshot.rs", "step(", 4, "a marker or a description whose text was made and asked for before"),
    ("cdb-server/src/snaprepo.rs", "step(", 4, "a marker is written or removed"),
    (
        "cdb-server/src/snaprestore.rs",
        "step(",
        4,
        "what is left of a restore is removed; the state of a snapshot is read outside, and each part of it is put in its \
         place by a request",
    ),
    ("cdb-server/src/obs.rs", "Firm::new(", 2, "one span of a trace; the series of an index are dropped"),
    ("cdb-server/src/painless.rs", "Firm::new(", 1, "values are freed"),
    ("cdb-server/src/textfmt.rs", "Firm::new(", 1, "up to three scratch files of one text index are deleted"),
    ("cdb-server/src/percolate.rs", "Firm::new(", 1, "a temporary index is deleted"),
];

/// File, how many threads are started in it, and what keeps small what they take outside of a request or a job.
const THREADS: &[(&str, usize, &str)] = &[
    (
        "cdb-kv/src/cluster.rs",
        3,
        "messages for other nodes, from lines that have a limit",
    ),
    ("cdb-kv/src/cpufit.rs", 1, "numbers"),
    ("cdb-kv/src/db.rs", 1, "memory is freed"),
    (
        "cdb-kv/src/lib.rs",
        4,
        "the journal, the connections that come, the expiry of single keys; a snapshot reads a key at a time",
    ),
    ("cdb-kv/src/pubsub.rs", 1, "a queue that has a limit is written"),
    (
        "cdb-kv/src/replica.rs",
        2,
        "the bytes of the primary go to a file; numbers",
    ),
    (
        "cdb-kv/src/session.rs",
        1,
        "connections: each command is a `refuse::run`",
    ),
    (
        "cdb-server/src/cluster.rs",
        4,
        "loops whose steps are jobs; the recovery of a shard; what is released",
    ),
    (
        "cdb-server/src/embed.rs",
        1,
        "loops whose steps are jobs, and `http-accept`",
    ),
    ("cdb-server/src/http.rs", 1, "connections: each request is one"),
    ("cdb-server/src/index.rs", 1, "a batch that was accepted is written out"),
    (
        "cdb-server/src/kvglue.rs",
        7,
        "hashes and sinks: what they read is a job or `guarded_reading`; who is the primary of what",
    ),
    (
        "cdb-server/src/obs.rs",
        2,
        "lines and spans that wait in queues with a limit in bytes; the text of a batch of spans is a job",
    ),
    ("cdb-server/src/painless.rs", 1, "a test"),
    (
        "cdb-server/src/raft.rs",
        3,
        "messages of the masters, which have a limit",
    ),
    ("cdb-server/src/snaprepo.rs", 1, "a marker is written again and again"),
    (
        "cdb-server/src/snapshot.rs",
        2,
        "jobs; and the manifest of one shard at a time",
    ),
    ("cdb-server/src/tasks.rs", 1, "a job"),
    ("cdb-server/src/vectors.rs", 1, "a graph asks for its memory"),
    ("cdb-server/src/main.rs", 1, "a signal"),
];

const MARKS: [&str; 7] = [
    "Firm::new(",
    "firm(",
    "step(",
    "unstoppable(",
    "refuse::whole(",
    "acknowledged(",
    "accepted(",
];

/// The lines of a file without its tests, comments and definitions.
fn code(text: &str) -> impl Iterator<Item = &str> {
    // (a module of tests ends with the first line that is only a brace; one in a file of its own is that line)
    let parts = text.split("\n#[cfg(test)]\nmod ").enumerate();
    let code = parts.map(|(i, p)| match i {
        0 => p,
        _ if p.lines().next().is_some_and(|l| l.ends_with(';')) => p,
        _ => p.split_once("\n}\n").map_or("", |x| x.1),
    });
    let lines = code.flat_map(str::lines).map(|l| l.split("//").next().unwrap_or(l));
    lines.filter(|l| !l.contains("fn "))
}

fn places(text: &str) -> Vec<&'static str> {
    code(text)
        .flat_map(|l| {
            MARKS.into_iter().flat_map(move |m| {
                // (`is_accepted(`, `may_accepted(` are other names, and so is `x.step(`, but for that of `memgov`)
                let own = move |i: usize| match m {
                    "step(" => l[..i].ends_with("memgov::"),
                    _ => !l[..i].ends_with(|c: char| c.is_alphanumeric() || c == '_'),
                };
                l.match_indices(m).filter(move |(i, _)| own(*i)).map(move |_| m)
            })
        })
        .collect()
}

fn read(dir: &Path, root: &Path, each: &mut dyn FnMut(&str, &str)) {
    for e in std::fs::read_dir(dir).expect("sources") {
        let p = e.expect("sources").path();
        if p.is_dir() {
            read(&p, root, each);
        } else if p.extension().is_some_and(|x| x == "rs") {
            let name = p
                .strip_prefix(root)
                .expect("in there")
                .to_string_lossy()
                .replace('\\', "/");
            // (they are what the others use)
            if matches!(name.as_str(), "cdb-server/src/memgov.rs" | "cdb-kv/src/refuse.rs") {
                continue;
            }
            each(&name, &std::fs::read_to_string(&p).expect("a source"));
        }
    }
}

/// Each file of the crates that serve clients.
fn sources(each: &mut dyn FnMut(&str, &str)) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().expect("the crates");
    for c in ["cdb-common", "cdb-kv", "cdb-server"] {
        read(&root.join(c).join("src"), root, each);
    }
}

#[test]
fn every_place_that_refuses_nothing_is_known() {
    let mut found = BTreeMap::new();
    sources(&mut |name, text| {
        for m in places(text) {
            *found.entry((name.to_string(), m)).or_default() += 1;
        }
    });
    let known: BTreeMap<_, _> = PLACES.iter().map(|(f, m, n, _)| ((f.to_string(), *m), *n)).collect();
    assert_eq!(
        found, known,
        "look at what the new place may take, then write it down in PLACES"
    );
}

#[test]
fn every_thread_that_serves_no_request_is_known() {
    let mut found = BTreeMap::new();
    sources(&mut |name, text| {
        let n = code(text)
            .map(|l| l.matches("thread::Builder::new()").count() + l.matches("thread::spawn(").count())
            .sum::<usize>();
        // (how a thread is started, and what the tests of the snapshots do)
        if n > 0 && !["cdb-common/src/thread.rs", "cdb-server/src/snaptests.rs"].contains(&name) {
            found.insert(name.to_string(), n);
        }
    });
    let known: BTreeMap<_, _> = THREADS.iter().map(|(f, n, _)| (f.to_string(), *n)).collect();
    assert_eq!(
        found, known,
        "look at what the new thread may take outside of a job, then write it down in THREADS"
    );
}

/// A session looks at the words of a command before it knows whether that is one, and nothing is refused there: it makes
/// texts of them by `cmd::word` and `text` only, which have a limit.
#[test]
fn a_session_makes_no_long_texts() {
    let file = Path::new(env!("CARGO_MANIFEST_DIR")).join("../cdb-kv/src/session.rs");
    let text = std::fs::read_to_string(file).expect("the source");
    let n = code(&text).filter(|l| l.contains("from_utf8_lossy(")).count();
    assert_eq!(n, 1, "use `cmd::word` or `text`");
}
