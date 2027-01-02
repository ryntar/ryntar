//! Every place of the server whose allocations cannot be refused.
//!
//! What serves a client may be ended at any allocation that does not fit (`memgov`, `rdb_kv::refuse`): that is how it is
//! unless a place says otherwise. Those that do are in [`PLACES`], each with what keeps its memory small. A text a client
//! has sent, or as many things as it likes, has no business there: room for it is asked for before, or the work is left
//! to run outside. A new place fails this test until it is looked at and written down here.
//!
//! Two more kinds of work are not refused: what a request does after it began to change something (`commit`), which
//! `accounted.rs` holds against what was asked for, and the threads that serve no request and run no `memgov::job`. Those
//! are in [`THREADS`], and those that do a part of other work in [`PARTS`].
use rdb_common::btree::BTreeMap;
use std::path::Path;

/// File, what makes the place, how many there are, and why they take little or what they take was asked for before.
const PLACES: &[(&str, &str, usize, &str)] = &[
    // locks and drops of the common crate
    ("rdb-common/src/sync.rs", "Firm::new(", 9, "the guards of the locks themselves, and what runs once"),
    ("rdb-common/src/sync.rs", "firm(", 1, "a value that is made once"),
    ("rdb-common/src/btree.rs", "firm(", 6, "one node; the nodes of a copy are asked for before (`many`)"),
    // kv
    ("rdb-kv/src/ctx.rs", "Firm::new(", 1, "an expired key is removed: its record was asked for with the command"),
    (
        "rdb-kv/src/db.rs",
        "accepted(",
        1,
        "the names of a 1024th of the keys, for a snapshot: only where `refuse::left` has room for them, else the snapshot \
         fails",
    ),
    (
        "rdb-kv/src/lib.rs",
        "Firm::new(",
        11,
        "records of a change into the journal, asked for by `refuse::copies` (`accounted.rs` holds the two against each \
         other); flags, hashes and wakes after it; one key is evicted. Notifications are made outside, each on its own",
    ),
    ("rdb-kv/src/lib.rs", "refuse::whole(", 1, "the keys of a snapshot in the place of others: one record at a time"),
    (
        "rdb-kv/src/lib.rs",
        "refuse::stored(",
        1,
        "what is on the disk, when the server starts: one record at a time, and no more than it had when it was accepted",
    ),
    ("rdb-kv/src/lib.rs", "accepted(", 1, "records of a primary: they were accepted there"),
    ("rdb-kv/src/pubsub.rs", "firm(", 1, "one short message, that the primary is another one"),
    ("rdb-kv/src/replica.rs", "accepted(", 1, "the copy of a primary"),
    ("rdb-kv/src/script.rs", "Firm::new(", 1, "the records of a script, as in `lib.rs`"),
    (
        "rdb-kv/src/script.rs",
        "refuse::whole(",
        5,
        "nothing is thrown through Lua: it has a limit of its own, texts leave it by `taken` and `said`, its replies by \
         `from_lua`, lists of those by `more_room`",
    ),
    // server
    ("rdb-server/src/byquery.rs", "unstoppable(", 6, "the numbers of an answer and of a task, a refresh, one error"),
    ("rdb-server/src/embed.rs", "unstoppable(", 1, "code of the program; its requests run on their own"),
    ("rdb-server/src/http.rs", "unstoppable(", 1, "a part of an answer is compressed, in a buffer of its size"),
    ("rdb-server/src/http.rs", "Firm::new(", 1, "the times of an answer"),
    ("rdb-server/src/sql.rs", "Firm::new(", 1, "a point in time of `_sql` is closed: one entry taken out, or the names of its shards"),
    ("rdb-server/src/kvglue.rs", "unstoppable(", 1, "`refuse::whole`"),
    ("rdb-server/src/kvglue.rs", "accepted(", 1, "`refuse::accepted`"),
    ("rdb-server/src/kvglue.rs", "acknowledged(", 1, "`refuse::stored`"),
    (
        "rdb-server/src/mapvalues_tests.rs",
        "acknowledged(",
        1,
        "a test: a document that an older version took",
    ),
    (
        "rdb-server/src/mcp.rs",
        "unstoppable(",
        2,
        "nothing is thrown through the interpreter: it has a limit of its own, for which there was room when it began \
         (`memory_for`), the length of a program too, and all texts that leave it are measured in its prelude",
    ),
    ("rdb-server/src/pools.rs", "unstoppable(", 1, "threads are started"),
    ("rdb-server/src/analysis.rs", "acknowledged(", 1, "a text of a stored document, one at a time in the process"),
    (
        "rdb-server/src/api.rs",
        "acknowledged(",
        2,
        "the catalog at the start, and each index of it",
    ),
    (
        "rdb-server/src/snaprestore.rs",
        "acknowledged(",
        1,
        "the mapping of an index that a snapshot has, read before",
    ),
    (
        "rdb-server/src/edge_tests.rs",
        "acknowledged(",
        1,
        "a test: a mapping that an older version took",
    ),
    (
        "rdb-server/src/cluster.rs",
        "acknowledged(",
        5,
        "indices of the cluster state and their mappings, the journal at the start, an operation that is done",
    ),
    (
        "rdb-server/src/cluster.rs",
        "Firm::new(",
        3,
        "the ids of contexts, the outcome of a bulk request",
    ),
    (
        "rdb-server/src/cluster.rs",
        "unstoppable(",
        3,
        "a shard is published or reset, but the manifest it reads may be refused; operations that are done go to the \
         replicas, asked for in `shard_bulk`",
    ),
    (
        "rdb-server/src/enrich.rs",
        "Firm::new(",
        1,
        "the index of an execution that failed goes again: its name, and the catalog as with every index that is deleted",
    ),
    ("rdb-server/src/index.rs", "accepted(", 1, "a stored document"),
    ("rdb-server/src/index.rs", "unstoppable(", 1, "the refresh of an index that nobody searched for long"),
    (
        "rdb-server/src/index.rs",
        "acknowledged(",
        2,
        "the journal of a single node at the start: batch by batch, and the buffers are written out as they fill",
    ),
    ("rdb-server/src/journal.rs", "step(", 1, "a sync of what is in the queue of the journal"),
    ("rdb-server/src/index.rs", "Firm::new(", 6, "a segment that is there, one that failed or an index given up: the names of its files"),
    ("rdb-server/src/util.rs", "firm(", 3, "the tables of one regular expression, which has a limit"),
    ("rdb-server/src/snapclone.rs", "step(", 1, "as in `snapshot.rs`: a description whose text was made and asked for before"),
    ("rdb-server/src/snapverify.rs", "unstoppable(", 1, "the numbers of a task, while threads are waited for"),
    (
        "rdb-server/src/snapanalyze.rs",
        "unstoppable(",
        1,
        "what an analysis wrote is deleted: room for the names was asked for before it was written",
    ),
    ("rdb-server/src/snapshot.rs", "step(", 4, "a marker or a description whose text was made and asked for before"),
    ("rdb-server/src/snaprepo.rs", "step(", 4, "a marker is written or removed"),
    (
        "rdb-server/src/snaprestore.rs",
        "step(",
        4,
        "what is left of a restore is removed; the state of a snapshot is read outside, and each part of it is put in its \
         place by a request",
    ),
    ("rdb-server/src/obs.rs", "Firm::new(", 2, "one span of a trace; the series of an index are dropped"),
    ("rdb-server/src/painless/held.rs", "Firm::new(", 1, "values are freed"),
    ("rdb-server/src/textfmt.rs", "Firm::new(", 1, "up to three scratch files of one text index are deleted"),
    ("rdb-server/src/percolate.rs", "Firm::new(", 1, "a temporary index is deleted"),
];

/// File, how many threads are started in it, and what keeps small what they take outside of a request or a job.
const THREADS: &[(&str, usize, &str)] = &[
    (
        "rdb-kv/src/cluster.rs",
        3,
        "messages for other nodes, from lines that have a limit",
    ),
    ("rdb-kv/src/cpufit.rs", 1, "numbers"),
    ("rdb-kv/src/db.rs", 1, "memory is freed"),
    (
        "rdb-kv/src/lib.rs",
        4,
        "the journal, the connections that come, the expiry of single keys; a snapshot reads a part of the names at a \
         time, asked for by `refuse::fits`",
    ),
    ("rdb-kv/src/pubsub.rs", 1, "a queue that has a limit is written"),
    (
        "rdb-kv/src/replica.rs",
        2,
        "the bytes of the primary go to a file; numbers",
    ),
    (
        "rdb-kv/src/session.rs",
        1,
        "connections: each command is a `refuse::run`",
    ),
    ("rdb-server/src/asyncs.rs", 1, "a job; its answer is moved, not copied"),
    (
        "rdb-server/src/attachment.rs",
        3,
        "a file is read as a part of its request (`along`, `guarded`); the other two are in the process that reads one file, \
         which has a limit of its own: a clock, and the reader",
    ),
    (
        "rdb-server/src/cluster.rs",
        6,
        "loops whose steps are jobs; the recovery of a shard; what is released; a copy that is emptied; the wait for another node, whose answer is \
         read by the search",
    ),
    (
        "rdb-server/src/embed.rs",
        1,
        "loops whose steps are jobs, and `http-accept`",
    ),
    ("rdb-server/src/http.rs", 2, "connections: each request is one; and the end of those there is no room for, with a buffer of 4 KiB"),
    (
        "rdb-server/src/transform/run.rs",
        1,
        "a pass whose steps are jobs; what it keeps between them is a definition and the keys of one bucket",
    ),
    ("rdb-server/src/index.rs", 1, "a batch that was accepted is written out"),
    (
        "rdb-server/src/kvglue.rs",
        7,
        "hashes and sinks: what they read is a job or `guarded_reading`; who is the primary of what",
    ),
    (
        "rdb-server/src/obs.rs",
        2,
        "lines and spans that wait in queues with a limit in bytes; the text of a batch of spans is a job",
    ),
    ("rdb-server/src/painless.rs", 1, "a test"),
    ("rdb-server/src/painless/hold.rs", 1, "a test"),
    (
        "rdb-server/src/raft.rs",
        4,
        "messages of the masters, which have a limit; the state, which is there already, is written to the disk",
    ),
    ("rdb-server/src/snaprepo.rs", 1, "a marker is written again and again"),
    (
        "rdb-server/src/snapshot.rs",
        2,
        "jobs; and the manifest of one shard at a time",
    ),
    ("rdb-server/src/tasks.rs", 1, "a job"),
    ("rdb-server/src/util.rs", 1, "a number goes on"),
    ("rdb-server/src/vectors.rs", 1, "a graph asks for its memory"),
    ("rdb-server/src/main.rs", 1, "a signal"),
];

/// File, how many times it starts threads for a part of its work (`scope`, `side_by_side`, `at_most`) or a pool, and why
/// these take little or may be refused: a thread is not stoppable because the one that started it is.
const PARTS: &[(&str, usize, &str)] = &[
    ("rdb-kv/src/pubsub.rs", 1, "a message that is made already goes into queues that have a limit"),
    ("rdb-kv/src/replica.rs", 1, "the copy for a replica is written to a file, through one buffer"),
    ("rdb-server/src/api.rs", 1, "refreshes of indices: they write out what was accepted"),
    ("rdb-server/src/attachment.rs", 1, "`along`, `guarded`"),
    ("rdb-server/src/cluster.rs", 10, "searches and numbers of shards: `along`; pings; messages that are made once for all who get them; operations that `send_ops` asked for; short questions to each shard"),
    ("rdb-server/src/dashboard.rs", 1, "`along`"),
    ("rdb-server/src/embed.rs", 2, "the pool of the searches, whose threads may always be refused; merges, which ask for their memory"),
    ("rdb-server/src/esql_rows.rs", 1, "pages of shards, which have a limit in bytes; they are taken apart in `guarded_reading`"),
    ("rdb-server/src/hnsw.rs", 1, "`along`, `guarded`"),
    ("rdb-server/src/http.rs", 1, "parts of an answer are compressed, each in a buffer of its size"),
    ("rdb-server/src/index.rs", 6, "`off_pool`: `along`, and its pool as the caller; builds and refreshes of what was accepted; merges, which ask for their memory"),
    ("rdb-server/src/journal.rs", 1, "syncs of journals, which wait for the disk and take nothing: `step`"),
    ("rdb-server/src/layout.rs", 1, "`along`"),
    ("rdb-server/src/painless/frozen.rs", 1, "`along`: a deep state of a script is written or read while the caller waits"),
    ("rdb-server/src/pools.rs", 1, "pools whose threads may always be refused"),
    ("rdb-server/src/raft.rs", 1, "short messages while a long one is on its way"),
    ("rdb-server/src/snaprepo.rs", 1, "as the caller: `stoppable`, `guarded`"),
    ("rdb-server/src/snaprestore.rs", 1, "files are copied piece by piece, by as many threads as `copiers` has memory for"),
    ("rdb-server/src/snapshot.rs", 1, "files are copied piece by piece, by as many threads as `copiers` has memory for"),
    ("rdb-server/src/snapanalyze.rs", 6, "reads and writes of an analysis, each with a few buffers that `room` has reserved; deletions; short messages"),
    ("rdb-server/src/snapverify.rs", 1, "`guarded_reading`; the analysis of a repository runs its tasks by it as well"),
];

const MARKS: [&str; 8] = [
    "Firm::new(",
    "firm(",
    "step(",
    "unstoppable(",
    "refuse::whole(",
    "refuse::stored(",
    "acknowledged(",
    "accepted(",
];

/// The lines of a file without its tests, comments and definitions.
fn code(text: &str) -> impl Iterator<Item = &str> {
    // (a module of tests ends with the first line that is only a brace; one in a file of its own is that line)
    fn parts<'a>(text: &'a str, begin: &'static str, end: &'static str) -> impl Iterator<Item = &'a str> {
        text.split(begin).enumerate().map(move |(i, p)| match i {
            0 => p,
            _ if p.lines().next().is_some_and(|l| l.ends_with(';')) => p,
            _ => p.split_once(end).map_or("", |x| x.1),
        })
    }
    let code = parts(text, "\n#[cfg(test)]\nmod ", "\n}\n");
    // (those of a module inside of the file)
    let code = code.flat_map(|p| parts(p, "\n    #[cfg(test)]\n    mod ", "\n    }\n"));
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
            if matches!(name.as_str(), "rdb-server/src/memgov.rs" | "rdb-kv/src/refuse.rs") {
                continue;
            }
            each(&name, &std::fs::read_to_string(&p).expect("a source"));
        }
    }
}

/// Each file of the crates that serve clients.
fn sources(each: &mut dyn FnMut(&str, &str)) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().expect("the crates");
    for c in ["rdb-common", "rdb-kv", "rdb-server"] {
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
        // (how a thread is started, and what files of tests do)
        const NONE: [&str; 7] = [
            "rdb-server/src/snapanalyze_tests.rs",
            "rdb-server/src/snapverify_tests.rs",
            "rdb-common/src/thread.rs",
            "rdb-server/src/snaptests.rs",
            "rdb-server/src/remote_tests.rs",
            "rdb-server/src/semantic_tests.rs",
            "rdb-server/src/low_index_tests.rs",
        ];
        if n > 0 && !NONE.contains(&name) {
            found.insert(name.to_string(), n);
        }
    });
    let known: BTreeMap<_, _> = THREADS.iter().map(|(f, n, _)| (f.to_string(), *n)).collect();
    assert_eq!(
        found, known,
        "look at what the new thread may take outside of a job, then write it down in THREADS"
    );
}

#[test]
fn every_thread_that_does_a_part_is_known() {
    const STARTS: [&str; 4] = [
        "thread::scope(",
        "thread::side_by_side(",
        "thread::at_most(",
        "ThreadPoolBuilder::new()",
    ];
    let mut found = BTreeMap::new();
    sources(&mut |name, text| {
        let n: usize = code(text)
            .map(|l| STARTS.iter().map(|s| l.matches(s).count()).sum::<usize>())
            .sum();
        let last = name.rsplit('/').next().unwrap_or("");
        let tests = last.ends_with("tests.rs") || matches!(last, "oracle.rs" | "regress.rs");
        if n > 0 && !tests && name != "rdb-common/src/thread.rs" {
            found.insert(name.to_string(), n);
        }
    });
    let known: BTreeMap<_, _> = PARTS.iter().map(|(f, n, _)| (f.to_string(), *n)).collect();
    assert_eq!(
        found, known,
        "give the new threads `memgov::along` where a request starts them, then write them down in PARTS"
    );
}

/// A session looks at the words of a command before it knows whether that is one, and nothing is refused there: it makes
/// texts of them by `cmd::word` and `text` only, which have a limit.
#[test]
fn a_session_makes_no_long_texts() {
    let file = Path::new(env!("CARGO_MANIFEST_DIR")).join("../rdb-kv/src/session.rs");
    let text = std::fs::read_to_string(file).expect("the source");
    let n = code(&text).filter(|l| l.contains("from_utf8_lossy(")).count();
    assert_eq!(n, 1, "use `cmd::word` or `text`");
}
