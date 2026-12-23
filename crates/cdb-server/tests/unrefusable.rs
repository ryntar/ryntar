//! Every place of the server whose allocations cannot be refused.
//!
//! What serves a client may be ended at any allocation that does not fit (`memgov`, `cdb_kv::refuse`): that is how it is
//! unless a place says otherwise. Those that do are in [`PLACES`], each with what keeps its memory small. A text a client
//! has sent, or as many things as it likes, has no business there: room for it is asked for before, or the work is left
//! to run outside. A new place fails this test until it is looked at and written down here.
use cdb_common::btree::BTreeMap;
use std::path::Path;

/// File, what makes the place, how many there are, and why they take little or what they take was asked for before.
const PLACES: &[(&str, &str, usize, &str)] = &[
    // locks and drops of the common crate
    ("cdb-common/src/sync.rs", "Firm::new(", 9, "the guards of the locks themselves, and what runs once"),
    // kv
    ("cdb-kv/src/ctx.rs", "Firm::new(", 1, "an expired key is removed: its record was asked for with the command"),
    (
        "cdb-kv/src/lib.rs",
        "Firm::new(",
        8,
        "records of a change into the journal, asked for by `refuse::copies`; flags, hashes and wakes after it. \
         Notifications are made outside, each on its own",
    ),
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
        "nothing is thrown through the interpreter: it has a limit of its own, the length of a program too, and all texts \
         that leave it are measured in its prelude",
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
    ("cdb-server/src/index.rs", "Firm::new(", 4, "a segment that is there: its struct, and the names of its files"),
    ("cdb-server/src/obs.rs", "Firm::new(", 1, "one span of a trace"),
    ("cdb-server/src/painless.rs", "Firm::new(", 1, "values are freed"),
    ("cdb-server/src/percolate.rs", "Firm::new(", 1, "a temporary index is deleted"),
];

const MARKS: [&str; 5] = [
    "Firm::new(",
    "unstoppable(",
    "refuse::whole(",
    "acknowledged(",
    "accepted(",
];

/// The code of a file without its tests, comments and definitions.
fn places(text: &str) -> Vec<&'static str> {
    // (a module of tests ends with the first line that is only a brace; one in a file of its own is that line)
    let parts = text.split("\n#[cfg(test)]\nmod ").enumerate();
    let code = parts.map(|(i, p)| match i {
        0 => p,
        _ if p.lines().next().is_some_and(|l| l.ends_with(';')) => p,
        _ => p.split_once("\n}\n").map_or("", |x| x.1),
    });
    let lines = code.flat_map(str::lines).map(|l| l.split("//").next().unwrap_or(l));
    let lines = lines.filter(|l| !l.contains("fn "));
    lines
        .flat_map(|l| {
            MARKS.into_iter().flat_map(move |m| {
                // (`is_accepted(`, `may_accepted(` are other names)
                let own = move |i: usize| !l[..i].ends_with(|c: char| c.is_alphanumeric() || c == '_');
                l.match_indices(m).filter(move |(i, _)| own(*i)).map(move |_| m)
            })
        })
        .collect()
}

fn read(dir: &Path, root: &Path, found: &mut BTreeMap<(String, &'static str), usize>) {
    for e in std::fs::read_dir(dir).expect("sources") {
        let p = e.expect("sources").path();
        if p.is_dir() {
            read(&p, root, found);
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
            for m in places(&std::fs::read_to_string(&p).expect("a source")) {
                *found.entry((name.clone(), m)).or_default() += 1;
            }
        }
    }
}

#[test]
fn every_place_that_refuses_nothing_is_known() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the crates")
        .to_path_buf();
    let mut found = BTreeMap::new();
    for c in ["cdb-common", "cdb-kv", "cdb-server"] {
        read(&root.join(c).join("src"), &root, &mut found);
    }
    let known: BTreeMap<_, _> = PLACES.iter().map(|(f, m, n, _)| ((f.to_string(), *m), *n)).collect();
    assert_eq!(
        found, known,
        "look at what the new place may take, then write it down in PLACES"
    );
}
