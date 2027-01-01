//! The working name of the project ("coredb", crates `cdb-*`) is gone. It stays in what is written on disks and sent
//! between nodes of different versions, which is all named here.
use std::path::Path;

/// The file, and what it holds of the old name.
const STAYS: &[(&str, &str)] = &[
    ("crates/rdb-format/src/segment.rs", "CDBSEG"), // the first and last bytes of every segment file
    ("crates/rdb-server/src/cluster.rs", "cdbS"),   // scroll ids: an older node may have to read them
    ("crates/rdb-server/src/cluster.rs", "cdbP"),   // ids of points in time
    ("crates/rdb-server/src/scope.rs", "cdbP00"),
    ("crates/rdb-server/tests/cluster.rs", "cdbS00"),
    // what those who embed the crates have to change
    ("docs/releases/1.4.0.md", "`cdb-*` are `rdb-*`"),
    ("crates/rdb-common/tests/names.rs", ""),
];

fn read(dir: &Path, root: &Path, adrs: &[String], found: &mut Vec<String>) {
    for e in std::fs::read_dir(dir).expect("a directory").flatten() {
        let p = e.path();
        let name = p
            .strip_prefix(root)
            .expect("in there")
            .to_string_lossy()
            .replace('\\', "/");
        if p.is_dir() {
            let skipped = ["target", "vendor", ".git", "corpus", "data", "testdata", "node_modules"];
            if !skipped.iter().any(|s| e.file_name() == *s) {
                read(&p, root, adrs, found);
            }
            continue;
        }
        let Ok(text) = std::fs::read_to_string(&p) else {
            continue;
        };
        for (n, line) in text.lines().enumerate() {
            let low = line.to_lowercase();
            // (inside of a hexadecimal number it is none)
            let old = low.match_indices("cdb").any(|(i, _)| {
                let hex = |c: Option<char>| c.is_some_and(|c| c.is_ascii_hexdigit());
                !hex(low[..i].chars().next_back()) && !hex(low[i + 3..].chars().next())
            });
            for (i, _) in line.match_indices("ADR-") {
                let number: String = line[i + 4..].chars().take_while(char::is_ascii_digit).collect();
                if number.len() == 4 && !adrs.contains(&number) {
                    found.push(format!("{name}:{}: there is no ADR-{number}", n + 1));
                }
            }
            let known = STAYS.iter().any(|(f, what)| *f == name && line.contains(what));
            if (old || low.contains("coredb")) && !known {
                found.push(format!("{name}:{}: {}", n + 1, line.trim()));
            }
        }
    }
}

#[test]
fn the_working_name_is_gone_and_every_decision_named_is_there() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("the repository");
    let mut found = Vec::new();
    let adrs = std::fs::read_dir(root.join("docs/adr")).expect("the decisions");
    let adrs: Vec<String> = adrs
        .flatten()
        .filter_map(|e| Some(e.file_name().to_str()?.get(..4)?.to_string()))
        .collect();
    read(&root, &root, &adrs, &mut found);
    assert!(found.is_empty(), "{}", found.join("\n"));
}
