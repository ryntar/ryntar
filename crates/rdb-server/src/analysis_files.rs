//! Word lists, synonyms and user dictionaries from files (`stopwords_path`, `synonyms_path`,
//! `user_dictionary`, …). Paths are relative to the configuration directory (`--path-conf`).
//!
//! A path arrives over the REST API, so it must not lead out of that directory: absolute paths, `..` and
//! symbolic links that leave it are refused, only regular files of a limited size are read, and no error shows
//! what is in a file. The contents are kept with the settings of the index: an index goes on with the words it
//! was made with when a file changes or disappears.
use crate::btree::BTreeMap;
use crate::error::{EsError, EsResult};
use base64::Engine;
use rdb_common::sync::{Arc, OnceLock, RwLock};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{json, Value as J};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};

/// The largest file read.
const MAX_FILE: u64 = 5 << 20;
/// The most an index keeps, all its files together.
pub(crate) const MAX_TOTAL: usize = 10 << 20;

/// The rules of a synonym set (`_synonyms`) by its name, one on a line; none: there is no such set.
pub type Sets<'a> = &'a dyn Fn(&str) -> Option<String>;

/// The settings that name a file.
const SETTINGS: [&str; 12] = [
    "synonyms_path",
    "stopwords_path",
    "keywords_path",
    "rules_path",
    "mappings_path",
    "word_list_path",
    "keep_words_path",
    "protected_words_path",
    "type_table_path",
    "articles_path",
    "stoptags_path",
    "user_dictionary",
];

/// The files an index was made with: path as the settings give it → text (lines end in `\n`). One that was read again
/// for the filters that take new words at search time is there beside it, under [`again`]: an analyzer that documents are
/// indexed with may have a filter of the same file, and goes on with the words of before. The rules of synonym sets are
/// there under [`of_set`].
#[derive(Clone, Default)]
pub struct Files(Arc<Kept>);

#[derive(Default)]
struct Kept {
    texts: BTreeMap<String, String>,
    /// the texts as they are stored, once asked for (the catalog is written often)
    packed: OnceLock<String>,
}

/// The names only: what is in a file is shown nowhere.
impl std::fmt::Debug for Files {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_set().entries(self.0.texts.keys()).finish()
    }
}

impl PartialEq for Files {
    fn eq(&self, other: &Files) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || self.0.texts == other.0.texts
    }
}

impl Files {
    fn new(texts: BTreeMap<String, String>) -> Files {
        Files(Arc::new(Kept {
            texts,
            packed: OnceLock::new(),
        }))
    }
    pub fn is_empty(&self) -> bool {
        self.0.texts.is_empty()
    }
    #[cfg(test)]
    pub fn get(&self, path: &str) -> Option<&str> {
        self.0.texts.get(path).map(String::as_str)
    }
    /// The text of `path` for the filter `d`.
    pub fn of(&self, d: &J, path: &str) -> Option<&str> {
        let newer = is_updateable(d).then(|| self.0.texts.get(&again(path))).flatten();
        newer.or_else(|| self.0.texts.get(path)).map(String::as_str)
    }
    /// The rules of the synonym set `name`.
    pub fn set(&self, name: &str) -> Option<&str> {
        self.0.texts.get(&of_set(name)).map(String::as_str)
    }
    /// These files and those that [`collect_updateable`] read again. Of the sets those of now are all.
    pub fn updated(&self, newer: &Files) -> Files {
        let is_set = |k: &str| k.starts_with("\0\0");
        let mut all = self.0.texts.clone();
        all.retain(|k, _| !is_set(k));
        let name = |k: &String| if is_set(k) { k.clone() } else { again(k) };
        all.extend(newer.0.texts.iter().map(|(k, v)| (name(k), v.clone())));
        Files::new(all)
    }
    /// These files with those of `other` in place of the ones of the same path.
    pub fn with(&self, other: &Files) -> Files {
        let mut all = self.0.texts.clone();
        all.extend(other.0.texts.iter().map(|(k, v)| (k.clone(), v.clone())));
        Files::new(all)
    }
    #[cfg(test)]
    pub fn made_of(files: &[(&str, &str)]) -> Files {
        Files::new(files.iter().map(|(p, t)| (p.to_string(), t.to_string())).collect())
    }
}

/// Stored as one compressed string: the settings of an index are read and written as JSON.
impl Serialize for Files {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::Error;
        if self.is_empty() {
            return s.serialize_str("");
        }
        if let Some(packed) = self.0.packed.get() {
            return s.serialize_str(packed);
        }
        let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        let text = serde_json::to_vec(&self.0.texts).map_err(S::Error::custom)?;
        if text.len() > MAX_STORED {
            return Err(S::Error::custom(
                "the analysis files are too large to be stored with the index",
            ));
        }
        z.write_all(&text).map_err(S::Error::custom)?;
        let packed = z.finish().map_err(S::Error::custom)?;
        let packed = base64::engine::general_purpose::STANDARD.encode(packed);
        s.serialize_str(self.0.packed.get_or_init(|| packed))
    }
}

/// The files as JSON: twice [`MAX_TOTAL`] (those read again beside those kept), a character of which takes at most six
/// bytes (`\u0001`), and their names.
const MAX_STORED: usize = 13 * MAX_TOTAL;

impl<'de> Deserialize<'de> for Files {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Files, D::Error> {
        use serde::de::Error;
        let s = String::deserialize(d)?;
        if s.is_empty() {
            return Ok(Files::default());
        }
        let packed = base64::engine::general_purpose::STANDARD
            .decode(s)
            .map_err(D::Error::custom)?;
        let mut text = Vec::new();
        // (a snapshot of another cluster is not trusted to be of the right size)
        flate2::read::ZlibDecoder::new(&packed[..])
            .take(MAX_STORED as u64 + 1)
            .read_to_end(&mut text)
            .map_err(D::Error::custom)?;
        if text.len() > MAX_STORED {
            return Err(D::Error::custom(
                "the analysis files are larger than any this server stores",
            ));
        }
        Ok(Files::new(crate::jsonin::from_slice(&text).map_err(D::Error::custom)?))
    }
}

static DIRECTORY: RwLock<Option<PathBuf>> = RwLock::new(None);

/// Held by the tests that set what is one for the process: this directory, the policy of repositories.
#[cfg(test)]
pub(crate) static ALONE: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Sets the configuration directory at the start of a server (`Config::path_conf`); none: no file is read.
pub fn configure(dir: Option<&Path>) -> EsResult<()> {
    let found = match dir {
        None => None,
        Some(d) => {
            let shown = d.display();
            let canonical = std::fs::canonicalize(d)
                .map_err(|e| EsError::illegal(format!("the configuration directory [{shown}] cannot be used: {e}")))?;
            if !canonical.is_dir() {
                return Err(EsError::illegal(format!(
                    "the configuration directory [{shown}] is not a directory"
                )));
            }
            Some(canonical)
        }
    };
    *DIRECTORY.write().unwrap_or_else(|e| e.into_inner()) = found;
    Ok(())
}

fn directory() -> Option<PathBuf> {
    DIRECTORY.read().unwrap_or_else(|e| e.into_inner()).clone()
}

/// When the file `path` names under the configuration directory was changed; `None` when it is not there.
pub fn changed(path: &str) -> Option<std::time::SystemTime> {
    let base = directory()?;
    let full = std::fs::canonicalize(base.join(path)).ok()?;
    let kind = std::fs::metadata(&full).ok()?;
    (full.starts_with(&base) && kind.is_file()).then(|| kind.modified().ok())?
}

/// The text of the file `path` names under the configuration directory.
pub fn read(setting: &str, path: &str) -> EsResult<String> {
    let base = directory().ok_or_else(|| EsError::illegal("the server has no configuration directory"))?;
    read_under(&base, setting, path)
}

/// A directory in the configuration directory.
pub fn below(name: &str) -> Option<PathBuf> {
    Some(directory()?.join(name))
}

/// The text of the file `path` names under `base` (a canonical path).
fn read_under(base: &Path, setting: &str, path: &str) -> EsResult<String> {
    let denied = || EsError::illegal(format!("Access denied trying to read file {setting}: {path}"));
    let failed = |e: &std::io::Error| {
        let mut err = EsError::illegal(format!("IOException while reading {setting}: {path}"));
        let typ = match e.kind() {
            std::io::ErrorKind::NotFound => "no_such_file_exception",
            _ => "i_o_exception",
        };
        let why = match e.kind() {
            std::io::ErrorKind::IsADirectory => "Is a directory",
            _ => path,
        };
        err.extra
            .push(("caused_by".into(), json!({"type": typ, "reason": why})));
        err
    };
    let relative = Path::new(path);
    if path.is_empty()
        || path.contains('\0')
        || !relative
            .components()
            .all(|c| matches!(c, Component::Normal(_) | Component::CurDir))
    {
        return Err(denied());
    }
    let full = std::fs::canonicalize(base.join(relative)).map_err(|e| failed(&e))?;
    if !full.starts_with(base) {
        return Err(denied());
    }
    // (not a link any more, and a pipe must not block the open)
    use std::os::unix::fs::OpenOptionsExt;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&full)
        .map_err(|e| failed(&e))?;
    let kind = file.metadata().map_err(|e| failed(&e))?;
    if kind.is_dir() {
        return Err(failed(&std::io::ErrorKind::IsADirectory.into()));
    }
    if !kind.is_file() {
        return Err(EsError::illegal(format!("{setting}: {path} is not a regular file")));
    }
    let mut bytes = Vec::new();
    file.take(MAX_FILE + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| failed(&e))?;
    if bytes.len() as u64 > MAX_FILE {
        return Err(EsError::illegal(format!(
            "{setting}: {path} is larger than {} MB, the most a file of an analyzer may have",
            MAX_FILE >> 20
        )));
    }
    let text = String::from_utf8(bytes).map_err(|_| {
        EsError::illegal(format!(
            "Unsupported character encoding detected while reading {setting}: {path} - files must be UTF-8 encoded"
        ))
    })?;
    Ok(match text.contains('\r') {
        true => text.replace("\r\n", "\n").replace('\r', "\n"),
        false => text,
    })
}

/// The files named in analysis settings, each as (setting, path).
fn named<'a>(v0: &'a J, out: &mut Vec<(&'a str, &'a str)>) {
    match v0 {
        J::Object(o) => {
            for (k, v) in o {
                match v {
                    // (a set goes before a file, which is not looked for)
                    J::String(_) if k == "synonyms_path" && set_names(v0).is_some() => {}
                    J::String(path) if SETTINGS.contains(&k.as_str()) => out.push((k, path)),
                    v => named(v, out),
                }
            }
        }
        J::Array(a) => a.iter().for_each(|v| named(v, out)),
        _ => {}
    }
}

/// The sets a synonym filter takes its rules from, if it does: rules of its own go before them.
pub fn set_names(d: &J) -> Option<Vec<String>> {
    if !matches!(d.get("type")?.as_str()?, "synonym" | "synonym_graph")
        || d.get("synonyms").is_some_and(|v| !v.is_null())
    {
        return None;
    }
    let text = |v: &J| v.as_str().map_or_else(|| v.to_string(), String::from);
    match d.get("synonyms_set")? {
        J::Null | J::Object(_) => None,
        J::Array(a) => Some(a.iter().filter(|v| !v.is_null()).map(text).collect()),
        v => {
            let names = text(v);
            let names = names.split(',').map(|n| n.trim_matches(|c| c <= ' '));
            Some(names.filter(|n| !n.is_empty()).map(String::from).collect())
        }
    }
}

/// The names of all synonym sets the analysis settings name.
pub fn sets_of(analysis: &J) -> Vec<String> {
    fn look(v: &J, out: &mut Vec<String>) {
        match v {
            J::Object(o) => match set_names(v) {
                Some(names) => out.extend(names),
                None => o.values().for_each(|v| look(v, out)),
            },
            J::Array(a) => a.iter().for_each(|v| look(v, out)),
            _ => {}
        }
    }
    let mut out = Vec::new();
    look(analysis, &mut out);
    out.sort();
    out.dedup();
    out
}

/// Whether a filter that is not `lenient` takes its rules from the synonym set `name`.
fn strict_about(v: &J, name: &str) -> bool {
    match v {
        J::Object(o) => match set_names(v) {
            Some(names) => {
                let lenient = o
                    .get("lenient")
                    .map_or(is_updateable(v), |l| *l == true || *l == "true");
                !lenient && names.iter().any(|n| n == name)
            }
            None => o.values().any(|v| strict_about(v, name)),
        },
        J::Array(a) => a.iter().any(|v| strict_about(v, name)),
        _ => false,
    }
}

/// The analyzers with a filter that takes new words, and takes them from `resource`: a file, or a synonym set.
pub fn analyzers_with(analysis: &J, resource: &str) -> Vec<String> {
    let takes = |d: &J| {
        let sets = set_names(d);
        is_updateable(d)
            && match &sets {
                Some(sets) => sets.iter().any(|s| s == resource),
                None => SETTINGS.iter().any(|s| d.get(s).is_some_and(|p| p == resource)),
            }
    };
    let filters = |a: &J| -> bool {
        let list = a.get("filter");
        let list = list.map_or(&[][..], |f| f.as_array().map_or(std::slice::from_ref(f), Vec::as_slice));
        list.iter().any(|f| match f {
            J::String(name) => analysis.get("filter").and_then(|d| d.get(name)).is_some_and(takes),
            d => takes(d),
        })
    };
    let all = analysis.get("analyzer").and_then(J::as_object);
    let mut names: Vec<String> = all
        .into_iter()
        .flatten()
        .filter(|(_, a)| filters(a))
        .map(|(n, _)| n.clone())
        .collect();
    names.sort();
    names
}

/// A filter that takes a file or a list, not both, says so before the file is looked for.
fn one_list(v: &J) -> EsResult<()> {
    let Some(o) = v.as_object() else { return Ok(()) };
    let present = |k: &str| o.get(k).is_some_and(|v| !v.is_null());
    if o.get("type").and_then(|t| t.as_str()) == Some("keep") && present("keep_words") && present("keep_words_path") {
        return Err(EsError::illegal(
            "keep requires either `keep_words` or `keep_words_path` to be configured",
        ));
    }
    o.values().try_for_each(one_list)
}

/// Reads the files and the synonym sets the analysis settings name.
pub fn collect(analysis: &J, sets: Sets) -> EsResult<Files> {
    let files = collect_files(analysis)?;
    let names = sets_of(analysis);
    if names.is_empty() {
        return Ok(files);
    }
    let mut all = files.0.texts.clone();
    let mut total: usize = all.values().map(String::len).sum();
    for name in names {
        // (one that is not there has no rules, until it is; a filter that is not lenient wants it there)
        let Some(text) = sets(&name) else {
            if strict_about(analysis, &name) {
                return Err(EsError::illegal(format!("synonyms set [{name}] not found")));
            }
            continue;
        };
        total += text.len();
        if total > MAX_TOTAL {
            return Err(too_large());
        }
        all.insert(of_set(&name), text);
    }
    Ok(Files::new(all))
}

fn too_large() -> EsError {
    EsError::illegal(format!(
        "the files and synonym sets of the analyzers are larger than {} MB together",
        MAX_TOTAL >> 20
    ))
}

fn collect_files(analysis: &J) -> EsResult<Files> {
    one_list(analysis)?;
    let mut paths = Vec::new();
    named(analysis, &mut paths);
    if paths.is_empty() {
        return Ok(Files::default());
    }
    let base = directory().ok_or_else(|| {
        EsError::illegal(format!(
            "[{}] names a file, and the server has no configuration directory: start it with --path-conf",
            paths[0].0
        ))
    })?;
    collect_under(&base, &paths)
}

/// The name of a file that was read again. (No path of a file has such a character.)
fn again(path: &str) -> String {
    format!("\0{path}")
}

/// The name of the rules of a synonym set.
fn of_set(name: &str) -> String {
    format!("\0\0{name}")
}

fn is_updateable(d: &J) -> bool {
    match d.get("updateable") {
        Some(J::Bool(b)) => *b,
        Some(v) => v.as_str() == Some("true"),
        None => false,
    }
}

/// Reads again the files and sets of the filters that take new words at search time (`updateable`).
pub fn collect_updateable(analysis: &J, sets: Sets) -> EsResult<Files> {
    let named = |of: &str| {
        analysis
            .get(of)
            .and_then(|f| f.as_object())
            .into_iter()
            .flat_map(|f| f.values())
    };
    // (a definition may also stand in the filter list of an analyzer)
    let inline = named("analyzer")
        .chain(named("normalizer"))
        .filter_map(|a| a.get("filter"))
        .flat_map(|f| f.as_array().map_or(std::slice::from_ref(f), Vec::as_slice));
    let updateable: Vec<J> = named("filter")
        .chain(inline)
        .filter(|d| is_updateable(d))
        .cloned()
        .collect();
    collect(&J::Array(updateable), sets)
}

fn collect_under(base: &Path, paths: &[(&str, &str)]) -> EsResult<Files> {
    let mut files = BTreeMap::new();
    let mut total = 0;
    for (setting, path) in paths {
        if files.contains_key(*path) {
            continue;
        }
        let text = read_under(base, setting, path)?;
        total += text.len();
        if total > MAX_TOTAL {
            return Err(too_large());
        }
        files.insert(path.to_string(), text);
    }
    Ok(Files::new(files))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_path_stays_in_the_configuration_directory() {
        let root = std::env::temp_dir().join(format!("ryntar-conf-{}", std::process::id()));
        let conf = root.join("conf");
        std::fs::create_dir_all(conf.join("analysis")).unwrap();
        std::fs::write(root.join("secret.txt"), "secret").unwrap();
        std::fs::write(conf.join("analysis/words.txt"), "one\r\ntwo\rthree").unwrap();
        std::fs::write(conf.join("latin1.txt"), [b'a', 0xE9]).unwrap();
        std::fs::write(conf.join("large.txt"), vec![b'a'; MAX_FILE as usize + 1]).unwrap();
        std::os::unix::fs::symlink(root.join("secret.txt"), conf.join("out.txt")).unwrap();
        std::os::unix::fs::symlink(&root, conf.join("up")).unwrap();
        std::os::unix::fs::symlink(conf.join("analysis/words.txt"), conf.join("in.txt")).unwrap();
        let base = std::fs::canonicalize(&conf).unwrap();
        let read = |p: &str| read_under(&base, "stopwords_path", p).map_err(|e| e.reason);
        assert_eq!(read("analysis/words.txt").unwrap(), "one\ntwo\nthree");
        assert_eq!(read("./in.txt").unwrap(), "one\ntwo\nthree");
        let absolute = root.join("secret.txt").display().to_string();
        for p in [
            "../secret.txt",
            "analysis/../../secret.txt",
            &absolute,
            "out.txt",
            "up/secret.txt",
            "",
            "a\0b",
        ] {
            assert_eq!(
                read(p).unwrap_err(),
                format!("Access denied trying to read file stopwords_path: {p}")
            );
        }
        assert_eq!(
            read("none.txt").unwrap_err(),
            "IOException while reading stopwords_path: none.txt"
        );
        for p in ["analysis", "latin1.txt", "large.txt"] {
            assert!(read(p).is_err(), "{p}");
        }
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn updateable_definitions_are_found_in_filter_lists_too() {
        let dir = std::env::temp_dir().join(format!("ryntar-inline-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        for f in ["a", "b", "c", "d"] {
            std::fs::write(dir.join(f), f).unwrap();
        }
        let _alone = ALONE.lock().unwrap_or_else(|e| e.into_inner());
        let was = directory();
        configure(Some(&dir)).unwrap();
        let of =
            |path: &str, updateable: bool| json!({"type": "synonym", "synonyms_path": path, "updateable": updateable});
        let files = collect_updateable(
            &json!({
                "filter": {"f": of("a", true)},
                "analyzer": {"x": {"filter": ["f", of("b", true), of("c", false)]}, "y": {"filter": of("d", true)}},
            }),
            &|_| None,
        );
        *DIRECTORY.write().unwrap() = was;
        std::fs::remove_dir_all(&dir).unwrap();
        let files = files.unwrap();
        assert_eq!(
            ["a", "b", "c", "d"].map(|p| files.get(p).is_some()),
            [true, true, false, true]
        );
    }

    #[test]
    fn files_survive_serialization() {
        let files = Files::made_of(&[("a.txt", "один\nдва"), ("b/c.txt", "")]);
        let text = serde_json::to_string(&files).unwrap();
        let back: Files = crate::jsonin::from_str(&text).unwrap();
        assert_eq!(back.get("a.txt"), Some("один\nдва"));
        assert_eq!(back.get("b/c.txt"), Some(""));
        assert!(crate::jsonin::from_str::<Files>("\"\"").unwrap().is_empty());
    }
}
