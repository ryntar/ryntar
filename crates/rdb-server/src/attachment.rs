//! The processor `attachment`: text and metadata out of a file that a document carries as Base64.
//!
//! Files are not trusted, and the libraries that read them are large. So each file is read by a process of its own,
//! which is the server's program started with [`COMMAND`]: it has a limit of memory and of time, and what goes wrong in
//! it is the error of one document. A program that has the server as a library names one in
//! [`crate::Config::read_files_with`]; without it files are read in the process of the server.
use crate::error::{EsError, EsResult};
use crate::memgov;
use ryntar_extract::{Document, Error, Limits};
use serde_json::{json, Value as J};
use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// The first argument of the program that reads one file.
pub const COMMAND: &str = "read-file";

/// The properties a definition may name, in the order in which Elasticsearch lists them.
const PROPERTIES: [&str; 28] = [
    "content",
    "title",
    "author",
    "keywords",
    "date",
    "content_type",
    "content_length",
    "language",
    "modified",
    "format",
    "identifier",
    "contributor",
    "coverage",
    "modifier",
    "creator_tool",
    "publisher",
    "relation",
    "rights",
    "source",
    "type",
    "description",
    "print_date",
    "metadata_date",
    "latitude",
    "longitude",
    "altitude",
    "rating",
    "comments",
];

/// The property of this name, in any case; the error lists them all.
pub fn property(name: &str) -> Result<&'static str, String> {
    let found = PROPERTIES.iter().find(|p| p.eq_ignore_ascii_case(name));
    found.copied().ok_or_else(|| {
        let all = PROPERTIES.map(str::to_uppercase).join(", ");
        format!("illegal field option [{name}]. valid values are [{all}]")
    })
}

/// How many characters are read without `indexed_chars`.
pub const USUAL_CHARS: i64 = 100_000;

/// Most text of a file, in bytes.
const MOST_TEXT: usize = 64 << 20;

/// The stack of the thread that reads a file: elements may lie deep in each other.
const STACK: usize = 16 << 20;

static PROGRAM: Mutex<Option<PathBuf>> = Mutex::new(None);

/// Files are read by this program from now on; without one, in this process.
pub fn read_with(program: Option<PathBuf>) {
    *PROGRAM.lock().unwrap_or_else(|p| p.into_inner()) = program;
}

/// Base64 as `java.util.Base64` takes it: the padding may be missing, nothing else.
pub fn decode(text: &str) -> EsResult<Vec<u8>> {
    let wrong = |why: String| Err(EsError::illegal(why));
    // (a string in Java has its characters, which become bytes of Latin-1)
    let latin: Vec<u8>;
    let text = match text.is_ascii() {
        true => text.as_bytes(),
        false => {
            latin = text.chars().map(|c| u8::try_from(c).unwrap_or(b'?')).collect();
            &latin
        }
    };
    if text.len() == 1 {
        return wrong("Input byte[] should at least have 2 bytes for base64 bytes".into());
    }
    let mut out = Vec::with_capacity(text.len() / 4 * 3 + 3);
    let (mut bits, mut have) = (0u32, 0);
    for (at, b) in text.iter().enumerate() {
        let v = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b'=' if have == 1 => break,
            b'=' => {
                // (`xx==` or `xxx=`, and the end)
                let ends = match have {
                    2 => text.get(at + 1) == Some(&b'='),
                    n => n == 3,
                };
                if !ends {
                    return wrong("Input byte array has wrong 4-byte ending unit".into());
                }
                let next = at + if have == 2 { 2 } else { 1 };
                if next < text.len() {
                    return wrong(format!("Input byte array has incorrect ending byte at {next}"));
                }
                break;
            }
            other => {
                // (a byte has a sign in Java)
                let sign = if *other > 127 { "-" } else { "" };
                let digits = (*other as i8).unsigned_abs();
                return wrong(format!("Illegal base64 character {sign}{digits:x}"));
            }
        };
        bits = bits << 6 | u32::from(v);
        have += 1;
        if have == 4 {
            out.extend_from_slice(&bits.to_be_bytes()[1..]);
            (bits, have) = (0, 0);
        }
    }
    match have {
        1 => return wrong("Last unit does not have enough valid bits".into()),
        2 => out.push((bits >> 4) as u8),
        3 => out.extend_from_slice(&((bits >> 2) as u16).to_be_bytes()),
        _ => {}
    }
    Ok(out)
}

/// What was found in a file.
pub struct Found {
    doc: Document,
    /// characters as Java counts them, before the blanks around the text are left out
    length: usize,
}

impl Found {
    /// The properties `on` that the file has.
    pub fn properties(mut self, on: impl Fn(&str) -> bool) -> J {
        let mut out = serde_json::Map::new();
        let subject = self.doc.more.remove("subject");
        for name in PROPERTIES.into_iter().filter(|p| on(p)) {
            let d = &mut self.doc;
            let value = match name {
                "content" => {
                    let t = std::mem::take(&mut d.text);
                    // (what `String.trim` takes away)
                    let blank = |c: char| c <= ' ';
                    (self.length > 0).then(|| match t.starts_with(blank) || t.ends_with(blank) {
                        true => t.trim_matches(blank).to_string(),
                        false => t,
                    })
                }
                "content_length" => {
                    out.insert(name.into(), json!(self.length));
                    continue;
                }
                "content_type" => Some(match d.charset {
                    Some(c) => format!("{}; charset={c}", d.content_type),
                    None => d.content_type.clone(),
                }),
                "title" => d.title.take(),
                "author" => d.authors.first().cloned(),
                "keywords" => d.keywords.take().or_else(|| subject.clone()),
                "description" => d.description.take(),
                "date" => d.created.take(),
                "modified" => d.modified.take(),
                "language" => d.language.take(),
                other => d.more.remove(other),
            };
            if let Some(v) = value {
                out.insert(name.into(), J::String(v));
            }
        }
        J::Object(out)
    }
}

/// Types that Elasticsearch reads and this server does not: no text would look as if the file had none.
fn is_missed(kind: &str) -> bool {
    kind == "application/x-tika-msoffice"
}

/// Reads a file, at most `chars` characters of its text (all with -1), until `until`.
pub fn read(field: &str, file: &[u8], name: Option<&str>, chars: i64, until: Instant) -> EsResult<Found> {
    let failed = |typ: &str, reason: String, more: Option<J>| {
        let mut cause = json!({"type": typ, "reason": reason});
        if let Some(more) = more {
            cause["caused_by"] = more;
        }
        let why = format!("Error parsing document in field [{field}]");
        let mut e = EsError::new(400, "parse_exception", why);
        e.extra.push(("caused_by".into(), cause));
        e
    };
    let left = until.saturating_duration_since(Instant::now());
    let limits = Limits {
        // (three bytes at most for a character of UTF-16, and one character more to see that there is more)
        text: usize::try_from(chars).map_or(MOST_TEXT, |n| n.saturating_add(1).saturating_mul(3).min(MOST_TEXT)),
        // (the document has to be told of it)
        time: left
            .saturating_sub(Duration::from_secs(1))
            .max(Duration::from_millis(500)),
        ..Limits::default()
    };
    let nothing = |kind: &str| Document {
        content_type: kind.to_string(),
        ..Document::default()
    };
    let program = PROGRAM.lock().unwrap_or_else(|p| p.into_inner()).clone();
    let read = match program {
        _ if file.is_empty() => Ok(nothing("application/octet-stream")),
        Some(program) => apart(&program, file, name, limits, until)?,
        None => here(file, name, &limits)?,
    };
    let mut doc = match read {
        Ok(doc) => doc,
        Err(Failed::Unsupported(t)) if !is_missed(&t) => nothing(&t),
        Err(Failed::Unsupported(t)) => {
            let why = format!("compound files of type [{t}], such as mail of Outlook, are not read by ryntar");
            return Err(failed("tika_exception", why, None));
        }
        Err(Failed::Encrypted) => {
            let of_pdf = json!({
                "type": "invalid_password_exception",
                "reason": "Cannot decrypt PDF, the password is incorrect",
            });
            let more = file.starts_with(b"%PDF").then_some(of_pdf);
            let why = "Unable to process: document is encrypted";
            return Err(failed("encrypted_document_exception", why.into(), more));
        }
        Err(Failed::Other(why)) => return Err(failed("tika_exception", why, None)),
    };
    if chars < -1 && !doc.text.is_empty() {
        let why = format!("[indexed_chars] is [{chars}]: a number of characters, or -1 for all");
        return Err(failed("tika_exception", why, None));
    }
    // (Tika ends a text with one line break more, a page with none)
    match doc.charset {
        Some(_) if !doc.content_type.contains("html") => doc.text.push('\n'),
        Some(_) if doc.text.ends_with('\n') => doc.text.truncate(doc.text.len() - 1),
        _ => {}
    }
    let mut length = 0;
    let most = usize::try_from(chars).unwrap_or(usize::MAX);
    let mut end = doc.text.len();
    for (at, c) in doc.text.char_indices() {
        // (a character of two units is not cut in two)
        if length + c.len_utf16() > most {
            end = at;
            break;
        }
        length += c.len_utf16();
    }
    doc.text.truncate(end);
    Ok(Found { doc, length })
}

/// Why there is no text.
enum Failed {
    Unsupported(String),
    Encrypted,
    Other(String),
}

impl From<Error> for Failed {
    fn from(e: Error) -> Failed {
        match e {
            Error::Unsupported(t) => Failed::Unsupported(t.into()),
            Error::Encrypted => Failed::Encrypted,
            other => Failed::Other(other.to_string()),
        }
    }
}

/// Reads a file in this process.
fn here(file: &[u8], name: Option<&str>, limits: &Limits) -> EsResult<Result<Document, Failed>> {
    let work = memgov::along(|| memgov::guarded(|| Ok(ryntar_extract::extract_named(file, name, limits))));
    rdb_common::thread::scope(|s| {
        let b = rdb_common::thread::Builder::new().name("file".into()).stack_size(STACK);
        match s.spawn_as(b, work).join() {
            Ok(read) => read.map(|r| r.map_err(Failed::from)),
            Err(_) => Ok(Err(Failed::Other("the file is broken: reading it failed".into()))),
        }
    })
}

/// The processes that read files at the same time, and the memory each may take.
struct Room {
    most: usize,
    memory: usize,
}

fn room() -> Room {
    let ceiling = match memgov::GOV.ceiling() {
        0 => memgov::total_memory(),
        c => c,
    };
    // (a quarter of the memory for all of them)
    let memory = (ceiling / 8).clamp(96 << 20, 512 << 20);
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    Room {
        most: (ceiling / 4 / memory).clamp(1, cores),
        memory,
    }
}

/// Those that run and those that wait.
struct Queue {
    running: usize,
    /// the memory they may take together
    promised: usize,
    /// who waits, the first one first
    waiting: VecDeque<u64>,
    next: u64,
}

static QUEUE: (Mutex<Queue>, Condvar) = (
    Mutex::new(Queue {
        running: 0,
        promised: 0,
        waiting: VecDeque::new(),
        next: 0,
    }),
    Condvar::new(),
);

fn queue() -> MutexGuard<'static, Queue> {
    QUEUE.0.lock().unwrap_or_else(|p| p.into_inner())
}

/// A number in the queue, until the place is taken or given up.
struct Ticket(u64);

impl Ticket {
    fn new() -> Ticket {
        let mut q = queue();
        q.next += 1;
        let n = q.next;
        q.waiting.push_back(n);
        Ticket(n)
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        queue().waiting.retain(|n| *n != self.0);
        QUEUE.1.notify_all();
    }
}

/// The place of one process, and what it was promised.
struct Place(usize);

impl Place {
    /// Waits for a place and for memory, behind those that came before.
    fn take(room: &Room, file: usize, until: Instant) -> EsResult<Place> {
        // (what the file itself takes comes on top: see `serve`)
        let takes = room.memory + file;
        let ticket = Ticket::new();
        loop {
            let of = |q: &Queue| {
                let next = q.waiting.front() == Some(&ticket.0) && q.running < room.most;
                next.then_some((q.running, q.promised))
            };
            let next = of(&queue());
            // (the first one needs no more than there is for sure)
            // (the others have not taken theirs yet: this process does not see it)
            // (this may wait for memory to come free: those that end must not wait for it)
            let fits = next.is_some_and(|(running, promised)| running == 0 || memgov::fits(promised + takes));
            let mut q = queue();
            // (only the first takes a place, so there are no more of them than before)
            if fits && of(&q).is_some() {
                q.running += 1;
                q.promised += takes;
                return Ok(Place(takes));
            }
            if Instant::now() >= until || rdb_common::holders::is_over() {
                drop(q);
                return Err(memgov::too_much_held(room.memory));
            }
            let wait = Duration::from_millis(20);
            drop(QUEUE.1.wait_timeout(q, wait).unwrap_or_else(|p| p.into_inner()));
        }
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut q = queue();
        q.running = q.running.saturating_sub(1);
        q.promised = q.promised.saturating_sub(self.0);
        drop(q);
        QUEUE.1.notify_all();
    }
}

/// A process that ends with what waits for it.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Exit codes of the process: the time is over, and the memory.
const LATE: i32 = 3;
const FULL: i32 = 4;

/// Reads a file in a process of its own.
fn apart(
    program: &PathBuf,
    file: &[u8],
    name: Option<&str>,
    limits: Limits,
    until: Instant,
) -> EsResult<Result<Document, Failed>> {
    let room = room();
    let _place = Place::take(&room, file.len(), until)?;
    // (the wait for the place has taken its part)
    let left = until.saturating_duration_since(Instant::now());
    let internal = |what: &str, e: std::io::Error| EsError::new(500, "exception", format!("{what}: {e}"));
    let mut command = Command::new(program);
    command.arg(COMMAND).env_clear().current_dir("/");
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let child = command
        .spawn()
        .map_err(|e| internal("the process that reads files does not start", e))?;
    let mut running = Running(child);
    let head = json!({
        "text": limits.text,
        "millis": limits.time.min(left).as_millis() as u64,
        "memory": room.memory,
        "name": name,
        "size": file.len(),
    });
    // (it reads all before it writes, so that neither waits for the other; one that ended says so below)
    if let Some(mut to) = running.0.stdin.take() {
        let _ = to
            .write_all(format!("{head}\n").as_bytes())
            .and_then(|()| to.write_all(file));
    }
    let said = match running.0.stdout.take() {
        Some(from) => answer(from, limits.text),
        None => None,
    };
    if let Some(said) = said {
        return Ok(said);
    }
    let status = running
        .0
        .wait()
        .map_err(|e| internal("the process that reads files", e))?;
    Ok(Err(Failed::Other(match status.code() {
        Some(LATE) => Error::Limit("time").to_string(),
        Some(FULL) => Error::Limit("memory").to_string(),
        _ => format!("reading the file took too much memory, or failed ({status})"),
    })))
}

/// What the process says: a line of JSON, and the text. `None`: it ended before.
fn answer(from: impl Read, most: usize) -> Option<Result<Document, Failed>> {
    let mut from = BufReader::new(from.take(most as u64 + (8 << 20)));
    let mut head = String::new();
    from.read_line(&mut head).ok()?;
    let mut head: J = crate::jsonin::from_str(head.strip_suffix('\n')?).ok()?;
    let mut word = |k: &str| match head[k].take() {
        J::String(s) => Some(s),
        _ => None,
    };
    match word("error").as_deref() {
        None => {}
        Some("unsupported") => return Some(Err(Failed::Unsupported(word("reason")?))),
        Some("encrypted") => return Some(Err(Failed::Encrypted)),
        Some(_) => return Some(Err(Failed::Other(word("reason")?))),
    }
    let mut doc = Document {
        content_type: word("content_type")?,
        title: word("title"),
        keywords: word("keywords"),
        description: word("description"),
        created: word("created"),
        modified: word("modified"),
        language: word("language"),
        charset: word("charset").and_then(|c| charset(&c)),
        ..Document::default()
    };
    if let J::Array(all) = head["authors"].take() {
        doc.authors = all.into_iter().filter_map(|a| Some(a.as_str()?.into())).collect();
    }
    if let J::Object(more) = head["more"].take() {
        for (k, v) in more {
            let known = PROPERTIES.iter().find(|p| **p == k).copied();
            if let (Some(k), J::String(v)) = (known.or((k == "subject").then_some("subject")), v) {
                doc.more.insert(k, v);
            }
        }
    }
    let size = usize::try_from(head["size"].as_u64()?).ok()?;
    doc.text.reserve_exact(size.min(most));
    from.read_to_string(&mut doc.text).ok()?;
    (doc.text.len() == size).then_some(Ok(doc))
}

/// The name of an encoding, as one that stays: there are some forty of them.
fn charset(name: &str) -> Option<&'static str> {
    static ALL: Mutex<Vec<&'static str>> = Mutex::new(Vec::new());
    let mut all = ALL.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(c) = all.iter().find(|c| **c == name) {
        return Some(c);
    }
    if all.len() >= 100 || name.len() > 40 {
        return None;
    }
    all.push(name.to_string().leak());
    all.last().copied()
}

/// The process that reads one file: standard input has a line of JSON and the file, standard output what [`answer`]
/// reads. Returns the exit code.
pub fn main() -> i32 {
    let mut from = std::io::stdin().lock();
    let mut head = String::new();
    if from.read_line(&mut head).is_err() {
        return 1;
    }
    let Ok(head) = crate::jsonin::from_str::<J>(&head) else {
        eprintln!("this is how the server reads files; use ryntar-extract to read one yourself");
        return 2;
    };
    let number = |k: &str| head[k].as_u64().unwrap_or(0);
    // (when memory ends for all, this one goes first)
    #[cfg(target_os = "linux")]
    let _ = std::fs::write("/proc/self/oom_score_adj", "1000");
    let time = Duration::from_millis(number("millis"));
    rdb_common::thread::spawn(move || {
        std::thread::sleep(time);
        std::process::exit(LATE);
    });
    let mut file = Vec::new();
    let size = number("size");
    if from.take(size).read_to_end(&mut file).is_err() || file.len() as u64 != size {
        return 1;
    }
    // (what the file itself takes is the server's to give)
    memgov::alone(number("memory") as usize + file.len());
    let limits = Limits {
        text: number("text") as usize,
        time,
        ..Limits::default()
    };
    let name = head["name"].as_str().map(String::from);
    let work = move || {
        let read = || memgov::request(|| Ok(ryntar_extract::extract_named(&file, name.as_deref(), &limits)));
        memgov::guarded(read)
    };
    let b = rdb_common::thread::Builder::new().stack_size(STACK);
    let Ok(Ok(read)) = b.spawn(work).map(|t| t.join()) else {
        return 1;
    };
    // (of memory: nothing else ends it so)
    let Ok(read) = read else { return FULL };
    let (head, text) = match read {
        Ok(d) => {
            let more: serde_json::Map<String, J> = d.more.into_iter().map(|(k, v)| (k.into(), v.into())).collect();
            let head = json!({
                "content_type": d.content_type, "title": d.title, "authors": d.authors, "keywords": d.keywords,
                "description": d.description, "created": d.created, "modified": d.modified, "language": d.language,
                "charset": d.charset, "more": more, "size": d.text.len(),
            });
            (head, d.text)
        }
        Err(Error::Unsupported(t)) => (json!({"error": "unsupported", "reason": t}), String::new()),
        Err(Error::Encrypted) => (json!({"error": "encrypted"}), String::new()),
        Err(e) => (json!({"error": "other", "reason": e.to_string()}), String::new()),
    };
    let mut to = std::io::stdout().lock();
    let done = writeln!(to, "{head}").and_then(|()| to.write_all(text.as_bytes()));
    match done.and_then(|()| to.flush()) {
        Ok(()) => 0,
        Err(_) => 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_as_java_reads_it() {
        let of = |s: &str| decode(s).map_err(|e| e.reason);
        assert_eq!(of("aGk="), Ok(b"hi".to_vec()));
        assert_eq!(
            [of("aGk"), of("aGlv"), of(""), of("aA==")],
            ["hi", "hio", "", "h"].map(|s| Ok(s.into()))
        );
        for (s, why) in [
            ("a", "Input byte[] should at least have 2 bytes for base64 bytes"),
            ("%%%", "Illegal base64 character 25"),
            ("aGk\n", "Illegal base64 character a"),
            ("aé", "Illegal base64 character -17"),
            ("aя", "Illegal base64 character 3f"),
            ("a=", "Last unit does not have enough valid bits"),
            ("==", "Input byte array has wrong 4-byte ending unit"),
            ("aGlva", "Last unit does not have enough valid bits"),
            ("aGk=a", "Input byte array has incorrect ending byte at 4"),
            ("aG=k", "Input byte array has wrong 4-byte ending unit"),
            ("aGlv=", "Input byte array has wrong 4-byte ending unit"),
        ] {
            assert_eq!(of(s), Err(why.into()), "{s}");
        }
    }

    #[test]
    fn what_the_process_says_is_checked() {
        let of = |s: &str| answer(s.as_bytes(), 10);
        assert!(of("").is_none());
        assert!(of("{\"content_type\":\"a\",\"size\":2}").is_none());
        assert!(of("{\"content_type\":\"a\",\"size\":3}\nab").is_none());
        let doc =
            of("{\"content_type\":\"a\",\"size\":2,\"authors\":[\"x\"],\"more\":{\"rights\":\"r\",\"no\":\"n\"}}\nab");
        let Some(Ok(doc)) = doc else { panic!() };
        assert_eq!(
            (doc.text.as_str(), doc.authors, doc.more.len()),
            ("ab", vec!["x".to_string()], 1)
        );
        assert!(matches!(
            of("{\"error\":\"encrypted\"}\n"),
            Some(Err(Failed::Encrypted))
        ));
    }
}

#[cfg(test)]
mod queue_tests {
    use super::*;

    /// A place goes to the one that waits longest, and who ends does not wait for those that look for memory.
    #[test]
    fn places_are_given_in_order() {
        let room = || Room { most: 1, memory: 1 };
        let soon = || Instant::now() + Duration::from_secs(20);
        let first = Place::take(&room(), 0, soon()).unwrap_or_else(|e| panic!("{}", e.reason));
        let got = Mutex::new(Vec::new());
        rdb_common::thread::scope(|s| {
            for i in 0..6 {
                let got = &got;
                s.spawn(move || {
                    let p = Place::take(&room(), 0, soon());
                    got.lock().unwrap().push(i);
                    drop(p);
                });
                while queue().waiting.len() <= i {
                    std::thread::yield_now();
                }
            }
            // (one that gives up is not waited for)
            assert!(Place::take(&room(), 0, Instant::now()).is_err());
            drop(first);
        });
        assert_eq!(*got.lock().unwrap(), [0, 1, 2, 3, 4, 5]);
        let q = queue();
        assert_eq!((q.running, q.promised, q.waiting.len()), (0, 0, 0));
    }
}
