//! `PUT /_snapshot/{repo}/{snapshot}/_clone/{target}`: a snapshot of indices that another snapshot of the repository has.
//!
//! No file is copied: the description of the clone names the files of its source, as two snapshots of an index that did
//! not change do. It is made like every other one ([`super::make`]): the marker under its name comes first, then the wait
//! for a deletion under way, and only then the source is read. So a deletion either is over, and the source is gone, or
//! sees the marker and leaves all files where they are; and once the clone is there its files are named by it, whatever
//! becomes of the source.
use super::*;
use crate::snaprepo::Raw;

/// What a request says, as Elasticsearch reads it: what it does not know is no error.
struct Asked {
    patterns: Vec<String>,
    ignore: bool,
    allow_none: bool,
}

impl Asked {
    fn read(b: &J) -> EsResult<Asked> {
        let none = || request_invalid("indices patterns are empty");
        let Some(b) = b.as_object() else { return Err(none()) };
        let patterns = match b.get("indices") {
            None => Vec::new(),
            Some(J::Null) => {
                let why = "Expected a list of strings but got null";
                return Err(EsError::new(400, "parse_exception", why));
            }
            Some(J::Array(a)) => a.iter().map(|x| (!x.is_null()).then(|| printed(x))).collect(),
            Some(x) => parts(&printed(x)).into_iter().map(Some).collect(),
        };
        let flag = |name: &str, unless: bool| match b.get(name) {
            None | Some(J::Null) => Ok(unless),
            Some(J::Bool(x)) => Ok(*x),
            Some(J::String(s)) if s == "true" || s == "false" => Ok(s == "true"),
            Some(x) => {
                let why = format!(
                    "Failed to parse value [{}] as only [true] or [false] are allowed.",
                    printed(x)
                );
                let e = EsError::illegal(format!("Could not convert [{name}] to boolean"));
                Err(caused_by(e, &EsError::illegal(why)))
            }
        };
        // (the kinds of indices a wildcard is for say nothing here, but must be some)
        let kinds: Vec<String> = match b.get("expand_wildcards") {
            None | Some(J::Null) => vec![],
            Some(J::Array(a)) => a.iter().map(printed).collect(),
            Some(x) => parts(&printed(x)),
        };
        let known = ["all", "open", "hidden", "closed", "none"];
        if let Some(bad) = kinds.iter().find(|k| !known.contains(&k.as_str())) {
            return Err(EsError::illegal(format!("No valid expand wildcard value [{bad}]")));
        }
        let (allow_none, ignore) = (flag("allow_no_indices", true)?, flag("ignore_unavailable", false)?);
        flag("ignore_throttled", false)?;
        if patterns.is_empty() {
            return Err(none());
        }
        let patterns: Option<Vec<String>> = patterns.into_iter().collect();
        Ok(Asked {
            patterns: patterns.ok_or_else(|| request_invalid("index is null"))?,
            ignore,
            allow_none,
        })
    }

    /// The indices of the source that are asked for, each with its text.
    fn of<'a>(&self, at: &str, src: &'a Doc) -> EsResult<Vec<(&'a str, &'a [u8])>> {
        let have: Vec<&str> = src.indices().map(|x| x.0).collect();
        let want = crate::snaprestore::select(&have, Some(&self.patterns), self.ignore, self.allow_none)?;
        if want.is_empty() {
            let why = format!(
                "No indices in the source snapshot [{at}] matched requested pattern [{}]",
                self.patterns.join(",")
            );
            let (r, name) = (&src.head["repository"], &src.head["snapshot"]);
            let uuid = src.head["uuid"].as_str().unwrap_or("_na_");
            return Err(snap_exc(
                r.as_str().unwrap_or("_na_"),
                name.as_str().unwrap_or("_na_"),
                uuid,
                why,
            ));
        }
        Ok(src.indices().filter(|x| want.contains(x.0)).collect())
    }
}

/// The parts of a text between its commas; empty ones at the end are none.
fn parts(s: &str) -> Vec<String> {
    let mut all: Vec<String> = s.split(',').map(String::from).collect();
    while all.last().is_some_and(String::is_empty) {
        all.pop();
    }
    all
}

/// A value as Java prints it.
fn printed(v: &J) -> String {
    match v {
        J::String(s) => s.clone(),
        J::Array(a) => format!("[{}]", a.iter().map(printed).collect::<Vec<_>>().join(", ")),
        J::Object(o) => {
            let each: Vec<String> = o.iter().map(|(k, v)| format!("{k}={}", printed(v))).collect();
            format!("{{{}}}", each.join(", "))
        }
        v => v.to_string(),
    }
}

pub(super) fn clone(srv: &Server, req: &Request, rname: &str, source: &str, target: &str) -> EsResult<Response> {
    crate::api::only_parameters(req, &["master_timeout"])?;
    let b = body_json(req)?;
    if b.is_null() {
        return Err(EsError::new(400, "parse_exception", "request body is required"));
    }
    let asked = Asked::read(&b)?;
    drop(b);
    let (st, def) = open(srv, rname)?;
    if readonly(&def) {
        return Err(repo_exc(rname, "cannot create snapshot in a readonly repository"));
    }
    let target = &crate::dmname::resolve(target)?;
    valid_snapshot_name(rname, target)?;
    check_free(&st, rname, target)?;
    check_running(srv, rname, target)?;
    // (read once more when nothing can take its files away: most of what is wrong is known before anything is written)
    let (head, uuid) = crate::api::guarded_reading(|| {
        let src = source_of(&st, rname, source)?;
        let uuid = util::uuid();
        let (head, _) = described(&asked, &src, rname, target, &uuid, false)?;
        Ok((head, uuid))
    })?;
    let Some(claim) = Claim::acquire(&st, &repo::snap_key(target), head.clone(), &identity(srv), true)? else {
        let busy = matches!(repo::read_doc(&*st, target)?, Some(Ok(v)) if in_progress(&v.head));
        return Err(in_use(rname, target, busy));
    };
    let run = Arc::new(Running {
        repo: rname.into(),
        snap: target.into(),
        uuid,
        start: head["start_time_in_millis"].as_u64().unwrap_or(0),
        partial: false,
        global: true,
        // (an index may be deleted while its snapshot is cloned)
        indices: Vec::new(),
        abort: AtomicBool::new(false),
        shards: Mutex::new(Vec::new()),
        ending: AtomicBool::new(false),
        done: Default::default(),
    });
    let reg = Registered::new(srv, run.clone())?;
    let done = crate::memgov::guarded(|| {
        settle_repo(srv, &st, &def, rname, target)?;
        finish(srv, &st, &run, claim, &asked, source)
    });
    drop(reg);
    after(srv, rname, &st, &def, done.is_ok());
    done?;
    crate::memgov::commit();
    ok(json!({"acknowledged": true}))
}

/// The description of the source, which is a finished snapshot.
fn source_of(st: &Store, rname: &str, source: &str) -> EsResult<Doc> {
    // (what is no name of a snapshot is none of an object either)
    if valid_snapshot_name(rname, source).is_err() {
        return Err(snap_missing(rname, source));
    }
    match repo::read_doc(&**st, source)? {
        Some(Ok(mut v)) if !in_progress(&v.head) => {
            v.head["repository"] = json!(rname);
            Ok(v)
        }
        Some(Err(e)) => Err(snap_exc(rname, source, "_na_", format!("failed to get snapshots: {e}"))),
        _ => Err(snap_missing(rname, source)),
    }
}

/// Head and text of the clone's description. `whole`: with its state at the end, and the text.
fn described(asked: &Asked, src: &Doc, rname: &str, target: &str, uuid: &str, whole: bool) -> EsResult<(J, Vec<u8>)> {
    let of = |k: &str| src.head[k].as_str().unwrap_or("_na_");
    let list = asked.of(&format!("{}/{}", of("snapshot"), of("uuid")), src)?;
    let now = util::now_ms() as u64;
    let (mut total, mut payload) = (0, Vec::new());
    for (name, text) in &list {
        let shards = Doc::shards(text).ok_or_else(|| unread(&src.head, name))?;
        if shards.iter().any(|s| s.failed) {
            let id = integrity::uuid_of(text).unwrap_or_else(|| "_na_".into());
            let why = format!("Can't clone index [[{name}/{id}]] because its snapshot was not successful.");
            return Err(snap_exc(rname, target, uuid, why));
        }
        total += shards.len();
        if whole {
            payload.extend_from_slice(if payload.is_empty() { b"" } else { b"," });
            serde_json::to_writer(&mut payload, name).map_err(unwritten)?;
            payload.push(b':');
            cloned_index(text, &shards, now, &mut payload).map_err(|_| unread(&src.head, name))?;
        }
    }
    let names: Vec<&str> = list.iter().map(|x| x.0).collect();
    // (whoever cannot read the source cannot read the clone)
    let own = crate::VERSION_ID.parse::<u64>().unwrap_or(0);
    let (version_id, version) = match src.head["version_id"].as_u64().filter(|v| *v > own) {
        Some(_) => (src.head["version_id"].clone(), src.head["version"].clone()),
        None => (json!(own), json!(crate::SNAPSHOT_VERSION)),
    };
    let mut head = json!({
        "snapshot": target, "uuid": uuid, "repository": rname, "version_id": version_id, "version": version,
        "indices": names, "data_streams": [], "include_global_state": true, "metadata": {},
        "state": "IN_PROGRESS", "start_time_in_millis": now, "failures": [],
        "shards": {"total": total, "failed": 0, "successful": 0},
    });
    if !src.head["segment_format"].is_null() {
        head["segment_format"] = src.head["segment_format"].clone();
    }
    if !whole {
        return Ok((head, Vec::new()));
    }
    // (kv shards whose keys the source could not get: the clone has them no more than it)
    let failures: Vec<&J> = (src.head["failures"].as_array().into_iter().flatten())
        .filter(|f| f["index"] == "kv" && f["index_uuid"] == "kv")
        .collect();
    head["state"] = json!(if failures.is_empty() { "SUCCESS" } else { "PARTIAL" });
    head["failures"] = json!(failures);
    head["end_time_in_millis"] = json!(now);
    head["duration_in_millis"] = json!(0);
    head["shards"]["successful"] = json!(total);
    head["stats"] = json!({"files_copied": 0, "files_reused": 0, "bytes_copied": 0});
    // (as in Elasticsearch: a clone of a snapshot without the global state has an empty one)
    head["global"] = match &src.head["global"] {
        g @ J::Object(_) => g.clone(),
        _ => {
            let mut g: Map<String, J> = crate::snaprestore::GLOBAL_SECTIONS
                .iter()
                .map(|s| (s.to_string(), json!({})))
                .collect();
            g.insert("templates".into(), json!(crate::templates::Templates::default()));
            J::Object(g)
        }
    };
    let mut text = serde_json::to_vec(&head).map_err(unwritten)?;
    text.pop();
    text.extend_from_slice(b",\"payload\":{");
    text.append(&mut payload);
    text.extend_from_slice(b"}}");
    Ok((head, text))
}

fn unwritten(e: serde_json::Error) -> EsError {
    EsError::new(500, "exception", format!("the description: {e}"))
}

/// The text of an index with counters of its own in the place of those of the source: nothing was copied for it.
fn cloned_index(text: &[u8], shards: &[repo::ShardRefs], now: u64, out: &mut Vec<u8>) -> serde_json::Result<()> {
    let put = |out: &mut Vec<u8>, first: &mut bool, k: &str| {
        out.push(if std::mem::take(first) { b'{' } else { b',' });
        serde_json::to_writer(&mut *out, k)?;
        out.push(b':');
        serde_json::Result::Ok(())
    };
    let mut first = true;
    for (k, v) in crate::jsonin::borrowed::<Raw>(text)?.0 {
        put(out, &mut first, &k)?;
        if k != "shards" {
            out.extend_from_slice(v.get().as_bytes());
            continue;
        }
        let list = crate::jsonin::borrowed::<Vec<Raw>>(v.get().as_bytes())?;
        for (i, (shard, refs)) in list.into_iter().zip(shards).enumerate() {
            out.push(if i == 0 { b'[' } else { b',' });
            let (files, bytes) = refs.size();
            let mut first = true;
            put(out, &mut first, "stats")?;
            let stats =
                json!({"files": files, "bytes": bytes, "inc_files": 0, "inc_bytes": 0, "start": now, "end": now});
            serde_json::to_writer(&mut *out, &stats)?;
            for (k, v) in shard.0.iter().filter(|x| x.0 != "stats") {
                put(out, &mut first, k)?;
                out.extend_from_slice(v.get().as_bytes());
            }
            out.push(b'}');
        }
        out.extend_from_slice(if shards.is_empty() { b"[]" } else { b"]" });
    }
    out.extend_from_slice(if first { b"{}" } else { b"}" });
    Ok(())
}

/// Reads the source, which stays from here on, and writes the description that makes the clone.
fn finish(srv: &Server, st: &Store, run: &Running, claim: Claim, asked: &Asked, source: &str) -> EsResult<()> {
    let (text, blobs) = crate::api::guarded_reading(|| {
        let src = source_of(st, &run.repo, source)?;
        let (_, text) = described(asked, &src, &run.repo, &run.snap, &run.uuid, true)?;
        drop(src);
        // (what is written is read as others will read it)
        let doc = Doc::new(text).map_err(|e| snap_exc(&run.repo, &run.snap, &run.uuid, e))?;
        let mut blobs = HashSet::new();
        repo::referenced(&doc, &mut blobs).ok_or_else(|| unread(&doc.head, "_na_"))?;
        Ok((doc.into_text(), blobs))
    })?;
    let given_up = |why: &str| Err(snap_exc(&run.repo, &run.snap, &run.uuid, why));
    if run.abort.load(Ordering::SeqCst) || claim.aborted() {
        return given_up("Snapshot was aborted by deletion");
    }
    if closing(srv) {
        return given_up("the server is being shut down");
    }
    claim.check()?;
    crate::memgov::reserve(text.len());
    run.ending.store(true, Ordering::SeqCst);
    crate::memgov::step(|| claim.finish(&text, &blobs)).map_err(|e| {
        let why = format!("failed to update snapshot in repository: {}", e.reason);
        snap_exc(&run.repo, &run.snap, &run.uuid, why)
    })?;
    rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Info, "snapshot cloned";
        repository = run.repo.as_str(), snapshot = source, clone = run.snap.as_str());
    Ok(())
}

#[cfg(test)]
#[path = "snapclone_tests.rs"]
pub(super) mod tests;
