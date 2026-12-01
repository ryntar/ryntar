//! Снапшоты (ADR-0026): API `_snapshot` как в ES. Репозиторий — объектное хранилище (fs или gcs).
//! Сегменты неизменяемы, поэтому блоб сегмента копируется в репозиторий один раз и переиспользуется
//! следующими снапшотами (инкрементальность); удаление снапшота удаляет только блобы без ссылок.
//! `max_snapshots` в настройках репозитория — хранение N последних.
use crate::cluster::{IndexMeta, Node, Routing};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::index::SegFile;
use crate::objstore::{self, ObjectStore};
use crate::util;
use serde_json::{json, Value as J};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

fn ok(v: J) -> EsResult<Response> {
    Ok(Response::json(200, serde_json::to_vec(&v).unwrap_or_default()))
}

fn repo_missing(r: &str) -> EsError {
    let mut e = EsError::new(404, "repository_missing_exception", format!("[{r}] missing"));
    e.extra = vec![];
    e
}

fn snap_missing(r: &str, s: &str) -> EsError {
    EsError::new(404, "snapshot_missing_exception", format!("[{r}:{s}] is missing"))
}

/// Хранилище репозитория по его настройкам.
fn repo_store(n: &Node, repo: &str) -> EsResult<(Arc<dyn ObjectStore>, J)> {
    let s = n.sm.get();
    let r = s.repos.get(repo).cloned().ok_or_else(|| repo_missing(repo))?;
    let st = &r["settings"];
    let url = match r["type"].as_str() {
        Some("fs") => format!("file://{}", st["location"].as_str().unwrap_or("/tmp/coredb-snapshots")),
        Some("gcs") => {
            let mut u = format!(
                "gcs://{}/{}",
                st["bucket"].as_str().unwrap_or("snapshots"),
                st["base_path"].as_str().unwrap_or("")
            );
            if let Some(e) = st["endpoint"].as_str() {
                u.push_str(&format!("?endpoint={e}"));
            }
            u
        }
        other => {
            return Err(EsError::new(
                400,
                "repository_exception",
                format!("[{repo}] repository type [{}] does not exist", other.unwrap_or("")),
            ))
        }
    };
    Ok((objstore::open(&url)?, r))
}

pub fn route(n: &Arc<Node>, req: &Request, parts: &[&str]) -> Option<EsResult<Response>> {
    let m = req.method.as_str();
    let b: J = serde_json::from_slice(&req.body).unwrap_or(J::Null);
    Some(match (m, parts) {
        ("PUT" | "POST", ["_snapshot", repo]) => put_repo(n, repo, &b),
        ("GET", ["_snapshot"]) | ("GET", ["_snapshot", "_all"]) => get_repos(n, None),
        ("GET", ["_snapshot", repo]) => get_repos(n, Some(repo)),
        ("DELETE", ["_snapshot", repo]) => n
            .propose_sync(json!({"op": "repo_delete", "name": repo}))
            .and_then(|_| ok(json!({"acknowledged": true}))),
        ("PUT" | "POST", ["_snapshot", repo, snap]) => create(n, repo, snap, &b),
        ("GET", ["_snapshot", repo, snap]) => list(n, repo, snap),
        ("DELETE", ["_snapshot", repo, snap]) => delete(n, repo, snap),
        ("POST", ["_snapshot", repo, snap, "_restore"]) => restore(n, repo, snap, &b),
        _ => return None,
    })
}

fn put_repo(n: &Node, repo: &str, b: &J) -> EsResult<Response> {
    let t = b["type"].as_str().unwrap_or("");
    if !matches!(t, "fs" | "gcs") {
        return Err(EsError::new(
            500,
            "repository_exception",
            format!("[{repo}] repository type [{t}] does not exist"),
        ));
    }
    n.propose_sync(json!({"op": "repo_put", "name": repo, "body": b}))?;
    // проверка доступности, как verify в ES
    let (st, _) = repo_store(n, repo)?;
    st.put("tests-verify", b"ok").map_err(|e| {
        EsError::new(
            500,
            "repository_verification_exception",
            format!("[{repo}] {}", e.reason),
        )
    })?;
    ok(json!({"acknowledged": true}))
}

fn get_repos(n: &Node, only: Option<&&str>) -> EsResult<Response> {
    let s = n.sm.get();
    let mut out = serde_json::Map::new();
    for (k, v) in &s.repos {
        if only.is_some_and(|o| !o.split(',').any(|p| util::wildcard(p, k))) {
            continue;
        }
        out.insert(k.clone(), v.clone());
    }
    if out.is_empty() {
        if let Some(o) = only {
            return Err(repo_missing(o));
        }
    }
    ok(J::Object(out))
}

fn blob_name(base: &str, ext: &str) -> String {
    format!("blobs/{}.{ext}", base.replace('/', "_"))
}

fn read_snaps(st: &dyn ObjectStore) -> EsResult<Vec<J>> {
    let mut out = Vec::new();
    for name in st.list("snap-")? {
        if let Some(b) = st.get(&name)? {
            if let Ok(v) = serde_json::from_slice::<J>(&b) {
                out.push(v);
            }
        }
    }
    out.sort_by_key(|v| v["start_time_in_millis"].as_u64().unwrap_or(0));
    Ok(out)
}

fn create(n: &Node, repo: &str, snap: &str, b: &J) -> EsResult<Response> {
    let (st, r) = repo_store(n, repo)?;
    if st.get(&format!("snap-{snap}.json"))?.is_some() {
        return Err(EsError::new(
            400,
            "invalid_snapshot_name_exception",
            format!("[{repo}:{snap}] Invalid snapshot name [{snap}], snapshot with the same name already exists"),
        ));
    }
    let start = util::now_ms() as u64;
    let expr = match &b["indices"] {
        J::String(s) => s.clone(),
        J::Array(a) => a.iter().filter_map(|x| x.as_str()).collect::<Vec<_>>().join(","),
        _ => "_all".into(),
    };
    let list = n.server.cat().resolve(&expr, true)?;
    // сначала опубликовать текущее состояние всех первичных копий
    let names: Vec<String> = list.iter().map(|i| i.name.clone()).collect();
    if !names.is_empty() {
        let fake = Request {
            method: "POST".into(),
            path: format!("/{}/_refresh", names.join(",")),
            query: vec![],
            headers: vec![],
            body: vec![],
        };
        n.server.handle_checked(&fake)?;
    }
    let s = n.sm.get();
    let (mut copied, mut reused, mut bytes) = (0u64, 0u64, 0u64);
    let mut indices = BTreeMap::new();
    for name in &names {
        let Some(im) = s.indices.get(name) else { continue };
        let mut shards = Vec::new();
        for sh in 0..im.shards {
            let man = latest_manifest(&*n.store, &im.uuid, sh)?.unwrap_or(json!({"seq": 0, "segs": []}));
            let segs: Vec<SegFile> = serde_json::from_value(man["segs"].clone()).unwrap_or_default();
            for f in &segs {
                for (ext, size, crc) in &f.files {
                    let bn = blob_name(&f.base, ext);
                    if st.list(&bn)?.iter().any(|x| *x == bn) {
                        reused += 1;
                        continue;
                    }
                    // потоком: память координатора не зависит от размера сегмента; crc проверяется по ходу копирования
                    let (len, c) = objstore::copy_object(&*n.store, &format!("idx/{}.{ext}", f.base), &*st, &bn)?
                        .ok_or_else(|| {
                            EsError::new(500, "snapshot_exception", format!("segment blob missing: {}", f.base))
                        })?;
                    if c != *crc || len != *size {
                        let _ = st.delete(&bn);
                        return Err(EsError::new(
                            500,
                            "snapshot_exception",
                            format!("checksum mismatch: {}", f.base),
                        ));
                    }
                    copied += 1;
                    bytes += len;
                }
            }
            shards.push(json!({"seq": man["seq"], "segs": segs}));
        }
        let aliases: BTreeMap<String, J> = s
            .aliases
            .iter()
            .filter_map(|(a, m)| {
                m.get(name)
                    .map(|meta| (a.clone(), serde_json::to_value(meta).unwrap_or(J::Null)))
            })
            .collect();
        indices.insert(name.clone(), json!({"meta": im, "shards": shards, "aliases": aliases}));
    }
    let end = util::now_ms() as u64;
    let uuid = util::uuid();
    let total_shards: usize = indices
        .values()
        .map(|v| v["shards"].as_array().map_or(0, |a| a.len()))
        .sum();
    let info = json!({
        "snapshot": snap, "uuid": uuid, "repository": repo, "version_id": 9_050_799, "version": "9.5.7",
        "indices": names, "data_streams": [], "include_global_state": b["include_global_state"].as_bool().unwrap_or(true),
        "state": "SUCCESS", "start_time_in_millis": start, "end_time_in_millis": end, "duration_in_millis": end - start,
        "failures": [], "shards": {"total": total_shards, "failed": 0, "successful": total_shards},
        "stats": {"files_copied": copied, "files_reused": reused, "bytes_copied": bytes},
        "payload": indices
    });
    st.put(&format!("snap-{snap}.json"), info.to_string().as_bytes())?;
    cdb_common::log!(cdb_common::log::Module::Core, cdb_common::log::Level::Info, "snapshot created"; snapshot = snap, files_copied = copied, files_reused = reused);
    // хранение N последних
    if let Some(max) = r["settings"]["max_snapshots"]
        .as_u64()
        .or_else(|| r["settings"]["max_snapshots"].as_str().and_then(|x| x.parse().ok()))
    {
        let all = read_snaps(&*st)?;
        for old in all.iter().take(all.len().saturating_sub(max as usize)) {
            if let Some(name) = old["snapshot"].as_str() {
                delete_inner(&*st, name)?;
            }
        }
    }
    let mut out = info.clone();
    if let Some(o) = out.as_object_mut() {
        o.remove("payload");
        o.remove("stats");
    }
    ok(json!({"snapshot": out}))
}

fn latest_manifest(store: &dyn ObjectStore, uuid: &str, shard: u32) -> EsResult<Option<J>> {
    let names = store.list(&format!("idx/{uuid}/{shard}/manifest-"))?;
    match names.last() {
        Some(l) => Ok(store.get(l)?.and_then(|b| serde_json::from_slice(&b).ok())),
        None => Ok(None),
    }
}

fn public(v: &J) -> J {
    let mut o = v.clone();
    if let Some(m) = o.as_object_mut() {
        m.remove("payload");
        m.remove("stats");
    }
    o
}

fn list(n: &Node, repo: &str, snap: &str) -> EsResult<Response> {
    let (st, _) = repo_store(n, repo)?;
    let all = read_snaps(&*st)?;
    let pick: Vec<J> = all
        .iter()
        .filter(|v| {
            snap.split(',')
                .any(|p| p == "_all" || util::wildcard(p, v["snapshot"].as_str().unwrap_or("")))
        })
        .map(public)
        .collect();
    if pick.is_empty() && !snap.contains('*') && snap != "_all" {
        return Err(snap_missing(repo, snap));
    }
    let total = pick.len();
    ok(json!({"snapshots": pick, "total": total, "remaining": 0}))
}

fn delete_inner(st: &dyn ObjectStore, snap: &str) -> EsResult<()> {
    st.delete(&format!("snap-{snap}.json"))?;
    // блобы без ссылок из оставшихся снапшотов
    let mut used = HashSet::new();
    for v in read_snaps(st)? {
        for idx in v["payload"].as_object().into_iter().flat_map(|o| o.values()) {
            for sh in idx["shards"].as_array().into_iter().flatten() {
                for f in sh["segs"].as_array().into_iter().flatten() {
                    for x in f["files"].as_array().into_iter().flatten() {
                        used.insert(blob_name(f["base"].as_str().unwrap_or(""), x[0].as_str().unwrap_or("")));
                    }
                }
            }
        }
    }
    for b in st.list("blobs/")? {
        if !used.contains(&b) {
            st.delete(&b)?;
        }
    }
    Ok(())
}

fn delete(n: &Node, repo: &str, snap: &str) -> EsResult<Response> {
    let (st, _) = repo_store(n, repo)?;
    if st.get(&format!("snap-{snap}.json"))?.is_none() {
        return Err(snap_missing(repo, snap));
    }
    delete_inner(&*st, snap)?;
    ok(json!({"acknowledged": true}))
}

fn restore(n: &Node, repo: &str, snap: &str, b: &J) -> EsResult<Response> {
    let (st, _) = repo_store(n, repo)?;
    let raw = st
        .get(&format!("snap-{snap}.json"))?
        .ok_or_else(|| snap_missing(repo, snap))?;
    let info: J = serde_json::from_slice(&raw).map_err(|e| EsError::new(500, "snapshot_exception", e.to_string()))?;
    let pats: Vec<String> = match &b["indices"] {
        J::String(s) => s.split(',').map(String::from).collect(),
        J::Array(a) => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
        _ => vec!["*".into()],
    };
    let rename = b["rename_pattern"].as_str().map(|p| {
        (
            p.to_string(),
            b["rename_replacement"].as_str().unwrap_or("").to_string(),
        )
    });
    let include_aliases = b["include_aliases"].as_bool().unwrap_or(true);
    let payload = info["payload"].as_object().cloned().unwrap_or_default();
    let mut restored = Vec::new();
    let mut plan = Vec::new();
    for (name, v) in &payload {
        let inc = pats
            .iter()
            .filter(|p| !p.starts_with('-'))
            .any(|p| util::wildcard(p, name))
            && !pats
                .iter()
                .filter_map(|p| p.strip_prefix('-'))
                .any(|p| util::wildcard(p, name));
        if !inc {
            continue;
        }
        let target = match &rename {
            Some((p, r)) => rename_index(name, p, r),
            None => name.clone(),
        };
        if n.sm.get().indices.contains_key(&target) {
            return Err(EsError::new(500, "snapshot_restore_exception", format!("[{repo}:{snap}/{}] cannot restore index [{target}] because an open index with same name already exists in the cluster. Either close or delete the existing index or restore the index under a different name by providing a rename pattern and replacement name", info["uuid"].as_str().unwrap_or(""))));
        }
        plan.push((name.clone(), target, v.clone()));
    }
    for (_, target, v) in &plan {
        let mut meta: IndexMeta = serde_json::from_value(v["meta"].clone())
            .map_err(|e| EsError::new(500, "snapshot_exception", e.to_string()))?;
        meta.uuid = util::uuid();
        meta.routing = vec![Routing::default(); meta.shards as usize];
        if let Some(o) = meta.body.as_object_mut() {
            o.remove("aliases");
        }
        // манифесты и сегменты нового индекса — до его создания: первичные копии восстановятся из них
        for (sh, man) in v["shards"].as_array().into_iter().flatten().enumerate() {
            let segs: Vec<SegFile> = serde_json::from_value(man["segs"].clone()).unwrap_or_default();
            for f in &segs {
                for (ext, size, crc) in &f.files {
                    let dst = format!("idx/{}.{ext}", f.base);
                    if n.store.list(&dst)?.iter().any(|x| *x == dst) {
                        continue;
                    }
                    let (len, c) =
                        objstore::copy_object(&*st, &blob_name(&f.base, ext), &*n.store, &dst)?.ok_or_else(|| {
                            EsError::new(
                                500,
                                "snapshot_restore_exception",
                                format!("missing blob for {}", f.base),
                            )
                        })?;
                    if c != *crc || len != *size {
                        let _ = n.store.delete(&dst);
                        return Err(EsError::new(
                            500,
                            "snapshot_restore_exception",
                            format!("checksum mismatch for blob {}", f.base),
                        ));
                    }
                }
            }
            let manifest = json!({"term": 0, "gen": 0, "seq": man["seq"], "segs": segs});
            n.store.put(
                &format!("idx/{}/{sh}/manifest-{:010}-{:016}.json", meta.uuid, 0, 0),
                manifest.to_string().as_bytes(),
            )?;
        }
        n.propose_sync(json!({"op": "create_index", "name": target, "meta": meta}))?;
        restored.push(target.clone());
    }
    if include_aliases {
        let mut s = n.sm.get().aliases.clone();
        for (_, target, v) in &plan {
            for (a, meta) in v["aliases"].as_object().into_iter().flatten() {
                if let Ok(m) = serde_json::from_value(meta.clone()) {
                    s.entry(a.clone()).or_default().insert(target.clone(), m);
                }
            }
        }
        n.propose_sync(json!({"op": "set_aliases", "aliases": s}))?;
    }
    // wait_for_completion: дождаться запуска первичных копий
    if b.get("wait_for_completion").and_then(|x| x.as_bool()).unwrap_or(true) {
        let end = std::time::Instant::now() + Duration::from_secs(600);
        while std::time::Instant::now() < end {
            let s = n.sm.get();
            if restored.iter().all(|t| {
                s.indices.get(t).is_some_and(|im| {
                    im.routing
                        .iter()
                        .all(|r| r.primary.as_ref().is_some_and(|p| r.started.contains(p)))
                })
            }) {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    let shards: usize = plan
        .iter()
        .map(|p| p.2["shards"].as_array().map_or(0, |a| a.len()))
        .sum();
    ok(
        json!({"snapshot": {"snapshot": snap, "indices": restored, "shards": {"total": shards, "failed": 0, "successful": shards}}}),
    )
}

/// rename_pattern — регулярное выражение Java; поддерживаются `(.+)` и `$1`, иначе — замена подстроки.
fn rename_index(name: &str, pattern: &str, repl: &str) -> String {
    if pattern == "(.+)" {
        return repl.replace("$1", name);
    }
    if let Some(prefix) = pattern.strip_suffix("(.+)") {
        if let Some(rest) = name.strip_prefix(prefix) {
            return repl.replace("$1", rest);
        }
        return name.to_string();
    }
    name.replace(pattern, repl)
}
