//! `JSON.*`: the commands of the RedisJSON module on JSON documents (`crate::json`). A JSONPath (`$...`)
//! selects any number of values and the reply has one item for each; a legacy path (`.a.b`) selects one and
//! the reply is that item, or an error when there is none.
use crate::cmd::{self, eq};
use crate::ctx::Ctx;
use crate::json::{self, at, at_mut, Doc, Fmt, Path, Step, J};
use crate::resp::Reply;
use crate::types::{Bytes, Value};

fn path_of(a: &[Bytes], i: usize) -> Result<Path, Reply> {
    match a.get(i) {
        None => Ok(Path::root()),
        Some(p) => Path::parse(p).map_err(|e| Reply::err(format!("ERR {e}"))),
    }
}

fn value_of(t: &[u8]) -> Result<J, Reply> {
    json::parse(t).map_err(Reply::Err)
}

fn wrong_key() -> Reply {
    Reply::err("Existing key has wrong Redis type")
}

fn missing(p: &Path) -> Reply {
    Reply::err(format!("ERR Path '{}' does not exist", p.text))
}

fn no_key() -> Reply {
    Reply::err("ERR could not perform this operation on a key that doesn't exist")
}

fn expected(what: &str, v: &J) -> String {
    format!(
        "WRONGTYPE wrong type of path value - expected {what} but found {}",
        v.type_name()
    )
}

/// The document at `key`: `Ok(None)` when the key is missing.
fn doc<'c>(c: &'c mut Ctx, key: &[u8]) -> Result<Option<&'c J>, Reply> {
    match c.get(key) {
        None => Ok(None),
        Some(Value::Json(j)) => Ok(Some(j)),
        Some(_) => Err(wrong_key()),
    }
}

fn doc_mut<'c>(c: &'c mut Ctx, key: &[u8]) -> Result<Option<&'c mut Doc>, Reply> {
    match c.peek(key).map(|e| matches!(&*e.val, Value::Json(_))) {
        None => return Ok(None),
        Some(false) => return Err(wrong_key()),
        Some(true) => {}
    }
    match c.get_mut(key) {
        Some(Value::Json(j)) => Ok(Some(j)),
        _ => Ok(None),
    }
}

/// About what the values at `places` take when each of them grows by a little: a text or a table is copied into one twice
/// as large.
fn grown(root: &J, places: &[Vec<Step>]) -> usize {
    let one = |v: &J| match v {
        J::Str(s) => 2 * s.len().max(8),
        J::Arr(a) => 2 * a.len().max(4) * std::mem::size_of::<J>(),
        // (the first table of an empty one has places for a few)
        J::Obj(o) => 2 * o.len().max(4) * (std::mem::size_of::<J>() + 64),
        _ => 0,
    };
    places.iter().filter_map(|q| at(root, q)).map(one).sum()
}

/// About what the objects of `target` take that get a new key from `patch`, at any depth ([`json::merge`]).
fn merge_grown(target: &J, patch: &J) -> usize {
    let (J::Obj(t), J::Obj(p)) = (target, patch) else {
        return 0;
    };
    let below: usize = p.iter().filter_map(|(k, v)| Some(merge_grown(t.get(k)?, v))).sum();
    let new = p.iter().any(|(k, v)| *v != J::Null && !t.contains_key(k));
    below + if new { grown(target, &[Vec::new()]) } else { 0 }
}

fn text(v: &J) -> Reply {
    Reply::Bulk(v.to_text().into_bytes())
}

/// A read of every value the path selects: `f` gives the item, or the error of a legacy path.
fn read_each(c: &mut Ctx, a: &[Bytes], nil_if_absent: bool, f: impl Fn(&J) -> Result<Reply, String>) -> Reply {
    read_any(c, a, nil_if_absent, None, f)
}

/// The error of a legacy path that selects nothing or a value of another type, as RedisJSON words it for
/// some commands: (the path as given rather than as `$...`, what the value should be).
type Bad = Option<(bool, &'static str)>;

fn bad_path(p: &Path, b: (bool, &str)) -> String {
    let t = if b.0 { &p.orig } else { &p.text };
    format!("ERR Path '{t}' does not exist or not {}", b.1)
}

fn read_each_or(c: &mut Ctx, a: &[Bytes], bad: Bad, f: impl Fn(&J) -> Result<Reply, String>) -> Reply {
    read_any(c, a, false, bad, f)
}

fn write_each_or(
    c: &mut Ctx,
    key: &[u8],
    p: &Path,
    bad: Bad,
    stays: impl Fn(&J) -> Option<Result<Reply, String>>,
    f: impl FnMut(&mut J) -> Result<Reply, String>,
) -> Result<Vec<Result<Reply, String>>, Reply> {
    write_each_told(c, key, p, bad, |_, _| 0, stays, f)
}

/// [`write_each_or`]; `told`: the bytes of what the reply says of a value.
fn write_each_told(
    c: &mut Ctx,
    key: &[u8],
    p: &Path,
    bad: Bad,
    told: impl Fn(&J, usize) -> usize,
    stays: impl Fn(&J) -> Option<Result<Reply, String>>,
    f: impl FnMut(&mut J) -> Result<Reply, String>,
) -> Result<Vec<Result<Reply, String>>, Reply> {
    let r = write_all(c, key, p, told, stays, f);
    let Some(b) = bad else { return r };
    match r {
        Err(Reply::Err(e)) if e.contains("does not exist") => Err(Reply::Err(bad_path(p, b))),
        Ok(items) if p.legacy => Ok(items
            .into_iter()
            .map(|x| x.map_err(|e| if e.is_empty() { bad_path(p, b) } else { e }))
            .collect()),
        r => r,
    }
}

fn read_any(c: &mut Ctx, a: &[Bytes], nil_if_absent: bool, bad: Bad, f: impl Fn(&J) -> Result<Reply, String>) -> Reply {
    let p = match path_of(a, 2) {
        Ok(p) => p,
        Err(e) => return e,
    };
    let root = match doc(c, &a[1]) {
        Ok(Some(r)) => r,
        Ok(None) => return Reply::Nil,
        Err(e) => return e,
    };
    let found = p.find(root);
    if p.legacy {
        return match found.first().and_then(|q| at(root, q)) {
            None if nil_if_absent => Reply::Nil,
            None => match bad {
                // (ARRLEN: the path as given; OBJKEYS, OBJLEN: no value)
                Some((true, _)) => Reply::err(format!("ERR Path '{}' does not exist", p.orig)),
                Some(_) => Reply::Nil,
                None => missing(&p),
            },
            Some(v) => match f(v) {
                Ok(r) => super::Room::new().fit(r).unwrap_or_else(|e| e),
                Err(e) => match bad {
                    Some(b) if e.is_empty() => Reply::Err(bad_path(&p, b)),
                    _ => Reply::Err(e),
                },
            },
        };
    }
    // (one value may be selected many times)
    let mut seen = std::collections::HashSet::new();
    for v in found.iter().filter_map(|q| at(root, q)) {
        if found.len() > 1 && !seen.insert(std::ptr::from_ref(v)) {
            json::again(v);
            if json::spent() {
                return json::too_many_error();
            }
        }
    }
    let mut room = super::Room::new();
    super::array(
        found
            .iter()
            .filter_map(|q| at(root, q))
            .map(|v| room.fit(f(v).unwrap_or(Reply::Nil))),
    )
}

thread_local! {
    /// By how much the change of one array or object that [`write_all`] runs made it larger ([`J::below`]).
    static BY: std::cell::Cell<isize> = const { std::cell::Cell::new(0) };
}

/// What these take as items of an array.
fn items_take(vs: &[J]) -> isize {
    vs.iter().map(|v| J::PLACE + v.below()).sum::<usize>() as isize
}

/// A change of every value the path selects; the items (None: the value has another type) and whether the
/// path is legacy. The error of a legacy path comes back as the only item.
fn write_each(
    c: &mut Ctx,
    key: &[u8],
    p: &Path,
    stays: impl Fn(&J) -> Option<Result<Reply, String>>,
    f: impl FnMut(&mut J) -> Result<Reply, String>,
) -> Result<Vec<Result<Reply, String>>, Reply> {
    write_all(c, key, p, |_, _| 0, stays, f)
}

/// `told`: about how much the reply says of a value, before the first of them is changed; and how many times the path
/// has selected this very value before. `stays`: the item of a value that this command leaves as it is (`f` never sees
/// it). When all of them stay nothing was written: no record, no new version for WATCH.
fn write_all(
    c: &mut Ctx,
    key: &[u8],
    p: &Path,
    told: impl Fn(&J, usize) -> usize,
    stays: impl Fn(&J) -> Option<Result<Reply, String>>,
    mut f: impl FnMut(&mut J) -> Result<Reply, String>,
) -> Result<Vec<Result<Reply, String>>, Reply> {
    let root = match doc(c, key)? {
        Some(r) => r,
        None => return Err(no_key()),
    };
    let found = places(root, p)?;
    if p.legacy && found.is_empty() {
        return Err(missing(p));
    }
    if !found.iter().filter_map(|q| at(root, q)).any(|v| stays(v).is_none()) {
        return Ok(found.iter().filter_map(|q| stays(at(root, q)?)).collect());
    }
    let mut out = Vec::with_capacity(found.len());
    let mut times = std::collections::HashMap::with_capacity(found.len());
    let told: usize = found
        .iter()
        .filter_map(|q| {
            let n = times.entry(q).or_insert(0usize);
            *n += 1;
            let v = at(root, q)?;
            if *n > 1 {
                json::again(v);
            }
            Some(told(v, *n - 1))
        })
        .sum();
    drop(times);
    if json::over() {
        return Err(json::too_many_error());
    }
    crate::refuse::room(found.len() * 100 + grown(root, &found) + told);
    let Some(root) = doc_mut(c, key)? else {
        return Err(no_key());
    };
    root.change(|root| {
        let mut by = 0isize;
        for q in &found {
            if let Some(v) = at_mut(root, q) {
                out.push(stays(v).unwrap_or_else(|| {
                    // (of an array or an object the change itself tells)
                    let before = v.alone();
                    BY.set(0);
                    let r = f(v);
                    by += match (before, v.alone()) {
                        (Some(b), Some(a)) => a as isize - b as isize,
                        _ => BY.get(),
                    };
                    r
                }));
            }
        }
        ((), by)
    });
    Ok(out)
}

/// The values a path selects in a document that is to be changed: all of them, or an error. (A change of some of them would
/// not be the one that the journal and the replicas run.)
fn places(root: &J, p: &Path) -> Result<Vec<Vec<Step>>, Reply> {
    let found = p.find(root);
    match json::over() {
        true => Err(json::too_many_error()),
        false => Ok(found),
    }
}

/// The reply of a change: a legacy path gives its one item (or error), a JSONPath an array of them.
fn shaped(p: &Path, items: Vec<Result<Reply, String>>) -> Reply {
    if p.legacy {
        return match items.into_iter().next() {
            Some(Ok(r)) => r,
            Some(Err(e)) => Reply::Err(e),
            None => Reply::Nil,
        };
    }
    Reply::Array(items.into_iter().map(|r| r.unwrap_or(Reply::Nil)).collect())
}

/// Sets `v` at the path; Ok(false) when nothing was set (NX/XX, or no parent).
/// Refuses a value of `depth` levels where it would make a document deeper than one that can be read again
/// (`more`: levels between the place and the value).
fn fits(c: &mut Ctx, key: &[u8], p: &Path, more: usize, depth: usize) -> Result<(), Reply> {
    let Ok(Some(root)) = doc(c, key) else { return Ok(()) };
    let place = places(root, p)?.iter().map(|q| q.len() + more).max();
    if place.unwrap_or(0) + depth > json::MAX_DEPTH {
        return Err(Reply::err("ERR recursion limit exceeded"));
    }
    Ok(())
}

/// Refuses a change that puts `each` bytes into every one of `n` places when they do not fit.
fn copies(c: &mut Ctx, n: usize, each: usize) -> Result<(), Reply> {
    crate::refuse::room(n.saturating_mul(each));
    if n < 2 {
        return Ok(());
    }
    super::Room::of_write(c).take(n.saturating_mul(each))?;
    c.grow(n * each)
}

/// [`copies`] for the values the path selects.
fn copies_at(c: &mut Ctx, key: &[u8], p: &Path, each: usize) -> Result<(), Reply> {
    let n = match doc(c, key) {
        Ok(Some(root)) => places(root, p)?.len(),
        _ => 0,
    };
    copies(c, n, each)
}

fn set_at(c: &mut Ctx, key: &[u8], p: &Path, v: J, nx: bool, xx: bool) -> Result<bool, Reply> {
    let exists = match c.peek(key) {
        None => false,
        Some(e) if matches!(&*e.val, Value::Json(_)) => true,
        Some(_) => return Err(wrong_key()),
    };
    if !exists {
        if !p.is_root() {
            return Err(Reply::err("ERR new objects must be created at the root"));
        }
        if xx {
            return Ok(false);
        }
        c.put(key, Value::Json(Box::new(Doc::new(v))), 0);
        return Ok(true);
    }
    if p.is_root() {
        if nx {
            return Ok(false);
        }
        let Some(root) = doc_mut(c, key)? else { return Ok(false) };
        *root = Doc::new(v);
        return Ok(true);
    }
    // (find before taking the value for writing: a SET that sets nothing leaves the key untouched)
    let (found, parents, name) = {
        let Some(root) = doc(c, key)? else { return Ok(false) };
        let found = p.find(root);
        let (parents, name) = match (found.is_empty(), p.parent_and_key()) {
            (true, Some((pp, name))) => {
                let ps: Vec<Vec<Step>> = pp
                    .find(root)
                    .into_iter()
                    .filter(|q| matches!(at(root, q), Some(J::Obj(_))))
                    .collect();
                (ps, name)
            }
            _ => (Vec::new(), String::new()),
        };
        (found, parents, name)
    };
    // (before anything is changed: what was not found whole is not written in part)
    if json::too_many() {
        return Err(json::too_many_error());
    }
    let deepest = found
        .iter()
        .map(Vec::len)
        .chain(parents.iter().map(|q| q.len() + 1))
        .max();
    if deepest.unwrap_or(0) + v.depth() > json::MAX_DEPTH {
        return Err(Reply::err("ERR recursion limit exceeded"));
    }
    if nx && !found.is_empty() || found.is_empty() && (xx || parents.is_empty()) {
        return Ok(false);
    }
    copies(c, found.len().max(parents.len()), v.held() + name.len())?;
    if !found.is_empty() {
        let Some(root) = doc_mut(c, key)? else { return Ok(false) };
        // (the last of them gets the value itself)
        let new = v.below() as isize;
        let mut v = Some(v);
        root.change(|root| {
            let mut by = 0;
            for (i, q) in found.iter().enumerate() {
                let one = if i + 1 == found.len() { v.take() } else { v.clone() };
                if let (Some(x), Some(one)) = (at_mut(root, q), one) {
                    by += new - x.below() as isize;
                    *x = one;
                }
            }
            ((), by)
        });
        return Ok(true);
    }
    let more = doc(c, key)?.map_or(0, |r| grown(r, &parents));
    crate::refuse::room(more);
    let Some(root) = doc_mut(c, key)? else { return Ok(false) };
    let (new, place) = (v.below() as isize, (J::PLACE + J::NAME + name.len()) as isize);
    let mut v = Some(v);
    root.change(|root| {
        let mut by = 0;
        for (i, q) in parents.iter().enumerate() {
            let one = if i + 1 == parents.len() { v.take() } else { v.clone() };
            if let (Some(J::Obj(m)), Some(one)) = (at_mut(root, q), one) {
                // (one parent may be selected twice)
                by += match m.insert(name.clone(), one) {
                    Some(old) => new - old.below() as isize,
                    None => new + place,
                };
            }
        }
        ((), by)
    });
    Ok(true)
}

pub fn set(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (mut nx, mut xx) = (false, false);
    for o in &a[4..] {
        if eq(o, "nx") && !xx {
            nx = true;
        } else if eq(o, "xx") && !nx {
            xx = true;
        } else {
            return cmd::syntax();
        }
    }
    let p = match path_of(a, 2) {
        Ok(p) => p,
        Err(e) => return e,
    };
    let v = match value_of(&a[3]) {
        Ok(v) => v,
        Err(e) => return e,
    };
    match set_at(c, &a[1], &p, v, nx, xx) {
        Ok(true) => Reply::Ok,
        Ok(false) => Reply::Nil,
        Err(e) => e,
    }
}

pub fn mset(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if !(a.len() - 1).is_multiple_of(3) {
        return cmd::wrong_args("json.mset");
    }
    let mut todo = Vec::new();
    for t in a[1..].chunks(3) {
        let p = match path_of(t, 1) {
            Ok(p) => p,
            Err(e) => return e,
        };
        let v = match value_of(&t[2]) {
            Ok(v) => v,
            Err(e) => return e,
        };
        match c.peek(&t[0]) {
            Some(e) if !matches!(&*e.val, Value::Json(_)) => return wrong_key(),
            None if !p.is_root() => return Reply::err("ERR new objects must be created at the root"),
            _ => {}
        }
        todo.push((t[0].clone(), p, v));
    }
    // (their own copies of documents that a copy or a snapshot has too: all of them, or nothing is changed)
    for (k, ..) in &todo {
        c.prepare(k);
    }
    for (i, (k, p, v)) in todo.into_iter().enumerate() {
        // (what a path selects depends on what was set before it)
        let r = c.step(|c| set_at(c, &k, &p, v, false, false)).unwrap_or_else(Err);
        let e = match r {
            Err(e) => e,
            Ok(_) if json::too_many() => json::too_many_error(),
            Ok(_) => continue,
        };
        // (those before it are in: the journal and the replicas get them too)
        if i > 0 {
            c.journal(a[..1 + 3 * i].to_vec());
        }
        return e;
    }
    Reply::Ok
}

/// The values `p` selects in `root`, as an array; None when they (one can be in another) take more than `room`.
fn all(root: &J, p: &Path, room: &mut usize) -> Option<J> {
    let mut out = Vec::new();
    for v in p.find(root).iter().filter_map(|q| at(root, q)) {
        *room = room.checked_sub(v.held())?;
        out.push(v.clone());
    }
    Some(J::Arr(out))
}

pub fn get(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let mut f = Fmt::default();
    let mut i = 2;
    let mut paths: Vec<(Bytes, Path)> = Vec::new();
    while i < a.len() {
        let w = &a[i];
        let opt = |x: &str| eq(w, x) && i + 1 < a.len();
        if opt("indent") {
            f.indent = String::from_utf8_lossy(&a[i + 1]).to_string();
            i += 2;
        } else if opt("newline") {
            f.newline = String::from_utf8_lossy(&a[i + 1]).to_string();
            i += 2;
        } else if opt("space") {
            f.space = String::from_utf8_lossy(&a[i + 1]).to_string();
            i += 2;
        } else if eq(w, "noescape") {
            i += 1;
        } else {
            match Path::parse(w) {
                Ok(p) => paths.push((w.clone(), p)),
                Err(e) => return Reply::err(format!("ERR {e}")),
            }
            i += 1;
        }
    }
    let root = match doc(c, &a[1]) {
        Ok(Some(r)) => r,
        Ok(None) => return Reply::Nil,
        Err(e) => return e,
    };
    let out = |v: &J| {
        if f.adds(v, 0) > super::max_reply() || v.held() > 2 * super::max_reply() {
            return super::too_large();
        }
        let mut s = String::new();
        v.write(&mut s, &f, 0);
        Reply::Bulk(s.into_bytes())
    };
    let mut room = super::max_reply();
    if paths.is_empty() {
        return out(root);
    }
    if paths.len() == 1 {
        let p = &paths[0].1;
        if !p.legacy {
            return match all(root, p, &mut room) {
                Some(v) => out(&v),
                None => super::too_large(),
            };
        }
        return match p.find(root).first().and_then(|q| at(root, q)) {
            Some(v) => out(v),
            None => missing(p),
        };
    }
    let legacy = paths.iter().all(|(_, p)| p.legacy);
    let mut m = indexmap::IndexMap::new();
    for (t, p) in &paths {
        let v = if legacy {
            match p.find(root).first().and_then(|q| at(root, q)) {
                Some(v) => match room.checked_sub(v.held()) {
                    Some(left) => {
                        room = left;
                        v.clone()
                    }
                    None => return super::too_large(),
                },
                None => return missing(p),
            }
        } else {
            match all(root, p, &mut room) {
                Some(v) => v,
                None => return super::too_large(),
            }
        };
        m.insert(String::from_utf8_lossy(t).to_string(), v);
    }
    // (in the order given: RedisJSON's follows a hash)
    out(&J::Obj(m))
}

pub fn mget(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let p = match path_of(a, a.len() - 1) {
        Ok(p) => p,
        Err(e) => return e,
    };
    let mut out = Vec::new();
    let mut room = super::max_reply();
    for k in &a[1..a.len() - 1] {
        let r = match c.get(k) {
            Some(Value::Json(root)) => match all(root, &p, &mut room) {
                Some(J::Arr(v)) if p.legacy => v.first().map(text).unwrap_or(Reply::Nil),
                Some(v) => text(&v),
                None => return super::too_large(),
            },
            _ => Reply::Nil,
        };
        out.push(r);
    }
    Reply::Array(out)
}

/// Removes the values at these places; how many went, and by how much [`J::below`] of the document changed.
fn take_out(root: &mut J, mut found: Vec<Vec<Step>>) -> (i64, isize) {
    let (mut n, mut by) = (0, 0);
    // (the last elements of an array first: removing one does not move those still to remove; and nothing under a
    // value that goes itself, as RedisJSON does)
    found.sort_by(|x, y| {
        let steps = x.iter().zip(y).map(|s| match s {
            (Step::Key(a), Step::Key(b)) => a.cmp(b),
            (Step::Idx(a), Step::Idx(b)) => b.cmp(a),
            (Step::Idx(_), Step::Key(_)) => std::cmp::Ordering::Less,
            (Step::Key(_), Step::Idx(_)) => std::cmp::Ordering::Greater,
        });
        steps
            .fold(std::cmp::Ordering::Equal, |o, s| o.then(s))
            .then(x.len().cmp(&y.len()))
    });
    found.dedup_by(|x, kept| x.starts_with(kept));
    // (the deepest first: what is taken out of an array moves nothing that is still to be found. Those of one parent
    // stay together, and go at once)
    found.sort_by_key(|q| std::cmp::Reverse(q.len()));
    let parent = |q: &Vec<Step>| q.len().saturating_sub(1);
    for of in found.chunk_by(|x, y| x.len() == y.len() && x[..parent(x)] == y[..parent(y)]) {
        let q = &of[0];
        let lasts = of.iter().filter_map(|q| q.last());
        match at_mut(root, &q[..parent(q)]) {
            Some(J::Obj(m)) => {
                for k in lasts {
                    // (as RedisJSON removes a key: the last key takes its place)
                    if let Step::Key(k) = k {
                        if let Some(old) = m.swap_remove(k) {
                            n += 1;
                            by -= (J::NAME + k.len()) as isize + items_take(std::slice::from_ref(&old));
                        }
                    }
                }
            }
            Some(J::Arr(v)) => {
                // (from the last to the first)
                let mut out: Vec<usize> = lasts
                    .filter_map(|s| match s {
                        Step::Idx(i) if *i < v.len() => Some(*i),
                        _ => None,
                    })
                    .collect();
                n += out.len() as i64;
                let mut i = 0;
                v.retain(|x| {
                    let goes = out.last() == Some(&i);
                    if goes {
                        by -= items_take(std::slice::from_ref(x));
                        out.pop();
                    }
                    i += 1;
                    !goes
                });
            }
            _ => {}
        }
    }
    (n, by)
}

pub fn del(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if a.len() > 3 {
        return cmd::wrong_args(&cmd::name(a));
    }
    let p = match path_of(a, 2) {
        Ok(p) => p,
        Err(e) => return e,
    };
    match c.peek(&a[1]) {
        None => return Reply::Int(0),
        Some(e) if !matches!(&*e.val, Value::Json(_)) => return wrong_key(),
        _ => {}
    }
    if p.is_root() {
        return Reply::Int(c.del(&a[1]) as i64);
    }
    let found = match doc(c, &a[1]) {
        Ok(Some(r)) => match places(r, &p) {
            Ok(f) => f,
            Err(e) => return e,
        },
        Ok(None) => return Reply::Int(0),
        Err(e) => return e,
    };
    if found.is_empty() {
        return Reply::Int(0);
    }
    // (they are put in order after the change has begun)
    crate::refuse::room(found.len() * 40);
    let Ok(Some(root)) = doc_mut(c, &a[1]) else {
        return Reply::Int(0);
    };
    Reply::Int(root.change(|root| take_out(root, found)))
}

pub fn type_(c: &mut Ctx, a: &[Bytes]) -> Reply {
    read_each(c, a, true, |v| Ok(Reply::Bulk(v.type_name().as_bytes().to_vec())))
}

pub fn strlen(c: &mut Ctx, a: &[Bytes]) -> Reply {
    read_each(c, a, false, |v| match v {
        J::Str(s) => Ok(Reply::Int(s.len() as i64)),
        _ => Err(expected("string", v)),
    })
}

pub fn arrlen(c: &mut Ctx, a: &[Bytes]) -> Reply {
    read_each_or(c, a, Some((true, "an array")), |v| match v {
        J::Arr(x) => Ok(Reply::Int(x.len() as i64)),
        _ => Err(String::new()),
    })
}

pub fn objlen(c: &mut Ctx, a: &[Bytes]) -> Reply {
    read_each(c, a, true, |v| match v {
        J::Obj(m) => Ok(Reply::Int(m.len() as i64)),
        _ => Err(expected("object", v)),
    })
}

pub fn objkeys(c: &mut Ctx, a: &[Bytes]) -> Reply {
    read_each_or(c, a, Some((false, "an object")), |v| match v {
        J::Obj(m) => Ok(Reply::Array(
            m.keys().map(|k| Reply::Bulk(k.clone().into_bytes())).collect(),
        )),
        _ => Err(String::new()),
    })
}

pub fn arrindex(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if a.len() > 6 {
        return cmd::wrong_args("json.arrindex");
    }
    let needle = match value_of(&a[3]) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let num = |i: usize| match a.get(i) {
        None => Ok(0),
        Some(b) => cmd::int(b),
    };
    let (start, stop) = match (num(4), num(5)) {
        (Ok(s), Ok(e)) => (s, e),
        (Err(e), _) | (_, Err(e)) => return e,
    };
    read_each(c, &a[..3], false, |v| match v {
        J::Arr(x) => {
            let len = x.len() as i64;
            let fix = |i: i64| if i < 0 { (len + i).max(0) } else { i.min(len) };
            let s = fix(start).min((len - 1).max(0));
            let e = if stop == 0 { len } else { fix(stop) };
            let at = (s..e).find(|&i| x[i as usize] == needle);
            Ok(Reply::Int(at.unwrap_or(-1)))
        }
        _ => Err(expected("array", v)),
    })
}

fn num_op(c: &mut Ctx, a: &[Bytes], mul: bool) -> Reply {
    let p = match path_of(a, 2) {
        Ok(p) => p,
        Err(e) => return e,
    };
    let by = match value_of(&a[3]) {
        Ok(v @ (J::Int(_) | J::Float(_))) => v,
        Ok(_) => {
            return Reply::err(format!(
                "ERR Path '{}' does not exist or does not contains a number",
                p.text
            ))
        }
        Err(e) => return e,
    };
    // (a JSONPath shows null for each value that is no number, and may select a hundred thousand of them)
    let none = match p.legacy {
        true => format!("ERR Path '{}' does not exist or does not contains a number", p.text),
        false => String::new(),
    };
    let result = |v: &J| {
        let r = match (v, &by) {
            (J::Int(x), J::Int(y)) => {
                let r = if mul { x.checked_mul(*y) } else { x.checked_add(*y) };
                match r {
                    Some(r) => J::Int(r),
                    None => J::Float(if mul {
                        *x as f64 * *y as f64
                    } else {
                        *x as f64 + *y as f64
                    }),
                }
            }
            (x, y) => match (x.num(), y.num()) {
                (Some(x), Some(y)) => J::Float(if mul { x * y } else { x + y }),
                _ => return Err(none.clone()),
            },
        };
        if let J::Float(f) = r {
            if !f.is_finite() {
                return Err("ERR result is an infinite number".into());
            }
        }
        Ok(r)
    };
    let stays = |v: &J| result(v).err().map(Err);
    let items = match write_each(c, &a[1], &p, stays, |v| {
        *v = result(v)?;
        Ok(text(v))
    }) {
        Ok(x) => x,
        Err(Reply::Err(e)) if e.contains("does not exist") => {
            return Reply::err(format!(
                "ERR Path '{}' does not exist or does not contains a number",
                p.text
            ))
        }
        Err(e) => return e,
    };
    if p.legacy {
        return shaped(&p, items);
    }
    // (a JSONPath gives one text: the new values, null where there was no number)
    let mut out = b"[".to_vec();
    for (i, r) in items.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        out.extend_from_slice(match r {
            Ok(Reply::Bulk(b)) => b,
            _ => b"null",
        });
    }
    out.push(b']');
    Reply::Bulk(out)
}

pub fn numincrby(c: &mut Ctx, a: &[Bytes]) -> Reply {
    num_op(c, a, false)
}

pub fn nummultby(c: &mut Ctx, a: &[Bytes]) -> Reply {
    num_op(c, a, true)
}

pub fn strappend(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let (p, val) = match a.len() {
        3 => (Path::root(), &a[2]),
        4 => match path_of(a, 2) {
            Ok(p) => (p, &a[3]),
            Err(e) => return e,
        },
        _ => return cmd::wrong_args("json.strappend"),
    };
    let add = match value_of(val) {
        Ok(J::Str(s)) => s,
        Ok(_) => {
            return Reply::err(format!(
                "WRONGTYPE wrong type of path value - expected string but found {}",
                String::from_utf8_lossy(val)
            ))
        }
        Err(e) => return e,
    };
    if let Err(e) = copies_at(c, &a[1], &p, add.len()) {
        return e;
    }
    let stays = |v: &J| (!matches!(v, J::Str(_))).then(|| Err(String::new()));
    match write_each_or(c, &a[1], &p, Some((false, "a string")), stays, |v| match v {
        J::Str(s) => {
            s.push_str(&add);
            Ok(Reply::Int(s.len() as i64))
        }
        _ => Err(String::new()),
    }) {
        Ok(items) => shaped(&p, items),
        Err(e) => e,
    }
}

fn values(a: &[Bytes]) -> Result<Vec<J>, Reply> {
    a.iter().map(|t| value_of(t)).collect()
}

pub fn arrappend(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let p = match path_of(a, 2) {
        Ok(p) => p,
        Err(e) => return e,
    };
    let vs = match values(&a[3..]) {
        Ok(v) => v,
        Err(e) => return e,
    };
    if let Err(e) = fits(c, &a[1], &p, 1, vs.iter().map(J::depth).max().unwrap_or(0))
        .and_then(|()| copies_at(c, &a[1], &p, vs.iter().map(J::held).sum()))
    {
        return e;
    }
    let stays = |v: &J| (!matches!(v, J::Arr(_))).then(|| Err(String::new()));
    match write_each_or(c, &a[1], &p, Some((true, "an array")), stays, |v| match v {
        J::Arr(x) => {
            x.extend(vs.iter().cloned());
            BY.set(items_take(&vs));
            Ok(Reply::Int(x.len() as i64))
        }
        _ => Err(String::new()),
    }) {
        Ok(items) => shaped(&p, items),
        Err(e) => e,
    }
}

/// Refuses to put `n` values into one array again and again: all that is in it moves each time.
fn moves(c: &mut Ctx, key: &[u8], p: &Path, n: usize) -> Result<(), Reply> {
    let Some(root) = doc(c, key)? else { return Ok(()) };
    let found = places(root, p)?;
    let mut times = std::collections::HashMap::with_capacity(found.len());
    for q in &found {
        let before = times.entry(q).or_insert(0usize);
        if let (Some(J::Arr(x)), 1..) = (at(root, q), *before) {
            json::takes(x.len() + *before * n);
        }
        *before += 1;
    }
    match json::over() {
        true => Err(json::too_many_error()),
        false => Ok(()),
    }
}

pub fn arrinsert(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let p = match path_of(a, 2) {
        Ok(p) => p,
        Err(e) => return e,
    };
    let idx = match cmd::int(&a[3]) {
        Ok(i) => i,
        Err(e) => return e,
    };
    let vs = match values(&a[4..]) {
        Ok(v) => v,
        Err(e) => return e,
    };
    if let Err(e) = fits(c, &a[1], &p, 1, vs.iter().map(J::depth).max().unwrap_or(0))
        .and_then(|()| copies_at(c, &a[1], &p, vs.iter().map(J::held).sum()))
        .and_then(|()| moves(c, &a[1], &p, vs.len()))
    {
        return e;
    }
    let place = |x: &[J]| {
        let len = x.len() as i64;
        let i = if idx < 0 { len + idx } else { idx };
        (0..=len).contains(&i).then_some(i as usize)
    };
    let stays = |v: &J| match v {
        J::Arr(x) if place(x).is_none() => Some(Err("ERR index out of bounds".into())),
        J::Arr(_) => None,
        _ => Some(Err(String::new())),
    };
    match write_each_or(c, &a[1], &p, Some((false, "an array")), stays, |v| match v {
        J::Arr(x) => {
            if let Some(i) = place(x) {
                x.splice(i..i, vs.iter().cloned());
                BY.set(items_take(&vs));
            }
            Ok(Reply::Int(x.len() as i64))
        }
        _ => Err(String::new()),
    }) {
        Ok(items) => shaped(&p, items),
        Err(e) => e,
    }
}

/// Where in an array of `n` values the one is that `JSON.ARRPOP` at `idx` takes after `before` such pops.
fn nth_popped(n: usize, idx: i64, before: usize) -> Option<usize> {
    let left = n.checked_sub(before).filter(|l| *l > 0)?;
    Some(if idx >= 0 {
        // (the values from there on, then those before it from the end)
        let idx = idx as usize;
        match idx < left {
            true => idx + before,
            false => left - 1,
        }
    } else {
        // (the values from there towards the front, then those after it)
        let back = idx.unsigned_abs() as usize;
        left.checked_sub(back).unwrap_or(before)
    })
}

pub fn arrpop(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if a.len() > 4 {
        return cmd::wrong_args("json.arrpop");
    }
    let p = match path_of(a, 2) {
        Ok(p) => p,
        Err(e) => return e,
    };
    let idx = match a.get(3).map(|b| cmd::int(b)) {
        None => -1,
        Some(Ok(i)) => i,
        Some(Err(e)) => return e,
    };
    let place = |len: usize| {
        let len = len as i64;
        (if idx < 0 { (len + idx).max(0) } else { idx.min(len - 1) }) as usize
    };
    // (a text that grows is in memory up to three times)
    let told = |v: &J, before: usize| match v {
        J::Arr(x) => nth_popped(x.len(), idx, before).map_or(0, |i| 3 * x[i].text_len()),
        _ => 0,
    };
    let stays = |v: &J| match v {
        J::Arr(x) => x.is_empty().then_some(Ok(Reply::Nil)),
        _ => Some(Err(String::new())),
    };
    match write_each_told(c, &a[1], &p, Some((false, "an array")), told, stays, |v| match v {
        J::Arr(x) => {
            let v = x.remove(place(x.len()));
            BY.set(-items_take(std::slice::from_ref(&v)));
            Ok(text(&v))
        }
        _ => Err(String::new()),
    }) {
        Ok(items) => shaped(&p, items),
        Err(e) => e,
    }
}

pub fn arrtrim(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let p = match path_of(a, 2) {
        Ok(p) => p,
        Err(e) => return e,
    };
    let (s, e) = match (cmd::int(&a[3]), cmd::int(&a[4])) {
        (Ok(s), Ok(e)) => (s, e),
        (Err(x), _) | (_, Err(x)) => return x,
    };
    let stays = |v: &J| (!matches!(v, J::Arr(_))).then(|| Err(String::new()));
    match write_each_or(c, &a[1], &p, Some((false, "an array")), stays, |v| match v {
        J::Arr(x) => {
            match cmd::range(s, e, x.len()) {
                Some((s, e)) => {
                    BY.set(-items_take(&x[e + 1..]) - items_take(&x[..s]));
                    x.truncate(e + 1);
                    x.drain(..s);
                }
                None => {
                    BY.set(-items_take(x));
                    x.clear()
                }
            }
            Ok(Reply::Int(x.len() as i64))
        }
        _ => Err(String::new()),
    }) {
        Ok(items) => shaped(&p, items),
        Err(e) => e,
    }
}

pub fn toggle(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let p = match path_of(a, 2) {
        Ok(p) => p,
        Err(e) => return e,
    };
    let legacy = p.legacy;
    let stays = |v: &J| (!matches!(v, J::Bool(_))).then(|| Err(String::new()));
    match write_each_or(c, &a[1], &p, Some((false, "a bool")), stays, |v| match v {
        J::Bool(b) => {
            *b = !*b;
            Ok(if legacy {
                Reply::Bulk(if *b { b"true".to_vec() } else { b"false".to_vec() })
            } else {
                Reply::Int(*b as i64)
            })
        }
        _ => Err(String::new()),
    }) {
        Ok(items) => shaped(&p, items),
        Err(e) => e,
    }
}

pub fn clear(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if a.len() > 3 {
        return cmd::wrong_args("json.clear");
    }
    let p = match path_of(a, 2) {
        Ok(p) => p,
        Err(e) => return e,
    };
    let mut n = 0;
    let stays = |v: &J| {
        let some = match v {
            J::Arr(x) => !x.is_empty(),
            J::Obj(m) => !m.is_empty(),
            J::Int(i) => *i != 0,
            J::UInt(_) => true,
            J::Float(f) => *f != 0.0,
            _ => false,
        };
        (!some).then_some(Ok(Reply::Nil))
    };
    let r = write_each(c, &a[1], &p, stays, |v| {
        let before = v.below() as isize;
        match v {
            J::Arr(x) => x.clear(),
            J::Obj(m) => m.clear(),
            _ => *v = J::Int(0),
        }
        BY.set(v.below() as isize - before);
        n += 1;
        Ok(Reply::Nil)
    });
    match r {
        Ok(_) => Reply::Int(n),
        Err(e) => e,
    }
}

pub fn merge(c: &mut Ctx, a: &[Bytes]) -> Reply {
    let p = match path_of(a, 2) {
        Ok(p) => p,
        Err(e) => return e,
    };
    let patch = match value_of(&a[3]) {
        Ok(v) => v,
        Err(e) => return e,
    };
    let exists = match c.peek(&a[1]) {
        None => false,
        Some(e) if matches!(&*e.val, Value::Json(_)) => true,
        Some(_) => return wrong_key(),
    };
    if !exists {
        if !p.is_root() {
            return Reply::err("ERR new objects must be created at the root");
        }
        let mut v = J::Null;
        json::merge(&mut v, &patch);
        c.put(&a[1], Value::Json(Box::new(Doc::new(v))), 0);
        return Reply::Ok;
    }
    let found = match doc(c, &a[1]) {
        Ok(Some(r)) => match places(r, &p) {
            Ok(f) => f,
            Err(e) => return e,
        },
        _ => Vec::new(),
    };
    if found.is_empty() {
        // (a new key in the parent objects, as JSON.SET adds it)
        let mut v = J::Null;
        json::merge(&mut v, &patch);
        return match set_at(c, &a[1], &p, v, false, false) {
            Ok(_) => Reply::Ok,
            Err(e) => e,
        };
    }
    if let Err(e) = fits(c, &a[1], &p, 0, patch.depth()).and_then(|()| copies(c, found.len(), patch.held() / 2 * 3)) {
        return e;
    }
    let more = match doc(c, &a[1]) {
        Ok(Some(r)) => found
            .iter()
            .filter_map(|q| at(r, q))
            .map(|x| merge_grown(x, &patch))
            .sum(),
        _ => 0,
    };
    crate::refuse::room(more);
    let Ok(Some(root)) = doc_mut(c, &a[1]) else {
        return Reply::Ok;
    };
    root.change(|root| {
        let mut by = 0;
        for q in &found {
            if let Some(x) = at_mut(root, q) {
                by += json::merge(x, &patch);
            }
        }
        ((), by)
    });
    Reply::Ok
}

fn resp(v: &J) -> Reply {
    match v {
        J::Null => Reply::Nil,
        J::Bool(b) => Reply::Simple(if *b { "true" } else { "false" }.into()),
        J::Int(i) => Reply::Int(*i),
        J::UInt(i) => Reply::Bulk(i.to_string().into_bytes()),
        J::Float(f) => Reply::Bulk(f.to_string().into_bytes()),
        J::Str(s) => Reply::Bulk(s.clone().into_bytes()),
        J::Arr(a) => {
            let mut o = vec![Reply::Simple("[".into())];
            o.extend(a.iter().map(resp));
            Reply::Array(o)
        }
        J::Obj(m) => {
            let mut o = vec![Reply::Simple("{".into())];
            for (k, x) in m {
                o.push(Reply::Bulk(k.clone().into_bytes()));
                o.push(resp(x));
            }
            Reply::Array(o)
        }
    }
}

pub fn resp_(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if a.len() > 3 {
        return cmd::wrong_args("json.resp");
    }
    read_each(c, a, false, |v| Ok(resp(v)))
}

pub fn debug(c: &mut Ctx, a: &[Bytes]) -> Reply {
    if eq(&a[1], "help") {
        return Reply::Array(
            [
                "MEMORY <key> [path] - reports memory usage",
                "HELP                - this message",
            ]
            .iter()
            .map(|s| Reply::Bulk(s.as_bytes().to_vec()))
            .collect(),
        );
    }
    if !eq(&a[1], "memory") || a.len() < 3 || a.len() > 4 {
        return Reply::err("ERR unknown subcommand - try `JSON.DEBUG HELP`");
    }
    let r = read_each(c, &a[1..], false, |v| Ok(Reply::Int(v.mem() as i64)));
    match r {
        Reply::Nil => Reply::Int(0),
        r => r,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_taken_out_together_go_as_one_by_one() {
        let doc =
            r#"{"a":[0,1,{"x":1,"y":[5,1,1,6],"z":1},1,[1,2,[1,3,1]],1],"b":{"k":1,"l":[1],"m":1,"n":2},"c":1,"d":3}"#;
        let paths = [
            "$..[?(@==1)]",
            "$..*",
            "$.a[0,2,4]",
            "$..x",
            "$.a[*][*]",
            "$['c','a','c']",
            "$.b.*",
            "$..[0]",
        ];
        for p in paths {
            let root = json::parse(doc.as_bytes()).unwrap();
            let found = Path::parse(p.as_bytes()).unwrap().find(&root);
            assert!(!found.is_empty(), "{p}");
            // (each marked where it is, then a document made without them)
            fn without(v: &J, at: &mut Vec<Step>, found: &[Vec<Step>], n: &mut i64) -> Option<J> {
                if found.contains(at) {
                    *n += 1;
                    return None;
                }
                let mut each = |s: Step, x: &J| {
                    at.push(s);
                    let r = without(x, at, found, n);
                    at.pop();
                    r
                };
                Some(match v {
                    J::Arr(a) => J::Arr(
                        a.iter()
                            .enumerate()
                            .filter_map(|(i, x)| each(Step::Idx(i), x))
                            .collect(),
                    ),
                    J::Obj(m) => J::Obj(
                        m.iter()
                            .filter_map(|(k, x)| Some((k.clone(), each(Step::Key(k.clone()), x)?)))
                            .collect(),
                    ),
                    v => v.clone(),
                })
            }
            let mut n = 0;
            let want = without(&root, &mut Vec::new(), &found, &mut n).unwrap();
            let mut got = root.clone();
            let before = got.below() as isize;
            let (gone, by) = take_out(&mut got, found);
            assert_eq!((gone, before + by), (n, got.below() as isize), "{p}");
            // (the order of names is the one RedisJSON leaves)
            assert!(got == want, "{p}: {} {}", got.to_text(), want.to_text());
        }
    }

    #[test]
    fn the_places_of_repeated_pops() {
        for n in 0..6usize {
            for idx in -7..7i64 {
                let mut x: Vec<usize> = (0..n).collect();
                for before in 0..n + 2 {
                    let len = x.len() as i64;
                    let at = if idx < 0 { (len + idx).max(0) } else { idx.min(len - 1) };
                    let got = (len > 0).then(|| x.remove(at as usize));
                    assert_eq!(nth_popped(n, idx, before), got, "{n} {idx} {before}");
                }
            }
        }
    }
}
