//! Lua scripts, as in Redis 7: `EVAL`/`EVALSHA` (and their `_RO` forms), `SCRIPT`, and libraries of functions
//! (`FUNCTION`, `FCALL`). One Lua 5.1 interpreter runs the scripts one at a time, each under every lock of the
//! store, so a script is atomic; the commands it calls are journaled and replicated as their effects (the
//! script itself is not). The libraries are kept with the metadata of the store (`lua.lib.<name>`), so they
//! are in snapshots, the journal and the replicas. The interpreter has the libraries Redis gives scripts:
//! `string`, `table`, `math`, `cjson`, `cmsgpack`, `struct`, `bit` and `os.clock`; no files, no `require`.
use crate::cmd::{self, Spec};
use crate::ctx::Ctx;
use crate::resp::Reply;
use crate::types::Bytes;
use crate::{apply, arity_ok, now_ms, oom, refuse, Arc, Kv, Opts, Out, Policy};
use mlua::{Function, Lua, LuaOptions, MultiValue, StdLib, Table, Value, Variadic};
use rdb_common::btree::BTreeMap;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Mutex;

/// Prefix of the metadata keys that hold the code of a library of functions.
pub(crate) const LIB_PREFIX: &str = "lua.lib.";

const NO_WRITES: u32 = 1;
const ALLOW_OOM: u32 = 2;
const ALLOW_STALE: u32 = 4;
const NO_CLUSTER: u32 = 8;
const CROSS_SLOT: u32 = 16;
/// The script has a shebang line (its flags were declared).
const DECLARED: u32 = 1 << 16;

const FLAG_NAMES: [(&str, u32); 5] = [
    ("no-writes", NO_WRITES),
    ("allow-oom", ALLOW_OOM),
    ("allow-stale", ALLOW_STALE),
    ("no-cluster", NO_CLUSTER),
    ("allow-cross-slot-keys", CROSS_SLOT),
];

struct Func {
    name: String,
    flags: u32,
    lib: Arc<str>,
    desc: Option<String>,
}

/// The functions a library registered: name and what is known of it; the functions themselves are in the table, in this
/// order (a table of Lua takes one of the few thousand references of mlua, however many they are).
type Found = (Vec<(String, Func)>, Table);

/// What is known of a cached script.
struct Cached {
    flags: u32,
    bytes: usize,
    /// It came with `SCRIPT LOAD`: it stays longer than those of `EVAL`.
    loaded: bool,
    /// The count of uses of all scripts at its last one.
    used: u64,
}

struct Lib {
    name: String,
    /// (that of the metadata, no copy)
    code: Arc<[u8]>,
    funcs: Vec<String>,
}

/// What the interpreter may use beyond what it takes when it is new, however short memory is: once, for all scripts and
/// libraries together. All else it gets from what there is room for (see `limit_lua`).
const LITTLE: usize = 1 << 20;
/// What a caller is told when there is no room for the libraries: they are loaded at the next call.
const NO_LUA: &str = "OOM there is no memory for the Lua interpreter and its libraries now";

/// The interpreter and what it has loaded.
pub(crate) struct Engine {
    lua: Lua,
    /// What it uses without the garbage of scripts, as far as it is known.
    live: usize,
    /// The generation of the libraries in the metadata that `funcs` was loaded from.
    gen: u64,
    /// Cached scripts by their SHA1; the compiled ones are in `script_fns` (mlua has room for only a few thousand
    /// references to Lua values: tables of Lua keep them).
    scripts: HashMap<String, Cached>,
    /// Uses of scripts so far.
    uses: u64,
    /// The settings of `cjson`: those of one script are not those of the next.
    json: Arc<Mutex<JsonCfg>>,
    script_bytes: usize,
    script_fns: Table,
    funcs: HashMap<String, Func>,
    /// The functions of the libraries by name.
    fn_tab: Table,
    libs: BTreeMap<String, Lib>,
    run: Function,
    /// The globals scripts see (read-only); `loading` in `mode` is true while they are those of a library's code.
    env: Table,
    mode: Table,
}

thread_local! {
    /// The Run of the script this thread runs, while it runs.
    static CUR: std::cell::Cell<*const ()> = const { std::cell::Cell::new(std::ptr::null()) };
}

/// What `redis.call` works with while a script runs.
struct Run<'a, 'k> {
    c: Ctx<'k>,
    kv: &'a Kv,
    o: &'a Opts,
    flags: u32,
    resp3: bool,
    /// Memory was past its limit when the script began.
    full: bool,
    /// The shards and the slots that move as they were when the script had its locks: what may be written does not
    /// change in the middle of it (a move that begins meanwhile waits for the locks).
    slots: crate::migrate::Places,
    /// The slot of the keys of a script that says nothing of several (`allow-cross-slot-keys`).
    slot: Option<u16>,
}

pub(crate) fn sha1_hex(data: &[u8]) -> String {
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    // (the text itself is not copied, it may be long: only its last piece gets the padding)
    let whole = data.len() / 64 * 64;
    let rest = &data[whole..];
    let mut end = [0u8; 128];
    end[..rest.len()].copy_from_slice(rest);
    end[rest.len()] = 0x80;
    let n = if rest.len() < 56 { 64 } else { 128 };
    end[n - 8..n].copy_from_slice(&(data.len() as u64).wrapping_mul(8).to_be_bytes());
    for chunk in data[..whole].chunks_exact(64).chain(end[..n].chunks_exact(64)) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([chunk[4 * i], chunk[4 * i + 1], chunk[4 * i + 2], chunk[4 * i + 3]]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | (!b & d), 0x5A827999),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDC),
                _ => (b ^ c ^ d, 0xCA62C1D6),
            };
            let t = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(*wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = t;
        }
        for (x, y) in h.iter_mut().zip([a, b, c, d, e]) {
            *x = x.wrapping_add(y);
        }
    }
    h.iter().map(|x| format!("{x:08x}")).collect()
}

fn s(x: &[u8]) -> String {
    String::from_utf8_lossy(x).into_owned()
}

pub(crate) fn lerr(e: impl std::fmt::Display) -> mlua::Error {
    mlua::Error::RuntimeError(e.to_string())
}

/// The message of a Lua error, without the trace mlua adds.
fn err_text(e: &mlua::Error) -> String {
    let t = match e {
        mlua::Error::CallbackError { cause, .. } => return err_text(cause),
        mlua::Error::RuntimeError(m) | mlua::Error::SyntaxError { message: m, .. } => said(m.as_bytes()),
        e => e.to_string(),
    };
    t.split("\nstack traceback:")
        .next()
        .unwrap_or("")
        .trim_end()
        .to_string()
}

/// The text of an error, which a script may make as long as it likes: its beginning says what it is. The interpreter still
/// has all of it, and nothing is refused where it is copied.
fn said(b: &[u8]) -> String {
    const MOST: usize = 64 << 10;
    String::from_utf8_lossy(&b[..b.len().min(MOST)]).into_owned()
}

/// The flags of a shebang line (`#!lua flags=no-writes,allow-oom name=lib`); the code with that line blanked (a part of
/// `code`: a script may be long, and nothing refuses a copy of it here).
fn shebang(code: &[u8], need_name: bool) -> Result<(u32, Option<String>, &[u8]), String> {
    if !code.starts_with(b"#!") {
        if need_name {
            return Err("ERR Missing library metadata".into());
        }
        return Ok((0, None, code));
    }
    let end = code.iter().position(|&b| b == b'\n').unwrap_or(code.len());
    // (it is told of in errors, more than once)
    if end > 64 << 10 {
        return Err("ERR The first line of a script is too long".into());
    }
    let line = s(&code[2..end]);
    let (engine, opts) = line.split_once(char::is_whitespace).unwrap_or((line.as_str(), ""));
    let parts = opts.split_whitespace();
    if !engine.eq_ignore_ascii_case("lua") {
        return Err(if need_name {
            format!("ERR Engine '{engine}' not found")
        } else {
            format!("ERR Unexpected engine in script shebang: {engine}")
        });
    }
    let (mut flags, mut name) = (DECLARED, None);
    for p in parts {
        if let Some(f) = p.strip_prefix("flags=") {
            if need_name {
                return Err(format!("ERR Invalid metadata value given: {p}"));
            }
            for f in f.split(',').filter(|f| !f.is_empty()) {
                match FLAG_NAMES.iter().find(|(n, _)| *n == f) {
                    Some((_, b)) => flags |= b,
                    None => return Err(format!("ERR Unexpected flag in script shebang: {f}")),
                }
            }
        } else if let Some(n) = p.strip_prefix("name=").filter(|_| need_name) {
            if name.is_some() {
                return Err("ERR Invalid metadata value, name argument was given multiple times".into());
            }
            let n = n.strip_prefix('"').and_then(|x| x.strip_suffix('"')).unwrap_or(n);
            name = Some(n.to_string());
        } else {
            return Err(if need_name {
                format!("ERR Invalid metadata value given: {p}")
            } else {
                format!("ERR Unknown lua shebang option: {p}")
            });
        }
    }
    if need_name && name.is_none() {
        return Err("ERR Library name was not given".into());
    }
    // (the line stays, blank, so that the lines of errors are those of the code)
    Ok((flags, name, &code[end..]))
}

/// A Lua value as an argument of a command.
fn arg_of(v: &Value) -> Option<Bytes> {
    match v {
        Value::String(x) => Some(x.as_bytes().to_vec()),
        Value::Integer(i) => Some(i.to_string().into_bytes()),
        // (all of its digits: Lua itself would write 14 of them)
        Value::Number(x) => Some(crate::num::fmt_f64(*x).into_bytes()),
        _ => None,
    }
}

/// A reply of a command as Redis gives it to Lua.
fn to_lua(lua: &Lua, r: Reply, v3: bool) -> mlua::Result<Value> {
    let tbl = |k: &str, v: Value| -> mlua::Result<Value> {
        let t = lua.create_table()?;
        t.raw_set(k, v)?;
        Ok(Value::Table(t))
    };
    Ok(match r {
        Reply::Ok => tbl("ok", Value::String(lua.create_string("OK")?))?,
        Reply::Simple(x) => tbl("ok", Value::String(lua.create_string(x)?))?,
        Reply::Err(x) => tbl("err", Value::String(lua.create_string(x)?))?,
        Reply::Int(i) => Value::Number(i as f64),
        Reply::Bool(b) => Value::Boolean(b),
        Reply::Bulk(b) => Value::String(lua.create_string(b)?),
        Reply::Nil | Reply::NilArray => {
            if v3 {
                Value::Nil
            } else {
                Value::Boolean(false)
            }
        }
        Reply::Array(a) | Reply::Push(a) | Reply::Several(a) => seq(lua, a, v3)?,
        Reply::Set(a) => {
            if v3 {
                let t = lua.create_table()?;
                for x in a {
                    t.raw_set(to_lua(lua, x, v3)?, true)?;
                }
                tbl("set", Value::Table(t))?
            } else {
                seq(lua, a, v3)?
            }
        }
        Reply::Map(m) => {
            if v3 {
                let t = lua.create_table()?;
                for (k, v) in m {
                    t.raw_set(to_lua(lua, k, v3)?, to_lua(lua, v, v3)?)?;
                }
                tbl("map", Value::Table(t))?
            } else {
                seq(lua, m.into_iter().flat_map(|(k, v)| [k, v]).collect(), v3)?
            }
        }
        Reply::Double(d) => {
            if v3 {
                tbl("double", Value::Number(d))?
            } else {
                Value::String(lua.create_string(crate::num::fmt_f64(d))?)
            }
        }
        Reply::Verbatim(x) if v3 => verbatim(lua, b"txt", x.as_bytes())?,
        Reply::Verbatim(x) => Value::String(lua.create_string(x)?),
        Reply::VerbatimAs(f, x) if v3 => verbatim(lua, &f, &x)?,
        Reply::VerbatimAs(_, x) => Value::String(lua.create_string(x)?),
        Reply::BigNumber(x) if v3 => tbl("big_number", Value::String(lua.create_string(x)?))?,
        Reply::BigNumber(x) => Value::String(lua.create_string(x)?),
        Reply::DoubleText(x) => {
            if v3 {
                tbl("double", Value::Number(x.parse().unwrap_or(0.0)))?
            } else {
                Value::String(lua.create_string(x)?)
            }
        }
    })
}

fn verbatim(lua: &Lua, format: &[u8], x: &[u8]) -> mlua::Result<Value> {
    let (t, v) = (lua.create_table()?, lua.create_table()?);
    v.raw_set("string", lua.create_string(x)?)?;
    v.raw_set("format", lua.create_string(format)?)?;
    t.raw_set("verbatim_string", v)?;
    Ok(Value::Table(t))
}

fn seq(lua: &Lua, a: Vec<Reply>, v3: bool) -> mlua::Result<Value> {
    let t = lua.create_table_with_capacity(a.len(), 0)?;
    for (i, x) in a.into_iter().enumerate() {
        t.raw_set(i + 1, to_lua(lua, x, v3)?)?;
    }
    Ok(Value::Table(t))
}

/// What a script returned, as a reply.
fn from_lua(v: &Value, v3: bool) -> Reply {
    // (the interpreter still has it all)
    LEFT.set(cmd::max_reply().min(refuse::left().max(1 << 20)));
    let r = from_lua_at(v, v3, 0);
    if LEFT.get() == 0 {
        return cmd::too_large();
    }
    r
}

thread_local! {
    /// The bytes the reply being made may still take: a table that holds itself twice makes one without end.
    static LEFT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Room for `n` more elements in a list of the reply being made: nothing is refused here, and what grows is copied, so both
/// have to fit. False: they do not, and the reply ends.
fn more_room<T>(out: &mut Vec<T>, n: usize) -> bool {
    let cap = out.len().saturating_add(n);
    let bytes = cap.saturating_mul(size_of::<T>());
    // (the elements themselves are counted as they come)
    let spare = (cap - out.len()).saturating_mul(size_of::<T>());
    if LEFT.get() <= spare || bytes >= 128 << 10 && refuse::left() < bytes {
        LEFT.set(0);
        return false;
    }
    out.reserve_exact(n);
    true
}

/// [`more_room`] for the next one, twice as many as there are.
#[inline]
fn one_more<T>(out: &mut Vec<T>) -> bool {
    out.len() < out.capacity() || more_room(out, out.len().max(4))
}

fn from_lua_at(v: &Value, v3: bool, depth: usize) -> Reply {
    let size = match v {
        Value::String(x) => 32 + x.as_bytes().len(),
        // (what it takes, and for the time: a script holds every key)
        Value::Table(_) => 256,
        _ => 32,
    };
    let left = LEFT.get().saturating_sub(size);
    LEFT.set(left);
    if left == 0 {
        return Reply::Nil;
    }
    // (a table that holds itself: Redis stops where its Lua stack ends. What says so takes its place, too)
    if depth >= 200 {
        LEFT.set(left.saturating_sub(64));
        return Reply::err("ERR reached lua stack limit");
    }
    // (the strings in tables that stand for a reply)
    let fits = |bytes: usize| {
        let left = LEFT.get().saturating_sub(bytes);
        LEFT.set(left);
        left > 0
    };
    match v {
        Value::Nil => Reply::Nil,
        // (a script that asked for RESP3 has booleans)
        Value::Boolean(b) if v3 => Reply::Bool(*b),
        Value::Boolean(false) => Reply::Nil,
        Value::Boolean(true) => Reply::Int(1),
        Value::Integer(i) => Reply::Int(*i),
        Value::Number(f) => Reply::Int(*f as i64),
        Value::String(x) => Reply::Bulk(x.as_bytes().to_vec()),
        Value::Table(t) => {
            if let Ok(Value::String(e)) = t.raw_get::<Value>("err") {
                let m = said(&e.as_bytes());
                if !fits(m.len()) {
                    return Reply::Nil;
                }
                let m = m.trim_start_matches('-');
                return Reply::Err(if m.is_empty() { "ERR" } else { m }.into());
            }
            if let Ok(Value::String(o)) = t.raw_get::<Value>("ok") {
                let bytes = o.as_bytes();
                let text = std::str::from_utf8(&bytes).is_ok();
                // (a byte that is no text becomes three, in a string that grows by being copied into one twice as large)
                if !fits(bytes.len() * if text { 1 } else { 9 }) {
                    return Reply::Nil;
                }
                return Reply::Simple(String::from_utf8_lossy(&bytes).into_owned());
            }
            match t.raw_get::<Value>("double") {
                Ok(Value::Number(d)) => return Reply::Double(d),
                Ok(Value::Integer(d)) => return Reply::Double(d as f64),
                _ => {}
            }
            if let Ok(Value::Table(m)) = t.raw_get::<Value>("map") {
                let mut out = Vec::new();
                for (k, v) in m.pairs::<Value, Value>().flatten() {
                    if !one_more(&mut out) {
                        break;
                    }
                    out.push((from_lua_at(&k, v3, depth + 1), from_lua_at(&v, v3, depth + 1)));
                    if LEFT.get() == 0 {
                        break;
                    }
                }
                return Reply::Map(out);
            }
            if let Ok(Value::Table(m)) = t.raw_get::<Value>("set") {
                let mut out = Vec::new();
                for (k, _) in m.pairs::<Value, Value>().flatten() {
                    if !one_more(&mut out) {
                        break;
                    }
                    out.push(from_lua_at(&k, v3, depth + 1));
                    if LEFT.get() == 0 {
                        break;
                    }
                }
                return Reply::Set(out);
            }
            if let Ok(Value::String(x)) = t.raw_get::<Value>("big_number") {
                if !fits(x.as_bytes().len()) {
                    return Reply::Nil;
                }
                // (nothing in it may end the line it goes in)
                let clean = |b: &u8| if matches!(b, b'\r' | b'\n') { b' ' } else { *b };
                return Reply::BigNumber(x.as_bytes().iter().map(clean).collect());
            }
            if let Ok(Value::Table(m)) = t.raw_get::<Value>("verbatim_string") {
                if let (Ok(Value::String(x)), Ok(Value::String(f))) =
                    (m.raw_get::<Value>("string"), m.raw_get("format"))
                {
                    if !fits(x.as_bytes().len()) {
                        return Reply::Nil;
                    }
                    let f = f.as_bytes();
                    let mut format = *b"txt";
                    format.iter_mut().zip(f.iter()).for_each(|(to, b)| *to = *b);
                    return Reply::VerbatimAs(format, x.as_bytes().to_vec());
                }
            }
            // (a list is as long as the table says, or a little longer where it has holes)
            let mut out = Vec::new();
            if !more_room(&mut out, t.raw_len()) {
                return Reply::Nil;
            }
            let mut i = 1;
            loop {
                match t.raw_get::<Value>(i) {
                    Ok(Value::Nil) | Err(_) => break,
                    Ok(x) => {
                        if !one_more(&mut out) {
                            break;
                        }
                        out.push(from_lua_at(&x, v3, depth + 1));
                    }
                }
                if LEFT.get() == 0 {
                    break;
                }
                i += 1;
            }
            Reply::Array(out)
        }
        _ => Reply::Nil,
    }
}

/// The deepest `cjson` goes, whatever a script sets: each level takes some of the stack of the connection.
const MAX_JSON_DEPTH: usize = 1000;

/// What `cjson.encode` does with `inf` and `nan`.
#[derive(Clone, Copy, PartialEq)]
enum Invalid {
    Refused,
    Written,
    Null,
}

/// The settings of `cjson`.
#[derive(Clone, Copy)]
struct JsonCfg {
    enc_depth: usize,
    dec_depth: usize,
    invalid_numbers: Invalid,
    /// Whether `cjson.decode` takes the numbers of `strtod` that are none of JSON.
    dec_invalid: bool,
    /// The digits of a number.
    precision: usize,
    keep_buffer: bool,
    /// Of `encode_sparse_array`: whether an array with too many holes is written as an object, how many times its values
    /// it may be long, and up to which length that does not count.
    sparse: (bool, usize, usize),
}

const JSON: JsonCfg = JsonCfg {
    enc_depth: 1000,
    dec_depth: 1000,
    invalid_numbers: Invalid::Refused,
    dec_invalid: true,
    precision: 14,
    keep_buffer: true,
    sparse: (false, 2, 10),
};

/// `x` as `%.{digits}g` writes it.
fn general(x: f64, digits: usize) -> String {
    let e = format!("{x:.*e}", digits - 1);
    let (m, exp) = e.split_once('e').unwrap_or((&e, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let short = |s: &str| match s.contains('.') {
        true => s.trim_end_matches('0').trim_end_matches('.').to_string(),
        false => s.to_string(),
    };
    if exp < -4 || exp >= digits as i32 {
        let sign = if exp < 0 { '-' } else { '+' };
        return format!("{}e{sign}{:02}", short(m), exp.abs());
    }
    short(&format!("{x:.*}", (digits as i32 - 1 - exp).max(0) as usize))
}

/// A switch of `cjson`: `true`, `false`, `"on"`, `"off"`.
fn switch(name: &str, v: &Value, was: bool) -> mlua::Result<bool> {
    Ok(match v {
        Value::Nil => was,
        Value::Boolean(b) => *b,
        Value::String(x) if *x.as_bytes() == *b"on" => true,
        Value::String(x) if *x.as_bytes() == *b"off" => false,
        v => return Err(no_option(name, v)),
    })
}

fn no_option(name: &str, v: &Value) -> mlua::Error {
    lerr(match v {
        Value::String(x) => format!("bad argument #1 to '{name}' (invalid option '{}')", said(&x.as_bytes())),
        v => format!("bad argument #1 to '{name}' (string expected, got {})", v.type_name()),
    })
}

/// Room for `n` more bytes in `out`, which a script makes outside of the memory the interpreter counts.
pub(crate) fn grow(out: &mut Vec<u8>, n: usize) -> mlua::Result<()> {
    let need = out.len() + n;
    if need <= out.capacity() {
        return Ok(());
    }
    if need > cmd::max_reply().saturating_mul(2) {
        return Err(lerr("the result is larger than 512MB"));
    }
    let mut cap = need.max(2 * out.capacity()).max(256);
    if cap >= 128 << 10 {
        let left = refuse::left();
        if left < cap {
            cap = need;
        }
        if left < cap {
            return Err(lerr("not enough memory"));
        }
    }
    out.reserve_exact(cap - out.len());
    Ok(())
}

fn put(out: &mut Vec<u8>, b: &[u8]) -> mlua::Result<()> {
    grow(out, b.len())?;
    out.extend_from_slice(b);
    Ok(())
}

/// `out` as a string of the script.
fn made(lua: &Lua, out: Vec<u8>) -> mlua::Result<mlua::String> {
    if out.len() >= 128 << 10 && refuse::left() < out.len() {
        return Err(lerr("not enough memory"));
    }
    lua.create_string(out)
}

/// `cjson.encode`: as lua-cjson writes it (numbers as `%.14g`, `/` escaped, an empty table is `{}`).
fn json_enc(lua: &Lua, out: &mut Vec<u8>, v: &Value, depth: usize, cfg: JsonCfg) -> mlua::Result<()> {
    if depth == 0 {
        go_on(lua)?;
    }
    let num = |out: &mut Vec<u8>, f: f64| -> mlua::Result<()> {
        if !f.is_finite() {
            if cfg.invalid_numbers == Invalid::Refused {
                return Err(lerr("Cannot serialise number: must not be NaN or Inf"));
            }
            out.extend_from_slice(if cfg.invalid_numbers == Invalid::Null {
                b"null"
            } else if f.is_nan() {
                b"nan"
            } else if f > 0.0 {
                b"inf"
            } else {
                b"-inf"
            });
            return Ok(());
        }
        grow(out, 32)?;
        if cfg.precision != JSON.precision {
            out.extend_from_slice(general(f, cfg.precision).as_bytes());
            return Ok(());
        }
        match lua.coerce_string(Value::Number(f))? {
            Some(x) => out.extend_from_slice(&x.as_bytes()),
            None => out.push(b'0'),
        }
        Ok(())
    };
    let string = |out: &mut Vec<u8>, b: &[u8]| -> mlua::Result<()> {
        // (a byte takes six at most; a long string is measured)
        let size = |c: u8| match c {
            b'"' | b'\\' | b'/' | b'\n' | b'\r' | b'\t' | 8 | 12 => 2,
            c if c < 0x20 || c == 0x7f => 6,
            _ => 1,
        };
        let n = match b.len() {
            n if n < 1024 => 6 * n,
            _ => b.iter().map(|c| size(*c)).sum(),
        };
        grow(out, n + 2)?;
        out.push(b'"');
        for &c in b {
            match c {
                b'"' => out.extend_from_slice(b"\\\""),
                b'\\' => out.extend_from_slice(b"\\\\"),
                b'/' => out.extend_from_slice(b"\\/"),
                b'\n' => out.extend_from_slice(b"\\n"),
                b'\r' => out.extend_from_slice(b"\\r"),
                b'\t' => out.extend_from_slice(b"\\t"),
                8 => out.extend_from_slice(b"\\b"),
                12 => out.extend_from_slice(b"\\f"),
                c if c < 0x20 || c == 0x7f => out.extend_from_slice(format!("\\u{c:04x}").as_bytes()),
                c => out.push(c),
            }
        }
        out.push(b'"');
        Ok(())
    };
    if out.len() > cmd::max_reply() {
        return Err(lerr("the result is larger than 512MB"));
    }
    match v {
        Value::Nil => put(out, b"null")?,
        Value::LightUserData(p) if p.0.is_null() => put(out, b"null")?,
        Value::Boolean(b) => put(out, if *b { b"true" } else { b"false" })?,
        Value::Integer(i) => num(out, *i as f64)?,
        Value::Number(f) => num(out, *f)?,
        Value::String(x) => string(out, &x.as_bytes())?,
        Value::Table(t) => {
            if depth >= cfg.enc_depth.min(MAX_JSON_DEPTH) {
                return Err(lerr(format!("Cannot serialise, excessive nesting ({})", depth + 1)));
            }
            match json_array(t, cfg)? {
                Some(n) => {
                    put(out, b"[")?;
                    for i in 1..=n {
                        if i % 4096 == 0 {
                            go_on(lua)?;
                        }
                        if i > 1 {
                            put(out, b",")?;
                        }
                        json_enc(lua, out, &t.raw_get::<Value>(i)?, depth + 1, cfg)?;
                    }
                    put(out, b"]")?;
                }
                _ => {
                    put(out, b"{")?;
                    let mut first = true;
                    for p in t.pairs::<Value, Value>() {
                        let (k, x) = p?;
                        if !first {
                            put(out, b",")?;
                        }
                        first = false;
                        match &k {
                            Value::String(x) => string(out, &x.as_bytes())?,
                            Value::Integer(_) | Value::Number(_) => {
                                let mut b = Vec::new();
                                match k {
                                    Value::Integer(i) => num(&mut b, i as f64)?,
                                    Value::Number(f) => num(&mut b, f)?,
                                    _ => {}
                                }
                                string(out, &b)?;
                            }
                            _ => return Err(lerr("Cannot serialise table: table key must be a number or string")),
                        }
                        put(out, b":")?;
                        json_enc(lua, out, &x, depth + 1, cfg)?;
                    }
                    put(out, b"}")?;
                }
            }
        }
        other => {
            return Err(lerr(format!(
                "Cannot serialise {}: type not supported",
                other.type_name()
            )))
        }
    }
    Ok(())
}

/// The length of the array `cjson` writes for `t`: its keys are positive integers, and there may be holes between them.
fn json_array(t: &Table, cfg: JsonCfg) -> mlua::Result<Option<usize>> {
    let (mut n, mut max) = (0usize, 0usize);
    for p in t.pairs::<Value, Value>() {
        let i = match p?.0 {
            Value::Integer(i) if i > 0 => i as usize,
            Value::Number(f) if f > 0.0 && f.fract() == 0.0 => f as usize,
            _ => return Ok(None),
        };
        n += 1;
        max = max.max(i);
    }
    let (convert, ratio, safe) = cfg.sparse;
    if ratio > 0 && max > n.saturating_mul(ratio) && max > safe {
        return match convert {
            true => Ok(None),
            false => Err(lerr("Cannot serialise table: excessively sparse array")),
        };
    }
    Ok((max > 0).then_some(max))
}

/// The length of a table that is an array (keys 1..n and nothing else).
fn array_len(t: &Table) -> Option<usize> {
    let mut n = 0usize;
    let mut max = 0usize;
    for p in t.pairs::<Value, Value>() {
        let (k, _) = p.ok()?;
        let i = match k {
            Value::Integer(i) if i > 0 => i as usize,
            Value::Number(f) if f > 0.0 && f.fract() == 0.0 => f as usize,
            _ => return None,
        };
        n += 1;
        max = max.max(i);
    }
    (n == max).then_some(n)
}

/// The most values a function may give a script: they go on the stack of Lua.
pub(crate) const MAX_RESULTS: usize = 4000;

pub(crate) fn too_many_results() -> mlua::Error {
    lerr("too many results to unpack")
}

fn mp_pack(out: &mut Vec<u8>, v: &Value, depth: usize) -> mlua::Result<()> {
    // (what is written of a number, or before a string or a table)
    grow(out, 16)?;
    let int = |out: &mut Vec<u8>, i: i64| {
        if (0..128).contains(&i) {
            out.push(i as u8);
        } else if (-32..0).contains(&i) {
            out.push(i as i8 as u8);
        } else if i >= 0 {
            if i <= 0xff {
                out.extend_from_slice(&[0xcc, i as u8]);
            } else if i <= 0xffff {
                out.push(0xcd);
                out.extend_from_slice(&(i as u16).to_be_bytes());
            } else if i <= 0xffff_ffff {
                out.push(0xce);
                out.extend_from_slice(&(i as u32).to_be_bytes());
            } else {
                out.push(0xcf);
                out.extend_from_slice(&(i as u64).to_be_bytes());
            }
        } else if i >= -128 {
            out.extend_from_slice(&[0xd0, i as i8 as u8]);
        } else if i >= -32768 {
            out.push(0xd1);
            out.extend_from_slice(&(i as i16).to_be_bytes());
        } else if i >= -2147483648 {
            out.push(0xd2);
            out.extend_from_slice(&(i as i32).to_be_bytes());
        } else {
            out.push(0xd3);
            out.extend_from_slice(&i.to_be_bytes());
        }
    };
    let len = |out: &mut Vec<u8>, n: usize, fix: u8, fixmax: usize, b16: u8, b32: u8| {
        if n < fixmax {
            out.push(fix | n as u8);
        } else if n <= 0xffff {
            out.push(b16);
            out.extend_from_slice(&(n as u16).to_be_bytes());
        } else {
            out.push(b32);
            out.extend_from_slice(&(n as u32).to_be_bytes());
        }
    };
    // (as lua-cmsgpack: tables deeper than 16 are nil, which keeps circular ones finite)
    if depth >= 16 && matches!(v, Value::Table(_)) {
        out.push(0xc0);
        return Ok(());
    }
    if out.len() > cmd::max_reply() {
        return Err(lerr("the result is larger than 512MB"));
    }
    match v {
        Value::Boolean(b) => out.push(if *b { 0xc3 } else { 0xc2 }),
        Value::Integer(i) => int(out, *i),
        Value::Number(f) => {
            if f.fract() == 0.0 && f.abs() < 9.2e18 {
                int(out, *f as i64);
            } else if (*f as f32) as f64 == *f {
                out.push(0xca);
                out.extend_from_slice(&(*f as f32).to_be_bytes());
            } else {
                out.push(0xcb);
                out.extend_from_slice(&f.to_be_bytes());
            }
        }
        Value::String(x) => {
            let b = x.as_bytes();
            if b.len() < 32 {
                out.push(0xa0 | b.len() as u8);
            } else if b.len() <= 0xff {
                out.extend_from_slice(&[0xd9, b.len() as u8]);
            } else {
                len(out, b.len(), 0xa0, 0, 0xda, 0xdb);
            }
            put(out, &b)?;
        }
        Value::Table(t) => match array_len(t) {
            Some(n) => {
                len(out, n, 0x90, 16, 0xdc, 0xdd);
                for i in 1..=n {
                    mp_pack(out, &t.raw_get::<Value>(i)?, depth + 1)?;
                }
            }
            None => {
                // (counted first: holding every pair of a big table takes more references than mlua has)
                let n = t.pairs::<Value, Value>().count();
                len(out, n, 0x80, 16, 0xde, 0xdf);
                for p in t.pairs::<Value, Value>() {
                    let (k, x) = p?;
                    mp_pack(out, &k, depth + 1)?;
                    mp_pack(out, &x, depth + 1)?;
                }
            }
        },
        _ => out.push(0xc0),
    }
    Ok(())
}

fn mp_unpack(lua: &Lua, b: &[u8], pos: &mut usize, depth: usize) -> mlua::Result<Value> {
    let bad = || lerr("Missing bytes in input.");
    if depth > 64 {
        return Err(lerr("msgpack: excessive nesting"));
    }
    let take = |pos: &mut usize, n: usize| -> mlua::Result<&[u8]> {
        let r = b.get(*pos..*pos + n).ok_or_else(bad)?;
        *pos += n;
        Ok(r)
    };
    let be = |x: &[u8]| x.iter().fold(0u64, |a, &y| (a << 8) | y as u64);
    let t = *b.get(*pos).ok_or_else(bad)?;
    *pos += 1;
    let str_of = |pos: &mut usize, n: usize| -> mlua::Result<Value> {
        let x = take(pos, n)?;
        Ok(Value::String(lua.create_string(x)?))
    };
    let arr = |pos: &mut usize, n: usize| -> mlua::Result<Value> {
        let t = lua.create_table()?;
        for i in 0..n {
            t.raw_set(i + 1, mp_unpack(lua, b, pos, depth + 1)?)?;
        }
        Ok(Value::Table(t))
    };
    let map = |pos: &mut usize, n: usize| -> mlua::Result<Value> {
        let t = lua.create_table()?;
        for _ in 0..n {
            let k = mp_unpack(lua, b, pos, depth + 1)?;
            let v = mp_unpack(lua, b, pos, depth + 1)?;
            if !matches!(k, Value::Nil) {
                t.raw_set(k, v)?;
            }
        }
        Ok(Value::Table(t))
    };
    Ok(match t {
        0x00..=0x7f => Value::Number(t as f64),
        0x80..=0x8f => map(pos, (t & 0x0f) as usize)?,
        0x90..=0x9f => arr(pos, (t & 0x0f) as usize)?,
        0xa0..=0xbf => str_of(pos, (t & 0x1f) as usize)?,
        0xc0 => Value::Nil,
        0xc2 => Value::Boolean(false),
        0xc3 => Value::Boolean(true),
        0xc4 | 0xd9 => {
            let n = take(pos, 1)?[0] as usize;
            str_of(pos, n)?
        }
        0xc5 | 0xda => {
            let n = be(take(pos, 2)?) as usize;
            str_of(pos, n)?
        }
        0xc6 | 0xdb => {
            let n = be(take(pos, 4)?) as usize;
            str_of(pos, n)?
        }
        0xca => Value::Number(f32::from_be_bytes(take(pos, 4)?.try_into().map_err(|_| bad())?) as f64),
        0xcb => Value::Number(f64::from_be_bytes(take(pos, 8)?.try_into().map_err(|_| bad())?)),
        0xcc => Value::Number(take(pos, 1)?[0] as f64),
        0xcd => Value::Number(be(take(pos, 2)?) as f64),
        0xce => Value::Number(be(take(pos, 4)?) as f64),
        0xcf => Value::Number(be(take(pos, 8)?) as f64),
        0xd0 => Value::Number(take(pos, 1)?[0] as i8 as f64),
        0xd1 => Value::Number(be(take(pos, 2)?) as u16 as i16 as f64),
        0xd2 => Value::Number(be(take(pos, 4)?) as u32 as i32 as f64),
        0xd3 => Value::Number(be(take(pos, 8)?) as i64 as f64),
        0xdc => {
            let n = be(take(pos, 2)?) as usize;
            arr(pos, n)?
        }
        0xdd => {
            let n = be(take(pos, 4)?) as usize;
            arr(pos, n)?
        }
        0xde => {
            let n = be(take(pos, 2)?) as usize;
            map(pos, n)?
        }
        0xdf => {
            let n = be(take(pos, 4)?) as usize;
            map(pos, n)?
        }
        0xe0..=0xff => Value::Number(t as i8 as f64),
        _ => return Err(lerr("Bad data format in input.")),
    })
}

/// `cmsgpack.unpack_limit`: the offset after the objects (-1 at the end), then at most `limit` objects
/// (0: all) from byte `off`.
fn mp_limit(lua: &Lua, b: &[u8], limit: i64, off: i64) -> mlua::Result<MultiValue> {
    if off < 0 || off as usize > b.len() {
        return Err(lerr("Start offset greater than input length"));
    }
    let why = format!("Invalid request to unpack with offset of {off} and limit of {limit}.");
    let most = usize::try_from(limit).map_err(|_| lerr(why))?;
    let mut pos = off as usize;
    let mut out = Vec::new();
    while pos < b.len() && (limit == 0 && off == 0 || out.len() < most) {
        if out.len() == MAX_RESULTS {
            return Err(too_many_results());
        }
        out.push(mp_unpack(lua, b, &mut pos, 0)?);
    }
    let next = if pos >= b.len() { -1 } else { pos as i64 };
    out.insert(0, Value::Number(next as f64));
    Ok(MultiValue::from_iter(out))
}

const BAD_NAME: &str =
    "Library names can only contain letters, numbers, or underscores(_) and must be at least one character long";

fn valid_name(n: &str) -> bool {
    // (Redis has no limit. One of megabytes is copied many times, for its records and the tables)
    !n.is_empty() && n.len() <= 64 << 10 && n.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

thread_local! {
    /// The library loading on this thread, the functions it registered so far, and how many bytes of names and
    /// descriptions it may still give ([`taken`]).
    static REG: RefCell<Option<(Arc<str>, Found, usize)>> = const { RefCell::new(None) };
    /// When the library loading on this thread runs out of time.
    /// Whether it was accepted before.
    static LOAD_UNTIL: std::cell::Cell<Option<(std::time::Instant, bool)>> = const { std::cell::Cell::new(None) };
}

/// The most bytes of names and descriptions that the functions of a library with this code have.
fn most_told(code: usize) -> usize {
    code.saturating_mul(4).saturating_add(1 << 20)
}

/// A text that a loading library gives, to be kept: the only way one gets out of the interpreter whole. One string of Lua
/// may be given for a thousand functions, and nothing is refused here, so all of a library have a limit together. (The
/// same everywhere and always: what a primary took a replica has to take.)
fn taken(x: &mlua::String) -> mlua::Result<String> {
    // (once more in the table of the functions and among the names of the library; an invalid byte becomes three)
    let bytes = x.as_bytes().len().saturating_mul(3);
    let fits = REG.with(|r| {
        let mut r = r.borrow_mut();
        let left = r.as_mut().map(|r| &mut r.2);
        left.is_some_and(|left| left.checked_sub(bytes).map(|n| *left = n).is_some())
    });
    match fits {
        true => {
            let mut s = x.to_string_lossy();
            s.shrink_to_fit();
            Ok(s)
        }
        false => Err(lerr("the names and descriptions of the functions are too long")),
    }
}

/// `redis.register_function(name, f)` or `redis.register_function{function_name=, callback=, flags=,
/// description=}`, while a library loads.
fn register_function(_: &Lua, args: Variadic<Value>) -> mlua::Result<()> {
    if REG.with(|r| r.borrow().is_none()) {
        return Err(lerr(
            "redis.register_function can only be called on FUNCTION LOAD command",
        ));
    }
    let (fname, f, flags, desc) = match args.len() {
        1 => {
            let Value::Table(t) = &args[0] else {
                return Err(lerr("calling redis.register_function with a single argument is only applicable to Lua table (representing named arguments)."));
            };
            let (mut n, mut f, mut flags, mut desc) = (None, None, DECLARED, None);
            for p in t.pairs::<Value, Value>() {
                let (k, v) = p?;
                let k = match k {
                    Value::String(x) => said(&x.as_bytes()),
                    _ => {
                        return Err(lerr(
                            "named argument key given to redis.register_function is not a string",
                        ))
                    }
                };
                match (k.as_str(), v) {
                    ("function_name", Value::String(x)) => n = Some(taken(&x)?),
                    ("function_name", _) => {
                        return Err(lerr(
                            "function_name argument given to redis.register_function must be a string",
                        ))
                    }
                    ("callback", Value::Function(x)) => f = Some(x),
                    ("callback", _) => {
                        return Err(lerr(
                            "callback argument given to redis.register_function must be a function",
                        ))
                    }
                    ("description", Value::String(x)) => desc = Some(taken(&x)?),
                    ("description", _) => {
                        return Err(lerr(
                            "description argument given to redis.register_function must be a string",
                        ))
                    }
                    ("flags", Value::Table(fl)) => {
                        for x in fl.sequence_values::<Value>() {
                            let x = match x? {
                                Value::String(x) => said(&x.as_bytes()),
                                _ => return Err(lerr("unknown flag given")),
                            };
                            match FLAG_NAMES.iter().find(|(n, _)| *n == x) {
                                Some((_, b)) => flags |= b,
                                None => return Err(lerr("unknown flag given")),
                            }
                        }
                    }
                    ("flags", _) => {
                        return Err(lerr(
                            "flags argument to redis.register_function must be a table representing function flags",
                        ))
                    }
                    (k, _) => return Err(lerr(format!("unknown argument given to redis.register_function: {k}"))),
                }
            }
            let Some(n) = n else {
                return Err(lerr("redis.register_function must get a function name argument"));
            };
            let Some(f) = f else {
                return Err(lerr("redis.register_function must get a callback argument"));
            };
            (n, f, flags, desc)
        }
        2 => {
            let n = match &args[0] {
                Value::String(x) => taken(x)?,
                _ => return Err(lerr("first argument to redis.register_function must be a string")),
            };
            let f = match &args[1] {
                Value::Function(f) => f.clone(),
                _ => return Err(lerr("second argument to redis.register_function must be a function")),
            };
            (n, f, DECLARED, None)
        }
        _ => return Err(lerr("wrong number of arguments to redis.register_function")),
    };
    if !valid_name(&fname) {
        return Err(lerr(BAD_NAME));
    }
    REG.with(|r| {
        let mut r = r.borrow_mut();
        let Some((lib, (fs, fns), _)) = r.as_mut() else {
            return Ok(());
        };
        if fs.iter().any(|(n, _)| n.eq_ignore_ascii_case(&fname)) {
            return Err(lerr("Function already exists in the library"));
        }
        fns.raw_set(fs.len() + 1, f)?;
        fs.push((
            fname.clone(),
            Func {
                name: fname,
                flags,
                lib: lib.clone(),
                desc,
            },
        ));
        Ok(())
    })
}

/// The hook that stops a script SCRIPT KILL killed: every `n` instructions, and once killed on every one, so
/// that a `pcall` of the script cannot keep it going.
fn install_hook(lua: &Lua, n: u32) -> mlua::Result<()> {
    // (of all threads: a coroutine takes the hook of the one that makes it)
    lua.set_global_hook(mlua::HookTriggers::new().every_nth_instruction(n), |lua, _| {
        go_on(lua)?;
        Ok(mlua::VmState::Continue)
    })
}

/// An error when the script has to end: its time is over, it was killed, or the server stops. The functions that are not
/// written in Lua ask, too: a script may do nothing but call them, and few instructions of its own lie between.
fn go_on(lua: &Lua) -> mlua::Result<()> {
    {
        let load = LOAD_UNTIL.with(|d| d.get());
        if load.is_some_and(|(t, _)| std::time::Instant::now() > t) {
            // (also within a `pcall` of the library)
            let _ = install_hook(lua, 1);
            return Err(lerr("FUNCTION LOAD timeout"));
        }
        // (a library that was accepted is loaded for all: not within the time of the call that comes first)
        if !load.is_some_and(|(_, accepted)| accepted) && crate::time_is_up() {
            let _ = install_hook(lua, 1);
            return Err(lerr("ERR the script ran out of the time of its call"));
        }
        let p = CUR.with(|c| c.get());
        if !p.is_null() {
            // SAFETY: CUR points at the Run of the script this thread runs; only an atomic of the Kv is read
            let run = unsafe { &*(p as *const RefCell<Run<'static, 'static>>) };
            if let Ok(r) = run.try_borrow() {
                // (it holds every key, and the server that stops waits for those)
                if r.kv.stop.load(Ordering::Relaxed) {
                    let _ = install_hook(lua, 1);
                    return Err(lerr("ERR the server stops"));
                }
                if r.kv.script_state.load(Ordering::Relaxed) & KILLED != 0 {
                    let _ = install_hook(lua, 1);
                    return Err(lerr("ERR Script killed by user with SCRIPT KILL..."));
                }
            }
        }
        Ok(())
    }
}

/// A number as Lua BitOp takes it: the low 32 bits, signed.
fn tobit(x: f64) -> i32 {
    (x.round_ties_even().rem_euclid(4_294_967_296.0) as u64) as u32 as i32
}

/// Run once on the real globals: `redis.call`, and the sandbox of the scripts (their globals and the libraries
/// are read-only, as in Redis 7). Returns the function that runs a script and the scripts' globals.
const PRELUDE: &str = r#"
local realG = _G
local rcall = __rcall
__rcall = nil
local smt, gmt, rset, rnext, ripairs, sfenv, ls = setmetatable, getmetatable, rawset, next, ipairs, setfenv, loadstring
local ro = smt({}, {__mode = "k"})
local function deny() error("Attempt to modify a readonly table", 2) end
local function readonly(real, index)
  local mtp = smt({}, {__newindex = deny, __metatable = false})
  ro[mtp] = {}
  local p = smt({}, {__index = index or real, __newindex = deny, __metatable = mtp})
  ro[p] = real
  return p
end
-- (the length of the range in numbers of Lua: in C it overflows, and more results than its stack holds follow)
local cunpack, ctype, cnum = unpack, type, tonumber
realG.unpack = function(t, i, j)
  if ctype(t) ~= "table" then return cunpack(t, i, j) end
  local a, b = i, j
  if a == nil then a = 1 end
  if b == nil then b = #t end
  a, b = cnum(a), cnum(b)
  if not a or not b then return cunpack(t, i, j) end
  if not (a > -2147483648 and a < 2147483647 and b > -2147483648 and b < 2147483647 and b - a < 8000) then
    error("too many results to unpack", 2)
  end
  return cunpack(t, a, b)
end
-- (each of these in a pattern is one more call in C: thousands of them overflow its stack)
local rgsub = string.gsub
local function simple(p)
  if ctype(p) == "string" and #p > 200 then
    local _, n = rgsub(p, "[?*+%-()]", "")
    if n > 200 then error("pattern too complex", 3) end
  end
end
for _, name in ripairs({"find", "match", "gmatch", "gsub"}) do
  local f = string[name]
  if name == "find" then
    string.find = function(s, p, init, plain)
      if not plain then simple(p) end
      return f(s, p, init, plain)
    end
  else
    string[name] = function(s, p, ...)
      simple(p)
      return f(s, p, ...)
    end
  end
end
if string.gfind then string.gfind = string.gmatch end
-- (these write past the metatable of a proxy, which lives as long as the interpreter)
for _, name in ripairs({"insert", "remove", "sort", "setn"}) do
  local f = table[name]
  if f then
    table[name] = function(t, ...)
      if ro[t] then error("Attempt to modify a readonly table", 2) end
      return f(t, ...)
    end
  end
end
local lpack = struct.__pack
struct.__pack = nil
struct.pack = function(f, ...) return lpack(f, select('#', ...), {...}) end
local redis = realG.redis
redis.call = function(...)
  local ok, v, line = rcall(select('#', ...), {...})
  if ok then return v end
  error({err = v, line = line})
end
redis.pcall = function(...)
  local ok, v = rcall(select('#', ...), {...})
  if ok then return v end
  return {err = v}
end
-- (the code of a library, while it loads, sees only the API that registers its functions)
local mode = {loading = false}
local function missing(t, k)
  error("Script attempted to access nonexistent global variable '" .. tostring(k) .. "'", 2)
end
local loadRedis = {}
for _, k in ripairs({"register_function", "log", "LOG_DEBUG", "LOG_VERBOSE", "LOG_NOTICE", "LOG_WARNING",
                     "REDIS_VERSION", "REDIS_VERSION_NUM"}) do
  loadRedis[k] = redis[k]
end
redis.register_function = nil
local loadG = {redis = readonly(loadRedis, function(t, k) return loadRedis[k] or missing(t, k) end)}
local env = readonly(realG, function(t, k)
  local v
  if mode.loading then v = loadG[k] else v = realG[k] end
  if v == nil then
    error("Script attempted to access nonexistent global variable '" .. tostring(k) .. "'", 2)
  end
  return v
end)
for _, name in ripairs({"redis", "cjson", "cmsgpack", "struct", "bit", "string", "math", "table", "os", "coroutine"}) do
  if realG[name] then realG[name] = readonly(realG[name]) end
end
-- (strings have their methods from the real table: it must not be reached through them)
gmt("").__metatable = false
realG.server = realG.redis
realG.setmetatable = function(t, m)
  if ro[t] then error("Attempt to modify a readonly table", 2) end
  return smt(t, m)
end
realG.rawset = function(t, k, v)
  if ro[t] then error("Attempt to modify a readonly table", 2) end
  return rset(t, k, v)
end
realG.next = function(t, k) return rnext(ro[t] or t, k) end
realG.pairs = function(t) return realG.next, t, nil end
realG.ipairs = function(t) return ripairs(ro[t] or t) end
realG.loadstring = function(code, name)
  if type(code) == "string" and code:byte(1) == 27 then return nil, "binary chunks are not allowed" end
  local f, e = ls(code, name)
  if f then sfenv(f, env) end
  return f, e
end
realG.setfenv, realG.getfenv, realG.load = nil, nil, nil
realG._G = env
for _, k in ripairs({"error", "assert", "type", "pairs", "ipairs", "next", "select", "tostring", "tonumber",
                     "pcall", "unpack", "rawget", "rawequal"}) do
  loadG[k] = realG[k]
end
local run = function(f, ...) return pcall(f, ...) end
return run, env, mode
"#;

/// At most this many scripts are kept, and bytes of their text.
const MOST_SCRIPTS: usize = if cfg!(test) { 200 } else { 100_000 };
const MOST_SCRIPT_BYTES: usize = 64 << 20;

impl Engine {
    fn new() -> mlua::Result<Engine> {
        let lua = Lua::new_with(StdLib::TABLE | StdLib::STRING | StdLib::MATH, LuaOptions::new())?;
        let g = lua.globals();
        for name in [
            "dofile",
            "loadfile",
            "print",
            "module",
            "require",
            "newproxy",
            "gcinfo",
            "collectgarbage",
        ] {
            g.raw_set(name, Value::Nil)?;
        }
        let os = lua.create_table()?;
        let start = std::time::Instant::now();
        os.raw_set(
            "clock",
            lua.create_function(move |_, ()| Ok(start.elapsed().as_secs_f64()))?,
        )?;
        g.raw_set("os", os)?;

        let redis = lua.create_table()?;
        redis.raw_set(
            "sha1hex",
            lua.create_function(|lua, x: Variadic<Value>| {
                go_on(lua)?;
                match (x.len(), x.first()) {
                    (1, Some(Value::String(x))) => Ok(sha1_hex(&x.as_bytes())),
                    (1, Some(Value::Number(_) | Value::Integer(_))) => {
                        let text = lua.coerce_string(x[0].clone())?;
                        Ok(sha1_hex(&text.map(|t| t.as_bytes().to_vec()).unwrap_or_default()))
                    }
                    _ => Err(lerr("wrong number of arguments")),
                }
            })?,
        )?;
        redis.raw_set(
            "error_reply",
            lua.create_function(|lua, x: mlua::String| {
                let t = lua.create_table()?;
                t.raw_set("err", x)?;
                Ok(t)
            })?,
        )?;
        redis.raw_set(
            "status_reply",
            lua.create_function(|lua, x: mlua::String| {
                let t = lua.create_table()?;
                t.raw_set("ok", x)?;
                Ok(t)
            })?,
        )?;
        redis.raw_set(
            "log",
            lua.create_function(|_, (level, msg): (Value, Variadic<Value>)| {
                if msg.is_empty() {
                    return Err(lerr("redis.log() requires two arguments or more."));
                }
                let level = match level {
                    Value::Integer(n) => n as f64,
                    Value::Number(n) => n,
                    _ => return Err(lerr("First argument must be a number (log level).")),
                };
                if !(0.0..4.0).contains(&level) {
                    return Err(lerr("Invalid log level."));
                }
                if level >= 2.0 {
                    let (may, skipped) = may_log();
                    if skipped > 0 {
                        crate::rdb_log(&format!("kv script: {skipped} lines of scripts were not written"));
                    }
                    if !may {
                        return Ok(());
                    }
                    // (as long as a line of Redis's log may be)
                    const LINE: usize = 1024;
                    let mut line = String::new();
                    for v in msg.iter() {
                        if line.len() >= LINE {
                            break;
                        }
                        line.push(' ');
                        match v {
                            Value::String(x) => {
                                let b = x.as_bytes();
                                line.push_str(&format!("{:?}", String::from_utf8_lossy(&b[..b.len().min(LINE)])));
                            }
                            v => line.push_str(&format!("{v:?}")),
                        }
                    }
                    let line: String = line.chars().take(LINE).collect();
                    let at = match level >= 3.0 {
                        true => rdb_common::log::Level::Warn,
                        false => rdb_common::log::Level::Info,
                    };
                    crate::log_at(at, &format!("kv script:{line}"));
                }
                Ok(())
            })?,
        )?;
        for (k, v) in [
            ("LOG_DEBUG", 0),
            ("LOG_VERBOSE", 1),
            ("LOG_NOTICE", 2),
            ("LOG_WARNING", 3),
            ("REPL_NONE", 0),
            ("REPL_AOF", 1),
            ("REPL_SLAVE", 2),
            ("REPL_REPLICA", 2),
            ("REPL_ALL", 3),
        ] {
            redis.raw_set(k, v)?;
        }
        redis.raw_set("REDIS_VERSION", crate::REDIS_VERSION)?;
        redis.raw_set("REDIS_VERSION_NUM", 0x070400)?;
        redis.raw_set(
            "set_repl",
            lua.create_function(|_, to: Variadic<Value>| {
                let to = match to.as_slice() {
                    [Value::Integer(n)] => *n as f64,
                    [Value::Number(n)] => *n,
                    [_] => 0.0,
                    _ => return Err(lerr("redis.set_repl() requires one argument.")),
                };
                match to {
                    3.0 => Ok(()),
                    0.0 | 1.0 | 2.0 => Err(lerr(
                        "redis.set_repl() takes only REPL_ALL: every write goes to the journal and to the replicas.",
                    )),
                    _ => Err(lerr(
                        "Invalid replication flags. Use REPL_AOF, REPL_REPLICA, REPL_ALL or REPL_NONE.",
                    )),
                }
            })?,
        )?;
        redis.raw_set("replicate_commands", lua.create_function(|_, ()| Ok(true))?)?;
        redis.raw_set("breakpoint", lua.create_function(|_, ()| Ok(false))?)?;
        redis.raw_set("debug", lua.create_function(|_, _: Variadic<Value>| Ok(()))?)?;
        redis.raw_set(
            "acl_check_cmd",
            lua.create_function(|_, a: Variadic<Value>| {
                let Some(argv) = a.iter().map(arg_of).collect::<Option<Vec<Bytes>>>() else {
                    return Err(lerr("Lua redis lib command arguments must be strings or integers"));
                };
                let Some(name) = argv.first() else {
                    return Err(lerr("Please specify at least one argument for this redis lib call"));
                };
                let writes = match cmd::lookup(name).filter(|s| s.flags & cmd::INTERNAL == 0) {
                    Some(s) if !arity_ok(s, argv.len()) => {
                        return Err(lerr("Wrong number of args for redis.acl_check_cmd()"));
                    }
                    Some(s) => s.write(),
                    None if crate::session::is_other_command(name) => crate::session::needs_writer(&argv),
                    None => return Err(lerr("Invalid command passed to redis.acl_check_cmd()")),
                };
                let p = CUR.with(|c| c.get());
                if p.is_null() {
                    return Err(lerr("redis.acl_check_cmd() is not available here"));
                }
                // SAFETY: as for __rcall
                let run = unsafe { &*(p as *const RefCell<Run<'static, 'static>>) };
                let read_only = run.borrow().o.read_only;
                Ok(!(writes && read_only))
            })?,
        )?;
        g.raw_set("redis", redis)?;
        g.raw_set("server", g.raw_get::<Value>("redis")?)?;

        let cjson = lua.create_table()?;
        let jcfg = Arc::new(Mutex::new(JSON));
        let c = jcfg.clone();
        cjson.raw_set(
            "encode",
            lua.create_function(move |lua, v: Value| {
                let cfg = *c.lock().unwrap_or_else(|p| p.into_inner());
                let mut out = Vec::new();
                json_enc(lua, &mut out, &v, 0, cfg)?;
                made(lua, out)
            })?,
        )?;
        let c = jcfg.clone();
        cjson.raw_set(
            "decode",
            lua.create_function(move |lua, x: mlua::String| {
                go_on(lua)?;
                let cfg = *c.lock().unwrap_or_else(|p| p.into_inner());
                crate::cjson::decode(lua, &x.as_bytes(), cfg.dec_depth.min(MAX_JSON_DEPTH), cfg.dec_invalid)
            })?,
        )?;
        for name in ["encode_max_depth", "decode_max_depth"] {
            let c = jcfg.clone();
            cjson.raw_set(
                name,
                lua.create_function(move |_, n: Option<f64>| {
                    let mut g = c.lock().unwrap_or_else(|p| p.into_inner());
                    let slot = if name.starts_with("encode") {
                        &mut g.enc_depth
                    } else {
                        &mut g.dec_depth
                    };
                    if let Some(n) = n {
                        if !(1.0..=2_147_483_647.0).contains(&n) {
                            return Err(lerr(
                                "bad argument #1 to '?' (expected integer between 1 and 2147483647)",
                            ));
                        }
                        *slot = n as usize;
                    }
                    Ok(*slot as f64)
                })?,
            )?;
        }
        let c = jcfg.clone();
        cjson.raw_set(
            "encode_sparse_array",
            lua.create_function(move |_, (convert, ratio, safe): (Value, Option<f64>, Option<f64>)| {
                let mut g = c.lock().unwrap_or_else(|p| p.into_inner());
                match convert {
                    Value::Boolean(b) => g.sparse.0 = b,
                    Value::String(x) => g.sparse.0 = matches!(x.to_str().as_deref(), Ok("on")),
                    _ => {}
                }
                for (i, n) in [ratio, safe].into_iter().enumerate() {
                    let Some(n) = n else { continue };
                    if !(0.0..=2_147_483_647.0).contains(&n) {
                        return Err(lerr(format!(
                            "bad argument #{} to '?' (expected integer between 0 and 2147483647)",
                            i + 2
                        )));
                    }
                    *(if i == 0 { &mut g.sparse.1 } else { &mut g.sparse.2 }) = n as usize;
                }
                Ok((g.sparse.0, g.sparse.1 as f64, g.sparse.2 as f64))
            })?,
        )?;
        let c = jcfg.clone();
        cjson.raw_set(
            "encode_invalid_numbers",
            lua.create_function(move |lua, v: Value| {
                let mut g = c.lock().unwrap_or_else(|p| p.into_inner());
                let was = g.invalid_numbers;
                g.invalid_numbers = match &v {
                    Value::Nil => was,
                    Value::String(x) if *x.as_bytes() == *b"null" => Invalid::Null,
                    v => match switch("encode_invalid_numbers", v, false)? {
                        true => Invalid::Written,
                        false => Invalid::Refused,
                    },
                };
                Ok(match g.invalid_numbers {
                    Invalid::Null => Value::String(lua.create_string("null")?),
                    is => Value::Boolean(is == Invalid::Written),
                })
            })?,
        )?;
        let c = jcfg.clone();
        cjson.raw_set(
            "decode_invalid_numbers",
            lua.create_function(move |_, v: Value| {
                let mut g = c.lock().unwrap_or_else(|p| p.into_inner());
                g.dec_invalid = switch("decode_invalid_numbers", &v, g.dec_invalid)?;
                Ok(g.dec_invalid)
            })?,
        )?;
        // (without effect: the memory of a result is never kept)
        let c = jcfg.clone();
        cjson.raw_set(
            "encode_keep_buffer",
            lua.create_function(move |_, v: Value| {
                let mut g = c.lock().unwrap_or_else(|p| p.into_inner());
                g.keep_buffer = switch("encode_keep_buffer", &v, g.keep_buffer)?;
                Ok(g.keep_buffer)
            })?,
        )?;
        let c = jcfg.clone();
        cjson.raw_set(
            "encode_number_precision",
            lua.create_function(move |_, n: Option<f64>| {
                let mut g = c.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(n) = n {
                    if !(1.0..15.0).contains(&n) {
                        return Err(lerr(
                            "bad argument #1 to 'encode_number_precision' (expected integer between 1 and 14)",
                        ));
                    }
                    g.precision = n as usize;
                }
                Ok(g.precision as f64)
            })?,
        )?;
        cjson.raw_set("null", Value::LightUserData(mlua::LightUserData(std::ptr::null_mut())))?;
        g.raw_set("cjson", cjson)?;

        let mp = lua.create_table()?;
        mp.raw_set(
            "pack",
            lua.create_function(|lua, args: Variadic<Value>| {
                if args.is_empty() {
                    return Err(lerr("MessagePack pack needs input."));
                }
                go_on(lua)?;
                let mut out = Vec::new();
                for a in args.iter() {
                    mp_pack(&mut out, a, 0)?;
                }
                made(lua, out)
            })?,
        )?;
        mp.raw_set(
            "unpack",
            lua.create_function(|lua, x: mlua::String| {
                go_on(lua)?;
                let b = x.as_bytes();
                let mut pos = 0;
                let mut out = Vec::new();
                while pos < b.len() {
                    if out.len() == MAX_RESULTS {
                        return Err(too_many_results());
                    }
                    out.push(mp_unpack(lua, &b, &mut pos, 0)?);
                }
                Ok(MultiValue::from_iter(out))
            })?,
        )?;
        mp.raw_set(
            "unpack_one",
            lua.create_function(|lua, (x, off): (mlua::String, Option<i64>)| {
                mp_limit(lua, &x.as_bytes(), 1, off.unwrap_or(0))
            })?,
        )?;
        mp.raw_set(
            "unpack_limit",
            lua.create_function(|lua, (x, n, off): (mlua::String, i64, Option<i64>)| {
                mp_limit(lua, &x.as_bytes(), n, off.unwrap_or(0))
            })?,
        )?;
        g.raw_set("cmsgpack", mp)?;

        let st = lua.create_table()?;
        // (the values in a table: thousands of them would not fit the references of mlua)
        st.raw_set(
            "__pack",
            lua.create_function(|lua, (f, n, t): (mlua::String, usize, Table)| {
                go_on(lua)?;
                made(lua, crate::lstruct::pack(lua, &f.as_bytes(), n, &t)?)
            })?,
        )?;
        st.raw_set(
            "unpack",
            lua.create_function(|lua, (f, b, at): (mlua::String, mlua::String, Option<i64>)| {
                go_on(lua)?;
                crate::lstruct::unpack(lua, &f.as_bytes(), &b.as_bytes(), at.unwrap_or(1))
            })?,
        )?;
        st.raw_set(
            "size",
            lua.create_function(|_, f: mlua::String| crate::lstruct::size(&f.as_bytes()))?,
        )?;
        g.raw_set("struct", st)?;

        let bit = lua.create_table()?;
        bit.raw_set("tobit", lua.create_function(|_, x: f64| Ok(tobit(x)))?)?;
        bit.raw_set("bnot", lua.create_function(|_, x: f64| Ok(!tobit(x)))?)?;
        for (name, op) in [
            ("band", (|a, b| a & b) as fn(i32, i32) -> i32),
            ("bor", |a, b| a | b),
            ("bxor", |a, b| a ^ b),
        ] {
            bit.raw_set(
                name,
                lua.create_function(move |_, xs: Variadic<f64>| {
                    let mut it = xs.iter();
                    let first = it.next().copied().map(tobit).unwrap_or(0);
                    Ok(it.fold(first, |a, &x| op(a, tobit(x))))
                })?,
            )?;
        }
        for (name, op) in [
            (
                "lshift",
                (|a: i32, n: u32| ((a as u32) << n) as i32) as fn(i32, u32) -> i32,
            ),
            ("rshift", |a, n| ((a as u32) >> n) as i32),
            ("arshift", |a, n| a >> n),
            ("rol", |a, n| (a as u32).rotate_left(n) as i32),
            ("ror", |a, n| (a as u32).rotate_right(n) as i32),
        ] {
            bit.raw_set(
                name,
                lua.create_function(move |_, (x, n): (f64, f64)| Ok(op(tobit(x), (tobit(n) & 31) as u32)))?,
            )?;
        }
        bit.raw_set("bswap", lua.create_function(|_, x: f64| Ok(tobit(x).swap_bytes()))?)?;
        bit.raw_set(
            "tohex",
            lua.create_function(|_, (x, n): (f64, Option<f64>)| {
                let n = n.map(tobit).unwrap_or(8);
                let (upper, n) = (n < 0, n.unsigned_abs().min(8) as usize);
                let v = tobit(x) as u32 as u64;
                let h = if upper { format!("{v:08X}") } else { format!("{v:08x}") };
                Ok(h[8 - n..].to_string())
            })?,
        )?;
        g.raw_set("bit", bit)?;

        g.raw_set(
            "__rcall",
            lua.create_function(|lua, (n, t): (usize, Table)| {
                // (the arguments come in a table: thousands of them would not fit the stack of a call)
                // (converted one by one: thousands of strings held at once would take more references than
                // mlua has)
                let mut args = Some(Vec::new());
                let mut bytes = 0usize;
                let mut look = 128 << 10;
                for i in 1..=n {
                    let v = t.raw_get::<Value>(i)?;
                    // (one string may be given many times)
                    bytes += 48;
                    if let Value::String(x) = &v {
                        bytes += x.as_bytes().len();
                    }
                    // (there has to be room for what they take until the next look, and for as much again in the command)
                    let short = bytes > look && refuse::left() < bytes.saturating_mul(3);
                    if bytes > look {
                        look = bytes * 2;
                    }
                    if short || bytes > cmd::max_reply().saturating_mul(2) {
                        return Ok((
                            false,
                            Value::String(lua.create_string("ERR the arguments of the command are too large")?),
                            None,
                        ));
                    }
                    match (arg_of(&v), args.as_mut()) {
                        (Some(b), Some(a)) => a.push(b),
                        _ => args = None,
                    }
                }
                let p = CUR.with(|c| c.get());
                if p.is_null() {
                    return Ok((
                        false,
                        Value::String(lua.create_string("ERR redis.call is not available here")?),
                        None,
                    ));
                }
                // SAFETY: CUR points at the Run of the script this thread runs (set and cleared by exec)
                let run = unsafe { &*(p as *const RefCell<Run<'static, 'static>>) };
                rcall(lua, run, args)
            })?,
        )?;
        let redis: Table = g.raw_get("redis")?;
        redis.raw_set("register_function", lua.create_function(register_function)?)?;
        redis.raw_set(
            "setresp",
            lua.create_function(|_, n: i64| {
                if n != 2 && n != 3 {
                    return Err(lerr("RESP version must be 2 or 3."));
                }
                let p = CUR.with(|c| c.get());
                if !p.is_null() {
                    // SAFETY: as for __rcall
                    let run = unsafe { &*(p as *const RefCell<Run<'static, 'static>>) };
                    run.borrow_mut().resp3 = n == 3;
                }
                Ok(())
            })?,
        )?;
        install_hook(&lua, 10_000)?;
        let (run, env, mode): (Function, Table, Table) = lua.load(PRELUDE).set_name("@prelude").eval()?;
        let (script_fns, fn_tab) = (lua.create_table()?, lua.create_table()?);
        Ok(Engine {
            lua,
            live: 0,
            gen: u64::MAX,
            scripts: HashMap::new(),
            uses: 0,
            json: jcfg,
            script_bytes: 0,
            script_fns,
            funcs: HashMap::new(),
            fn_tab,
            libs: BTreeMap::new(),
            run,
            env,
            mode,
        })
    }

    /// The flags of a cached script, which is used now.
    fn cached(&mut self, sha: &str) -> Option<u32> {
        self.uses += 1;
        let s = self.scripts.get_mut(sha)?;
        s.used = self.uses;
        Some(s.flags)
    }

    /// Forgets scripts: first those of `EVAL`, which comes with its text again, half of them at a time and the ones not
    /// used for longest. False: there was none.
    fn forget(&mut self) -> bool {
        for loaded in [false, true] {
            let mut all: Vec<(u64, String)> = self
                .scripts
                .iter()
                .filter(|(_, s)| s.loaded == loaded)
                .map(|(k, s)| (s.used, k.clone()))
                .collect();
            if all.is_empty() {
                continue;
            }
            all.sort_unstable();
            for (_, k) in &all[..all.len().div_ceil(2)] {
                let _ = self.script_fns.raw_set(k.as_str(), Value::Nil);
                if let Some(s) = self.scripts.remove(k) {
                    self.script_bytes -= s.bytes;
                }
            }
            self.lua.gc_collect().ok();
            return true;
        }
        false
    }

    /// Compiles a script and keeps it; `loaded`: by `SCRIPT LOAD`.
    fn compile(&mut self, body: &[u8], loaded: bool) -> Result<String, String> {
        let sha = sha1_hex(body);
        if self.cached(&sha).is_some() {
            if let Some(s) = self.scripts.get_mut(&sha) {
                s.loaded |= loaded;
            }
            return Ok(sha);
        }
        let (flags, _, code) = shebang(body, false)?;
        let made = |e: &Engine| {
            e.lua
                .load(code)
                .set_name("@user_script")
                .set_mode(mlua::ChunkMode::Text)
                .set_environment(e.env.clone())
                .into_function()
        };
        let f = loop {
            match made(self) {
                // (those of before fill the memory of scripts: compiled they are longer than their text. They go first)
                Err(e) if is_short(&e) && self.forget() => {}
                r => break r,
            }
        };
        let f = f.map_err(|e| format!("ERR Error compiling script (new function): {}", err_text(&e)))?;
        // (it stays, as text and compiled. EVAL needs none of those before: they go where there is no room for all)
        while refuse::kept(3 * body.len() + 500).is_err() && self.forget() {}
        while (self.scripts.len() >= MOST_SCRIPTS || self.script_bytes + body.len() > MOST_SCRIPT_BYTES)
            && self.forget()
        {}
        self.script_bytes += body.len();
        self.script_fns
            .raw_set(sha.as_str(), f)
            .map_err(|e| format!("ERR {e}"))?;
        let s = Cached {
            flags,
            bytes: body.len(),
            loaded,
            used: self.uses,
        };
        self.scripts.insert(sha.clone(), s);
        Ok(sha)
    }

    /// Runs a library's code; its name and functions.
    fn load_lib(&self, code: &[u8], accepted: bool) -> Result<(String, Found), String> {
        // (what comes out of the interpreter is limited, and was asked for: see [`most_told`])
        refuse::inner(|| self.load_lib_in(code, accepted))
    }

    fn load_lib_in(&self, code: &[u8], accepted: bool) -> Result<(String, Found), String> {
        let (_, name, body) = shebang(code, true)?;
        let name = name.unwrap_or_default();
        if !valid_name(&name) {
            return Err(format!("ERR {BAD_NAME}"));
        }
        let chunk = self
            .lua
            .load(body)
            .set_name("@user_function")
            .set_mode(mlua::ChunkMode::Text)
            .set_environment(self.env.clone())
            .into_function()
            .map_err(|e| format!("ERR Error compiling function: {}", err_text(&e)))?;
        let fns = self.lua.create_table().map_err(|e| format!("ERR {}", err_text(&e)))?;
        REG.with(|r| *r.borrow_mut() = Some((name.as_str().into(), (Vec::new(), fns), most_told(code.len()))));
        /// Scripts see their globals again, whatever the library did. (No code of Lua does that: the hook would end it
        /// once the time of the library is over.)
        struct Loading<'a>(&'a Engine);
        impl Drop for Loading<'_> {
            fn drop(&mut self) {
                LOAD_UNTIL.with(|d| d.set(None));
                let _ = install_hook(&self.0.lua, 10_000);
                let _ = self.0.mode.raw_set("loading", false);
            }
        }
        let loading = Loading(self);
        // (it took less than that once: on a machine that is busy it may take much longer, and without it its functions are
        // gone)
        let most = std::time::Duration::from_millis(if accepted { 30_000 } else { 500 });
        LOAD_UNTIL.with(|d| d.set(Some((std::time::Instant::now() + most, accepted))));
        self.mode.raw_set("loading", true).map_err(|e| format!("ERR {e}"))?;
        let r = self.run.call::<(bool, Value)>(chunk);
        drop(loading);
        let found = REG.with(|r| r.borrow_mut().take()).map(|x| x.1);
        match r {
            Ok((true, _)) => {}
            Ok((false, e)) => {
                let m = lua_err_value(&e);
                if m.contains("FUNCTION LOAD timeout") {
                    return Err("ERR FUNCTION LOAD timeout".into());
                }
                return Err(format!("ERR Error registering functions: {m}"));
            }
            Err(e) => return Err(format!("ERR Error registering functions: {}", err_text(&e))),
        }
        match found {
            Some(f) if !f.0.is_empty() => Ok((name, f)),
            _ => Err("ERR No functions registered".into()),
        }
    }

    /// Loads the libraries of the metadata again when they changed. False: there is no room for them now.
    fn sync(&mut self, kv: &Kv) -> bool {
        let gen = kv.lua_gen.load(Ordering::Acquire);
        if gen == self.gen {
            return true;
        }
        self.funcs.clear();
        self.libs.clear();
        if let Ok(t) = self.lua.create_table() {
            self.fn_tab = t;
        }
        for (k, code) in kv.meta_of(LIB_PREFIX) {
            // (they were accepted, but what they build is as large as they like: there may be no room for it by now)
            match self.take_in(kv, &code) {
                Err(e) if no_room(&e) => return false,
                Err(e) => crate::rdb_log(&format!("kv: library {k} not loaded: {e}")),
                Ok(()) => {}
            }
        }
        self.gen = gen;
        kv.lua_counts.store(self.funcs.len(), Ordering::Relaxed);
        true
    }

    /// Loads a library that was accepted. What the ones before it left behind goes first where it is in the way: the
    /// interpreter does not look for it before it says that it has no more.
    fn take_in(&mut self, kv: &Kv, code: &Arc<[u8]>) -> Result<(), String> {
        for again in [false, true] {
            kv.limit_lua(&self.lua);
            let r = self
                .load_lib(code, true)
                .and_then(|(name, fs)| self.add(name, code.clone(), fs));
            match r {
                Err(e) if no_room(&e) && !again => {
                    let _ = self.lua.gc_collect();
                }
                r => return r,
            }
        }
        Ok(())
    }

    /// Adds a loaded library (names are kept in lower case: they are matched ignoring case).
    fn add(&mut self, name: String, code: Arc<[u8]>, fs: Found) -> Result<(), String> {
        let (fs, lua_fns) = fs;
        let names = fs.iter().map(|(n, _)| n.to_ascii_lowercase()).collect();
        for (i, (n, f)) in fs.into_iter().enumerate() {
            let k = n.to_ascii_lowercase();
            lua_fns
                .raw_get::<Function>(i + 1)
                .and_then(|lf| self.fn_tab.raw_set(k.as_str(), lf))
                .map_err(|e| format!("{}: {NO_MEMORY}", err_text(&e)))?;
            self.funcs.insert(k, f);
        }
        self.libs.insert(
            name.to_ascii_lowercase(),
            Lib {
                name,
                code,
                funcs: names,
            },
        );
        Ok(())
    }
}

/// A name in the case it is known by; None for one that nothing can have. (A name of a client may be as long as a
/// request, and nothing refuses a copy of it here: see [`room_for`].)
fn known_as(name: &[u8]) -> Option<String> {
    Some(std::str::from_utf8(name).ok()?.to_ascii_lowercase())
}

/// [`known_as`] for the SHA1 of a script.
fn sha_of(name: &[u8]) -> Option<String> {
    (name.len() == 40).then(|| known_as(name)).flatten()
}

/// Before the work on a script that nothing refuses: what it makes of its text or name `x` beside the interpreter (which
/// has a limit of its own) are a copy of the name, and errors that repeat a part of the text.
fn room_for(x: Option<&Bytes>) -> Result<(), Reply> {
    refuse::fits(x.map_or(0, |x| x.len().saturating_mul(4))).map_err(|e| Reply::Err(no_space(&e)))
}

fn no_space(e: &str) -> String {
    format!("OOM {}", e.trim_start_matches("OOM "))
}

/// How the interpreter says that it has no more memory.
const NO_MEMORY: &str = "not enough memory";

/// Whether a library ended for want of memory. (The last words of the error: a part of its code may be told before.)
fn no_room(e: &str) -> bool {
    e.ends_with(NO_MEMORY)
}

/// Whether a script was not compiled for want of memory.
fn is_short(e: &mlua::Error) -> bool {
    match e {
        mlua::Error::MemoryError(_) => true,
        mlua::Error::CallbackError { cause, .. } => is_short(cause),
        _ => false,
    }
}

/// Of [`Kv::script_state`]: the script that runs was told to end, and it has begun to write. The rest is the number of
/// the run.
const KILLED: u64 = 1;
const WROTE: u64 = 2;

/// Whether one more line of a script goes to the log, and how many did not before it: a script may write as many as it
/// likes, and whoever may only read may run one.
fn may_log() -> (bool, u64) {
    const A_SECOND: u64 = 20;
    /// The second, the lines of it, and those left out.
    static LINES: Mutex<(i64, u64, u64)> = Mutex::new((0, 0, 0));
    let now = now_ms() / 1000;
    let mut g = LINES.lock().unwrap_or_else(|p| p.into_inner());
    let mut skipped = 0;
    if g.0 != now {
        skipped = g.2;
        *g = (now, 0, 0);
    }
    g.1 += 1;
    if g.1 > A_SECOND {
        g.2 += 1;
    }
    (g.1 <= A_SECOND, skipped)
}

/// What FUNCTION STATS shows of the command that runs: not a copy of all it was given.
pub(crate) fn shown(argv: &[Bytes]) -> Vec<Bytes> {
    const ARGS: usize = 32;
    const BYTES: usize = 128;
    let mut out: Vec<Bytes> = argv
        .iter()
        .take(ARGS)
        .map(|a| match a.len().saturating_sub(BYTES) {
            0 => a.clone(),
            more => [&a[..BYTES], format!("... ({more} more bytes)").as_bytes()].concat(),
        })
        .collect();
    if argv.len() > ARGS {
        out.push(format!("... ({} more arguments)", argv.len() - ARGS).into_bytes());
    }
    out
}

fn lua_err_value(v: &Value) -> String {
    match v {
        Value::String(x) => said(&x.as_bytes()),
        Value::Table(t) => match t.raw_get::<Value>("err") {
            Ok(Value::String(x)) => said(&x.as_bytes()),
            _ => "unknown error".into(),
        },
        v => format!("{v:?}"),
    }
}

fn int_arg(x: &[u8]) -> Option<i64> {
    std::str::from_utf8(x).ok()?.parse().ok()
}

impl Kv {
    /// Memory of the interpreter, of the cached scripts' code, and the counts of scripts, functions and libraries.
    pub(crate) fn lua_stats(&self) -> (usize, usize, usize, usize, usize) {
        // (not while a script runs: INFO is answered BUSY then, or waits for nothing)
        refuse::whole(|| self.lua_stats_in())
    }

    fn lua_stats_in(&self) -> (usize, usize, usize, usize, usize) {
        let count = self.meta_of(LIB_PREFIX).len();
        let known = |g: &Option<Engine>| {
            g.as_ref()
                .is_some_and(|e| e.gen == self.lua_gen.load(Ordering::Acquire))
        };
        let g = match self.lua.try_lock() {
            // (the libraries are there, but no script ran since they came: only the interpreter knows their functions)
            Ok(g) if count > 0 && !known(&g) => {
                drop(g);
                self.engine()
            }
            Ok(g) => g,
            Err(_) => {
                let funcs = self.lua_counts.load(Ordering::Relaxed);
                return (0, 0, 0, funcs, count);
            }
        };
        // (garbage counts for nothing: a small heap is collected first, which costs little)
        if let Some(e) = g.as_ref().filter(|e| e.lua.used_memory() < 4 << 20) {
            let _ = e.lua.gc_collect();
        }
        match g.as_ref() {
            Some(e) => (
                e.lua.used_memory(),
                e.scripts.values().map(|x| x.bytes).sum(),
                e.scripts.len(),
                e.funcs.len(),
                count,
            ),
            None => (0, 0, 0, 0, count),
        }
    }

    fn engine(&self) -> std::sync::MutexGuard<'_, Option<Engine>> {
        let mut g = self.lua.lock().unwrap_or_else(|p| p.into_inner());
        if g.is_none() {
            match Engine::new() {
                Ok(e) => {
                    let least = e.lua.used_memory().saturating_add(LITTLE);
                    self.lua_least.store(least, Ordering::Relaxed);
                    *g = Some(e);
                }
                Err(e) => crate::rdb_log(&format!("kv: the Lua interpreter cannot start: {e}")),
            }
        }
        if let Some(e) = g.as_mut() {
            // (what the scripts before left behind counts as used for the limit, and is room for this one once it is
            // collected: with little memory left it goes first)
            let used = e.lua.used_memory();
            e.live = e.live.min(used);
            let garbage = (refuse::left() / 4).saturating_add(LITTLE);
            // (what was in use at the last look may be garbage by now, a library that was deleted: where the limit is near,
            // nothing but looking again tells. The interpreter does not do it by itself before it says that it has no more)
            if used > e.live.saturating_add(garbage) || self.limit_lua(&e.lua) < used.saturating_add(LITTLE / 2) {
                let _ = e.lua.gc_collect();
                e.live = e.lua.used_memory();
                self.limit_lua(&e.lua);
            }
            if !e.sync(self) {
                // (what was loaded goes too: the next call begins again)
                *g = None;
            }
        }
        g
    }

    /// The memory scripts may have: half of maxmemory, 1GB at most, and what there is room for now. (The interpreter
    /// says itself that it has no more: nothing can be thrown through it, as other commands are ended. A little is left
    /// however short memory is, as to them, counted from what the interpreter takes when it is new: whatever scripts and
    /// libraries keep, all of them together never have more than that beyond what there was room for. Half of the room:
    /// what grows is there twice while it is copied, and the interpreter counts the difference only.) Returns the limit.
    fn limit_lua(&self, lua: &Lua) -> usize {
        let least = self.lua_least.load(Ordering::Relaxed);
        let now = lua.used_memory().saturating_add(refuse::left() / 2).max(least);
        let limit = self.most_lua().min(now);
        let _ = lua.set_memory_limit(limit);
        limit
    }

    /// What the interpreter may have however much memory there is.
    fn most_lua(&self) -> usize {
        match self.maxmemory() {
            0 => 1 << 30,
            m => (m / 2).clamp(64 << 20, 1 << 30),
        }
    }

    /// `EVAL`, `EVALSHA`, `FCALL` and their `_RO` forms.
    /// Whether an EVAL/EVALSHA/FCALL may write (`CLIENT PAUSE WRITE` holds it): unless `*_RO` or the script
    /// declares no-writes.
    pub(crate) fn script_may_write(&self, argv: &[Bytes]) -> bool {
        room_for(argv.get(1)).is_err() || refuse::whole(|| self.may_write(argv))
    }

    fn may_write(&self, argv: &[Bytes]) -> bool {
        let name = cmd::word(&argv[0]);
        if name.ends_with("_ro") || argv.len() < 2 {
            return false;
        }
        let mut g = self.engine();
        let Some(e) = g.as_mut() else { return true };
        let flags = if name.starts_with("fcall") {
            known_as(&argv[1]).and_then(|f| e.funcs.get(&f)).map(|x| x.flags)
        } else if name.starts_with("evalsha") {
            sha_of(&argv[1]).and_then(|f| e.cached(&f))
        } else {
            e.compile(&argv[1], false).ok().and_then(|sha| e.cached(&sha))
        };
        !flags.is_some_and(|f| f & DECLARED != 0 && f & NO_WRITES != 0)
    }

    pub fn script(&self, argv: &[Bytes], o: &Opts) -> Out {
        let (reply, c) = self.script_in(None, argv, o);
        let mut seq = 0;
        if let Some(mut c) = c {
            let firm = rdb_common::sync::Firm::new();
            let recs = std::mem::take(&mut c.fx.journal);
            seq = if recs.len() > 1 {
                let mut all = vec![vec![b"MULTI".to_vec()]];
                all.extend(recs);
                all.push(vec![b"EXEC".to_vec()]);
                self.journal(&all)
            } else {
                self.journal(&recs)
            };
            let fx = std::mem::take(&mut c.fx);
            drop(c);
            drop(firm);
            self.post(fx);
        }
        Out {
            reply,
            would_block: false,
            retry_as: None,
            seq,
        }
    }

    /// Runs a script under the locks of `held` (a transaction), or takes every lock; its reply, and the locks with
    /// what is to be journaled. Without `held` there are none when it did not run.
    pub(crate) fn script_in<'k>(&'k self, held: Option<Ctx<'k>>, argv: &[Bytes], o: &Opts) -> (Reply, Option<Ctx<'k>>) {
        if let Err(e) = room_for(argv.get(1)) {
            return (e, held);
        }
        refuse::whole(|| refuse::inner(|| self.run_script_in(held, argv, o)))
    }

    fn run_script_in<'k>(&'k self, held: Option<Ctx<'k>>, argv: &[Bytes], o: &Opts) -> (Reply, Option<Ctx<'k>>) {
        let alone = held.is_none();
        let mut held = held;
        macro_rules! out {
            ($r:expr) => {
                return ($r, held.take())
            };
        }
        let name = cmd::word(&argv[0]);
        if argv.len() < 3 {
            out!(cmd::wrong_args(&name));
        }
        let ro = name.ends_with("_ro");
        let Some(numkeys) = int_arg(&argv[2]) else {
            out!(Reply::err(if name.starts_with("fcall") {
                "ERR Bad number of keys provided"
            } else {
                "ERR value is not an integer or out of range"
            }));
        };
        if numkeys < 0 {
            out!(Reply::err("ERR Number of keys can't be negative"));
        }
        if numkeys as usize > argv.len() - 3 {
            out!(Reply::err("ERR Number of keys can't be greater than number of args"));
        }
        let keys = &argv[3..3 + numkeys as usize];
        let args = &argv[3 + numkeys as usize..];
        let fcall = name.starts_with("fcall");
        // (a script that may write makes room first; evicting needs the locks it would hold)
        let mut flags = {
            let mut g = self.engine();
            let Some(e) = g.as_mut() else {
                out!(Reply::err(NO_LUA));
            };
            let r = if fcall {
                known_as(&argv[1])
                    .and_then(|f| e.funcs.get(&f))
                    .map(|x| x.flags)
                    .ok_or_else(|| "ERR Function not found".to_string())
            } else if name.starts_with("evalsha") {
                sha_of(&argv[1])
                    .and_then(|sha| e.cached(&sha))
                    .ok_or_else(|| "NOSCRIPT No matching script. Please use EVAL.".to_string())
            } else {
                e.compile(&argv[1], false).map(|sha| e.cached(&sha).unwrap_or_default())
            };
            match r {
                Ok(f) => f,
                Err(m) => out!(Reply::Err(m)),
            }
        };
        if flags & NO_CLUSTER != 0 && self.cluster().is_some() {
            out!(Reply::err(
                "ERR Can not run script on cluster, 'no-cluster' flag is set."
            ));
        }
        let asked = flags;
        if ro {
            if flags & DECLARED != 0 && flags & NO_WRITES == 0 {
                out!(Reply::err(
                    "ERR Can not execute a script with write flag using *_ro command.",
                ));
            }
            flags |= NO_WRITES;
        }
        let replica = self.repl.replica.load(Ordering::Relaxed);
        // (the transaction it is in has changed something)
        let amid = held.as_ref().is_some_and(|c| c.wrote);
        if flags & DECLARED != 0 && flags & NO_WRITES == 0 && !amid {
            if replica {
                out!(Reply::err("READONLY You can't write against a read only replica."));
            }
            if let Some(e) = self.no_writes() {
                out!(e);
            }
            if flags & ALLOW_OOM == 0 {
                // (a transaction made room before it took the locks)
                let room = match &held {
                    None => self.make_room(),
                    Some(_) if self.over_limit() => Err(crate::oom()),
                    Some(_) => Ok(()),
                };
                if let Err(r) = room {
                    out!(r);
                }
            }
        } else if held.is_none() && flags & NO_WRITES == 0 && self.over_limit() {
            let _ = self.make_room();
        }
        let mut c = match held.take() {
            Some(c) => c,
            None => {
                let lk = self.db.lock_all();
                if let Some(e) = self.loading() {
                    return (e, None);
                }
                Ctx::new(self, lk, now_ms())
            }
        };
        c.client = o.client;
        c.v3 = false;
        c.no_block = true;
        // (the records of the transaction so far are its caller's)
        held = Some(c);
        let mut g = self.engine();
        let Some(e) = g.as_mut() else {
            out!(Reply::err(NO_LUA));
        };
        let (f, sha) = if fcall {
            let name = known_as(&argv[1]).unwrap_or_default();
            // (it may have been replaced before the locks were taken: what it may do is asked again then. In a transaction
            // nobody else changes it)
            if alone && e.funcs.get(&name).is_some_and(|f| f.flags != asked) {
                drop(g);
                drop(held);
                return self.run_script_in(None, argv, o);
            }
            match e.fn_tab.raw_get::<Value>(name) {
                Ok(Value::Function(f)) => (f, s(&argv[1])),
                _ => out!(Reply::err("ERR Function not found")),
            }
        } else {
            let sha = if name.starts_with("evalsha") {
                sha_of(&argv[1]).unwrap_or_default()
            } else {
                sha1_hex(&argv[1])
            };
            // (another script may have taken its place meanwhile: they are kept while there is room)
            if !e.scripts.contains_key(&sha) && !name.starts_with("evalsha") {
                if let Err(m) = e.compile(&argv[1], false) {
                    out!(Reply::Err(m));
                }
            }
            match e.script_fns.raw_get::<Value>(sha.as_str()) {
                Ok(Value::Function(f)) => (f, sha),
                _ => out!(Reply::err("NOSCRIPT No matching script. Please use EVAL.")),
            }
        };
        let Some(mut c) = held.take() else {
            unreachable!("the locks were taken above")
        };
        c.db = o.db;
        // (a transaction was checked when it took the locks, and all of it sees the slots as they were then)
        let slots = match &c.places {
            Some(p) => p.clone(),
            None => {
                let (p, gen) = self.places();
                if alone && flags & NO_WRITES == 0 && o.slots.is_some_and(|g| g != gen) {
                    return (crate::moved_since(), Some(c));
                }
                p
            }
        };
        let full = self.over_limit() && self.policy() == Policy::NoEviction;
        let run = RefCell::new(Run {
            c,
            kv: self,
            o,
            flags,
            resp3: false,
            full,
            slots,
            slot: None,
        });
        // (a run of its own number, neither killed nor with a write: SCRIPT KILL of the one before does not reach it)
        let no = self.script_state.load(Ordering::Relaxed) | KILLED | WROTE;
        self.script_state.store(no.wrapping_add(1), Ordering::Relaxed);
        self.script_start.store(now_ms(), Ordering::Relaxed);
        self.script_fn.store(fcall, Ordering::Relaxed);
        *self.script_desc.lock().unwrap_or_else(|p| p.into_inner()) = (sha.clone(), shown(argv));
        self.script_busy.store(true, Ordering::Relaxed);
        let reply = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            e.exec(&run, &f, keys, args, fcall, &sha)
        }))
        .unwrap_or_else(|_| Reply::err("ERR the script failed inside the interpreter"));
        self.script_busy.store(false, Ordering::Relaxed);
        drop(g);
        let reply = match reply {
            // (a proxy would take it for this node's word, and send the script again)
            Reply::Err(e) if o.marks && ["MOVED", "TRYAGAIN", crate::OF_SCRIPT].iter().any(|w| e.starts_with(w)) => {
                Reply::Err(format!("{}{e}", crate::OF_SCRIPT))
            }
            r => r,
        };
        self.stats.commands.fetch_add(1, Ordering::Relaxed);
        let mut c = run.into_inner().c;
        c.script = false;
        (reply, Some(c))
    }

    /// `SCRIPT ...`.
    pub fn script_cmd(&self, a: &[Bytes]) -> Reply {
        // (LOAD has the text there)
        if let Err(e) = room_for(a.get(2)) {
            return e;
        }
        refuse::whole(|| refuse::inner(|| self.script_cmd_in(a)))
    }

    fn script_cmd_in(&self, a: &[Bytes]) -> Reply {
        let sub = a.get(1).map(|x| cmd::word(x)).unwrap_or_default();
        match sub.as_str() {
            "load" if a.len() == 3 => {
                let mut g = self.engine();
                match g.as_mut().map(|e| e.compile(&a[2], true)) {
                    Some(Ok(sha)) => Reply::Bulk(sha.into_bytes()),
                    Some(Err(m)) => Reply::Err(m),
                    None => Reply::err(NO_LUA),
                }
            }
            "exists" if a.len() >= 3 => {
                let g = self.engine();
                Reply::Array(
                    a[2..]
                        .iter()
                        .map(|x| {
                            let has = |sha: String| g.as_ref().is_some_and(|e| e.scripts.contains_key(&sha));
                            Reply::Int(sha_of(x).is_some_and(has) as i64)
                        })
                        .collect(),
                )
            }
            "flush" if a.len() <= 3 => {
                if let Some(m) = a.get(2).map(|x| cmd::word(x)) {
                    if m != "sync" && m != "async" {
                        return Reply::err("ERR SCRIPT FLUSH only support SYNC|ASYNC option");
                    }
                }
                // (as in Redis, the interpreter starts over: what scripts left in it goes; the libraries of
                // functions are loaded again into the new one)
                *self.lua.lock().unwrap_or_else(|p| p.into_inner()) = None;
                Reply::Ok
            }
            "kill" if a.len() == 2 => self.kill_script(false),
            "help" => Reply::Array(
                [
                    "SCRIPT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                    "EXISTS <sha1> [<sha1> ...]",
                    "FLUSH [ASYNC|SYNC]",
                    "KILL",
                    "LOAD <script>",
                ]
                .iter()
                .map(|x| Reply::str(x))
                .collect(),
            ),
            "load" | "exists" | "flush" | "kill" => cmd::wrong_args(&format!("script|{sub}")),
            _ => Reply::err(format!("ERR unknown subcommand '{sub}'. Try SCRIPT HELP.")),
        }
    }

    /// Whether a script has run longer than `busy-reply-threshold`: other clients get BUSY then.
    pub(crate) fn script_too_long(&self, threshold_ms: i64) -> Option<Reply> {
        if !self.script_busy.load(Ordering::Relaxed)
            || now_ms() - self.script_start.load(Ordering::Relaxed) <= threshold_ms
        {
            return None;
        }
        Some(Reply::err(if self.script_fn.load(Ordering::Relaxed) {
            "BUSY Redis is busy running a script. You can only call FUNCTION KILL or stop the server."
        } else {
            "BUSY Redis is busy running a script. You can only call SCRIPT KILL or stop the server."
        }))
    }

    fn kill_script(&self, function: bool) -> Reply {
        if !self.script_busy.load(Ordering::Relaxed) {
            return Reply::err("NOTBUSY No scripts in execution right now.");
        }
        if self.script_fn.load(Ordering::Relaxed) != function {
            return self
                .script_too_long(-1)
                .unwrap_or_else(|| Reply::err("NOTBUSY No scripts in execution right now."));
        }
        // (one word tells of the write, the kill and the run: either the kill comes first, and the script writes nothing,
        // or the write, and it is not killed)
        let run = self.script_state.load(Ordering::Relaxed);
        if !self.script_busy.load(Ordering::Relaxed) {
            return Reply::err("NOTBUSY No scripts in execution right now.");
        }
        let killed = |is: u64| (is & WROTE == 0 && is >> 2 == run >> 2).then_some(is | KILLED);
        match self
            .script_state
            .try_update(Ordering::Relaxed, Ordering::Relaxed, killed)
        {
            Ok(_) => Reply::Ok,
            Err(is) if is >> 2 != run >> 2 => Reply::err("NOTBUSY No scripts in execution right now."),
            Err(_) => Reply::err(
                "UNKILLABLE Sorry the script already executed write commands against the dataset. You can either wait the script termination or stop the server, which ends it.",
            ),
        }
    }

    /// `FUNCTION ...`; the record to wait for.
    pub fn function_cmd(&self, a: &[Bytes]) -> (Reply, u64) {
        self.function_with(a, None)
    }

    /// [`Kv::function_cmd`]; `held`: in a transaction, which has every lock and journals the records with its own.
    pub(crate) fn function_with(&self, a: &[Bytes], held: Option<&mut Ctx>) -> (Reply, u64) {
        // (the code of a library is kept and journaled, with copies of it on the way)
        // (and what its functions say of themselves)
        let bytes = a.iter().map(Vec::len).sum::<usize>();
        let loads = a.get(1).is_some_and(|x| x.eq_ignore_ascii_case(b"load"));
        let told = if loads {
            most_told(bytes)
        } else {
            bytes.saturating_mul(4)
        };
        if let Err(e) = refuse::fits(bytes.saturating_mul(8).saturating_add(told)) {
            return (Reply::Err(format!("OOM {}", e.trim_start_matches("OOM "))), 0);
        }
        let adds = a
            .get(1)
            .is_some_and(|x| x.eq_ignore_ascii_case(b"load") || x.eq_ignore_ascii_case(b"restore"));
        if adds {
            // (a small one is not refused by itself)
            let bytes = a.iter().map(Vec::len).sum::<usize>().saturating_mul(8);
            if let Err(Reply::Err(e)) = refuse::kept(bytes) {
                return (Reply::Err(e), 0);
            }
        }
        // (as is the reply that tells the code of all of them)
        let tells = a
            .get(1)
            .is_some_and(|x| x.eq_ignore_ascii_case(b"dump") || x.eq_ignore_ascii_case(b"list"));
        if tells {
            let code = self.meta_of(LIB_PREFIX).iter().map(|(_, c)| c.len()).sum::<usize>();
            if let Err(e) = refuse::fits(code.saturating_mul(2)) {
                return (Reply::Err(format!("OOM {}", e.trim_start_matches("OOM "))), 0);
            }
        }
        // (mlua has room for a few thousand values that the code of a library gives in one call, and panics past it)
        let run = || refuse::whole(|| self.function_cmd_in(a, held));
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)) {
            Ok(r) => r,
            Err(_) => {
                *self.lua.lock().unwrap_or_else(|p| p.into_inner()) = None;
                (Reply::err("ERR the library failed inside the interpreter"), 0)
            }
        }
    }

    fn function_cmd_in(&self, a: &[Bytes], held: Option<&mut Ctx>) -> (Reply, u64) {
        let sub = a.get(1).map(|x| cmd::word(x)).unwrap_or_default();
        if matches!(sub.as_str(), "load" | "delete" | "flush" | "restore") {
            if let Some(e) = self.no_role() {
                return (e, 0);
            }
        }
        let r = match sub.as_str() {
            "load" if a.len() >= 3 => {
                let mut replace = false;
                for o in &a[2..a.len() - 1] {
                    if o.eq_ignore_ascii_case(b"replace") {
                        replace = true;
                    } else {
                        return (
                            Reply::err(format!("ERR Unknown option given: {}", s(&o[..o.len().min(128)]))),
                            0,
                        );
                    }
                }
                return self.function_load(&a[a.len() - 1], replace, held);
            }
            "delete" if a.len() == 3 => {
                let name = s(&a[2]).to_ascii_lowercase();
                // (also one there is no memory to load)
                if !self.has_meta(&format!("{LIB_PREFIX}{name}")) {
                    return (Reply::err("ERR Library not found"), 0);
                }
                return self.set_libs(vec![(name, None)], Reply::Ok, held);
            }
            "flush" if a.len() <= 3 => {
                if let Some(m) = a.get(2).map(|x| cmd::word(x)) {
                    if m != "sync" && m != "async" {
                        return (Reply::err("ERR FUNCTION FLUSH only supports SYNC|ASYNC option"), 0);
                    }
                }
                // (also those there is no memory to load)
                let all = self.meta_of(LIB_PREFIX);
                return self.set_libs(all.into_iter().map(|(n, _)| (n, None)).collect(), Reply::Ok, held);
            }
            "list" => {
                let mut pattern = None;
                let mut code = false;
                let mut i = 2;
                while i < a.len() {
                    match cmd::word(&a[i]).as_str() {
                        "withcode" if code => return (Reply::err("ERR Unknown argument withcode"), 0),
                        "withcode" => code = true,
                        "libraryname" if pattern.is_some() => {
                            return (Reply::err("ERR Unknown argument libraryname"), 0)
                        }
                        "libraryname" if i + 1 < a.len() => {
                            i += 1;
                            pattern = Some(a[i].clone());
                        }
                        "libraryname" => return (Reply::err("ERR library name argument was not given"), 0),
                        x => return (Reply::err(format!("ERR Unknown argument {x}")), 0),
                    }
                    i += 1;
                }
                let g = self.engine();
                let Some(e) = g.as_ref() else {
                    return (Reply::err(NO_LUA), 0);
                };
                // (what the functions say of themselves is no part of the code)
                let told = |f: &Func| f.name.len() + f.desc.as_ref().map_or(0, String::len) + 500;
                if let Err(e) = refuse::fits(e.funcs.values().map(told).sum::<usize>().saturating_mul(2)) {
                    return (Reply::Err(no_space(&e)), 0);
                }
                let mut work = crate::glob::Work::default();
                let list = e
                    .libs
                    .iter()
                    .filter(|(_, l)| {
                        pattern
                            .as_ref()
                            .is_none_or(|p| work.matches_nocase(p, l.name.as_bytes()))
                    })
                    .map(|(_, l)| {
                        let fs = l
                            .funcs
                            .iter()
                            .filter_map(|f| e.funcs.get(f))
                            .map(|x| {
                                Reply::Map(vec![
                                    (Reply::str("name"), Reply::str(&x.name)),
                                    (
                                        Reply::str("description"),
                                        x.desc.as_ref().map(|d| Reply::str(d)).unwrap_or(Reply::Nil),
                                    ),
                                    (Reply::str("flags"), Reply::Set(flag_list(x.flags))),
                                ])
                            })
                            .collect();
                        let mut m = vec![
                            (Reply::str("library_name"), Reply::str(&l.name)),
                            (Reply::str("engine"), Reply::str("LUA")),
                            (Reply::str("functions"), Reply::Array(fs)),
                        ];
                        if code {
                            m.push((Reply::str("library_code"), Reply::bulk(&*l.code)));
                        }
                        Reply::Map(m)
                    })
                    .collect();
                match work.done() {
                    Ok(()) => Reply::Array(list),
                    Err(e) => e,
                }
            }
            "stats" if a.len() == 2 => {
                // (answered while a script runs: from what was noted, not from the interpreter it holds)
                let (_, _, _, funcs, libs) = self.lua_stats_in();
                let running = if self.script_busy.load(Ordering::Relaxed) && self.script_fn.load(Ordering::Relaxed) {
                    let d = self.script_desc.lock().unwrap_or_else(|p| p.into_inner()).clone();
                    Reply::Map(vec![
                        (Reply::str("name"), Reply::str(&d.0)),
                        (Reply::str("command"), Reply::bulks(d.1)),
                        (
                            Reply::str("duration_ms"),
                            Reply::Int(now_ms() - self.script_start.load(Ordering::Relaxed)),
                        ),
                    ])
                } else {
                    Reply::Nil
                };
                Reply::Map(vec![
                    (Reply::str("running_script"), running),
                    (
                        Reply::str("engines"),
                        Reply::Map(vec![(
                            Reply::str("LUA"),
                            Reply::Map(vec![
                                (Reply::str("libraries_count"), Reply::Int(libs as i64)),
                                (Reply::str("functions_count"), Reply::Int(funcs as i64)),
                            ]),
                        )]),
                    ),
                ])
            }
            "kill" if a.len() == 2 => self.kill_script(true),
            "dump" if a.len() == 2 => {
                let all = self.meta_of(LIB_PREFIX);
                let mut buf = b"RYNTARFN1".to_vec();
                buf.reserve_exact(all.iter().map(|(_, c)| c.len() + 4).sum());
                for (_, code) in &all {
                    buf.extend_from_slice(&(code.len() as u32).to_be_bytes());
                    buf.extend_from_slice(code);
                }
                Reply::Bulk(buf)
            }
            "restore" if a.len() == 3 || a.len() == 4 => {
                let policy = a.get(3).map(|x| cmd::word(x)).unwrap_or_else(|| "append".into());
                if !matches!(policy.as_str(), "append" | "replace" | "flush") {
                    return (
                        Reply::err("ERR Wrong restore policy given, value should be either FLUSH, APPEND or REPLACE."),
                        0,
                    );
                }
                return self.function_restore(&a[2], &policy, held);
            }
            "help" => Reply::Array(
                [
                    "FUNCTION <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                    "LOAD [REPLACE] <FUNCTION CODE>",
                    "DELETE <LIBRARY NAME>",
                    "LIST [LIBRARYNAME PATTERN] [WITHCODE]",
                    "FLUSH [ASYNC|SYNC]",
                    "STATS",
                    "KILL",
                    "DUMP",
                    "RESTORE <PAYLOAD> [FLUSH|APPEND|REPLACE]",
                ]
                .iter()
                .map(|x| Reply::str(x))
                .collect(),
            ),
            "flush" | "restore" | "stats" | "kill" | "dump" if a.len() > 2 => Reply::err(format!(
                "ERR unknown subcommand or wrong number of arguments for '{sub}'. Try FUNCTION HELP."
            )),
            "load" | "delete" | "flush" | "stats" | "kill" | "dump" | "restore" => {
                cmd::wrong_args(&format!("function|{sub}"))
            }
            _ => Reply::err(format!("ERR unknown subcommand '{sub}'. Try FUNCTION HELP.")),
        };
        (r, 0)
    }

    fn function_load(&self, code: &[u8], replace: bool, mut held: Option<&mut Ctx>) -> (Reply, u64) {
        loop {
            if let Some(r) = self.function_load_once(code, replace, held.as_deref_mut()) {
                return r;
            }
        }
    }

    /// None: another library came after the names were checked.
    fn function_load_once(&self, code: &[u8], replace: bool, held: Option<&mut Ctx>) -> Option<(Reply, u64)> {
        let checked;
        let name = {
            let g = self.engine();
            let Some(e) = g.as_ref() else {
                return Some((Reply::err(NO_LUA), 0));
            };
            checked = e.gen;
            let (name, fs) = match e.load_lib(code, false) {
                Ok(x) => x,
                Err(m) => return Some((Reply::Err(m), 0)),
            };
            if e.libs.contains_key(&name.to_ascii_lowercase()) && !replace {
                return Some((Reply::err(format!("ERR Library '{name}' already exists")), 0));
            }
            for (f, _) in &fs.0 {
                if e.funcs
                    .get(&f.to_ascii_lowercase())
                    .is_some_and(|x| !x.lib.eq_ignore_ascii_case(&name))
                {
                    return Some((Reply::err(format!("ERR Function {f} already exists")), 0));
                }
            }
            name
        };
        let done = Reply::Bulk(name.clone().into_bytes());
        self.set_libs_if(Some(checked), vec![(name, Some(code.into()))], done, held)
    }

    fn function_restore(&self, payload: &[u8], policy: &str, mut held: Option<&mut Ctx>) -> (Reply, u64) {
        loop {
            if let Some(r) = self.function_restore_once(payload, policy, held.as_deref_mut()) {
                return r;
            }
        }
    }

    /// None: another library came after the names were checked.
    fn function_restore_once(&self, payload: &[u8], policy: &str, held: Option<&mut Ctx>) -> Option<(Reply, u64)> {
        let bad = || Some((Reply::err("ERR payload version or checksum are wrong"), 0));
        let Some(mut body) = payload.strip_prefix(b"RYNTARFN1") else {
            return bad();
        };
        let mut codes: Vec<Bytes> = Vec::new();
        while !body.is_empty() {
            let Some(n) = body
                .get(..4)
                .map(|x| u32::from_be_bytes([x[0], x[1], x[2], x[3]]) as usize)
            else {
                return bad();
            };
            let Some(c) = body.get(4..4 + n) else { return bad() };
            codes.push(c.to_vec());
            body = &body[4 + n..];
        }
        let g = self.engine();
        let Some(e) = g.as_ref() else {
            return Some((Reply::err(NO_LUA), 0));
        };
        let checked = e.gen;
        let mut libs = Vec::new();
        // (what the functions of all of them say of themselves: it is here, and once more when they are taken in)
        let mut told = 0usize;
        let oom = |e: String| Some((Reply::Err(format!("OOM {}", e.trim_start_matches("OOM "))), 0));
        // (all of them run once more under the locks of the store, and at every start: together they have the time that a
        // few have)
        let t0 = std::time::Instant::now();
        for c in &codes {
            if t0.elapsed() > std::time::Duration::from_secs(2) {
                return Some((
                    Reply::err("ERR FUNCTION RESTORE timeout: the libraries take too long to load"),
                    0,
                ));
            }
            // (each may say as much as [`most_told`] lets it, however short it is, and nothing is refused in there)
            if let Err(e) = refuse::fits(told.saturating_add(2 * most_told(c.len()))) {
                return oom(e);
            }
            match e.load_lib(c, false) {
                Ok((n, fs)) => {
                    let of = |(name, f): &(String, Func)| 200 + name.len() + f.desc.as_ref().map_or(0, |d| d.len());
                    told += fs.0.iter().map(of).sum::<usize>();
                    libs.push((n, fs.0));
                }
                Err(m) => return Some((Reply::Err(m), 0)),
            }
        }
        if let Err(Reply::Err(e)) = refuse::kept(2 * told) {
            return oom(e);
        }
        // (the libraries that go first: every one with FLUSH, those of the same names with REPLACE)
        let restored: std::collections::HashSet<String> = libs.iter().map(|(n, _)| n.to_ascii_lowercase()).collect();
        let gone = |lib: &str| match policy {
            "flush" => true,
            "replace" => restored.contains(&lib.to_ascii_lowercase()),
            _ => false,
        };
        let mut seen = std::collections::HashSet::new();
        for (n, fs) in &libs {
            if policy == "append" && e.libs.contains_key(&n.to_ascii_lowercase()) {
                return Some((Reply::err(format!("ERR Library {n} already exists")), 0));
            }
            for (f, _) in fs {
                let k = f.to_ascii_lowercase();
                if !seen.insert(k.clone()) || e.funcs.get(&k).is_some_and(|x| !gone(&x.lib)) {
                    return Some((Reply::err(format!("ERR Function {f} already exists")), 0));
                }
            }
        }
        let mut changes: Vec<(String, Option<Arc<[u8]>>)> = Vec::new();
        if policy == "flush" {
            // (also those there is no memory to load)
            changes.extend(self.meta_of(LIB_PREFIX).into_iter().map(|(n, _)| (n, None)));
        }
        drop(g);
        for (c, (n, _)) in codes.iter().zip(libs) {
            changes.push((n, Some(c.as_slice().into())));
        }
        self.set_libs_if(Some(checked), changes, Reply::Ok, held)
    }

    /// Changes libraries: their records go to the journal and to the replicas like data. Answers `done`.
    fn set_libs(&self, changes: Vec<(String, Option<Arc<[u8]>>)>, done: Reply, held: Option<&mut Ctx>) -> (Reply, u64) {
        self.set_libs_if(None, changes, done, held).unwrap_or((Reply::Ok, 0))
    }

    /// [`Kv::set_libs`] while the libraries are those of the generation `checked`; None: they are not.
    fn set_libs_if(
        &self,
        checked: Option<u64>,
        changes: Vec<(String, Option<Arc<[u8]>>)>,
        done: Reply,
        held: Option<&mut Ctx>,
    ) -> Option<(Reply, u64)> {
        if changes.is_empty() {
            return Some((done, 0));
        }
        let _lk = held.is_none().then(|| self.db.lock_all());
        // (under the locks: it may have become a replica since)
        if let Some(e) = self.no_role() {
            return Some((e, 0));
        }
        let before = self.lua_gen.load(Ordering::Acquire);
        if checked.is_some_and(|g| g != before) {
            return None;
        }
        refuse::commit();
        let mut recs = Vec::new();
        let applied = changes.clone();
        for (name, code) in changes {
            let k = format!("{LIB_PREFIX}{}", name.to_ascii_lowercase());
            match code {
                Some(c) => {
                    recs.push(vec![b"RYNTAR.META".to_vec(), k.clone().into_bytes(), c.to_vec()]);
                    self.meta_local(&k, Some(c));
                }
                None => {
                    recs.push(vec![b"RYNTAR.UNMETA".to_vec(), k.clone().into_bytes()]);
                    self.meta_local(&k, None);
                }
            }
        }
        let seq = match held {
            Some(c) => {
                c.fx.journal.append(&mut recs);
                0
            }
            None => self.journal(&recs),
        };
        // (the interpreter takes the change itself when it had every earlier one: reloading every library for
        // each FUNCTION LOAD would be quadratic)
        let mut g = self.lua.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(e) = g.as_mut().filter(|e| e.gen == before) {
            // (accepted by now, and in the journal; what the trial left goes first)
            if refuse::left() < 64 << 20 {
                let _ = e.lua.gc_collect();
            }
            let mut fits = true;
            // (all that goes goes first: a function may move from one library to another)
            for (name, _) in &applied {
                if let Some(old) = e.libs.remove(&name.to_ascii_lowercase()) {
                    for f in old.funcs {
                        let _ = e.fn_tab.raw_set(f.as_str(), Value::Nil);
                        e.funcs.remove(&f);
                    }
                }
            }
            for (name, code) in applied {
                if let Some(c) = code {
                    match e.take_in(self, &c) {
                        Ok(()) => {}
                        Err(m) if no_room(&m) => fits = false,
                        Err(m) => crate::rdb_log(&format!("kv: library {name} not loaded: {m}")),
                    }
                }
            }
            e.gen = self.lua_gen.load(Ordering::Acquire);
            self.lua_counts.store(e.funcs.len(), Ordering::Relaxed);
            if !fits {
                // (they are loaded with the next call, if there is room then)
                *g = None;
            }
        }
        Some((done, seq))
    }
}

fn flag_list(f: u32) -> Vec<Reply> {
    FLAG_NAMES
        .iter()
        .filter(|(_, b)| f & b != 0)
        .map(|(n, _)| Reply::str(n))
        .collect()
}

impl Engine {
    /// Runs a compiled script or a function; its reply.
    fn exec(
        &mut self,
        run: &RefCell<Run>,
        f: &Function,
        keys: &[Bytes],
        args: &[Bytes],
        fcall: bool,
        sha: &str,
    ) -> Reply {
        *self.json.lock().unwrap_or_else(|p| p.into_inner()) = JSON;
        let lua = &self.lua;
        let mk = |xs: &[Bytes]| -> mlua::Result<Table> {
            let t = lua.create_table_with_capacity(xs.len(), 0)?;
            for (i, x) in xs.iter().enumerate() {
                t.raw_set(i + 1, lua.create_string(x)?)?;
            }
            Ok(t)
        };
        let (kt, at) = match (mk(keys), mk(args)) {
            (Ok(k), Ok(a)) => (k, a),
            _ => return Reply::err("ERR out of memory"),
        };
        let g = lua.globals();
        struct Clear;
        impl Drop for Clear {
            fn drop(&mut self) {
                CUR.with(|c| c.set(std::ptr::null()));
            }
        }
        CUR.with(|c| c.set(run as *const RefCell<Run> as *const ()));
        let _clear = Clear;
        let res = if fcall {
            self.run.call::<(bool, Value)>((f.clone(), kt, at))
        } else {
            let _ = g.raw_set("KEYS", kt);
            let _ = g.raw_set("ARGV", at);
            let res = self.run.call::<(bool, Value)>(f.clone());
            // (a function called later must not see them, nor the interpreter keep them)
            let _ = g.raw_set("KEYS", Value::Nil);
            let _ = g.raw_set("ARGV", Value::Nil);
            res
        };
        drop(_clear);
        if run.borrow().kv.script_state.load(Ordering::Relaxed) & KILLED != 0 || crate::time_is_up() {
            let _ = install_hook(lua, 10_000);
        }
        let v3 = run.borrow().resp3;
        match res {
            Ok((true, v)) => from_lua(&v, v3),
            Ok((false, e)) => script_error(&e, sha, fcall),
            Err(e) => {
                let t = err_text(&e);
                if t.contains("Script killed by user") {
                    Reply::err("ERR Script killed by user with SCRIPT KILL...")
                } else {
                    Reply::Err(format!("ERR {t}"))
                }
            }
        }
    }
}

/// The reply of a script that raised an error.
fn script_error(e: &Value, sha: &str, fcall: bool) -> Reply {
    let at = |line: Option<i64>| {
        let place = if fcall { "@user_function" } else { "@user_script" };
        let l = line.unwrap_or(0);
        format!(" script: {sha}, on {place}:{l}.")
    };
    match e {
        Value::Table(t) => {
            let msg = match t.raw_get::<Value>("err") {
                Ok(Value::String(x)) => said(&x.as_bytes()),
                _ => return Reply::err("ERR unknown error"),
            };
            let line = match t.raw_get::<Value>("line") {
                Ok(Value::Number(n)) => Some(n as i64),
                Ok(Value::Integer(n)) => Some(n),
                _ => None,
            };
            let msg = msg.trim_start_matches('-').to_string();
            match line {
                Some(_) => Reply::Err(format!("{msg}{}", at(line))),
                None => Reply::Err(msg),
            }
        }
        Value::String(x) => {
            let m = said(&x.as_bytes());
            if m.contains("Script killed by user") {
                return Reply::err("ERR Script killed by user with SCRIPT KILL...");
            }
            let line = m
                .split_once("user_script:")
                .or_else(|| m.split_once("user_function:"))
                .and_then(|(_, r)| r.split(':').next())
                .and_then(|n| n.parse().ok());
            Reply::Err(format!("ERR {m}{}", at(line)))
        }
        Value::Error(e) => Reply::Err(format!("ERR {}{}", err_text(e), at(None))),
        v => Reply::Err(format!("ERR {v:?}")),
    }
}

/// `redis.call` from a script: (true, the reply) or (false, the error, the line of the script).
fn rcall(lua: &Lua, run: &RefCell<Run>, args: Option<Vec<Bytes>>) -> mlua::Result<(bool, Value, Option<i64>)> {
    let line = || lua.inspect_stack(2, |d| d.current_line().map(|l| l as i64)).flatten();
    let fail = |m: &str| -> mlua::Result<(bool, Value, Option<i64>)> {
        Ok((false, Value::String(lua.create_string(m)?), line()))
    };
    go_on(lua)?;
    let Some(argv) = args else {
        return fail("ERR Lua redis lib command arguments must be strings or integers");
    };
    if argv.is_empty() {
        return fail("ERR Please specify at least one argument for this redis lib call");
    }
    let mut r = run.borrow_mut();
    let name = cmd::word(&argv[0]);
    let reply = match cmd::lookup(&argv[0]).filter(|sp| sp.flags & cmd::INTERNAL == 0) {
        Some(spec) => match check(&mut r, spec, &argv) {
            Some(e) => e,
            None if spec.write() && r.kv.script_state.fetch_or(WROTE, Ordering::Relaxed) & KILLED != 0 => {
                let _ = install_hook(lua, 1);
                return Err(lerr("ERR Script killed by user with SCRIPT KILL..."));
            }
            None => {
                let rr = &mut *r;
                rr.c.v3 = rr.resp3;
                rr.c.script = true;
                let argv = crate::dbs::map(rr.c.db, spec, argv);
                let from = rr.c.fx.journal.len();
                let t0 = std::time::Instant::now();
                let reply = crate::dbs::unmap(spec.name, apply(&mut rr.c, spec, &argv));
                spec.counts.ran(&reply, t0.elapsed());
                rr.c.owe(from);
                // (keys read by a script are tracked for its client)
                if spec.flags & cmd::WRITE == 0 && rr.kv.ctl.tracks() && !reply.is_err() {
                    rr.kv.ctl.read(rr.o.client, spec.keys(&argv).map(|i| &argv[i]));
                }
                if spec.write() && !rr.c.fx.journal.is_empty() {
                    rr.c.wrote = true;
                }
                reply
            }
        },
        None => match name.as_str() {
            "publish" if argv.len() == 3 && r.flags & NO_WRITES != 0 => {
                Reply::err("ERR Write commands are not allowed from read-only scripts.")
            }
            "publish" if argv.len() == 3 && r.o.read_only => {
                Reply::err("NOPERM User has no permissions to run the 'publish' command")
            }
            "publish" if argv.len() == 3 => r.kv.publish(&argv[1], &argv[2]).map_or_else(|e| e, Reply::Int),
            "ping" if argv.len() <= 2 => match argv.get(1) {
                Some(m) => Reply::Bulk(m.clone()),
                None => Reply::Simple("PONG".into()),
            },
            "echo" if argv.len() == 2 => Reply::Bulk(argv[1].clone()),
            "time" if argv.len() == 1 => {
                let us = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_micros())
                    .unwrap_or(0);
                Reply::Array(vec![
                    Reply::Bulk((us / 1_000_000).to_string().into_bytes()),
                    Reply::Bulk((us % 1_000_000).to_string().into_bytes()),
                ])
            }
            // (a script does not wait: the replicas that have the writes so far)
            "wait" if argv.len() == 3 => Reply::Int(0),
            "waitaof" if argv.len() == 4 => Reply::Array(vec![Reply::Int(0), Reply::Int(0)]),
            // (the database of the script only: the client keeps its own)
            "select" if argv.len() == 2 && argv[1] != b"0" && r.kv.cluster().is_some() => {
                Reply::err("ERR SELECT is not allowed in cluster mode")
            }
            "select" if argv.len() == 2 => match crate::dbs::index(&argv[1]) {
                Ok(n) => {
                    r.c.db = n;
                    if n != 0 {
                        crate::dbs::mark_used();
                    }
                    Reply::Ok
                }
                Err(e) => e,
            },
            "publish" | "ping" | "echo" | "time" | "wait" | "waitaof" | "select" => {
                Reply::err("ERR Wrong number of args calling Redis command from script")
            }
            "eval" | "evalsha" | "eval_ro" | "evalsha_ro" | "fcall" | "fcall_ro" | "multi" | "exec" | "watch"
            | "subscribe" | "psubscribe" | "script" | "function" | "client" | "save" | "shutdown" | "cluster"
            | "info" | "config" | "debug" | "monitor" | "sync" | "psync" | "replicaof" | "slaveof" => {
                Reply::err("ERR This Redis command is not allowed from script")
            }
            _ => Reply::err("ERR Unknown Redis command called from script"),
        },
    };
    let v3 = r.resp3;
    // (what the command wrote is no room for the script any more)
    r.kv.limit_lua(lua);
    drop(r);
    match reply {
        Reply::Err(m) => {
            let line = line();
            Ok((false, Value::String(lua.create_string(m)?), line))
        }
        x => Ok((true, to_lua(lua, x, v3)?, None)),
    }
}

/// Why a command cannot run in this script, if it cannot.
fn check(r: &mut Run, spec: &Spec, argv: &[Bytes]) -> Option<Reply> {
    if !arity_ok(spec, argv.len()) {
        return Some(Reply::err("ERR Wrong number of args calling Redis command from script"));
    }
    if let Some((v, moving)) = &r.slots {
        for i in spec.keys(argv) {
            let slot = crate::cluster::slot(&argv[i]);
            if !matches!(v.route(&[slot], spec.write(), true), crate::cluster::Route::Here) {
                return Some(Reply::err(
                    "ERR Script attempted to access a non local key in a cluster node",
                ));
            }
            if r.flags & DECLARED != 0 && r.flags & CROSS_SLOT == 0 && *r.slot.get_or_insert(slot) != slot {
                return Some(Reply::err(
                    "ERR Script attempted to access keys that do not hash to the same slot",
                ));
            }
            if spec.write() && moving.iter().any(|m| m.has(slot)) {
                return Some(Reply::err("TRYAGAIN the slot is moving to another shard, try again"));
            }
        }
    }
    // (from its first write on the state of the server does not stop it, which would leave half of what it does)
    let wrote = r.c.wrote;
    if spec.write() {
        if let Some(e) = (!wrote).then(|| r.kv.no_writes()).flatten() {
            return Some(e);
        }
        if r.flags & NO_WRITES != 0 {
            return Some(Reply::err("ERR Write commands are not allowed from read-only scripts."));
        }
        if r.o.read_only {
            return Some(Reply::err(format!(
                "NOPERM User has no permissions to run the '{}' command",
                spec.name
            )));
        }
        if !wrote && r.kv.repl.replica.load(Ordering::Relaxed) {
            return Some(Reply::err("READONLY You can't write against a read only replica."));
        }
    }
    if spec.flags & cmd::DENYOOM != 0 && !wrote {
        if !r.o.loading && !r.o.over_limit && r.kv.crowded.load(Ordering::Relaxed) {
            return Some(crate::behind());
        }
        // (what there is no memory for at all is refused by the command itself, see `refuse`)
        if r.flags & ALLOW_OOM == 0 && r.full {
            return Some(oom());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Nothing is refused while the interpreter runs, so a text gets out of it only cut ([`said`]) or counted ([`taken`]).
    #[test]
    fn texts_of_scripts_have_one_way_out() {
        let code = include_str!("script.rs").split("#[cfg(test)]").next().unwrap();
        assert_eq!(code.matches(concat!("to_string", "_lossy()")).count(), 1);
    }

    /// What `SCRIPT LOAD` promised to keep is not pushed out by any number of other scripts of `EVAL`.
    #[test]
    fn loaded_scripts_stay_longer_than_others() {
        let mut e = Engine::new().unwrap();
        let loaded = e.compile(b"return 'kept'", true).unwrap();
        let first = e.compile(b"return 0", false).unwrap();
        let mut last = String::new();
        for i in 1..3 * MOST_SCRIPTS {
            last = e.compile(format!("return {i}").as_bytes(), false).unwrap();
            assert!(e.scripts.len() <= MOST_SCRIPTS);
        }
        assert!(e.cached(&loaded).is_some() && e.cached(&last).is_some() && e.cached(&first).is_none());
        assert_eq!(e.script_bytes, e.scripts.values().map(|s| s.bytes).sum::<usize>());
        // (but there is an end to these, too)
        for i in 0..2 * MOST_SCRIPTS {
            e.compile(format!("return -{i}").as_bytes(), true).unwrap();
        }
        assert!(e.scripts.len() <= MOST_SCRIPTS && e.cached(&loaded).is_none());
    }

    /// An accepted library is loaded for all, whatever is left of the time of the call that comes first.
    #[test]
    fn an_accepted_library_has_its_own_time() {
        let e = Engine::new().unwrap();
        let code = b"#!lua name=l\nfor i = 1, 1e6 do end redis.register_function('f', function() end)";
        let past = std::time::Instant::now();
        let load = |accepted| crate::until(past, || e.load_lib(code, accepted)).map(|l| l.0);
        assert!(load(false).is_err());
        assert_eq!(load(true).unwrap(), "l");
    }

    #[test]
    fn numbers_are_written_as_by_printf() {
        for (x, digits, want) in [
            (0.123456, 3, "0.123"),
            (1e20, 3, "1e+20"),
            (12345.0, 3, "1.23e+04"),
            (100.0, 3, "100"),
            (1000.0, 3, "1e+03"),
            (0.0001, 2, "0.0001"),
            (0.00001, 2, "1e-05"),
            (9.99, 2, "10"),
            (0.0, 5, "0"),
            (-1.5, 1, "-2"),
        ] {
            assert_eq!(general(x, digits), want);
        }
    }

    #[test]
    fn sha1_matches_known_values() {
        assert_eq!(sha1_hex(b""), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
        // (the padding fits into the last piece, or needs one more)
        let long: Vec<u8> = (0..200).collect();
        for (n, want) in [
            (55, "8ae2d46729cfe68ff927af5eec9c7d1b66d65ac2"),
            (56, "636e2ec698dac903498e648bd2f3af641d3c88cb"),
            (63, "6d942da0c4392b123528f2905c713a3ce28364bd"),
            (64, "c6138d514ffa2135bfce0ed0b8fac65669917ec7"),
            (119, "41c89d06001bab4ab78736b44efe7ce18ce6ae08"),
            (120, "d3dbd653bd8597b7475321b60a36891278e6a04a"),
            (200, "54d11e99127d159799dbce10f51a75e697780478"),
        ] {
            assert_eq!(sha1_hex(&long[..n]), want, "{n}");
        }
        assert_eq!(sha1_hex(b"return 1"), "e0e1f9fabfc9d4800c877a703b823ac0578ff8db");
    }

    #[test]
    fn bit_operations_wrap_like_lua_bitop() {
        assert_eq!(tobit(4_294_967_295.0), -1);
        assert_eq!(tobit(2_147_483_648.0), i32::MIN);
    }
}
