//! `POST /_cluster/reroute`: copies of shards are moved, given up and placed as a request says. A command changes the
//! routing as the leader of the masters does; what follows from it (a copy that is made, one that goes when another has
//! started) is done by [`crate::cluster::allocate`], as for every other copy.
//!
//! What was asked for is kept beside the routing ([`NOTES`]): the copy that goes when a move has ended, and the copies
//! that the balancer leaves where they were put.

use crate::btree::BTreeMap;

use serde_json::{json, Map, Value as J};

use crate::api::{ok, Server};
use crate::cluster::{CState, Routing};
use crate::error::{line_col, EsError, EsResult};
use crate::http::{Request, Response};
use crate::layout::Member;
use rdb_common::sync::Arc;

/// The section of the cluster state with what was asked for, a document for a shard (`{uuid}/{shard}`).
pub(crate) const NOTES: &str = "reroutes";

/// The commands that a request may have: as many as a balancer from outside sends at once, and more.
const MOST: usize = 10_000;

// ---------------------------------------------------------------- what the state keeps

/// What was asked for a shard, as far as it still holds.
#[derive(Default)]
pub(crate) struct Placed {
    /// The moves under way: the copy of the first node goes once that of the second has started.
    pub moves: Vec<(String, String)>,
    /// The nodes whose copies stay where they are.
    pub stay: Vec<String>,
}

impl Placed {
    /// Of the shard with this routing. Each part says which allocation it is about: a copy that was made anew since is
    /// another one. `data`: the nodes that may have copies; one that came since takes its share of all of them.
    pub(crate) fn of<'a>(
        s: &CState,
        uuid: &str,
        shard: usize,
        r: &Routing,
        data: impl Iterator<Item = &'a String>,
    ) -> Placed {
        let mut out = Placed::default();
        let Some(note) = s.meta.get(NOTES).and_then(|m| m.get(&key(uuid, shard))) else {
            return out;
        };
        let nodes = note["nodes"].as_array().map_or(&[][..], |l| &l[..]);
        let same = data.into_iter().all(|id| nodes.iter().any(|n| n == id.as_str()));
        for c in note["copies"].as_array().into_iter().flatten() {
            let Some(node) = there(r, c, "node", "alloc") else {
                continue;
            };
            if let Some(from) = there(r, c, "from", "from_alloc") {
                out.moves.push((from.clone(), node.clone()));
            }
            if same {
                out.stay.push(node);
            }
        }
        out
    }

    pub(crate) fn stays(&self, node: &str) -> bool {
        self.stay.iter().any(|n| n == node)
    }
}

fn key(uuid: &str, shard: usize) -> String {
    format!("{uuid}/{shard}")
}

/// The node that `c` names, if it has that very copy.
fn there(r: &Routing, c: &J, node: &str, alloc: &str) -> Option<String> {
    let node = c[node].as_str()?;
    let has = r.copies().iter().any(|n| n == node);
    (has && r.alloc.get(node).copied() == c[alloc].as_u64()).then(|| node.to_string())
}

/// The command `reroute` of the state: every shard is as it was seen, or nothing is done. What was asked for copies that
/// are gone goes as well.
pub(crate) fn apply(s: &mut CState, c: &J) -> J {
    let list = || c["shards"].as_array().into_iter().flatten();
    let routing = |v: &J| serde_json::from_value::<Routing>(v.clone()).ok();
    let now = |s: &CState, c: &J| {
        let im = s.indices.get(c["name"].as_str()?)?;
        let r = im.routing.get(c["shard"].as_u64()? as usize)?;
        (c["uuid"] == im.uuid.as_str()).then(|| r.clone())
    };
    let mut new = Vec::new();
    for c in list() {
        match (now(s, c), routing(&c["expect"]), routing(&c["routing"])) {
            (Some(is), Some(was), Some(to)) if is == was && to.term >= is.term => new.push((c, to)),
            _ => return J::Bool(false),
        }
    }
    for (c, to) in new {
        let (name, shard) = (c["name"].as_str().unwrap_or(""), c["shard"].as_u64().unwrap_or(0));
        if let Some(im) = s.indices.get_mut(name) {
            Arc::make_mut(im).routing[shard as usize] = to;
        }
    }
    let mut notes = s.meta.remove(NOTES).unwrap_or_default();
    for (k, v) in c["notes"].as_object().into_iter().flatten() {
        notes.insert(k.clone(), Arc::new(v.clone()));
    }
    let shards: std::collections::HashMap<&str, &Vec<Routing>> =
        s.indices.values().map(|im| (im.uuid.as_str(), &im.routing)).collect();
    notes.retain(|k, note| {
        let r = k
            .split_once('/')
            .and_then(|(uuid, sh)| shards.get(uuid)?.get(sh.parse::<usize>().ok()?));
        let of = note["copies"].as_array();
        r.is_some_and(|r| of.into_iter().flatten().any(|c| there(r, c, "node", "alloc").is_some()))
    });
    if !notes.is_empty() {
        s.meta.insert(NOTES.into(), notes);
    }
    J::Bool(true)
}

// ---------------------------------------------------------------- the commands

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Move,
    Cancel,
    Replica,
    Stale,
    Empty,
}

impl Kind {
    const ALL: [Kind; 5] = [Kind::Move, Kind::Cancel, Kind::Replica, Kind::Stale, Kind::Empty];

    fn name(self) -> &'static str {
        match self {
            Kind::Move => "move",
            Kind::Cancel => "cancel",
            Kind::Replica => "allocate_replica",
            Kind::Stale => "allocate_stale_primary",
            Kind::Empty => "allocate_empty_primary",
        }
    }
}

struct Command {
    kind: Kind,
    index: String,
    shard: i32,
    /// where from, for a move
    node: String,
    to: String,
    /// `allow_primary`, `accept_data_loss`
    allowed: bool,
}

impl Command {
    fn parameters(&self) -> J {
        let mut o = json!({"index": self.index, "shard": self.shard});
        match self.kind {
            Kind::Move => {
                o["from_node"] = self.node.as_str().into();
                o["to_node"] = self.to.as_str().into();
            }
            _ => o["node"] = self.node.as_str().into(),
        }
        match self.kind {
            Kind::Cancel => o["allow_primary"] = self.allowed.into(),
            Kind::Stale | Kind::Empty => o["accept_data_loss"] = self.allowed.into(),
            _ => {}
        }
        o
    }
}

/// What is next in a JSON text. The text was read before: it is whole, and no deeper than one may be.
enum Token {
    Key(String),
    Text(String),
    Number(f64),
    Bool(bool),
    Null,
    /// `{`, `}`, `[`, `]`
    Mark(u8),
    End,
}

impl Token {
    fn name(&self) -> &'static str {
        match self {
            Token::Key(_) => "FIELD_NAME",
            Token::Text(_) => "VALUE_STRING",
            Token::Number(_) => "VALUE_NUMBER",
            Token::Bool(true) => "VALUE_TRUE",
            Token::Bool(false) => "VALUE_FALSE",
            Token::Null => "VALUE_NULL",
            Token::Mark(b'{') => "START_OBJECT",
            Token::Mark(b'}') => "END_OBJECT",
            Token::Mark(b'[') => "START_ARRAY",
            Token::Mark(_) => "END_ARRAY",
            Token::End => "null",
        }
    }
}

/// A walk over the tokens of a body, as Elasticsearch reads one: its errors say at which of them it was.
struct Tokens<'a> {
    body: &'a [u8],
    /// where the next one is looked for
    next: usize,
    /// where the last one began
    at: usize,
    now: Token,
}

impl Tokens<'_> {
    fn new(body: &[u8]) -> Tokens<'_> {
        let mut t = Tokens {
            body,
            next: 0,
            at: 0,
            now: Token::End,
        };
        t.step();
        t
    }

    fn step(&mut self) {
        let gap = |b: &&u8| b.is_ascii_whitespace() || matches!(**b, b',' | b':');
        self.at = self.next + self.body[self.next..].iter().take_while(gap).count();
        let rest = &self.body[self.at..];
        let (now, len) = match rest.first() {
            None => (Token::End, 0),
            Some(b @ (b'{' | b'}' | b'[' | b']')) => (Token::Mark(*b), 1),
            Some(b'"') => {
                let mut n = 1;
                while rest.get(n).is_some_and(|b| *b != b'"') {
                    n += 1 + usize::from(rest[n] == b'\\');
                }
                let n = (n + 1).min(rest.len());
                let text = crate::jsonin::from_slice(&rest[..n]).unwrap_or_default();
                let after = rest[n..].iter().find(|b| !b.is_ascii_whitespace());
                match after == Some(&b':') {
                    true => (Token::Key(text), n),
                    false => (Token::Text(text), n),
                }
            }
            Some(_) => {
                let n = rest.iter().take_while(|b| !gap(b) && !b"{}[]\"".contains(b)).count();
                let now = match &rest[..n] {
                    b"true" => Token::Bool(true),
                    b"false" => Token::Bool(false),
                    b"null" => Token::Null,
                    number => Token::Number(
                        std::str::from_utf8(number)
                            .ok()
                            .and_then(|t| t.parse().ok())
                            .unwrap_or(0.0),
                    ),
                };
                (now, n)
            }
        };
        self.next = self.at + len;
        self.now = now;
    }

    fn is(&self, mark: u8) -> bool {
        matches!(self.now, Token::Mark(m) if m == mark)
    }

    fn place(&self, at: usize) -> String {
        let (line, col) = line_col(self.body, at);
        format!("[{line}:{col}]")
    }

    /// An error of the object `what` at the token that is read.
    fn wrong(&self, what: &str, why: String) -> EsError {
        EsError::x_content(format!("{} [{what}] {why}", self.place(self.at)))
    }

    /// `e`, which the value of `field` gave.
    fn failed(&self, what: &str, field: &str, e: EsError) -> EsError {
        // (its own exceptions are told as the root of it, those of Java are not)
        let own = e.typ.ends_with("parse_exception") || e.typ == "named_object_not_found_exception";
        let why = format!("{} [{what}] failed to parse field [{field}]", self.place(self.at));
        let mut out = EsError::because(400, "x_content_parse_exception", why, e);
        match own {
            true => out.wrap = true,
            false => out.inner = None,
        }
        out
    }

    /// Past the value that is read, whatever it is.
    fn text(&self) -> String {
        match &self.now {
            Token::Text(t) | Token::Key(t) => t.clone(),
            _ => String::from_utf8_lossy(&self.body[self.at..self.next]).into_owned(),
        }
    }

    /// The value as a whole number of Java.
    fn int(&self) -> EsResult<i32> {
        let wrong = |why: String| Err(EsError::new(400, "number_format_exception", why));
        let n = match &self.now {
            Token::Number(n) => *n,
            Token::Text(t) => match t.trim().parse::<f64>() {
                Ok(n) => n,
                Err(_) if t.trim().is_empty() => return wrong("empty String".into()),
                Err(_) => return wrong(format!("For input string: \"{t}\"")),
            },
            other => {
                let why = format!(
                    "Current token ({}) not numeric, can not use numeric value accessors",
                    other.name()
                );
                return Err(EsError::x_content(format!("{} {why}", self.place(self.next))));
            }
        };
        if n.trunc() < f64::from(i32::MIN) || n.trunc() > f64::from(i32::MAX) || n.is_nan() {
            let why = format!(
                "Numeric value ({}) out of range of int (-2147483648 - 2147483647)",
                self.text()
            );
            return Err(EsError::x_content(format!("{} {why}", self.place(self.next))));
        }
        Ok(n as i32)
    }

    fn bool(&self) -> EsResult<bool> {
        match &self.now {
            Token::Bool(b) => Ok(*b),
            Token::Text(t) if t.is_empty() => Ok(false),
            Token::Text(t) => crate::snapshot::boolean(t),
            other => {
                let why = format!("Current token ({}) not of boolean type", other.name());
                Err(EsError::x_content(format!("{} {why}", self.place(self.next))))
            }
        }
    }
}

fn parse_error(why: String) -> EsError {
    EsError::new(400, "parse_exception", why)
}

/// The commands of the body, and its `dry_run`.
fn read(body: &[u8]) -> EsResult<(Vec<Command>, bool)> {
    const WHAT: &str = "cluster_reroute";
    let (mut out, mut dry) = (Vec::new(), false);
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok((out, dry));
    }
    // (that it is JSON)
    crate::memgov::stoppable(|| crate::jsonin::from_slice::<serde::de::IgnoredAny>(body))
        .map_err(|e| EsError::x_content(format!("[{}:{}] {e}", e.line(), e.column())))?;
    let mut t = Tokens::new(body);
    if !t.is(b'{') {
        return Err(t.wrong(WHAT, format!("Expected START_OBJECT but was: {}", t.now.name())));
    }
    loop {
        t.step();
        let Token::Key(field) = &t.now else { break };
        let (field, at) = (field.clone(), t.at);
        t.step();
        let refused = |t: &Tokens| {
            let why = format!("{field} doesn't support values of type: {}", t.now.name());
            Err(t.wrong(WHAT, why))
        };
        match field.as_str() {
            "commands" if t.is(b'[') || t.is(b'{') => {
                out = commands(&mut t).map_err(|e| t.failed(WHAT, "commands", e))?;
            }
            "dry_run" if matches!(t.now, Token::Bool(_) | Token::Text(_)) => {
                dry = t.bool().map_err(|e| t.failed(WHAT, "dry_run", e))?;
            }
            "commands" | "dry_run" => return refused(&t),
            _ => {
                let why = format!("{} [{WHAT}] unknown field [{field}]", t.place(at));
                return Err(EsError::x_content(why));
            }
        }
    }
    Ok((out, dry))
}

fn commands(t: &mut Tokens) -> EsResult<Vec<Command>> {
    if !t.is(b'[') {
        let why = format!(
            "expected either field name [commands], or start array, got [{}] instead",
            t.now.name()
        );
        return Err(parse_error(why));
    }
    let mut out = Vec::new();
    loop {
        t.step();
        if t.is(b']') {
            return Ok(out);
        }
        if !t.is(b'{') {
            let why = format!("allocation command is malformed, got [{}] instead", t.now.name());
            return Err(parse_error(why));
        }
        t.step();
        let name = match &t.now {
            Token::Key(k) => Some(k.clone()),
            _ => None,
        };
        // (without a name, what is after the object is not looked at any more)
        if name.is_some() {
            t.step();
        } else {
            t.at = t.next;
        }
        let kind = Kind::ALL.into_iter().find(|k| name.as_deref() == Some(k.name()));
        let Some(kind) = kind else {
            let name = name.as_deref().unwrap_or("null");
            return Err(EsError::new(
                400,
                "named_object_not_found_exception",
                format!("{} unknown field [{name}]", t.place(t.at)),
            ));
        };
        if out.len() >= MOST {
            return Err(EsError::illegal(format!("a request has at most [{MOST}] commands")));
        }
        out.push(match kind {
            Kind::Move | Kind::Cancel => moving(t, kind)?,
            _ => allocating(t, kind)?,
        });
        t.step();
        if !t.is(b'}') {
            return Err(parse_error(
                "allocation command is malformed, done parsing a command, but didn't get END_OBJECT, got [START_OBJECT] instead".into()
            ));
        }
    }
}

/// The fields of `move` and `cancel`.
fn moving(t: &mut Tokens, kind: Kind) -> EsResult<Command> {
    let name = kind.name();
    let mut of: [Option<String>; 3] = [None, None, None];
    let (mut shard, mut allowed) = (-1, false);
    let mut field = String::new();
    loop {
        t.step();
        match &t.now {
            Token::Mark(b'}') => break,
            Token::Key(k) => field = k.clone(),
            Token::Text(_) | Token::Number(_) | Token::Bool(_) => match (kind, field.as_str()) {
                (_, "index") => of[0] = Some(t.text()),
                (_, "shard") => shard = t.int()?,
                (Kind::Move, "from_node") | (Kind::Cancel, "node") => of[1] = Some(t.text()),
                (Kind::Move, "to_node") => of[2] = Some(t.text()),
                (Kind::Cancel, "allow_primary") => allowed = t.bool()?,
                _ => {
                    return Err(parse_error(format!(
                        "[{name}] command does not support field [{field}]"
                    )))
                }
            },
            other => {
                return Err(parse_error(format!(
                    "[{name}] command does not support complex json tokens [{}]",
                    other.name()
                )))
            }
        }
    }
    let missing = |what: &str| parse_error(format!("[{name}] command missing the {what} parameter"));
    let [index, node, to] = of;
    let index = index.ok_or_else(|| missing("index"))?;
    if shard < 0 {
        return Err(missing("shard"));
    }
    let first = if kind == Kind::Move { "from_node" } else { "node" };
    let node = node.ok_or_else(|| missing(first))?;
    let to = match kind {
        Kind::Move => to.ok_or_else(|| missing("to_node"))?,
        _ => String::new(),
    };
    Ok(Command {
        kind,
        index,
        shard,
        node,
        to,
        allowed,
    })
}

/// The fields of the commands that place a copy no node has.
fn allocating(t: &mut Tokens, kind: Kind) -> EsResult<Command> {
    let what = kind.name();
    if !t.is(b'{') {
        t.step();
    }
    if !t.is(b'{') {
        return Err(t.wrong(what, format!("Expected START_OBJECT but was: {}", t.now.name())));
    }
    let (mut index, mut node, mut shard, mut allowed) = (None, None, -1, false);
    loop {
        t.step();
        let Token::Key(field) = &t.now else { break };
        let (field, at) = (field.clone(), t.at);
        t.step();
        let of_type = match (&t.now, field.as_str()) {
            (Token::Text(_), "index" | "node") => true,
            (Token::Text(_) | Token::Number(_), "shard") => true,
            (Token::Text(_) | Token::Bool(_), "accept_data_loss") => true,
            (_, "index" | "node" | "shard" | "accept_data_loss") => false,
            _ => true,
        };
        let failed = |t: &Tokens, e: EsError| t.failed(what, &field, e);
        match field.as_str() {
            "accept_data_loss" if kind == Kind::Replica => {
                let why = format!("{} [{what}] unknown field [{field}]", t.place(at));
                return Err(EsError::x_content(why));
            }
            _ if !of_type => {
                let why = format!("{field} doesn't support values of type: {}", t.now.name());
                return Err(t.wrong(what, why));
            }
            "index" => index = Some(t.text()),
            "node" => node = Some(t.text()),
            "shard" => shard = t.int().map_err(|e| failed(t, e))?,
            "accept_data_loss" => allowed = t.bool().map_err(|e| failed(t, e))?,
            _ => {
                let why = format!("{} [{what}] unknown field [{field}]", t.place(at));
                return Err(EsError::x_content(why));
            }
        }
    }
    let index = index.ok_or_else(|| EsError::illegal("Argument [index] must be defined"))?;
    if shard < 0 {
        return Err(EsError::illegal("Argument [shard] must be defined and non-negative"));
    }
    let node = node.ok_or_else(|| EsError::illegal("Argument [node] must be defined"))?;
    Ok(Command {
        kind,
        index,
        shard,
        node,
        to: String::new(),
        allowed,
    })
}

// ---------------------------------------------------------------- doing them

/// A shard that a command is about, as the commands before have left it.
struct Shard {
    name: String,
    uuid: String,
    replicas: usize,
    closed: bool,
    was: Routing,
    now: Routing,
    /// the copies that were put where they are, as the state keeps them
    notes: Vec<J>,
}

impl Shard {
    fn moves(&self) -> impl Iterator<Item = (String, String)> + '_ {
        let both = |c: &J| {
            Some((
                there(&self.now, c, "from", "from_alloc")?,
                there(&self.now, c, "node", "alloc")?,
            ))
        };
        self.notes.iter().filter_map(both)
    }

    /// The state of the copy a node has, by the name Elasticsearch gives it.
    fn state(&self, node: &str) -> &'static str {
        match self.now.is_started(node) {
            true if self.moves().any(|m| m.0 == node) => "RELOCATING",
            true => "STARTED",
            false => "INITIALIZING",
        }
    }
}

struct Plan<'a> {
    srv: &'a Server,
    nodes: Vec<Member>,
    state: Option<Arc<CState>>,
    /// by index and shard
    shards: BTreeMap<(String, usize), Shard>,
    allocs: u64,
}

type Decisions = Vec<(String, bool, String)>;

/// A command that was not done: what it says as an error, and as an explanation if there is one.
struct No {
    error: Box<EsError>,
    told: Option<Decisions>,
}

impl No {
    fn by(decider: &str, error: EsError, why: String) -> No {
        let told = Some(vec![(decider.to_string(), false, why)]);
        let error = Box::new(error);
        No { error, told }
    }
}

/// An error that is never explained.
fn hard(error: EsError) -> No {
    No {
        error: Box::new(error),
        told: None,
    }
}

impl Plan<'_> {
    fn node(&self, expr: &str) -> EsResult<Member> {
        let found = match expr {
            "" => Vec::new(),
            _ => crate::layout::pick(self.srv, &self.nodes, Some(expr)),
        };
        match found[..] {
            [one] => Ok(one.clone()),
            [] => Err(EsError::illegal(format!(
                "failed to resolve [{expr}], no matching nodes"
            ))),
            _ => {
                let ids: Vec<&str> = found.iter().map(|n| n.id.as_str()).collect();
                Err(EsError::illegal(format!(
                    "resolved [{expr}] into [{}] nodes, where expected to be resolved to a single node: {}",
                    ids.len(),
                    ids.join(", ")
                )))
            }
        }
    }

    /// The shard, or whether it is the index that is not there.
    fn shard(&mut self, c: &Command) -> Result<&mut Shard, bool> {
        let (at, n) = ((c.index.clone(), c.shard as usize), c.shard as usize);
        if !self.shards.contains_key(&at) {
            let found = match &self.state {
                Some(s) => {
                    let im = s.indices.get(&c.index).ok_or(true)?;
                    let was = im.routing.get(n).ok_or(false)?.clone();
                    let note = s.meta.get(NOTES).and_then(|m| m.get(&key(&im.uuid, n)));
                    let notes = note.and_then(|n| n["copies"].as_array());
                    let there = |c: &&J| there(&was, c, "node", "alloc").is_some();
                    Shard {
                        name: c.index.clone(),
                        uuid: im.uuid.clone(),
                        replicas: im.replicas as usize,
                        closed: crate::cluster::is_closed(im),
                        notes: notes.into_iter().flatten().filter(there).cloned().collect(),
                        now: was.clone(),
                        was,
                    }
                }
                None => {
                    let i = self.srv.cat().indices.get(&c.index).cloned().ok_or(true)?;
                    if n >= i.shard_count() as usize {
                        return Err(false);
                    }
                    let node = crate::obs::node_id().to_string();
                    let here = i.broken().is_none().then_some(node);
                    let was = Routing {
                        started: here.iter().cloned().collect(),
                        primary: here,
                        ..Default::default()
                    };
                    Shard {
                        name: i.name.clone(),
                        uuid: i.uuid.clone(),
                        replicas: crate::admin::replicas(&i) as usize,
                        closed: false,
                        notes: vec![],
                        now: was.clone(),
                        was,
                    }
                }
            };
            self.shards.insert(at.clone(), found);
        }
        self.shards.get_mut(&at).ok_or(false)
    }

    fn describe(&self, n: &Member) -> String {
        n.sentence(&self.srv.conf.version)
    }

    /// Whether a copy of the shard may come to a node, by each of the rules [`crate::cluster::allocate`] has.
    fn decide(&self, sh: &Shard, n: usize, to: &Member, primary: bool) -> Decisions {
        let mut out = Vec::new();
        let mut say = |who: &str, yes: bool, why: String| out.push((who.to_string(), yes, why));
        let active = match primary {
            true => "shard is primary and can be allocated",
            false => "primary shard for this replica is already active",
        };
        say("replica_after_primary_active", true, active.into());
        say(
            "enable",
            true,
            "explicitly ignoring any disabling of allocation due to manual allocation commands via the reroute API"
                .into(),
        );
        // (a node of an older version would open a closed index)
        let knows = !sh.closed || crate::cluster::closes(self.state.as_deref(), &to.id);
        say(
            "node_version",
            knows,
            match knows {
                true => "the node has a version that can have the shard".into(),
                false => "the node is of an older version that cannot have a shard of a closed index".into(),
            },
        );
        let any = self.nodes.iter().any(|n| n.draining);
        say(
            "node_shutdown",
            !to.draining,
            match (to.draining, any) {
                (true, _) => format!("node [{}] is preparing to be removed from the cluster", to.id),
                (_, true) => format!("node [{}] is not preparing for removal from the cluster", to.id),
                _ => "no nodes are shutting down".into(),
            },
        );
        let holds = sh.now.copies().contains(&to.id);
        let why = match holds {
            true => {
                let is_primary = sh.now.primary.as_deref() == Some(to.id.as_str());
                let same = if is_primary == primary {
                    "this shard"
                } else {
                    "a copy of this shard"
                };
                format!(
                    "{same} is already allocated to this node [[{}][{n}], node[{}], [{}], s[{}], a[id={}-{}], failed_attempts[0]]",
                    sh.name,
                    to.id,
                    if is_primary { "P" } else { "R" },
                    sh.state(&to.id),
                    sh.uuid,
                    sh.now.alloc.get(&to.id).copied().unwrap_or(n as u64),
                )
            }
            false => "this node does not hold a copy of this shard".into(),
        };
        say("same_shard", !holds, why);
        out
    }

    /// Puts a new copy on the node. It stays there, and `from` goes once it has started.
    fn put(&mut self, at: &(String, usize), to: &str, from: Option<&str>) {
        self.allocs += 1;
        let new = self.allocs;
        let Some(sh) = self.shards.get_mut(at) else { return };
        sh.now.alloc.insert(to.into(), new);
        sh.now.replicas.push(to.into());
        let mut note = json!({"node": to, "alloc": new});
        if let Some(from) = from {
            note["from"] = from.into();
            note["from_alloc"] = sh.now.alloc.get(from).copied().into();
        }
        sh.notes.push(note);
    }

    fn run(&mut self, c: &Command) -> Result<Decisions, No> {
        let what = c.kind.name();
        let id = format!("[{}][{}]", c.index, c.shard);
        let at = (c.index.clone(), c.shard as usize);
        match c.kind {
            Kind::Move => {
                let no = |error: String, why: String| {
                    let error = EsError::illegal(format!("[move_allocation] can't move {id}, {error}"));
                    No::by("move_allocation_command", error, why)
                };
                let from = self.node(&c.node).map_err(hard)?;
                let to = self.node(&c.to).map_err(hard)?;
                let (f, t) = (self.describe(&from), self.describe(&to));
                for (n, role) in [(&from, "source"), (&to, "target")] {
                    if !n.data {
                        let d = self.describe(n);
                        let why = format!("can't move {id} from {f} to {t}: {role} [{d}] is not a data node.");
                        let error = EsError::illegal(format!("[move_allocation] {why}"));
                        return Err(No::by("move_allocation_command", error, why));
                    }
                }
                let missing = || {
                    no(
                        format!("failed to find it on node {f}"),
                        format!("shard {id} not found"),
                    )
                };
                let sh = self.shard(c).map_err(|_| missing())?;
                if !sh.now.copies().contains(&from.id) {
                    return Err(missing());
                }
                let state = sh.state(&from.id);
                if state != "STARTED" {
                    return Err(no(
                        format!("shard is not started (state = {state}]"),
                        format!("shard {id} has not been started"),
                    ));
                }
                let primary = sh.now.primary.as_deref() == Some(from.id.as_str());
                let all = self.decide(&self.shards[&at], at.1, &to, primary);
                if all.iter().any(|d| !d.1) {
                    let why = format!("from {f}, to {t}, since its not allowed, reason: {}", listed(&all));
                    let error = no(why, String::new()).error;
                    return Err(No { error, told: Some(all) });
                }
                self.put(&at, &to.id, Some(&from.id));
                Ok(all)
            }
            Kind::Cancel => {
                let node = self.node(&c.node).map_err(hard)?;
                let on = self.describe(&node);
                let no = |why: String| {
                    let error = EsError::illegal(format!("[cancel_allocation] {why}"));
                    No::by("cancel_allocation_command", error, why)
                };
                let missing = || no(format!("can't cancel {id}, failed to find it on node {on}"));
                let sh = self.shard(c).map_err(|index| match index {
                    true => hard(no_index(&c.index)),
                    false => missing(),
                })?;
                if !sh.now.copies().contains(&node.id) {
                    return Err(missing());
                }
                if sh.now.primary.as_deref() == Some(node.id.as_str()) {
                    if !c.allowed {
                        let state = sh.state(&node.id).to_lowercase();
                        return Err(no(format!(
                            "can't cancel {id} on node {on}, shard is primary and {state}"
                        )));
                    }
                    // (it would be made anew from what the store has of it: the last writes may not be there yet)
                    if !sh.now.replicas.iter().any(|r| sh.now.is_started(r)) {
                        return Err(no(format!(
                            "can't cancel {id} on node {on}, shard is primary and no other copy has started that could take its place"
                        )));
                    }
                }
                crate::cluster::remove_copy(&mut sh.now, &node.id);
                let yes = format!("shard {id} on node {on} can be cancelled");
                Ok(vec![("cancel_allocation_command".into(), true, yes)])
            }
            Kind::Replica | Kind::Stale | Kind::Empty => {
                let by = |error: EsError, why: String| No::by(&format!("{what} (allocation command)"), error, why);
                let no = |why: String| by(EsError::illegal(format!("[{what}] {why}")), why);
                if c.kind == Kind::Stale && self.shard(c).is_err_and(|index| index) {
                    // (looked for before the commands are done: not one of them is explained)
                    let mut e = no_index(&c.index);
                    e.extra.insert(0, ("resource.type".into(), "index_or_alias".into()));
                    e.extra.insert(1, ("resource.id".into(), c.index.as_str().into()));
                    return Err(hard(e));
                }
                let node = self.node(&c.node).map_err(|e| {
                    let why = e.reason.clone();
                    by(e, why)
                })?;
                if !node.data {
                    let why = format!(
                        "allocation of {id} on node {} is not allowed, it is not a data node",
                        self.describe(&node)
                    );
                    return Err(no(why));
                }
                let uuid = match &self.state {
                    Some(s) => s.indices.get(&c.index).map(|im| im.uuid.clone()),
                    None => self.srv.cat().indices.get(&c.index).map(|i| i.uuid.clone()),
                };
                let sh = self.shard(c).map_err(|index| match index {
                    true => by(no_index(&c.index), format!("no such index [{}]", c.index)),
                    false => {
                        let mut e = EsError::new(404, "shard_not_found_exception", "no such shard");
                        e.extra.push(("index_uuid".into(), uuid.into()));
                        e.extra.push(("shard".into(), c.shard.to_string().into()));
                        e.extra.push(("index".into(), c.index.as_str().into()));
                        by(e, "no such shard".into())
                    }
                })?;
                if c.kind != Kind::Replica {
                    return Err(no(match sh.now.primary {
                        Some(_) => format!("primary {id} is already assigned"),
                        // (every node reads the store, where what was published is: nobody has to say who has it)
                        None => format!(
                            "primary {id} is not assigned by a command: as soon as a data node is there it is made from the store"
                        ),
                    }));
                }
                let moving = sh.moves().count();
                if sh.now.primary.as_deref().is_none_or(|p| !sh.now.is_started(p)) {
                    return Err(no(format!(
                        "trying to allocate a replica shard {id}, while corresponding primary shard is still unassigned"
                    )));
                }
                if sh.now.replicas.len() >= sh.replicas + moving {
                    return Err(no(format!(
                        "all copies of {id} are already assigned. Use the move allocation command instead"
                    )));
                }
                let all = self.decide(&self.shards[&at], at.1, &node, false);
                if all.iter().any(|d| !d.1) {
                    let why = format!(
                        "allocation of {id} on node {} is not allowed, reason: {}",
                        self.describe(&node),
                        listed(&all)
                    );
                    let error = no(why).error;
                    return Err(No { error, told: Some(all) });
                }
                self.put(&at, &node.id, None);
                Ok(all)
            }
        }
    }

    /// The command for the masters, if something is to change.
    fn change(&self) -> Option<J> {
        let (mut shards, mut notes) = (Vec::new(), Map::new());
        let data = self.nodes.iter().filter(|n| n.data).map(|n| n.id.as_str());
        let data: Vec<&str> = data.collect();
        for ((name, n), sh) in self.shards.iter().filter(|(_, sh)| sh.now != sh.was) {
            shards.push(json!({
                "name": name, "uuid": sh.uuid, "shard": n, "expect": sh.was, "routing": sh.now
            }));
            notes.insert(key(&sh.uuid, *n), json!({"nodes": data, "copies": sh.notes}));
        }
        (!shards.is_empty()).then(|| json!({"op": "reroute", "shards": shards, "notes": notes}))
    }
}

/// The decisions as the text of an error has them.
fn listed(all: &Decisions) -> String {
    let one = |d: &(String, bool, String)| format!("[{}({})]", if d.1 { "YES" } else { "NO" }, d.2);
    all.iter().map(one).collect()
}

fn no_index(name: &str) -> EsError {
    let mut e = EsError::index_not_found(name);
    e.extra.retain(|(k, _)| !k.starts_with("resource."));
    e
}

fn told(all: &Decisions) -> Vec<J> {
    let one = |(who, yes, why): &(String, bool, String)| json!({"decider": who, "decision": if *yes { "YES" } else { "NO" }, "explanation": why});
    all.iter().map(one).collect()
}

/// `POST /_cluster/reroute`.
pub(crate) fn reroute(srv: &Server, req: &Request) -> EsResult<Response> {
    let flag = |name: &str| crate::snapshot::param_bool(req, name, false);
    let (mut dry, explain) = (flag("dry_run")?, flag("explain")?);
    // (a copy that could not be made is tried again all the time)
    flag("retry_failed")?;
    let (commands, also) = read(&req.body)?;
    dry |= also;
    crate::params::only(req, |p| {
        let own = [
            "dry_run",
            "explain",
            "retry_failed",
            "metric",
            "timeout",
            "master_timeout",
        ];
        own.contains(&p) || crate::params::COMMON.contains(&p)
    })?;
    let mut tries = 0;
    loop {
        if let Some(n) = srv.node.get() {
            n.hears_of_it();
        }
        let state = srv.node.get().map(|n| n.sm.get());
        let mut plan = Plan {
            srv,
            nodes: crate::layout::members(srv),
            shards: BTreeMap::new(),
            // (others than the leader gives out from the same state)
            allocs: state.as_ref().map_or(0, |s| ((s.version + 1) << 20) + (1 << 19)),
            state,
        };
        let mut explanations = Vec::new();
        for c in &commands {
            crate::util::in_time();
            let decisions = match plan.run(c) {
                Ok(all) => told(&all),
                Err(no) => match no.told.filter(|_| explain) {
                    Some(all) => told(&all),
                    None => return Err(*no.error),
                },
            };
            if explain {
                crate::memgov::made(6 << 10, "_cluster/reroute");
            }
            explanations.push(json!({
                "command": c.kind.name(), "parameters": c.parameters(), "decisions": decisions
            }));
        }
        let change = plan.change().filter(|_| !dry);
        let mut acknowledged = true;
        if let (Some(change), Some(n)) = (change, srv.node.get()) {
            srv.masters_know(6, "[_cluster/reroute] with commands that change something")?;
            if n.propose(change)? != J::Bool(true) {
                // (the routing has changed meanwhile: the commands are looked at again)
                tries += 1;
                if tries < 20 {
                    continue;
                }
                return Err(EsError::new(
                    503,
                    "process_cluster_event_timeout_exception",
                    "the routing of the shards changes all the time",
                ));
            }
            acknowledged = n.catch_up();
        }
        let mut out = json!({"acknowledged": acknowledged});
        if explain {
            out["explanations"] = J::Array(explanations);
        }
        return ok(out);
    }
}
