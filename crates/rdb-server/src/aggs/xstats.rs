//! `string_stats`, `matrix_stats` and `rate`, computed as Elasticsearch 9.5.7 computes them
//! (`StringStatsAggregator`, `RunningStats` / `MatrixStatsResults`, `NumericRateAggregator`).
use super::*;
use crate::painless::{Frozen, Watch, V};
use crate::scriptdoc::{Bound, Names, Record};
use rdb_common::sync::Mutex;

#[derive(Debug)]
#[allow(clippy::large_enum_variant)] // one per aggregation of a request: boxing buys nothing
pub enum SDef {
    Str {
        field: String,
        missing: Option<String>,
        distribution: bool,
    },
    Matrix {
        fields: Vec<String>,
        missing: HashMap<String, f64>,
        mode: Mode,
    },
    Rate(RateDef),
    Scripted(ScriptDef),
}

/// `scripted_metric`: painless scripts over a `state` map (init once per shard, map per document, combine
/// at the end of the shard), reduced over the shards' results.
#[derive(Debug)]
pub struct ScriptDef {
    /// another for each definition that was read
    id: u64,
    init: Option<J>,
    map: J,
    combine: J,
    reduce: J,
    /// `params` of the aggregation, given to every script as `params`
    params: J,
    /// the fields the map script may read through `doc`
    names: Names,
    /// the same, for the rows of a node of version 1.3
    fields: Arc<[String]>,
}

/// A script of a `scripted_metric`.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Which {
    Init,
    Map,
    Combine,
    Reduce,
}

impl Which {
    fn context(self) -> &'static crate::painless::Context {
        use crate::painless::context::{AGGS_COMBINE, AGGS_INIT, AGGS_MAP, AGGS_REDUCE};
        match self {
            Which::Init => &AGGS_INIT,
            Which::Map => &AGGS_MAP,
            Which::Combine => &AGGS_COMBINE,
            Which::Reduce => &AGGS_REDUCE,
        }
    }
}

/// A script ready to run: compiled, and its parameters, as long as no run changed them.
struct Ready {
    prog: std::rc::Rc<crate::painless::Program>,
    /// of the init script: the parameters of the aggregation that `params` holds the values of
    all: std::cell::RefCell<Option<V>>,
    params: std::cell::RefCell<Option<crate::painless::Watch>>,
}

thread_local! {
    /// Compiled scripts by their definition, while a [`Compiled`] lives on the thread.
    static SCRIPTS: std::cell::RefCell<HashMap<(u64, Which), std::rc::Rc<Ready>>> =
        std::cell::RefCell::new(HashMap::new());
    /// The states of the buckets of this thread, by the definition: a script works on them where they are.
    static LIVE: std::cell::RefCell<rustc_hash::FxHashMap<u64, Vec<Live>>> = std::cell::RefCell::new(Default::default());
    /// How many of those there are.
    static KEEPERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The aggregations of a shard are collected, or the shards are reduced: a script is compiled once for all buckets and
/// rows. It goes with the work. It takes some hundred times its text, and there are as many threads as connections.
pub struct Compiled(std::marker::PhantomData<*const ()>);

impl Compiled {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Compiled {
        KEEPERS.set(KEEPERS.get() + 1);
        Compiled(std::marker::PhantomData)
    }
}

impl Drop for Compiled {
    fn drop(&mut self) {
        KEEPERS.set(KEEPERS.get() - 1);
        if KEEPERS.get() == 0 {
            let _ = SCRIPTS.try_with(|c| std::mem::take(&mut *c.borrow_mut()));
            // (freed after the list is given back: a state may be large)
            let _ = LIVE.try_with(|c| std::mem::take(&mut *c.borrow_mut()));
        }
    }
}

/// The state of a bucket while a shard is collected, and where it goes when that is over.
struct Live {
    of: V,
    params: Own,
    to: Arc<Mutex<Option<Frozen>>>,
}

/// The parameters of a bucket whose scripts changed them. Every bucket has its own in Elasticsearch; here they are
/// shared until a script writes to them. `None`: as the request gave them.
#[derive(Default, Clone)]
struct Own {
    /// `params` of the aggregation: what the init script does to the values in them the later scripts see
    all: Option<V>,
    /// those of the map script, which writes to a copy of the map in every segment, but to the same values in it
    map: Option<V>,
    /// that copy, and the segment it is for
    leaf: Option<(u64, V)>,
}

/// A copy of a map with the same values in it.
fn shallow(v: &V) -> V {
    match v {
        V::Map(m) => V::map(m.borrow().clone()),
        v => v.clone(),
    }
}

/// The map script over a segment.
pub struct MapRun {
    bound: Bound,
    seg: u64,
    /// the parameters of the buckets that have none of their own, and the copy of them for this segment
    all: V,
    leaf: V,
    watch: Watch,
    /// the script does not name `params`: they cannot change
    unread: bool,
    /// the parameters bound are those of a single bucket
    own: bool,
}

/// The state of a bucket: with the thread that collects it, then a copy that can leave it.
#[derive(Default)]
pub struct State {
    /// the definition and the place among its states
    at: Option<(u64, usize)>,
    kept: Arc<Mutex<Option<Frozen>>>,
}

impl State {
    fn of(v: Frozen) -> State {
        State {
            at: None,
            kept: Arc::new(Mutex::new(Some(v))),
        }
    }

    /// What was kept; it is not there any more.
    fn take(&self) -> Option<Frozen> {
        self.kept.lock().ok()?.take()
    }

    fn live(&self) -> Option<V> {
        let (def, i) = self.at?;
        LIVE.with_borrow(|l| l.get(&def)?.get(i).map(|l| l.of.clone()))
    }

    /// What `f` makes of the parameters of the bucket.
    fn own<R>(&self, f: impl FnOnce(&mut Own) -> R) -> Option<R> {
        let (def, i) = self.at?;
        LIVE.with_borrow_mut(|l| Some(f(&mut l.get_mut(&def)?.get_mut(i)?.params)))
    }

    /// The state on this thread, made and prepared by the init script the first time.
    fn begin(&mut self, def: &ScriptDef) -> EsResult<V> {
        if let Some(v) = self.live() {
            return Ok(v);
        }
        crate::memgov::check_search("scripted_metric")?;
        let of = V::map(crate::painless::Table::hashed());
        let all = def.init(&of)?;
        self.at = LIVE.with_borrow_mut(|l| {
            let l = l.entry(def.id).or_default();
            l.push(Live {
                of: of.clone(),
                params: Own { all, ..Own::default() },
                to: self.kept.clone(),
            });
            Some((def.id, l.len() - 1))
        });
        Ok(of)
    }
}

impl Drop for State {
    fn drop(&mut self) {
        // (a bucket that is dropped while others are collected)
        if let Some((def, i)) = self.at {
            let old = LIVE.try_with(|l| {
                let mut l = l.try_borrow_mut().ok()?;
                let l = l.get_mut(&def)?.get_mut(i)?;
                Some((std::mem::replace(&mut l.of, V::Null), std::mem::take(&mut l.params)))
            });
            drop(old);
        }
    }
}

impl Clone for State {
    fn clone(&self) -> State {
        match self.kept.lock().ok().and_then(|k| k.clone()) {
            Some(v) => State::of(v),
            None => State::default(),
        }
    }
}

impl std::fmt::Debug for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.kept.fmt(f)
    }
}

impl serde::Serialize for State {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let kept = self
            .kept
            .lock()
            .map_err(|_| serde::ser::Error::custom("a lost state"))?;
        as_text::serialize(kept.as_ref().unwrap_or(&Frozen::Null), s)
    }
}

impl<'de> serde::Deserialize<'de> for State {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<State, D::Error> {
        as_text::deserialize(d).map(State::of)
    }
}

/// The end of a collection: the states of the definitions go where other threads and nodes can read them.
pub(super) fn settle(defs: &[AggDef]) -> EsResult<()> {
    for d in defs {
        if let Kind::X(x) = &d.kind {
            if let ext::XDef::Stats(SDef::Scripted(def)) = &**x {
                let all = LIVE.with_borrow_mut(|l| l.remove(&def.id)).unwrap_or_default();
                for l in all {
                    crate::util::in_time();
                    // (one that a combine script took, or of a bucket that is gone)
                    if matches!(l.of, V::Null) {
                        continue;
                    }
                    let v = l.of.freeze(WIDE_BYTES)?;
                    if let Ok(mut to) = l.to.lock() {
                        *to = Some(v);
                    }
                }
            }
        }
        settle(&d.subs)?;
    }
    Ok(())
}

/// The bytes of a state as JSON.
const WIDE_BYTES: usize = 4 << 30;

impl ScriptDef {
    /// The init script on a new state. The parameters of the aggregation, if it changed any.
    fn init(&self, state: &V) -> EsResult<Option<V>> {
        if self.init.is_none() {
            return Ok(None);
        }
        let _wide = crate::painless::widened(crate::painless::WIDE);
        let ready = self.ready(Which::Init)?;
        let all = ready.all.borrow_mut().take();
        let all = all.unwrap_or_else(|| V::from_json(&self.params));
        let kept = ready.params.borrow_mut().take();
        let mut params = match kept {
            Some(p) => p,
            None => Watch::new(self.with_own(Which::Init, &all)?),
        };
        let (out, same) = params.during(|p| ready.prog.run(vec![("state", state.clone()), ("params", p.clone())]));
        out?;
        if !same {
            return Ok(Some(all));
        }
        *ready.params.borrow_mut() = Some(params);
        *ready.all.borrow_mut() = Some(all);
        Ok(None)
    }

    /// The combine script; `all`: the parameters of the aggregation, where the bucket has its own.
    fn combine(&self, state: V, all: Option<V>) -> EsResult<Frozen> {
        let out = match all {
            None => self.run(Which::Combine, "state", state)?,
            Some(all) => {
                let _wide = crate::painless::widened(crate::painless::WIDE);
                let params = self.with_own(Which::Combine, &all)?;
                let ready = self.ready(Which::Combine)?;
                ready.prog.run(vec![("state", state), ("params", params)])?
            }
        };
        out.freeze(WIDE_BYTES)
    }

    /// The parameters `all` of the aggregation with a script's own over them, in a map of its own.
    fn with_own(&self, which: Which, all: &V) -> EsResult<V> {
        let out = shallow(all);
        let own = self.script(which).get("params").and_then(|p| p.as_object());
        if let (V::Map(m), Some(own)) = (&out, own) {
            let mut m = m.inside()?;
            own.iter().for_each(|(k, v)| {
                m.insert(k.as_str(), V::from_json(v));
            });
        }
        Ok(out)
    }

    /// The map script over a segment.
    pub(super) fn bind(&self, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<MapRun> {
        let ready = self.ready(Which::Map)?;
        let all = V::from_json(&self.params_of(Which::Map));
        let leaf = shallow(&all);
        let bound = Bound::new(ready.prog.clone(), leaf.clone(), &self.names, ctx, st, false)?;
        Ok(MapRun {
            unread: bound.name("params").is_none(),
            bound,
            seg: st.seg.id,
            all,
            watch: Watch::new(leaf.clone()),
            leaf,
            own: false,
        })
    }

    fn script(&self, which: Which) -> &J {
        match which {
            Which::Init => self.init.as_ref().unwrap_or(&J::Null),
            Which::Map => &self.map,
            Which::Combine => &self.combine,
            Which::Reduce => &self.reduce,
        }
    }

    /// The compiled script (every bucket runs it, and there may be a great many).
    fn ready(&self, which: Which) -> EsResult<std::rc::Rc<Ready>> {
        crate::util::in_time();
        if let Some(r) = SCRIPTS.with_borrow(|c| c.get(&(self.id, which)).cloned()) {
            return Ok(r);
        }
        let r = std::rc::Rc::new(Ready {
            prog: crate::painless::parsed_for(self.script(which), which.context())?.0,
            all: std::cell::RefCell::new(None),
            params: std::cell::RefCell::new(None),
        });
        if KEEPERS.get() > 0 {
            SCRIPTS.with_borrow_mut(|c| c.insert((self.id, which), r.clone()));
        }
        Ok(r)
    }

    /// Its own `params` over the aggregation's.
    fn params_of(&self, which: Which) -> J {
        let mut params = self.params.clone();
        let own = self.script(which).get("params").and_then(|p| p.as_object());
        if let (Some(o), Some(own)) = (params.as_object_mut(), own) {
            o.extend(own.iter().map(|(k, v)| (k.clone(), v.clone())));
        }
        params
    }

    /// Runs `f` with a script and its parameters, which are as the request gave them.
    fn with<R>(&self, which: Which, f: impl FnOnce(&crate::painless::Program, &V) -> EsResult<R>) -> EsResult<R> {
        let ready = self.ready(which)?;
        let kept = ready.params.borrow_mut().take();
        let mut params = kept.unwrap_or_else(|| Watch::new(V::from_json(&self.params_of(which))));
        let (out, same) = params.during(|p| f(&ready.prog, p));
        if same {
            *ready.params.borrow_mut() = Some(params);
        }
        out
    }

    /// Runs a script with one variable besides `params`.
    fn run(&self, which: Which, name: &str, v: V) -> EsResult<V> {
        let _wide = crate::painless::widened(crate::painless::WIDE);
        self.with(which, |prog, params| {
            prog.run(vec![(name, v), ("params", params.clone())])
        })
    }
}

/// Runs the map script on the rows that a node of version 1.3 left to the one that puts the shards together.
fn run_map(def: &ScriptDef, state: &V, waiting: &mut Vec<MapRow>) -> EsResult<()> {
    if waiting.is_empty() {
        return Ok(());
    }
    let _wide = crate::painless::widened(crate::painless::WIDE);
    def.with(Which::Map, |prog, params| {
        for (n, (vals, score)) in waiting.drain(..).enumerate() {
            if n % 16 == 15 {
                crate::memgov::check_search("scripted_metric")?;
                crate::util::in_time();
            }
            let mut doc = Vec::new();
            for (i, vals) in vals {
                let vals = vals.into_iter().map(|c| match c {
                    Cell::B(b) => V::Bool(b),
                    Cell::I(n) => V::Int(n),
                    Cell::F(x) => V::Num(x),
                    Cell::S(s) => V::Str(std::rc::Rc::from(s.as_str())),
                });
                if let Some(name) = def.fields.get(i as usize) {
                    doc.push((name.clone(), vals.collect()));
                }
            }
            let vars = vec![
                ("state", state.clone()),
                ("doc", V::doc(Record::of(doc, def.fields.clone()))),
                ("_score", V::Num(score as f64)),
                ("params", params.clone()),
            ];
            prog.run_on(vars)?;
        }
        Ok(())
    })
}

/// `mode` of a `matrix_stats`: how a field of several values counts.
#[derive(Debug, Clone, Copy)]
pub enum Mode {
    Avg,
    Min,
    Max,
    Sum,
    Median,
}

#[derive(Debug)]
pub struct RateDef {
    pub field: Option<String>,
    pub unit: Option<Unit>,
    pub value_count: bool,
    /// the date histogram the rate is under, set before a shard is collected
    pub ctx: Option<RateCtx>,
}

#[derive(Debug, Clone, Copy)]
pub struct RateCtx {
    pub interval: f64,
    pub months: u32,
    /// the unit of its `calendar_interval`; `None` for a fixed interval
    pub calendar: Option<&'static str>,
    /// the histogram is the rate's parent
    pub direct: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Unit {
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

impl Unit {
    fn parse(s: &str) -> Option<Unit> {
        Some(match s {
            "second" | "1s" => Unit::Second,
            "minute" | "1m" => Unit::Minute,
            "hour" | "1h" => Unit::Hour,
            "day" | "1d" => Unit::Day,
            "week" | "1w" => Unit::Week,
            "month" | "1M" => Unit::Month,
            "quarter" | "1q" => Unit::Quarter,
            "year" | "1y" => Unit::Year,
            _ => return None,
        })
    }
    fn name(self) -> &'static str {
        match self {
            Unit::Second => "second",
            Unit::Minute => "minute",
            Unit::Hour => "hour",
            Unit::Day => "day",
            Unit::Week => "week",
            Unit::Month => "month",
            Unit::Quarter => "quarter",
            Unit::Year => "year",
        }
    }
    /// months of a month-based unit
    fn months(self) -> Option<u32> {
        match self {
            Unit::Month => Some(1),
            Unit::Quarter => Some(3),
            Unit::Year => Some(12),
            _ => None,
        }
    }
    fn millis(self) -> f64 {
        match self {
            Unit::Second => 1_000.0,
            Unit::Minute => 60_000.0,
            Unit::Hour => 3_600_000.0,
            Unit::Day => 86_400_000.0,
            _ => 604_800_000.0,
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub enum SSt {
    Str(StrSt),
    Matrix(Running),
    Rate {
        sum: Kahan,
    },
    /// `scripted_metric`: the shard's state while it is collected, then the shards' combined results
    Scripted {
        state: State,
        /// the init script ran on it
        init: bool,
        #[serde(with = "as_text")]
        parts: Vec<Frozen>,
        error: Option<String>,
        /// rows a node of version 1.3 did not run the map script on (none from this version)
        waiting: Vec<MapRow>,
    },
}

/// JSON between nodes, as text: bincode cannot read a value whose type it is not told.
mod as_text {
    use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize, Serializer};
    pub fn serialize<T: Serialize, S: Serializer>(v: &T, s: S) -> Result<S::Ok, S::Error> {
        serde_json::to_string(v)
            .map_err(serde::ser::Error::custom)?
            .serialize(s)
    }
    pub fn deserialize<'de, T: DeserializeOwned, D: Deserializer<'de>>(d: D) -> Result<T, D::Error> {
        crate::jsonin::from_str(&String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

/// The values of a row for a map script: (field, its values), and the score.
type MapRow = (Vec<(u32, Vec<Cell>)>, f32);

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub enum Cell {
    B(bool),
    I(i64),
    F(f64),
    S(String),
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug)]
pub struct StrSt {
    count: u64,
    total: u64,
    min: i32,
    max: i32,
    /// UTF-16 units and their occurrences, in the order they were first met
    chars: Vec<(u16, u64)>,
    #[serde(skip)]
    index: HashMap<u16, usize>,
}

/// `RunningStats`: the moments of every field and the co-moments of every pair, updated a document at a time.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default)]
pub struct Running {
    doc_count: u64,
    names: Vec<String>,
    counts: Vec<u64>,
    sums: Vec<f64>,
    means: Vec<f64>,
    m2: Vec<f64>,
    m3: Vec<f64>,
    m4: Vec<f64>,
    /// `cov[i][j - i - 1]` for `i < j`
    cov: Vec<Vec<f64>>,
}

/// What a character of a [`StrSt`] takes: its place in the list and in the index, both with room to grow.
const CHAR_BYTES: usize = 64;

/// What a [`Running`] of such names takes.
fn running_bytes(names: impl Iterator<Item = usize>) -> usize {
    let (n, text) = names.fold((0, 0), |(n, text), len| (n + 1, text + len));
    n * n * 4 + n * 128 + text
}

/// Most fields of one `matrix_stats` (its state holds a covariance per pair of fields).
const MAX_MATRIX_FIELDS: usize = 256;

pub(super) fn parse(kind: &str, name: &str, v: &J, subs: &[AggDef]) -> EsResult<Option<SDef>> {
    let no_subs = || {
        if subs.is_empty() {
            Ok(())
        } else {
            Err(EsError::request(format!(
                "Aggregator [{name}] of type [{kind}] cannot accept sub-aggregations"
            )))
        }
    };
    Ok(Some(match kind {
        "string_stats" => {
            ext::known_fields(
                kind,
                v,
                &["field", "missing", "show_distribution", "script", "value_type"],
            )?;
            // (sub-aggregations are accepted and never run, as in Elasticsearch)
            SDef::Str {
                field: field_of(v, kind)?,
                missing: v.get("missing").filter(|m| !m.is_null()).map(|m| match m {
                    J::String(s) => s.clone(),
                    other => other.to_string(),
                }),
                distribution: v.get("show_distribution").and_then(|x| x.as_bool()).unwrap_or(false),
            }
        }
        "matrix_stats" => {
            if let Some(o) = v.as_object() {
                for (k, x) in o {
                    if !matches!(k.as_str(), "fields" | "missing" | "mode" | "format") {
                        let token = match x {
                            J::String(_) => "VALUE_STRING",
                            J::Number(_) => "VALUE_NUMBER",
                            J::Bool(_) => "VALUE_BOOLEAN",
                            J::Array(_) => "START_ARRAY",
                            J::Object(_) => "START_OBJECT",
                            J::Null => "VALUE_NULL",
                        };
                        return Err(EsError::parsing(format!("Unexpected token {token} [{k}] in [{name}].")));
                    }
                }
            }
            no_subs()?;
            let mut fields: Vec<String> = match v.get("fields") {
                Some(J::Array(a)) => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
                Some(J::String(s)) => vec![s.clone()],
                _ => Vec::new(),
            };
            // Elasticsearch keys the fields by name: a repeated field counts once
            let mut seen = std::collections::HashSet::new();
            fields.retain(|f| seen.insert(f.clone()));
            // the state is quadratic in the number of fields (covariances): bound it
            if fields.len() > MAX_MATRIX_FIELDS {
                return Err(EsError::illegal(format!(
                    "[{name}] matrix_stats supports at most [{MAX_MATRIX_FIELDS}] fields, got [{}]",
                    fields.len()
                )));
            }
            let missing = v
                .get("missing")
                .and_then(|m| m.as_object())
                .map(|o| o.iter().filter_map(|(k, x)| Some((k.clone(), x.as_f64()?))).collect())
                .unwrap_or_default();
            let mode = match v.get("mode").and_then(|x| Some(x.as_str()?.to_lowercase())).as_deref() {
                None | Some("avg") => Mode::Avg,
                Some("min") => Mode::Min,
                Some("max") => Mode::Max,
                Some("sum") => Mode::Sum,
                Some("median") => Mode::Median,
                Some(other) => return Err(EsError::illegal(format!("Unknown MultiValueMode [{other}]"))),
            };
            SDef::Matrix { fields, missing, mode }
        }
        "rate" => {
            ext::known_fields(kind, v, &["field", "unit", "mode", "format", "script", "missing"])?;
            if v.get("missing").is_some() {
                return Err(EsError::unsupported("[missing] of a [rate] aggregation"));
            }
            no_subs()?;
            let unit = match v.get("unit") {
                None | Some(J::Null) => None,
                Some(u) => {
                    let text = u.as_str().map(String::from).unwrap_or_else(|| u.to_string());
                    Some(
                        Unit::parse(&text)
                            .ok_or_else(|| ext::x_field_error(kind, "unit", format!("Unsupported unit {text}")))?,
                    )
                }
            };
            let value_count = match v.get("mode").and_then(|x| Some(x.as_str()?.to_lowercase())).as_deref() {
                None | Some("sum") => false,
                Some("value_count") => true,
                Some(other) => {
                    return Err(ext::x_field_error(
                        kind,
                        "mode",
                        format!(
                            "No enum constant org.elasticsearch.xpack.analytics.rate.RateMode.{}",
                            other.to_uppercase()
                        ),
                    ))
                }
            };
            SDef::Rate(RateDef {
                field: v.get("field").and_then(|x| x.as_str()).map(String::from),
                unit,
                value_count,
                ctx: None,
            })
        }
        "scripted_metric" => {
            const KNOWN: [&str; 5] = ["init_script", "map_script", "combine_script", "reduce_script", "params"];
            if let Some(k) = v
                .as_object()
                .and_then(|o| o.keys().find(|k| !KNOWN.contains(&k.as_str())))
            {
                return Err(EsError::x_content(format!("[{{pos}}] [{kind}] unknown field [{k}]")).at_key(k));
            }
            no_subs()?;
            let script = |key: &str, java: &str, which: Which| -> EsResult<J> {
                match v.get(key) {
                    Some(x) if !x.is_null() => {
                        crate::painless::parsed_for(x, which.context())
                            .map_err(|e| EsError::wrapped(e, &format!("[{kind}] failed to parse field [{key}]")))?;
                        Ok(x.clone())
                    }
                    _ => Err(EsError::illegal(format!("[{java}] must not be null: [{name}]"))),
                }
            };
            let init = match v.get("init_script") {
                Some(x) if !x.is_null() => Some(script("init_script", "initScript", Which::Init)?),
                _ => None,
            };
            // (`map_script` is an argument of the constructing parser; the other two are checked when the
            // shard builds the aggregation: `check_scripted`)
            if v.get("map_script").is_none_or(|x| x.is_null()) {
                return Err(EsError::request("Required [map_script]"));
            }
            let map = script("map_script", "mapScript", Which::Map)?;
            let optional = |key: &str, java: &str, which: Which| -> EsResult<J> {
                match v.get(key) {
                    Some(x) if !x.is_null() => script(key, java, which),
                    _ => Ok(J::Null),
                }
            };
            let combine = optional("combine_script", "combineScript", Which::Combine)?;
            let reduce = optional("reduce_script", "reduceScript", Which::Reduce)?;
            let params = match v.get("params") {
                None | Some(J::Null) => J::Object(Map::new()),
                Some(p @ J::Object(_)) => p.clone(),
                Some(_) => return Err(EsError::parsing(format!("[{name}] params must be an object"))),
            };
            let (prog, own) = crate::painless::parsed_for(&map, Which::Map.context())?;
            let names = Names::of(prog.doc_reads(), &[&own, &params]);
            static IDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            SDef::Scripted(ScriptDef {
                id: IDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                fields: names.fields.clone().into(),
                names,
                init,
                map,
                combine,
                reduce,
                params,
            })
        }
        _ => return Ok(None),
    }))
}

/// What `ScriptedMetricAggregationBuilder.doBuild` and `ScriptedMetricAggregatorFactory` refuse when a shard
/// builds a `scripted_metric`: a missing combine or reduce script, then a parameter of the aggregation that a
/// script names too (the reduce script is checked first, then the map, combine and init scripts, as
/// Elasticsearch merges their parameters).
pub(super) fn check_scripted(x: &SDef, name: &str) -> EsResult<()> {
    let SDef::Scripted(def) = x else { return Ok(()) };
    for (s, key) in [(&def.combine, "combine_script"), (&def.reduce, "reduce_script")] {
        if s.is_null() {
            return Err(EsError::illegal(format!("[{key}] must not be null: [{name}]")));
        }
    }
    let Some(agg) = def.params.as_object() else {
        return Ok(());
    };
    for s in [Some(&def.reduce), Some(&def.map), Some(&def.combine), def.init.as_ref()]
        .into_iter()
        .flatten()
    {
        let Some(own) = s.get("params").and_then(|p| p.as_object()) else {
            continue;
        };
        if let Some(k) = agg.keys().find(|k| own.contains_key(*k)) {
            return Err(EsError::illegal(format!(
                "Parameter name \"{k}\" used in both aggregation and script parameters"
            )));
        }
    }
    Ok(())
}

impl SDef {
    pub(super) fn fields(&self) -> Vec<&str> {
        match self {
            SDef::Str { field, .. } => vec![field],
            SDef::Matrix { fields, .. } => fields.iter().map(String::as_str).collect(),
            SDef::Rate(r) => r.field.iter().map(String::as_str).collect(),
            SDef::Scripted(_) => Vec::new(),
        }
    }
    pub(super) fn format_field(&self) -> Option<&str> {
        match self {
            SDef::Rate(r) => r.field.as_deref(),
            _ => None,
        }
    }
    pub(super) fn type_name(&self) -> &'static str {
        match self {
            SDef::Str { .. } => "string_stats",
            SDef::Matrix { .. } => "matrix_stats",
            SDef::Rate(_) => "rate",
            SDef::Scripted(_) => "scripted_metric",
        }
    }
}

pub(super) fn new_state(x: &SDef) -> SSt {
    match x {
        SDef::Str { .. } => SSt::Str(StrSt {
            count: 0,
            total: 0,
            min: i32::MAX,
            max: i32::MIN,
            chars: Vec::new(),
            index: HashMap::new(),
        }),
        SDef::Matrix { .. } => SSt::Matrix(Running::default()),
        SDef::Rate(_) => SSt::Rate { sum: Kahan::default() },
        SDef::Scripted(_) => SSt::Scripted {
            state: State::default(),
            init: false,
            parts: Vec::new(),
            error: None,
            waiting: Vec::new(),
        },
    }
}

/// An error of a script that goes with the values of a shard, and back. (A node of version 1.3 sends its reason only.)
fn told(e: EsError) -> String {
    json!({"__script": e.typ, "reason": e.reason, "extra": Map::from_iter(e.extra)}).to_string()
}

fn failure(s: &str) -> EsError {
    match crate::jsonin::from_str::<J>(s) {
        Ok(mut j) if j["__script"].is_string() => {
            let text = |v: &J| v.as_str().unwrap_or_default().to_string();
            let mut e = EsError::new(400, &text(&j["__script"]), text(&j["reason"]));
            if let J::Object(o) = j["extra"].take() {
                e.extra = o.into_iter().collect();
            }
            e
        }
        _ => EsError::new(400, "script_exception", s),
    }
}

/// The combine script of a root aggregation, on the state where it is: only its result leaves the thread.
pub(super) fn combine_here(x: &SDef, s: &mut SSt) -> EsResult<()> {
    if let (SDef::Scripted(def), SSt::Scripted { state, init, parts, .. }) = (x, s) {
        let v = state.begin(def)?;
        *init = true;
        let all = state.own(|o| o.all.take()).flatten();
        parts.push(def.combine(v, all)?);
        *state = State::default();
    }
    Ok(())
}

/// `scripted_metric` at the end of a shard: the combine script's result is what the shard sends.
pub(super) fn finish_shard(x: &SDef, s: &mut SSt) {
    if let SSt::Rate { sum } = s {
        // only the sum goes to the coordinator, without its compensation
        sum.delta = 0.0;
        return;
    }
    let (
        SDef::Scripted(def),
        SSt::Scripted {
            state,
            init,
            parts,
            error,
            waiting,
            ..
        },
    ) = (x, s)
    else {
        return;
    };
    if error.is_some() || !parts.is_empty() {
        return;
    }
    // (there is one state for each bucket, and a script may run long for each)
    crate::util::in_time();
    let kept = state.take();
    let out = (|| {
        let v = kept
            .filter(|_| *init)
            .map_or_else(|| V::map(crate::painless::Table::hashed()), Frozen::thaw);
        let all = match *init {
            true => None,
            false => def.init(&v)?,
        };
        run_map(def, &v, waiting)?;
        def.combine(v, all)
    })();
    // (no fault of the script: it is the server that has no memory)
    let busy = |e: &EsError| e.status == 429;
    match out {
        Ok(v) => parts.push(v),
        Err(e) if busy(&e) => *error = Some(format!("{BUSY}{}", e.reason)),
        Err(e) => *error = Some(told(e)),
    }
}

/// Before the reason of a refusal for want of memory, in the `error` of a shard.
const BUSY: &str = "\u{1}busy:";

/// `scripted_metric`: the reduce script over the shards' results, as `{"value": ...}`.
pub(super) fn render_scripted(x: &SDef, s: SSt) -> EsResult<J> {
    let (SDef::Scripted(def), SSt::Scripted { parts, error, .. }) = (x, s) else {
        return Ok(J::Null);
    };
    if let Some(e) = error {
        return Err(match e.strip_prefix(BUSY) {
            Some(e) => EsError::new(429, "circuit_breaking_exception", e),
            None => failure(&e),
        });
    }
    let states = V::list(parts.into_iter().map(Frozen::thaw).collect());
    let v = def
        .run(Which::Reduce, "states", states)
        .and_then(|v| v.checked_json())
        .map_err(|e| match e.status {
            429 => e,
            _ => EsError::reduce_failure(e),
        })?;
    Ok(json!({ "value": v }))
}

/// What orders the buckets by a `rate`. (The unit is the same for all of them; the months of a calendar are not looked at.)
pub(super) fn rate_value(d: &SDef, s: &SSt) -> Option<f64> {
    match (d, s) {
        (SDef::Rate(_), SSt::Rate { sum }) => Some(sum.value),
        _ => None,
    }
}

/// Gives every `rate` the date histogram it is under.
pub(super) fn mark_rates(defs: &mut [AggDef], parent: Option<RateCtx>) {
    for d in defs {
        if let Kind::X(x) = &mut d.kind {
            if let Some(ext::XDef::Stats(SDef::Rate(r))) = Arc::get_mut(x) {
                r.ctx = parent;
            }
        }
        let below = match &d.kind {
            Kind::Histogram {
                date: true,
                interval,
                months,
                calendar,
                ..
            } => Some(RateCtx {
                interval: *interval,
                months: *months,
                calendar: *calendar,
                direct: true,
            }),
            // (`composite` with one source that is a date histogram)
            Kind::Composite { sources, .. } => {
                let mut dates = sources.iter().filter_map(|s| match &s.kind {
                    CompKind::Date { interval, months, .. } => Some((*interval, *months, s.calendar)),
                    _ => None,
                });
                match (dates.next(), dates.next()) {
                    (Some((interval, months, calendar)), None) => Some(RateCtx {
                        interval,
                        months,
                        calendar,
                        direct: true,
                    }),
                    _ => parent.map(|p| RateCtx { direct: false, ..p }),
                }
            }
            _ => parent.map(|p| RateCtx { direct: false, ..p }),
        };
        mark_rates(&mut d.subs, below);
    }
}

/// Checks done when a shard starts collecting: what the reference refuses there.
pub(super) fn check(x: &SDef, agg: &str, ctx: &ShardCtx<'_>) -> EsResult<()> {
    match x {
        SDef::Scripted(_) => {}
        SDef::Str { field, .. } => {
            if let Some(f) = known(ctx, field).as_deref() {
                if f.ty.is_text() {
                    return Err(ext::fielddata_error(f, ctx));
                }
                if !matches!(f.ty, FType::Keyword { .. }) {
                    return Err(ext::unsupported_field(f, "string_stats"));
                }
            }
        }
        SDef::Matrix { fields, missing, .. } => {
            for name in fields {
                // (to Elasticsearch a field there is not, with a value for it, is one of strings)
                if known(ctx, name).is_none() && missing.contains_key(name) {
                    return Err(EsError::illegal(format!(
                        "ValuesSource type [anon ValuesSource.Bytes.WithOrdinals of [org.elasticsearch.search.aggregations.support.MissingValues]] is not supported for aggregation [{agg}]"
                    )));
                }
                if let Some(f) = known(ctx, name).as_deref() {
                    if !(f.ty.is_numeric() || matches!(f.ty, FType::Date { .. } | FType::Boolean)) {
                        return Err(EsError::illegal(format!(
                            "ValuesSource type [org.elasticsearch.search.aggregations.support.ValuesSource$Bytes$WithOrdinals$FieldData] is not supported for aggregation [{agg}]"
                        )));
                    }
                }
            }
        }
        SDef::Rate(r) => {
            let Some(c) = r.ctx else {
                return Err(EsError::illegal(
                    "The rate aggregation can only be used inside a date histogram aggregation or composite aggregation with one date histogram value source",
                ));
            };
            if let Some(f) = r.field.as_deref().and_then(|f| known(ctx, f)).as_deref() {
                if !f.ty.is_numeric() {
                    return Err(ext::unsupported_field(f, "rate"));
                }
            }
            if let Some(u) = r.unit {
                match (c.months, u.months(), c.calendar) {
                    (0, Some(_), Some(cal)) => {
                        return Err(EsError::illegal(format!(
                            "Cannot use month-based rate unit [{}] with non-month based calendar interval histogram [{cal}] only week, day, hour, minute and second are supported for this histogram",
                            u.name()
                        )))
                    }
                    (0, Some(_), None) => {
                        return Err(EsError::illegal(format!(
                            "Cannot use month-based rate unit [{}] with fixed interval based histogram, only week, day, hour, minute and second are supported for this histogram",
                            u.name()
                        )))
                    }
                    (m, None, cal) if m > 0 && !c.direct => {
                        return Err(EsError::illegal(format!(
                            "Cannot use non month-based rate unit [{}] with calendar interval histogram [{}] only month, quarter and year are supported for this histogram",
                            u.name(),
                            cal.unwrap_or("month")
                        )))
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(())
}

/// The numbers of a row of a column, in the order the column keeps them.
fn numbers(dv: &Dv, multi: Option<&crate::index::MultiCol>, row: u32) -> Vec<f64> {
    ext::row_terms(dv, multi, row)
        .into_iter()
        .filter_map(|k| match k {
            TKey::I(i) => Some(i as f64),
            TKey::F(b) => Some(f64::from_bits(b)),
            TKey::S(_) => None,
        })
        .collect()
}

impl MapRun {
    /// Runs `step` with the state and the parameters of a bucket.
    fn run(
        &mut self,
        def: &ScriptDef,
        state: &State,
        v: V,
        mut step: impl FnMut(&mut Bound) -> EsResult<()>,
    ) -> EsResult<()> {
        let seg = self.seg;
        let bound = &mut self.bound;
        bound.set(bound.name("state"), v);
        if self.unread {
            return step(bound);
        }
        let own = state.own(|o| {
            if o.map.is_none() {
                // (the values the init script changed; the map script has a copy of them)
                let all = def.with_own(Which::Map, o.all.as_ref()?).ok()?;
                o.map = Some(all.freeze(WIDE_BYTES).map(Frozen::thaw).unwrap_or(all));
            }
            if o.leaf.as_ref().is_none_or(|l| l.0 != seg) {
                o.leaf = Some((seg, shallow(o.map.as_ref()?)));
            }
            o.leaf.as_ref().map(|l| l.1.clone())
        });
        if let Some(params) = own.flatten() {
            bound.set_params(params)?;
            self.own = true;
            return step(bound);
        }
        if std::mem::take(&mut self.own) {
            bound.set_params(self.leaf.clone())?;
        }
        let (out, same) = self.watch.during(|_| step(bound));
        if !same {
            // the bucket keeps them, and there are new ones for the others
            let all = std::mem::replace(&mut self.all, V::from_json(&def.params_of(Which::Map)));
            let leaf = shallow(&self.all);
            bound.set_params(leaf.clone())?;
            self.watch = Watch::new(leaf.clone());
            let old = std::mem::replace(&mut self.leaf, leaf);
            state.own(|o| (o.map, o.leaf) = (Some(all), Some((seg, old))));
        }
        out
    }
}

type Col = (Arc<Dv>, Option<Arc<crate::index::MultiCol>>);

/// Whether the map script of the aggregation is all there is to do for a row; then [`collect_rows`] does it.
pub(super) fn only_script(d: &AggDef) -> bool {
    matches!(&d.kind, Kind::X(x) if matches!(&**x, ext::XDef::Stats(SDef::Scripted(_)))) && d.subs.is_empty()
}

/// Whether a map script runs somewhere in the aggregation.
pub(super) fn has_script(d: &AggDef) -> bool {
    matches!(&d.kind, Kind::X(x) if matches!(&**x, ext::XDef::Stats(SDef::Scripted(_))))
        || d.subs.iter().any(has_script)
}

/// The rows of a segment for a root aggregation that is a script.
pub(super) fn collect_rows(
    d: &AggDef,
    p: &mut Prep,
    s: &mut St,
    docs: &RoaringBitmap,
    scores: Option<&[f32]>,
) -> EsResult<()> {
    let (Kind::X(x), St::X(s)) = (&d.kind, s) else {
        return Ok(());
    };
    let (ext::XDef::Stats(SDef::Scripted(def)), ext::XSt::Stats(SSt::Scripted { state, init, .. })) = (&**x, &mut **s)
    else {
        return Ok(());
    };
    if p.skip {
        return Ok(());
    }
    let Some(map) = p.x.as_deref_mut().and_then(|p| p.map.as_mut()) else {
        return Ok(());
    };
    if docs.is_empty() {
        return Ok(());
    }
    let v = state.begin(def)?;
    *init = true;
    let _wide = crate::painless::widened(crate::painless::WIDE);
    map.run(def, state, v, |map| {
        crate::api::guarded_reading(|| {
            let mut it = docs.iter();
            let mut part = Vec::with_capacity(1024);
            for n in 0.. {
                part.clear();
                part.extend(it.by_ref().take(1024));
                if part.is_empty() {
                    break;
                }
                if n % 4 == 0 {
                    crate::memgov::check_search("scripted_metric")?;
                }
                let mut rows = &part[..];
                while let Some(&row) = rows.first() {
                    let did = map.many(rows);
                    if did > 0 {
                        crate::util::paced(16 * did);
                        rows = &rows[did..];
                        continue;
                    }
                    // (this one has no such way; the next may)
                    crate::util::paced(16);
                    map.go(row, scores.map_or(0.0, |s| s[row as usize]))?;
                    map.step()?;
                    rows = &rows[1..];
                }
            }
            Ok(())
        })
    })
}

/// One row.
pub(super) fn collect(
    x: &SDef,
    s: &mut SSt,
    cols: &[Option<Col>],
    map: &mut Option<Box<MapRun>>,
    row: u32,
    score: f32,
) -> EsResult<()> {
    if let (SDef::Scripted(def), SSt::Scripted { state, init, .. }, Some(map)) = (x, &mut *s, map) {
        let v = state.begin(def)?;
        *init = true;
        crate::util::paced(16);
        let _wide = crate::painless::widened(crate::painless::WIDE);
        return map.run(def, state, v, |map| {
            let mut run = || {
                map.go(row, score)?;
                map.step().map(drop)
            };
            // (the rows of a segment are guarded together)
            match crate::memgov::is_stoppable() {
                true => run(),
                false => crate::api::guarded_reading(run),
            }
        });
    }
    collect_plain(x, s, cols, row);
    Ok(())
}

fn collect_plain(x: &SDef, s: &mut SSt, cols: &[Option<Col>], row: u32) {
    match (x, s) {
        (SDef::Str { missing, .. }, SSt::Str(st)) => {
            let mut values: Vec<Arc<str>> = match &cols[0] {
                Some((dv, multi)) => ext::row_terms(dv, multi.as_deref(), row)
                    .into_iter()
                    .filter_map(|k| match k {
                        TKey::S(s) => Some(s),
                        _ => None,
                    })
                    .collect(),
                None => Vec::new(),
            };
            if values.is_empty() {
                match missing {
                    Some(m) => values.push(Arc::from(m.as_str())),
                    None => return,
                }
            }
            st.count += values.len() as u64;
            let before = st.chars.len();
            for v in values {
                if v.is_empty() {
                    continue;
                }
                let units: Vec<u16> = v.encode_utf16().collect();
                let len = units.len() as i32;
                crate::util::paced(units.len());
                st.total += len as u64;
                st.min = st.min.min(len);
                st.max = st.max.max(len);
                for u in units {
                    match st.index.get(&u) {
                        Some(&i) => st.chars[i].1 += 1,
                        None => {
                            st.index.insert(u, st.chars.len());
                            st.chars.push((u, 1));
                        }
                    }
                }
            }
            crate::memgov::made((st.chars.len() - before) * CHAR_BYTES, "<agg>");
        }
        (SDef::Matrix { fields, missing, mode }, SSt::Matrix(run)) => {
            let mut names = Vec::new();
            let mut vals = Vec::new();
            for (name, col) in fields.iter().zip(cols) {
                let Some((dv, multi)) = col else { continue };
                let mut nums = numbers(dv, multi.as_deref(), row);
                if nums.is_empty() {
                    match missing.get(name) {
                        Some(m) => nums.push(*m),
                        // a document without a value of one of the fields is left out
                        None => return,
                    }
                }
                names.push(name.as_str());
                vals.push(pick(&mut nums, *mode));
            }
            if !names.is_empty() {
                crate::util::paced(1 + names.len() * names.len() / 2);
                run.add(&names, &vals);
            }
        }
        (SDef::Rate(r), SSt::Rate { sum }) => match (&r.field, cols.first().and_then(|c| c.as_ref())) {
            (None, _) => sum.add(1.0),
            (Some(_), Some((dv, multi))) => {
                let nums = numbers(dv, multi.as_deref(), row);
                if r.value_count {
                    sum.add(nums.len() as f64);
                } else {
                    for n in nums {
                        sum.add(n);
                    }
                }
            }
            (Some(_), None) => {}
        },
        _ => {}
    }
}

fn pick(nums: &mut [f64], mode: Mode) -> f64 {
    match mode {
        Mode::Avg => nums.iter().sum::<f64>() / nums.len() as f64,
        Mode::Sum => nums.iter().sum(),
        Mode::Min => nums.iter().copied().fold(f64::INFINITY, rdb_common::float::lower),
        Mode::Max => nums.iter().copied().fold(f64::NEG_INFINITY, rdb_common::float::higher),
        Mode::Median => {
            nums.sort_by(f64::total_cmp);
            let n = nums.len();
            if n % 2 == 1 {
                nums[n / 2]
            } else {
                (nums[n / 2 - 1] + nums[n / 2]) / 2.0
            }
        }
    }
}

impl Running {
    fn add(&mut self, names: &[&str], vals: &[f64]) {
        if self.names.is_empty() {
            crate::memgov::made(running_bytes(names.iter().map(|n| n.len())), "<agg>");
            self.names = names.iter().map(|s| s.to_string()).collect();
            let n = names.len();
            self.counts = vec![0; n];
            self.sums = vec![0.0; n];
            self.means = vec![0.0; n];
            self.m2 = vec![0.0; n];
            self.m3 = vec![0.0; n];
            self.m4 = vec![0.0; n];
            self.cov = (0..n).map(|i| vec![0.0; n - i - 1]).collect();
        }
        self.doc_count += 1;
        let dc = self.doc_count as f64;
        let mut deltas = vec![0.0; vals.len()];
        for (i, &x) in vals.iter().enumerate() {
            self.counts[i] += 1;
            self.sums[i] += x;
            deltas[i] = x * dc - self.sums[i];
            if self.counts[i] == 1 {
                self.means[i] = x;
                self.m2[i] = 0.0;
                self.m3[i] = 0.0;
                self.m4[i] = 0.0;
            } else {
                let m1 = self.means[i];
                let d = x - m1;
                self.means[i] = m1 + d / dc;
                let dn = d / dc;
                let dn2 = dn * dn;
                let term1 = d * dn * (dc - 1.0);
                let n2 = (self.doc_count * self.doc_count) as f64;
                self.m4[i] += term1 * dn2 * (n2 - 3.0 * dc + 3.0) + 6.0 * dn2 * self.m2[i] - 4.0 * dn * self.m3[i];
                self.m3[i] += term1 * dn * (dc - 2.0) - 3.0 * dn * self.m2[i];
                self.m2[i] += term1;
            }
        }
        for i in 0..vals.len() {
            for j in i + 1..vals.len() {
                let c = &mut self.cov[i][j - i - 1];
                if self.doc_count > 1 {
                    *c += 1.0 / (dc * (dc - 1.0)) * deltas[i] * deltas[j];
                }
            }
        }
    }

    /// `RunningStats.merge`: the moments of two sets of documents together (Chan, Golub and LeVeque).
    fn fits(&self) -> bool {
        let n = self.names.len();
        [&self.means, &self.sums, &self.m2, &self.m3, &self.m4]
            .iter()
            .all(|l| l.len() == n)
            && self.counts.len() == n
            && self.cov.len() >= n.saturating_sub(1)
            && self.cov.iter().take(n).enumerate().all(|(i, c)| c.len() >= n - i - 1)
    }

    fn merge(&mut self, o: Running) {
        // (a state of another node with lists that do not fit its names is left out)
        if o.doc_count == 0 || !o.fits() {
            return;
        }
        if self.doc_count == 0 || !self.fits() {
            *self = o;
            return;
        }
        if self.names != o.names {
            self.merge_by_name(o);
            return;
        }
        let n_a = self.doc_count as f64;
        let n_b = o.doc_count as f64;
        let n = n_a + n_b;
        let mut deltas = vec![0.0; self.names.len()];
        for i in 0..self.names.len() {
            let d = o.means[i] - self.means[i];
            deltas[i] = d;
            let d2 = d * d;
            let d3 = d2 * d;
            let d4 = d2 * d2;
            let (m2a, m3a, m4a) = (self.m2[i], self.m3[i], self.m4[i]);
            let (m2b, m3b, m4b) = (o.m2[i], o.m3[i], o.m4[i]);
            self.m4[i] = m4a
                + m4b
                + d4 * n_a * n_b * (n_a * n_a - n_a * n_b + n_b * n_b) / (n * n * n)
                + 6.0 * d2 * (n_a * n_a * m2b + n_b * n_b * m2a) / (n * n)
                + 4.0 * d * (n_a * m3b - n_b * m3a) / n;
            self.m3[i] = m3a + m3b + d3 * n_a * n_b * (n_a - n_b) / (n * n) + 3.0 * d * (n_a * m2b - n_b * m2a) / n;
            self.m2[i] = m2a + m2b + d2 * n_a * n_b / n;
            self.means[i] = (n_a * self.means[i] + n_b * o.means[i]) / n;
            self.counts[i] += o.counts[i];
            self.sums[i] += o.sums[i];
        }
        for i in 0..self.names.len() {
            for j in i + 1..self.names.len() {
                self.cov[i][j - i - 1] += o.cov[i][j - i - 1] + deltas[i] * deltas[j] * n_a * n_b / n;
            }
        }
        self.doc_count += o.doc_count;
    }

    /// Covariance of fields `i` and `j` (`i != j`).
    fn cov_at(&self, i: usize, j: usize) -> f64 {
        let (i, j) = if i < j { (i, j) } else { (j, i) };
        self.cov[i][j - i - 1]
    }

    /// [`Running::merge`] of states over different field lists (shards of indices that map different
    /// fields): fields are matched by name, never by position. A field (or pair) known to one side only
    /// keeps that side's moments.
    fn merge_by_name(&mut self, o: Running) {
        let mut names = self.names.clone();
        for n in &o.names {
            if !names.contains(n) {
                names.push(n.clone());
            }
        }
        let ia: Vec<Option<usize>> = names.iter().map(|n| self.names.iter().position(|x| x == n)).collect();
        let ib: Vec<Option<usize>> = names.iter().map(|n| o.names.iter().position(|x| x == n)).collect();
        let k = names.len();
        crate::memgov::made(running_bytes(names.iter().map(String::len)), "<reduce_aggs>");
        let n_a = self.doc_count as f64;
        let n_b = o.doc_count as f64;
        let n = n_a + n_b;
        let mut r = Running {
            doc_count: self.doc_count + o.doc_count,
            names,
            counts: vec![0; k],
            sums: vec![0.0; k],
            means: vec![0.0; k],
            m2: vec![0.0; k],
            m3: vec![0.0; k],
            m4: vec![0.0; k],
            cov: (0..k).map(|i| vec![0.0; k - i - 1]).collect(),
        };
        let mut deltas = vec![0.0; k];
        for i in 0..k {
            match (ia[i], ib[i]) {
                (Some(a), Some(b)) => {
                    let d = o.means[b] - self.means[a];
                    deltas[i] = d;
                    let (d2, d3, d4) = (d * d, d * d * d, d * d * d * d);
                    let (m2a, m3a, m4a) = (self.m2[a], self.m3[a], self.m4[a]);
                    let (m2b, m3b, m4b) = (o.m2[b], o.m3[b], o.m4[b]);
                    r.m4[i] = m4a
                        + m4b
                        + d4 * n_a * n_b * (n_a * n_a - n_a * n_b + n_b * n_b) / (n * n * n)
                        + 6.0 * d2 * (n_a * n_a * m2b + n_b * n_b * m2a) / (n * n)
                        + 4.0 * d * (n_a * m3b - n_b * m3a) / n;
                    r.m3[i] =
                        m3a + m3b + d3 * n_a * n_b * (n_a - n_b) / (n * n) + 3.0 * d * (n_a * m2b - n_b * m2a) / n;
                    r.m2[i] = m2a + m2b + d2 * n_a * n_b / n;
                    r.means[i] = (n_a * self.means[a] + n_b * o.means[b]) / n;
                    r.counts[i] = self.counts[a] + o.counts[b];
                    r.sums[i] = self.sums[a] + o.sums[b];
                }
                (Some(a), None) => {
                    (r.counts[i], r.sums[i], r.means[i]) = (self.counts[a], self.sums[a], self.means[a]);
                    (r.m2[i], r.m3[i], r.m4[i]) = (self.m2[a], self.m3[a], self.m4[a]);
                }
                (None, Some(b)) => {
                    (r.counts[i], r.sums[i], r.means[i]) = (o.counts[b], o.sums[b], o.means[b]);
                    (r.m2[i], r.m3[i], r.m4[i]) = (o.m2[b], o.m3[b], o.m4[b]);
                }
                (None, None) => unreachable!("every name comes from one side"),
            }
        }
        for i in 0..k {
            for j in i + 1..k {
                r.cov[i][j - i - 1] = match (ia[i], ia[j], ib[i], ib[j]) {
                    (Some(ai), Some(aj), Some(bi), Some(bj)) => {
                        self.cov_at(ai, aj) + o.cov_at(bi, bj) + deltas[i] * deltas[j] * n_a * n_b / n
                    }
                    (Some(ai), Some(aj), _, _) => self.cov_at(ai, aj),
                    (_, _, Some(bi), Some(bj)) => o.cov_at(bi, bj),
                    _ => 0.0,
                };
            }
        }
        *self = r;
    }
}

pub(super) fn merge(into: &mut SSt, from: SSt) {
    match (into, from) {
        (SSt::Str(a), SSt::Str(b)) => {
            a.count += b.count;
            a.total += b.total;
            a.min = a.min.min(b.min);
            a.max = a.max.max(b.max);
            crate::memgov::made((a.chars.len() + b.chars.len()) * CHAR_BYTES, "<reduce_aggs>");
            if a.index.len() != a.chars.len() {
                a.index = a.chars.iter().enumerate().map(|(i, (u, _))| (*u, i)).collect();
            }
            for (u, n) in b.chars {
                match a.index.get(&u) {
                    Some(&i) => a.chars[i].1 += n,
                    None => {
                        a.index.insert(u, a.chars.len());
                        a.chars.push((u, n));
                    }
                }
            }
        }
        (SSt::Matrix(a), SSt::Matrix(b)) => a.merge(b),
        (SSt::Rate { sum: a }, SSt::Rate { sum: b }) => {
            a.add(b.value);
        }
        (
            SSt::Scripted {
                parts: a, error: ea, ..
            },
            SSt::Scripted {
                parts: b, error: eb, ..
            },
        ) => {
            a.extend(b);
            if ea.is_none() {
                *ea = eb;
            }
        }
        _ => {}
    }
}

/// The order a Java `HashMap` iterates its keys in, by their hash codes: by bucket of the table (16 buckets,
/// doubled while more than three quarters are used), then in the order the keys came.
fn java_hash_order(hashes: &[i32]) -> Vec<usize> {
    let mut cap = 16usize;
    while hashes.len() * 4 > cap * 3 {
        cap *= 2;
    }
    let mut idx: Vec<usize> = (0..hashes.len()).collect();
    idx.sort_by_key(|&i| {
        let h = hashes[i] as u32;
        ((h ^ (h >> 16)) as usize) & (cap - 1)
    });
    idx
}

/// `String.hashCode`.
pub(super) fn java_string_hash(s: &str) -> i32 {
    s.encode_utf16()
        .fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(c as i32))
}

/// A double as the reference prints it: `NaN` and the infinities as strings.
fn dbl(v: f64) -> J {
    if v.is_nan() {
        J::String("NaN".into())
    } else if v.is_infinite() {
        J::String(if v > 0.0 { "Infinity" } else { "-Infinity" }.into())
    } else {
        json!(v)
    }
}

pub(super) fn render(x: &SDef, s: SSt, span: Option<f64>) -> J {
    match (x, s) {
        (SDef::Str { distribution, .. }, SSt::Str(st)) => {
            let mut o = Map::new();
            o.insert("count".into(), json!(st.count));
            // the distribution: by occurrences, the most first; equal ones in the order of the hash map
            let order = java_hash_order(&st.chars.iter().map(|(u, _)| *u as i32).collect::<Vec<_>>());
            let mut dist: Vec<(u16, u64)> = order.into_iter().map(|i| st.chars[i]).collect();
            dist.sort_by_key(|a| std::cmp::Reverse(a.1));
            let mut entropy = Kahan::default();
            for (_, n) in &dist {
                let p = *n as f64 / st.total as f64;
                if p > 0.0 {
                    entropy.add(p * (p.ln() / 2f64.ln()));
                }
            }
            let entropy = -entropy.value;
            if st.count > 0 {
                o.insert("min_length".into(), json!(st.min));
                o.insert("max_length".into(), json!(st.max));
                o.insert("avg_length".into(), dbl(st.total as f64 / st.count as f64));
                o.insert("entropy".into(), dbl(entropy));
                if *distribution {
                    let mut m = Map::new();
                    for (u, n) in dist {
                        let key = String::from_utf16_lossy(&[u]);
                        m.insert(key, dbl(n as f64 / st.total as f64));
                    }
                    o.insert("distribution".into(), J::Object(m));
                }
            } else {
                for k in ["min_length", "max_length", "avg_length"] {
                    o.insert(k.into(), J::Null);
                }
                o.insert("entropy".into(), json!(0.0));
                if *distribution {
                    o.insert("distribution".into(), J::Null);
                }
            }
            J::Object(o)
        }
        (SDef::Matrix { .. }, SSt::Matrix(run)) => {
            let mut o = Map::new();
            o.insert("doc_count".into(), json!(run.doc_count));
            // (a state of another node may be the only one of its bucket, and was not looked at by `merge` then)
            if run.doc_count == 0 || run.names.is_empty() || !run.fits() {
                return J::Object(o);
            }
            let n = run.names.len();
            let dc = run.doc_count as f64;
            let nm1 = dc - 1.0;
            let mut skew = vec![0.0; n];
            let mut kurt = vec![0.0; n];
            let mut var = vec![0.0; n];
            for i in 0..n {
                let v = run.m2[i];
                skew[i] = dc.sqrt() * run.m3[i] / v.powf(1.5);
                kurt[i] = dc * run.m4[i] / (v * v);
                var[i] = v / nm1;
            }
            let cov = |i: usize, j: usize| -> f64 {
                if i == j {
                    var[i]
                } else {
                    let (a, b) = if i < j { (i, j) } else { (j, i) };
                    run.cov[a][b - a - 1] / nm1
                }
            };
            let corr = |i: usize, j: usize| -> f64 {
                if i == j {
                    1.0
                } else {
                    cov(i, j) / (var[i].sqrt() * var[j].sqrt())
                }
            };
            let order = java_hash_order(&run.names.iter().map(|s| java_string_hash(s)).collect::<Vec<_>>());
            // (the names come twice for each field, and a request may give them any length)
            let row: usize = run.names.iter().map(|s| 2 * (s.len() + 128)).sum();
            crate::memgov::take(n.saturating_mul(row), "<reduce_aggs>");
            let mut fields = Vec::new();
            for &i in &order {
                crate::util::in_time();
                let mut f = Map::new();
                f.insert("name".into(), json!(run.names[i]));
                f.insert("count".into(), json!(run.counts[i]));
                f.insert("mean".into(), dbl(run.means[i]));
                f.insert("variance".into(), dbl(var[i]));
                f.insert("skewness".into(), dbl(skew[i]));
                f.insert("kurtosis".into(), dbl(kurt[i]));
                let mut c = Map::new();
                let mut r = Map::new();
                for &j in &order {
                    c.insert(run.names[j].clone(), dbl(cov(i, j)));
                    r.insert(run.names[j].clone(), dbl(corr(i, j)));
                }
                f.insert("covariance".into(), J::Object(c));
                f.insert("correlation".into(), J::Object(r));
                fields.push(J::Object(f));
            }
            o.insert("fields".into(), J::Array(fields));
            J::Object(o)
        }
        (SDef::Rate(r), SSt::Rate { sum }) => {
            let value = sum.value;
            let ratio = match (r.unit, r.ctx) {
                (None, _) | (_, None) => 1.0,
                (Some(u), Some(c)) => match (c.months, u.months()) {
                    (m, Some(um)) if m > 0 => m as f64 / um as f64,
                    (m, None) if m > 0 => match span {
                        Some(key) => {
                            let k = key as i64;
                            (crate::util_fmt::add_months(k, m) - k) as f64 / u.millis()
                        }
                        None => 1.0,
                    },
                    _ => c.interval / u.millis(),
                },
            };
            json!({ "value": dbl(value / ratio) })
        }
        _ => J::Null,
    }
}

#[cfg(test)]
mod merge_tests {
    use super::Running;

    fn run(names: &[&str], rows: &[&[f64]]) -> Running {
        let mut r = Running::default();
        for v in rows {
            r.add(names, v);
        }
        r
    }

    #[test]
    fn merge_matches_fields_by_name() {
        let mut a = run(&["x", "y"], &[&[1.0, 10.0], &[2.0, 20.0]]);
        let b = run(&["y"], &[&[30.0]]);
        a.merge(b);
        assert_eq!(a.names, vec!["x".to_string(), "y".to_string()]);
        assert_eq!(a.counts, vec![2, 3]);
        assert_eq!(a.sums, vec![3.0, 60.0]);
        // other order of the same fields
        let mut c = run(&["x", "y"], &[&[1.0, 10.0]]);
        c.merge(run(&["y", "x"], &[&[20.0, 2.0]]));
        assert_eq!(c.sums, vec![3.0, 30.0]);
    }
}
