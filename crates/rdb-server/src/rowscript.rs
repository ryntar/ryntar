//! The scripts of a search that run over the rows of a segment: those of queries, of the score, of a sort and of
//! `script_fields`.
//!
//! What a script means, and what is wrong with it, is what [`crate::painless`] says. A script that is only arithmetic over
//! columns of numbers is computed by [`crate::script`] for many rows at once; a row where that is not exact, or an error,
//! goes to the other. (The `expression` language has no other form.)
use crate::error::{EsError, EsResult};
use crate::hitfields::SegBinding;
use crate::index::SegState;
use crate::painless::{self, context::Context, plan::Plain, V};
use crate::query::ShardCtx;
use crate::script::{Doubles, Fast, Script, Val};
use crate::scriptdoc::{Bound, Names, SegCols};
use serde_json::{json, Value as J};
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::{Arc, Weak};

/// What the error of a query begins with that cannot be made on a shard.
pub const NO_QUERY: &str = "failed to create query: ";

/// The error `e` of a query that a shard cannot make.
pub fn no_query(e: EsError) -> EsError {
    let mut q = EsError::new(400, "query_shard_exception", format!("{NO_QUERY}{}", e.reason));
    q.extra.push(("caused_by".into(), J::Object(e.cause())));
    q
}

/// A script as a request gives it.
#[derive(Debug)]
pub struct RowScript {
    /// (an object)
    def: J,
    params: J,
    context: &'static Context,
    names: Names,
    /// it reads `_score`
    pub scores: bool,
    /// in the smaller language, where it is of it
    old: Option<Script>,
    lang: Lang,
}

#[derive(Debug, PartialEq)]
enum Lang {
    Painless,
    /// one that is stored: what the smaller language made of it before 1.4 still holds where the other has an error
    Stored,
    Expression,
}

impl RowScript {
    /// `context`: where it runs, which decides what it may use and what it returns.
    pub fn parse(def: &J, context: &'static Context) -> EsResult<RowScript> {
        let def = match def {
            J::String(s) => json!({ "source": s }),
            J::Object(_) => def.clone(),
            // (what it is not is told where Painless reads it)
            _ => {
                return Err(painless::parsed_for(def, context)
                    .err()
                    .unwrap_or_else(|| EsError::parsing("[script] malformed")))
            }
        };
        let score = std::ptr::eq(context, &painless::context::SCORES);
        let small = || match score {
            true => Script::parse(&def),
            false => Script::parse_plain(&def),
        };
        if def["lang"].as_str() == Some("expression") {
            let old = small()?;
            return Ok(RowScript {
                params: J::Null,
                context,
                names: Names::default(),
                scores: old.prog.uses_score(),
                old: Some(old),
                lang: Lang::Expression,
                def,
            });
        }
        let (prog, params) = painless::parsed_for(&def, context)?;
        Ok(RowScript {
            names: Names {
                own: def.get(painless::OWN).is_some(),
                ..Names::of_program(&prog, &[&params])
            },
            scores: prog.name("_score").is_some(),
            old: small().ok(),
            lang: match def.get(painless::STORED).is_some() {
                true => Lang::Stored,
                false => Lang::Painless,
            },
            params,
            context,
            def,
        })
    }

    pub fn of(def: &J, context: &'static Context) -> EsResult<Arc<RowScript>> {
        RowScript::parse(def, context).map(Arc::new)
    }

    /// Whether a script of the `intervals` query accepts one.
    pub fn interval(&self, start: i32, end: i32, gaps: i32) -> EsResult<bool> {
        let prog = painless::program_for(&self.def, self.context)?;
        let vars: Vec<_> = prog
            .name("interval")
            .map(|n| (n, V::interval(start, end, gaps)))
            .into_iter()
            .collect();
        match crate::api::guarded_reading(|| prog.step(&vars, &V::Null, &mut Vec::new(), None))? {
            V::Bool(b) => Ok(b),
            _ => Ok(false),
        }
    }

    /// The script of a query. (Elasticsearch compiles it on the shards, where it makes the query.)
    pub fn of_query(def: &J, context: &'static Context) -> EsResult<Arc<RowScript>> {
        RowScript::of(def, context).map_err(|e| {
            let shard = e.typ == "script_exception" || e.reason.starts_with("script_lang not supported");
            if !shard {
                return e;
            }
            no_query(e)
        })
    }

    pub fn bind(self: &Arc<Self>, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<SegScript> {
        self.bind_with(ctx, st, &[])
    }

    /// The script over a segment, with more parameters.
    pub fn bind_with(
        self: &Arc<Self>,
        ctx: &ShardCtx<'_>,
        st: &SegState,
        more: &[(&'static str, i64)],
    ) -> EsResult<SegScript> {
        let exact = self.lang != Lang::Expression;
        // (the smaller language knows fewer kinds of fields)
        let old = self.old.as_ref().map(|s| {
            let (mut prog, mut params) = (s.prog.clone(), s.params.clone());
            for (name, v) in more {
                params.insert(name.to_string(), Val::Num(*v as f64));
            }
            prog.integers(more.iter().map(|m| m.0.to_string()));
            SegBinding::new(&prog, ctx, st).map(|b| (b, params))
        });
        let old = match (old, exact) {
            (Some(Err(e)), false) => return Err(e),
            (old, _) => old.and_then(Result::ok),
        };
        let fast = old
            .as_ref()
            .and_then(|(b, params)| b.prog.fast(params, &|f| b.fast_col(f), exact));
        #[cfg(test)]
        let fast = fast.filter(|_| !crate::scriptdoc::NO_PLANS.load(std::sync::atomic::Ordering::Relaxed));
        let cols = match exact {
            true => Some((Arc::new(SegCols::bind(&self.names, ctx, st)?), st.seg.clone())),
            false => None,
        };
        Ok(SegScript {
            fast,
            old: old.filter(|_| self.lang != Lang::Painless),
            cols,
            of: self.clone(),
            more: more.to_vec(),
            here: Arc::new(()),
            home: std::thread::current().id(),
        })
    }

    /// Whether the numbers of the field are fractions.
    fn fractions(ctx: &ShardCtx<'_>, field: &str) -> bool {
        ctx.mapping.get(field).is_some_and(|f| f.ty.is_float())
    }

    /// What the script, bound to a segment, gives for a row, as a hit shows it: the values of a list are the values of
    /// the field.
    pub fn shown(&self, s: &SegScript, ctx: &ShardCtx<'_>, row: u32, score: f32) -> EsResult<Vec<J>> {
        if self.lang == Lang::Expression {
            let v = s.old_value(row, score)?;
            let shown = Doubles::of(&self.def)?.json(&v, &|f| RowScript::fractions(ctx, f));
            return Ok(vec![shown]);
        }
        let v = s.on(|b| s.value(b, row, score))?;
        match v {
            V::List(_) | V::Set(_) | V::View(..) | V::Vals(_) => match v.checked_json()? {
                J::Array(l) => Ok(l),
                one => Ok(vec![one]),
            },
            // (the answer of Elasticsearch has no way to write one)
            V::Char(_) => Ok(vec![json!("<unserializable>")]),
            v => Ok(vec![v.checked_json()?]),
        }
    }
}

/// (tests: the scripts [`SegScript::numbers`] ran, and whether as arithmetic alone)
#[cfg(test)]
pub static RAN: rdb_common::sync::Mutex<Vec<(String, bool)>> = rdb_common::sync::Mutex::new(Vec::new());

/// How many rows a thread takes at once.
pub const PIECE: usize = 4096;

/// A script over a segment. (It may be asked from several threads: each has the variables of its own.)
pub struct SegScript {
    /// for many rows at once
    pub fast: Option<Fast>,
    old: Option<(SegBinding, HashMap<String, Val>)>,
    cols: Option<(Arc<SegCols>, Arc<crate::index::Seg>)>,
    of: Arc<RowScript>,
    more: Vec<(&'static str, i64)>,
    here: Arc<()>,
    /// The thread it was made on, which is the one that ends it.
    home: std::thread::ThreadId,
}

/// The scripts a thread runs, each with the script over a segment it is of. Only the thread at whose hands that one ends
/// keeps them from one call to the next: others would hold the segment, and the files of an index that was deleted,
/// until they had a script again.
type Open = Vec<(Weak<()>, Bound)>;

thread_local! {
    static OPEN: RefCell<Open> = const { RefCell::new(Vec::new()) };
}

impl Drop for SegScript {
    fn drop(&mut self) {
        let me = Arc::as_ptr(&self.here);
        let _ = OPEN.try_with(|o| {
            if let Ok(mut o) = o.try_borrow_mut() {
                o.retain(|(w, _)| w.as_ptr() != me && w.strong_count() > 0);
            }
        });
    }
}

impl SegScript {
    /// The script with variables of its own; `None` where there is only the smaller language.
    fn open(&self) -> EsResult<Option<Bound>> {
        let Some((cols, seg)) = &self.cols else { return Ok(None) };
        let (prog, _) = painless::parsed_for(&self.of.def, self.of.context)?;
        let params = V::params(&self.of.params);
        if let V::Map(m) = &params {
            for (name, v) in &self.more {
                m.inside()?.insert(*name, V::I32(*v as i32));
            }
        }
        Bound::over(prog, params, cols.clone(), seg.clone(), false).map(Some)
    }

    /// Runs `f` with the script as this thread has it open. Many rows are best asked for in one `f`, and must be where
    /// several threads share the work: each opens it anew.
    pub fn on<T>(&self, f: impl FnOnce(&mut Option<Bound>) -> EsResult<T>) -> EsResult<T> {
        let me = Arc::as_ptr(&self.here);
        let there = OPEN.with_borrow_mut(|o| {
            let i = o.iter().position(|(w, _)| w.as_ptr() == me)?;
            Some(o.swap_remove(i).1)
        });
        let mut bound = match there {
            Some(b) => Some(b),
            None => self.open()?,
        };
        let out = crate::api::guarded_reading(|| f(&mut bound));
        if let Some(b) = bound.filter(|_| std::thread::current().id() == self.home) {
            OPEN.with_borrow_mut(|o| {
                o.retain(|(w, _)| w.strong_count() > 0);
                o.push((Arc::downgrade(&self.here), b));
            });
        }
        out
    }

    fn old_value(&self, row: u32, score: f32) -> EsResult<Val> {
        match &self.old {
            Some((b, params)) => b.prog.eval(params, &b.row(row, score)),
            None => Ok(Val::Null),
        }
    }

    /// [`SegScript::number`] for many rows, of the scores `score`: the numbers up to the first row the script fails on,
    /// and why it does.
    pub fn numbers(&self, rows: &[u32], score: impl Fn(u32) -> f32) -> (Vec<f64>, Option<EsError>) {
        let mut ok = vec![self.fast.is_some(); rows.len()];
        let mut out = match &self.fast {
            Some(f) => {
                let scores: Vec<f64> = match self.of.scores {
                    true => rows.iter().map(|r| score(*r) as f64).collect(),
                    false => Vec::new(),
                };
                f.eval_many(rows, &scores, &mut ok)
            }
            None => vec![0.0; rows.len()],
        };
        let all = ok.iter().all(|x| *x);
        #[cfg(test)]
        RAN.lock().unwrap().push((self.of.def["source"].to_string(), all));
        if all {
            return (out, None);
        }
        let mut done = 0;
        let failed = self.on(|b| {
            for (i, row) in rows.iter().enumerate() {
                if i % 64 == 0 {
                    crate::util::in_time();
                }
                if !ok[i] {
                    out[i] = self.number(b, *row, score(*row))?;
                }
                done = i + 1;
            }
            Ok(())
        });
        out.truncate(done);
        (out, failed.err())
    }

    /// [`SegScript::numbers`] in pieces of [`PIECE`] rows, on all threads where there are many rows.
    pub fn numbers_apart(&self, rows: &[u32], score: impl Fn(u32) -> f32 + Sync) -> Vec<(Vec<f64>, Option<EsError>)> {
        use rayon::prelude::*;
        // (a script that is run row by row takes some ten times as long as one that is arithmetic)
        let many = if self.fast.is_some() { 1 << 15 } else { 2 * PIECE };
        if rows.len() < many {
            return rows.chunks(PIECE).map(|r| self.numbers(r, &score)).collect();
        }
        let mode = crate::exec::Mode::current();
        rows.par_chunks(PIECE)
            .map(|r| mode.run(|| self.numbers(r, &score)))
            .collect()
    }

    /// What the script returns for a row.
    #[inline]
    pub fn value(&self, bound: &mut Option<Bound>, row: u32, score: f32) -> EsResult<V> {
        let Some(b) = bound else {
            return self.old_value(row, score).map(of_old);
        };
        match b.go(row, score).and_then(|()| b.step()) {
            Err(e) if self.old.is_some() && e.status != 429 => match self.old_value(row, score) {
                Ok(v) => Ok(of_old(v)),
                Err(_) => Err(e),
            },
            out => out,
        }
    }

    /// The same as a number.
    #[inline]
    pub fn number(&self, bound: &mut Option<Bound>, row: u32, score: f32) -> EsResult<f64> {
        if let Some(b) = bound {
            b.go(row, score)?;
            match b.plain() {
                Some(Plain::Num(x)) => return Ok(x),
                Some(Plain::Long(n)) => return Ok(n as f64),
                Some(Plain::Int(n)) => return Ok(n as f64),
                _ => {}
            }
        }
        match self.value(bound, row, score)? {
            V::Num(x) => Ok(x),
            v => painless::as_f64(&v).ok_or_else(|| {
                let what = format!(
                    "runtime error: a script that returns a number is wanted here, got [{}]",
                    v.said().unwrap_or_default()
                );
                EsError::new(400, "script_exception", what)
            }),
        }
    }

    pub fn truth(&self, bound: &mut Option<Bound>, row: u32) -> EsResult<bool> {
        if let Some(b) = bound {
            b.go(row, 0.0)?;
            if let Some(Plain::Bool(b)) = b.plain() {
                return Ok(b);
            }
        }
        match self.value(bound, row, 0.0)? {
            V::Bool(b) => Ok(b),
            // (an expression has only numbers)
            V::Num(x) if bound.is_none() => Ok(x != 0.0),
            v => {
                let what = format!(
                    "runtime error: a filter script must return a boolean, got [{}]",
                    v.said().unwrap_or_default()
                );
                Err(EsError::new(400, "script_exception", what))
            }
        }
    }
}

/// A script over the buckets of an aggregation, whose variables are parameters: `bucket_script`, `bucket_selector`,
/// `moving_fn`.
#[derive(Debug)]
pub struct BucketScript {
    def: J,
    context: &'static Context,
    params: J,
    /// in the smaller language, where it is of it: the only form of an `expression`
    old: Option<crate::script::Source>,
    lang: Lang,
}

/// One that is going to run: with the parameters it has, which it may change.
pub struct BucketRun<'a> {
    of: &'a BucketScript,
    prog: Option<Rc<painless::Program>>,
    old: Option<Rc<crate::script::Program>>,
    params: V,
    room: painless::Room,
}

impl BucketScript {
    pub fn parse(def: &J, context: &'static Context) -> EsResult<BucketScript> {
        let old = crate::script::Source::parse(def).and_then(|s| s.compile().map(|_| s));
        let lang = match def {
            J::Object(o) if o.get("lang").and_then(|l| l.as_str()) == Some("expression") => Lang::Expression,
            J::Object(o) if o.contains_key(painless::STORED) => Lang::Stored,
            _ => Lang::Painless,
        };
        let (old, params) = match lang {
            Lang::Expression => (Some(old?), J::Null),
            // (it is compiled where the buckets are put together)
            _ => (
                old.ok(),
                painless::parsed_for(def, context)
                    .map_err(|e| match e.typ == "script_exception" {
                        true => EsError::reduce_failure(e),
                        false => e,
                    })?
                    .1,
            ),
        };
        Ok(BucketScript {
            def: def.clone(),
            context,
            params,
            old,
            lang,
        })
    }

    pub fn open(&self) -> EsResult<BucketRun<'_>> {
        Ok(BucketRun {
            of: self,
            prog: match self.lang {
                Lang::Expression => None,
                _ => Some(painless::program_for(&self.def, self.context)?),
            },
            old: match (&self.old, &self.lang) {
                (Some(s), Lang::Expression | Lang::Stored) => Some(s.compiled()?),
                _ => None,
            },
            params: V::params(&self.params),
            room: Vec::new(),
        })
    }

    /// The error of the last of `runs`, each with the values it had, in the words Elasticsearch has for a value that is
    /// not there: they depend on the runs before it.
    fn told<'v>(&self, runs: impl Iterator<Item = &'v Vec<(String, Option<f64>)>>, e: EsError) -> EsError {
        let Some(old) = self.old.as_ref().filter(|_| e.typ == "script_exception") else {
            return e;
        };
        let mut vars = old.params.clone();
        let traced = old.runtime_error(
            |see| {
                for run in runs {
                    set_all(&mut vars, run);
                    if !see(&vars) {
                        break;
                    }
                }
            },
            e.clone(),
        );
        // (without a place it knows nothing the script itself did not say)
        match traced.extra.iter().any(|(k, _)| k == "position") || self.lang == Lang::Expression {
            true => traced,
            false => e,
        }
    }
}

fn set_all(vars: &mut HashMap<String, Val>, run: &[(String, Option<f64>)]) {
    for (name, v) in run {
        crate::script::set_var(vars, name, v.map_or(Val::Null, Val::Num));
    }
}

impl BucketRun<'_> {
    /// Runs the script with `given` in place of the parameters of their names; `before`: what it was given before.
    pub fn run(
        &mut self,
        given: &[(String, Option<f64>)],
        before: impl FnOnce() -> Vec<Vec<(String, Option<f64>)>>,
        values: Option<&[f64]>,
    ) -> EsResult<V> {
        let done = crate::api::guarded_reading(|| self.once(given, values));
        done.map_err(|e| {
            let mut runs = before();
            runs.push(given.to_vec());
            self.of.told(runs.iter(), e)
        })
    }

    fn once(&mut self, given: &[(String, Option<f64>)], values: Option<&[f64]>) -> EsResult<V> {
        let old = |p: &crate::script::Program| -> EsResult<V> {
            let mut vars = self.of.old.as_ref().map(|s| s.params.clone()).unwrap_or_default();
            set_all(&mut vars, given);
            // (what the buckets do not give is no number there)
            while let Some(name) = p
                .unknown(&vars)
                .map(String::from)
                .filter(|_| self.of.lang == Lang::Expression)
            {
                vars.insert(name, Val::Num(f64::NAN));
            }
            p.eval(&vars, &crate::script::NoDoc).map(of_old)
        };
        let Some(prog) = &self.prog else {
            return self.old.as_ref().map_or(Ok(V::Null), |p| old(p));
        };
        if let V::Map(m) = &self.params {
            let mut m = m.inside()?;
            for (name, v) in given {
                m.insert(name.as_str(), v.map_or(V::Null, V::Num));
            }
        }
        let mut vars = Vec::with_capacity(2);
        vars.extend(prog.name("params").map(|n| (n, self.params.clone())));
        if let (Some(n), Some(l)) = (prog.name("values"), values) {
            vars.push((n, V::doubles(l)));
        }
        match (prog.step(&vars, &V::Null, &mut self.room, None), &self.old) {
            (Err(e), Some(p)) if e.status != 429 => old(p).map_err(|_| e),
            (out, _) => out,
        }
    }
}

/// A value of the smaller language.
fn of_old(v: Val) -> V {
    match v {
        Val::Num(x) => V::Num(x),
        Val::Int(x) => V::Int(x),
        Val::Bool(b) => V::Bool(b),
        Val::Str(s) => V::str(s),
        Val::Null => V::Null,
        Val::List(l) => V::list(l.iter().map(|x| V::Num(*x)).collect()),
    }
}
