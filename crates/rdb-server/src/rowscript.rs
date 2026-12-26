//! Scripts that give one value for a row of a segment: those of a `_script` sort and of `script_fields`. Most are an
//! expression, which `script` compiles for that; one with statements, or with parameters that are lists or maps, runs
//! on the engine of `painless` over the same columns.
use crate::error::{EsError, EsResult};
use crate::hitfields::SegBinding;
use crate::index::SegState;
use crate::painless::V;
use crate::query::ShardCtx;
use crate::script::{Program, Val};
use crate::scriptdoc::{Bound, Names};
use serde_json::Value as J;
use std::cell::RefCell;
use std::collections::HashMap;

#[derive(Debug)]
pub enum RowScript {
    Expr(Program, HashMap<String, Val>),
    /// the definition as it was sent
    Full(J),
}

/// A script over the rows of a segment.
pub enum BoundScript {
    Expr(SegBinding),
    Full(Box<RefCell<Bound>>),
}

impl RowScript {
    pub fn parse(def: &J) -> EsResult<RowScript> {
        let short =
            crate::script::parse_script(def).and_then(|(p, params)| Ok((p.without_vector_functions()?, params)));
        match short {
            Ok((prog, params)) => Ok(RowScript::Expr(prog, params)),
            // (what neither can compile is told in the words of the first)
            Err(e) => match crate::painless::parsed(def) {
                Ok((prog, _)) if prog.resolved(&["params", "_score"]).is_ok() => Ok(RowScript::Full(def.clone())),
                _ => Err(e),
            },
        }
    }

    fn text(def: &J) -> &str {
        let source = def.get("source").or(def.get("inline"));
        def.as_str().or(source.and_then(|s| s.as_str())).unwrap_or_default()
    }

    pub fn uses_score(&self) -> bool {
        match self {
            RowScript::Expr(p, _) => p.uses_score(),
            RowScript::Full(def) => RowScript::text(def).contains("_score"),
        }
    }

    pub fn bind(&self, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<BoundScript> {
        Ok(match self {
            RowScript::Expr(prog, _) => BoundScript::Expr(SegBinding::new(prog, ctx, st)?),
            RowScript::Full(def) => {
                let (prog, params) = crate::painless::parsed(def)?;
                let names = Names::of(prog.doc_reads(), &[&params]);
                let bound = Bound::new(
                    (prog, RowScript::text(def)),
                    V::from_json(&params),
                    &names,
                    ctx,
                    st,
                    false,
                )?;
                BoundScript::Full(Box::new(RefCell::new(bound)))
            }
        })
    }

    /// What the script gives for a row.
    pub fn eval(&self, over: &BoundScript, row: u32, score: f32) -> EsResult<Val> {
        match (self, over) {
            (RowScript::Expr(_, params), BoundScript::Expr(b)) => b.prog.eval(params, &b.row(row, score)),
            (_, BoundScript::Full(b)) => self.run(b, row, score, |v| {
                Ok(match v {
                    V::Null => Val::Null,
                    V::Bool(b) => Val::Bool(b),
                    V::Int(n) => Val::Num(n as f64),
                    V::Num(x) => Val::Num(x),
                    V::Str(s) => Val::Str(s.to_string()),
                    v => match v.checked_json()? {
                        J::Number(n) => Val::Num(n.as_f64().unwrap_or(f64::NAN)),
                        J::String(s) => Val::Str(s),
                        v => Val::Str(v.to_string()),
                    },
                })
            }),
            _ => Err(EsError::new(500, "exception", "a script bound as another one")),
        }
    }

    /// The values of a script field: those of a list are the values of the field.
    pub fn values(&self, over: &BoundScript, row: u32, score: f32, shown: impl FnOnce(&Val) -> J) -> EsResult<Vec<J>> {
        match over {
            BoundScript::Expr(_) => Ok(vec![shown(&self.eval(over, row, score)?)]),
            BoundScript::Full(b) => self.run(b, row, score, |v| {
                Ok(match v.checked_json()? {
                    J::Array(a) => a,
                    v => vec![v],
                })
            }),
        }
    }

    fn run<T>(&self, bound: &RefCell<Bound>, row: u32, score: f32, read: impl FnOnce(V) -> EsResult<T>) -> EsResult<T> {
        let RowScript::Full(def) = self else {
            return Err(EsError::new(500, "exception", "a script bound as another one"));
        };
        let mut b = bound.borrow_mut();
        crate::api::guarded_reading(|| {
            b.go(row, score)?;
            read(b.step()?)
        })
        .map_err(|e| crate::scriptdoc::explained(e, RowScript::text(def), "painless"))
    }
}
