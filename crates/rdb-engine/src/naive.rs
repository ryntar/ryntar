//! Reference "naive" implementation of operators: row by row, with no indexes, codecs or parallelism.
//! Used by tests to cross-check engine results.
use crate::agg::{AggArg, AggFunc, AggOut, AggSpec, GroupKey};
use crate::expr::{eval_scalar, ScalarVal};
use crate::query::{AggQuery, AggResult, Row, TopNQuery, TopNResult};
use crate::scan::{Bound, Pred};
use crate::schema::{cmp_i64_f64, TableSchema, Value};
use crate::segbuild::{f64_key, i64_key};
use crate::topn::SortBy;
use rdb_format::ColType;
use std::collections::{BTreeMap, HashSet};

/// Two numbers by value.
fn order(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (Value::I64(x), Value::I64(y)) => Some(x.cmp(y)),
        (Value::I64(x), Value::F64(y)) => cmp_i64_f64(*x, *y),
        (Value::F64(x), Value::I64(y)) => cmp_i64_f64(*y, *x).map(|o| o.reverse()),
        (Value::F64(x), Value::F64(y)) => x.partial_cmp(y),
        _ => None,
    }
}

/// In-memory table: rows with values in schema column order.
#[derive(Clone, Debug)]
pub struct NaiveTable {
    pub schema: TableSchema,
    pub rows: Vec<Vec<Value>>,
}

impl NaiveTable {
    fn idx(&self, col: u32) -> usize {
        self.schema
            .columns
            .iter()
            .position(|c| c.id == col)
            .unwrap_or(usize::MAX)
    }
    fn get<'a>(&self, row: &'a [Value], col: u32) -> &'a Value {
        row.get(self.idx(col)).unwrap_or(&Value::Null)
    }
    fn num(&self, row: &[Value], col: u32) -> Option<f64> {
        self.get(row, col).as_f64()
    }

    pub fn matches(&self, row: &[Value], p: &Pred) -> bool {
        let in_bound = |v: &Value, b: &Bound, is_lo: bool| -> bool {
            let ord = match (v, &b.value) {
                (Value::Str(a), Value::Str(c)) => a.as_slice().cmp(c.as_slice()),
                (a, c) => match order(a, c) {
                    Some(o) => o,
                    None => return false,
                },
            };
            use std::cmp::Ordering::*;
            match (ord, is_lo) {
                (Equal, _) => b.inclusive,
                (Greater, true) | (Less, false) => true,
                _ => false,
            }
        };
        let eq = |v: &Value, w: &Value| match (v, w) {
            (Value::Null, _) | (_, Value::Null) => false,
            (Value::Str(a), Value::Str(b)) => a == b,
            (a, b) => order(a, b) == Some(std::cmp::Ordering::Equal),
        };
        match p {
            Pred::All => true,
            Pred::Eq(c, v) => eq(self.get(row, *c), v),
            Pred::In(c, vs) => vs.iter().any(|v| eq(self.get(row, *c), v)),
            Pred::Exists(c) => !self.get(row, *c).is_null(),
            Pred::Range { col, lo, hi } => {
                let v = self.get(row, *col);
                !v.is_null()
                    && lo.as_ref().is_none_or(|b| in_bound(v, b, true))
                    && hi.as_ref().is_none_or(|b| in_bound(v, b, false))
            }
            Pred::And(ps) => ps.iter().all(|p| self.matches(row, p)),
            Pred::Or(ps) => ps.iter().any(|p| self.matches(row, p)),
            Pred::Not(p) => !self.matches(row, p),
            Pred::Expr(e) => eval_scalar(e, &|c| self.num(row, c)) == ScalarVal::Bool(Some(true)),
        }
    }

    pub fn topn(&self, q: &TopNQuery) -> TopNResult {
        let dk = self.schema.doc_key;
        let int_sort = matches!(&q.sort.by, SortBy::Col(c) if self.schema.ty(*c).ok() == Some(ColType::I64));
        // (null-group rank, sort key, document key, row index)
        let mut items: Vec<(u8, u64, Vec<u8>, usize)> = Vec::new();
        for (i, row) in self.rows.iter().enumerate() {
            if !self.matches(row, &q.filter) {
                continue;
            }
            let key: Option<u64> = match &q.sort.by {
                SortBy::Col(c) => match self.get(row, *c) {
                    Value::I64(v) if int_sort => Some(i64_key(*v)),
                    v => v.as_f64().map(f64_key),
                },
                SortBy::Expr(e) => match eval_scalar(e, &|c| self.num(row, c)) {
                    ScalarVal::Num(v) => v.map(f64_key),
                    _ => None,
                },
            };
            let rank = (key.is_none() != q.sort.nulls_first) as u8;
            let ord = key.map_or(0, |k| if q.sort.desc { !k } else { k });
            items.push((rank, ord, self.get(row, dk).as_bytes().unwrap_or(&[]).to_vec(), i));
        }
        let total = items.len() as u64;
        items.sort();
        let rows = items
            .into_iter()
            .skip(q.offset)
            .take(q.limit)
            .map(|(_, _, key, i)| {
                let row = &self.rows[i];
                let sort_value = match &q.sort.by {
                    SortBy::Col(c) => match self.get(row, *c) {
                        Value::I64(v) if !int_sort => Value::F64(*v as f64),
                        v => v.clone(),
                    },
                    SortBy::Expr(e) => match eval_scalar(e, &|c| self.num(row, c)) {
                        ScalarVal::Num(Some(v)) => Value::F64(v),
                        _ => Value::Null,
                    },
                };
                // the NaN sort value is returned in canonical form (as in the engine)
                let sort_value = match sort_value {
                    Value::F64(v) if v.is_nan() => Value::F64(f64::NAN),
                    v => v,
                };
                Row {
                    key,
                    sort_value,
                    values: q.columns.iter().map(|c| self.get(row, *c).clone()).collect(),
                }
            })
            .collect();
        TopNResult { total, rows }
    }

    /// Aggregations; distinct count is exact (the engine's is approximate, HLL).
    pub fn agg(&self, q: &AggQuery) -> AggResult {
        let mut groups: BTreeMap<GroupKey, Vec<&Vec<Value>>> = BTreeMap::new();
        let mut total = 0;
        for row in &self.rows {
            if self.matches(row, &q.filter) {
                total += 1;
                let key: GroupKey = q
                    .group_by
                    .iter()
                    .map(|g| self.get(row, *g).as_bytes().map(|b| b.to_vec()))
                    .collect();
                groups.entry(key).or_default().push(row);
            }
        }
        if q.group_by.is_empty() && groups.is_empty() {
            groups.insert(Vec::new(), Vec::new());
        }
        let out = groups
            .into_iter()
            .map(|(k, rows)| {
                let vals = q.aggs.iter().map(|a| self.agg_one(a, &rows)).collect();
                (k, vals)
            })
            .collect();
        AggResult { total, groups: out }
    }

    fn agg_one(&self, a: &AggSpec, rows: &[&Vec<Value>]) -> AggOut {
        let int_col = matches!(&a.arg, AggArg::Col(c) if self.schema.ty(*c).ok() == Some(ColType::I64));
        let kw_col = matches!(&a.arg, AggArg::Col(c) if self.schema.ty(*c).ok() == Some(ColType::Keyword));
        if a.arg == AggArg::Star {
            return AggOut::Count(rows.len() as u64);
        }
        let vals: Vec<Value> = rows
            .iter()
            .map(|row| match &a.arg {
                AggArg::Col(c) => self.get(row, *c).clone(),
                AggArg::Expr(e) => match eval_scalar(e, &|c| self.num(row, c)) {
                    ScalarVal::Num(Some(v)) => Value::F64(v),
                    _ => Value::Null,
                },
                AggArg::Star => Value::Null,
            })
            .filter(|v| !v.is_null())
            .collect();
        let n = vals.len() as u64;
        if a.func == AggFunc::Count {
            return AggOut::Count(n);
        }
        if a.func == AggFunc::CountDistinct {
            let set: HashSet<Vec<u8>> = vals
                .iter()
                .map(|v| match v {
                    Value::Str(s) => s.clone(),
                    // integers are distinct by their exact value (no f64 round-trip); the type tag keeps
                    // them apart from the 8-byte float keys below
                    Value::I64(x) => {
                        let mut k = x.to_le_bytes().to_vec();
                        k.push(b'i');
                        k
                    }
                    v => {
                        let f = v.as_f64().unwrap_or(0.0);
                        (if f == 0.0 {
                            0u64
                        } else if f.is_nan() {
                            0x7ff8_0000_0000_0000
                        } else {
                            f.to_bits()
                        })
                        .to_le_bytes()
                        .to_vec()
                    }
                })
                .collect();
            return AggOut::Distinct(set.len() as f64);
        }
        if kw_col {
            return AggOut::Count(n);
        }
        if int_col {
            let iv: Vec<i64> = vals
                .iter()
                .filter_map(|v| if let Value::I64(x) = v { Some(*x) } else { None })
                .collect();
            let sum: i128 = iv.iter().map(|x| *x as i128).sum();
            return match a.func {
                AggFunc::Sum if i64::try_from(sum).is_err() => AggOut::Float(Some(sum as f64)),
                AggFunc::Sum => AggOut::Int((n > 0).then_some(sum as i64)),
                AggFunc::Min => AggOut::Int(iv.iter().min().copied()),
                AggFunc::Max => AggOut::Int(iv.iter().max().copied()),
                AggFunc::Avg => AggOut::Float((n > 0).then(|| sum as f64 / n as f64)),
                _ => AggOut::Stats {
                    count: n,
                    sum: sum as f64,
                    min: iv.iter().min().map(|x| *x as f64),
                    max: iv.iter().max().map(|x| *x as f64),
                    avg: (n > 0).then(|| sum as f64 / n as f64),
                },
            };
        }
        let fv: Vec<f64> = vals.iter().filter_map(|v| v.as_f64()).collect();
        let sum: f64 = fv.iter().sum();
        let non_nan = fv.iter().copied().filter(|v| !v.is_nan());
        let min = non_nan.clone().fold(None, |m: Option<f64>, v| {
            Some(m.map_or(v, |m| rdb_common::float::lower(m, v)))
        });
        let max = non_nan.fold(None, |m: Option<f64>, v| {
            Some(m.map_or(v, |m| rdb_common::float::higher(m, v)))
        });
        match a.func {
            AggFunc::Sum => AggOut::Float((n > 0).then_some(sum)),
            AggFunc::Min => AggOut::Float(min),
            AggFunc::Max => AggOut::Float(max),
            AggFunc::Avg => AggOut::Float((n > 0).then(|| sum / n as f64)),
            _ => AggOut::Stats {
                count: n,
                sum,
                min,
                max,
                avg: (n > 0).then(|| sum / n as f64),
            },
        }
    }
}
