//! Vectorized expression engine.
//!
//! An expression is compiled into a list of nodes in evaluation order with hash-consing: identical
//! subexpressions (taking commutativity into account) get a single node and are computed once. For each node
//! its last use is known, after which the buffer returns to the pool, so an expression over
//! thousands of columns keeps only a few vectors in memory: columns are read as a stream, as needed.
//!
//! Null semantics: arithmetic and comparisons with null yield null; division by zero yields null;
//! AND/OR — three-valued logic; `If(c, a, b)` picks `b` when `c` is false or null.
use crate::scan::SegmentView;
use rdb_codec::Bitmap;
use rdb_common::{Error, Result};
use std::collections::HashMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CmpOp {
    Lt,
    Le,
    Gt,
    Ge,
    Eq,
    Ne,
}

pub enum Expr {
    Col(u32),
    Lit(f64),
    Null,
    Add(Box<Expr>, Box<Expr>),
    Sub(Box<Expr>, Box<Expr>),
    Mul(Box<Expr>, Box<Expr>),
    /// Guarded division: divisor 0 → null.
    Div(Box<Expr>, Box<Expr>),
    Neg(Box<Expr>),
    Cmp(CmpOp, Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    If(Box<Expr>, Box<Expr>, Box<Expr>),
    IsNull(Box<Expr>),
    Coalesce(Box<Expr>, Box<Expr>),
}

#[allow(clippy::should_implement_trait)]
impl Expr {
    pub fn col(id: u32) -> Expr {
        Expr::Col(id)
    }
    pub fn lit(v: f64) -> Expr {
        Expr::Lit(v)
    }
    pub fn add(self, o: Expr) -> Expr {
        Expr::Add(Box::new(self), Box::new(o))
    }
    pub fn sub(self, o: Expr) -> Expr {
        Expr::Sub(Box::new(self), Box::new(o))
    }
    pub fn mul(self, o: Expr) -> Expr {
        Expr::Mul(Box::new(self), Box::new(o))
    }
    pub fn div(self, o: Expr) -> Expr {
        Expr::Div(Box::new(self), Box::new(o))
    }
    pub fn neg(self) -> Expr {
        Expr::Neg(Box::new(self))
    }
    pub fn cmp(self, op: CmpOp, o: Expr) -> Expr {
        Expr::Cmp(op, Box::new(self), Box::new(o))
    }
    pub fn and(self, o: Expr) -> Expr {
        Expr::And(Box::new(self), Box::new(o))
    }
    pub fn or(self, o: Expr) -> Expr {
        Expr::Or(Box::new(self), Box::new(o))
    }
    pub fn not(self) -> Expr {
        Expr::Not(Box::new(self))
    }
    pub fn is_null(self) -> Expr {
        Expr::IsNull(Box::new(self))
    }
    pub fn coalesce(self, o: Expr) -> Expr {
        Expr::Coalesce(Box::new(self), Box::new(o))
    }
    pub fn if_else(c: Expr, a: Expr, b: Expr) -> Expr {
        Expr::If(Box::new(c), Box::new(a), Box::new(b))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Op {
    Col(u32),
    Lit(u64),
    Null,
    Add,
    Sub,
    Mul,
    Div,
    Neg,
    Cmp(CmpOp),
    And,
    Or,
    Not,
    If,
    IsNull,
    Coalesce,
}

const NONE: u32 = u32::MAX;

#[derive(Clone, Debug)]
struct Node {
    op: Op,
    args: [u32; 3],
    is_bool: bool,
    last_use: usize,
}

#[derive(Clone, Debug)]
pub struct CompiledExpr {
    nodes: Vec<Node>,
    columns: Vec<u32>,
    max_live: usize,
}

struct Builder {
    nodes: Vec<Node>,
    seen: HashMap<(Op, [u32; 3]), u32>,
}

impl Builder {
    fn intern(&mut self, op: Op, mut args: [u32; 3], is_bool: bool) -> u32 {
        // commutative operations: argument order does not matter when looking for a common subexpression
        if matches!(
            op,
            Op::Add | Op::Mul | Op::And | Op::Or | Op::Cmp(CmpOp::Eq) | Op::Cmp(CmpOp::Ne)
        ) && args[0] > args[1]
        {
            args.swap(0, 1);
        }
        if let Some(i) = self.seen.get(&(op, args)) {
            return *i;
        }
        let i = self.nodes.len() as u32;
        self.nodes.push(Node {
            op,
            args,
            is_bool,
            last_use: 0,
        });
        self.seen.insert((op, args), i);
        i
    }

    /// Argument-first tree traversal on an explicit stack: expression depth (a sum of thousands of terms
    /// as a chain is thousands of nodes deep) does not consume the thread stack. The recursive variant overflowed the stack
    /// under AddressSanitizer at just 1000 terms.
    fn add(&mut self, root: &Expr) -> Result<u32> {
        enum Frame<'a> {
            Enter(&'a Expr),
            Exit(&'a Expr),
        }
        const MAX_NODES: usize = 4_000_000;
        let mut stack = vec![Frame::Enter(root)];
        let mut ids: Vec<u32> = Vec::new();
        let mut visited = 0usize;
        while let Some(frame) = stack.pop() {
            match frame {
                Frame::Enter(e) => {
                    visited += 1;
                    if visited > MAX_NODES {
                        return Err(Error::invalid("expression is too large"));
                    }
                    stack.push(Frame::Exit(e));
                    match e {
                        Expr::Col(_) | Expr::Lit(_) | Expr::Null => {}
                        Expr::Add(a, b)
                        | Expr::Sub(a, b)
                        | Expr::Mul(a, b)
                        | Expr::Div(a, b)
                        | Expr::Coalesce(a, b)
                        | Expr::Cmp(_, a, b)
                        | Expr::And(a, b)
                        | Expr::Or(a, b) => {
                            stack.push(Frame::Enter(b));
                            stack.push(Frame::Enter(a));
                        }
                        Expr::Neg(a) | Expr::Not(a) | Expr::IsNull(a) => stack.push(Frame::Enter(a)),
                        Expr::If(c, a, b) => {
                            stack.push(Frame::Enter(b));
                            stack.push(Frame::Enter(a));
                            stack.push(Frame::Enter(c));
                        }
                    }
                }
                Frame::Exit(e) => {
                    let mut pop = |want_bool: Option<bool>, nodes: &Vec<Node>| -> Result<u32> {
                        let i = ids.pop().ok_or_else(|| Error::invalid("malformed expression"))?;
                        match want_bool {
                            Some(true) if !nodes[i as usize].is_bool => {
                                Err(Error::invalid("expected a boolean expression, got numeric"))
                            }
                            Some(false) if nodes[i as usize].is_bool => {
                                Err(Error::invalid("expected a numeric expression, got boolean"))
                            }
                            _ => Ok(i),
                        }
                    };
                    // arguments are popped in reverse order
                    let id = match e {
                        Expr::Col(c) => self.intern(Op::Col(*c), [NONE; 3], false),
                        Expr::Lit(v) => self.intern(Op::Lit(v.to_bits()), [NONE; 3], false),
                        Expr::Null => self.intern(Op::Null, [NONE; 3], false),
                        Expr::Add(..) | Expr::Sub(..) | Expr::Mul(..) | Expr::Div(..) | Expr::Coalesce(..) => {
                            let y = pop(Some(false), &self.nodes)?;
                            let x = pop(Some(false), &self.nodes)?;
                            let op = match e {
                                Expr::Add(..) => Op::Add,
                                Expr::Sub(..) => Op::Sub,
                                Expr::Mul(..) => Op::Mul,
                                Expr::Div(..) => Op::Div,
                                _ => Op::Coalesce,
                            };
                            self.intern(op, [x, y, NONE], false)
                        }
                        Expr::Neg(_) => {
                            let x = pop(Some(false), &self.nodes)?;
                            self.intern(Op::Neg, [x, NONE, NONE], false)
                        }
                        Expr::Cmp(op, ..) => {
                            let y = pop(Some(false), &self.nodes)?;
                            let x = pop(Some(false), &self.nodes)?;
                            self.intern(Op::Cmp(*op), [x, y, NONE], true)
                        }
                        Expr::And(..) | Expr::Or(..) => {
                            let y = pop(Some(true), &self.nodes)?;
                            let x = pop(Some(true), &self.nodes)?;
                            self.intern(
                                if matches!(e, Expr::And(..)) { Op::And } else { Op::Or },
                                [x, y, NONE],
                                true,
                            )
                        }
                        Expr::Not(_) => {
                            let x = pop(Some(true), &self.nodes)?;
                            self.intern(Op::Not, [x, NONE, NONE], true)
                        }
                        Expr::IsNull(_) => {
                            let x = pop(None, &self.nodes)?;
                            self.intern(Op::IsNull, [x, NONE, NONE], true)
                        }
                        Expr::If(..) => {
                            let y = pop(Some(false), &self.nodes)?;
                            let x = pop(Some(false), &self.nodes)?;
                            let c = pop(Some(true), &self.nodes)?;
                            self.intern(Op::If, [c, x, y], false)
                        }
                    };
                    ids.push(id);
                }
            }
        }
        ids.pop().ok_or_else(|| Error::invalid("empty expression"))
    }
}

impl Expr {
    fn kids(&self) -> [Option<&Expr>; 3] {
        match self {
            Expr::Col(_) | Expr::Lit(_) | Expr::Null => [None; 3],
            Expr::Neg(a) | Expr::Not(a) | Expr::IsNull(a) => [Some(a), None, None],
            Expr::Add(a, b)
            | Expr::Sub(a, b)
            | Expr::Mul(a, b)
            | Expr::Div(a, b)
            | Expr::Coalesce(a, b)
            | Expr::Cmp(_, a, b)
            | Expr::And(a, b)
            | Expr::Or(a, b) => [Some(a), Some(b), None],
            Expr::If(c, a, b) => [Some(c), Some(a), Some(b)],
        }
    }
    fn name(&self) -> &'static str {
        match self {
            Expr::Col(_) => "Col",
            Expr::Lit(_) => "Lit",
            Expr::Null => "Null",
            Expr::Add(..) => "Add",
            Expr::Sub(..) => "Sub",
            Expr::Mul(..) => "Mul",
            Expr::Div(..) => "Div",
            Expr::Neg(_) => "Neg",
            Expr::Cmp(..) => "Cmp",
            Expr::And(..) => "And",
            Expr::Or(..) => "Or",
            Expr::Not(_) => "Not",
            Expr::If(..) => "If",
            Expr::IsNull(_) => "IsNull",
            Expr::Coalesce(..) => "Coalesce",
        }
    }
}

// An expression of any depth is compiled and released without recursion, and so it is copied, compared and written.

impl Clone for Expr {
    fn clone(&self) -> Expr {
        let mut stack = vec![(self, false)];
        let mut done: Vec<Expr> = Vec::new();
        while let Some((e, kids_done)) = stack.pop() {
            if !kids_done {
                stack.push((e, true));
                stack.extend(e.kids().into_iter().rev().flatten().map(|k| (k, false)));
                continue;
            }
            // (the last argument is on top)
            let mut pop = || Box::new(done.pop().unwrap_or(Expr::Null));
            let copy = match e {
                Expr::Col(c) => Expr::Col(*c),
                Expr::Lit(v) => Expr::Lit(*v),
                Expr::Null => Expr::Null,
                Expr::Neg(_) => Expr::Neg(pop()),
                Expr::Not(_) => Expr::Not(pop()),
                Expr::IsNull(_) => Expr::IsNull(pop()),
                Expr::If(..) => {
                    let (b, a) = (pop(), pop());
                    Expr::If(pop(), a, b)
                }
                _ => {
                    let (b, a) = (pop(), pop());
                    match e {
                        Expr::Add(..) => Expr::Add(a, b),
                        Expr::Sub(..) => Expr::Sub(a, b),
                        Expr::Mul(..) => Expr::Mul(a, b),
                        Expr::Div(..) => Expr::Div(a, b),
                        Expr::Cmp(op, ..) => Expr::Cmp(*op, a, b),
                        Expr::And(..) => Expr::And(a, b),
                        Expr::Or(..) => Expr::Or(a, b),
                        _ => Expr::Coalesce(a, b),
                    }
                }
            };
            done.push(copy);
        }
        done.pop().unwrap_or(Expr::Null)
    }
}

impl PartialEq for Expr {
    fn eq(&self, other: &Expr) -> bool {
        let mut stack = vec![(self, other)];
        while let Some((a, b)) = stack.pop() {
            let same = match (a, b) {
                (Expr::Col(x), Expr::Col(y)) => x == y,
                (Expr::Lit(x), Expr::Lit(y)) => x == y,
                (Expr::Cmp(x, ..), Expr::Cmp(y, ..)) => x == y,
                _ => std::mem::discriminant(a) == std::mem::discriminant(b),
            };
            if !same {
                return false;
            }
            stack.extend(a.kids().into_iter().flatten().zip(b.kids().into_iter().flatten()));
        }
        true
    }
}

impl std::fmt::Debug for Expr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        enum Part<'a> {
            Node(&'a Expr),
            Text(&'static str),
        }
        let mut stack = vec![Part::Node(self)];
        while let Some(p) = stack.pop() {
            let e = match p {
                Part::Text(t) => {
                    f.write_str(t)?;
                    continue;
                }
                Part::Node(e) => e,
            };
            f.write_str(e.name())?;
            match e {
                Expr::Col(c) => write!(f, "({c})")?,
                Expr::Lit(v) => write!(f, "({v:?})")?,
                Expr::Null => {}
                _ => {
                    f.write_str("(")?;
                    if let Expr::Cmp(op, ..) = e {
                        write!(f, "{op:?}, ")?;
                    }
                    stack.push(Part::Text(")"));
                    for (i, k) in e.kids().into_iter().enumerate().rev() {
                        let Some(k) = k else { continue };
                        stack.push(Part::Node(k));
                        if i > 0 {
                            stack.push(Part::Text(", "));
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

/// Tree release without recursion: the standard `Drop` for nested `Box` is recursive and on a very deep
/// expression would overflow the stack just like recursive compilation.
impl Drop for Expr {
    fn drop(&mut self) {
        fn take(e: &mut Expr, stack: &mut Vec<Expr>) {
            let mut grab = |b: &mut Box<Expr>| {
                if !matches!(**b, Expr::Col(_) | Expr::Lit(_) | Expr::Null) {
                    stack.push(std::mem::replace(&mut **b, Expr::Null));
                }
            };
            match e {
                Expr::Col(_) | Expr::Lit(_) | Expr::Null => {}
                Expr::Add(a, b)
                | Expr::Sub(a, b)
                | Expr::Mul(a, b)
                | Expr::Div(a, b)
                | Expr::Coalesce(a, b)
                | Expr::Cmp(_, a, b)
                | Expr::And(a, b)
                | Expr::Or(a, b) => {
                    grab(a);
                    grab(b);
                }
                Expr::Neg(a) | Expr::Not(a) | Expr::IsNull(a) => grab(a),
                Expr::If(c, a, b) => {
                    grab(c);
                    grab(a);
                    grab(b);
                }
            }
        }
        let mut stack = Vec::new();
        take(self, &mut stack);
        while let Some(mut e) = stack.pop() {
            take(&mut e, &mut stack);
        }
    }
}

impl CompiledExpr {
    pub fn compile(e: &Expr) -> Result<Self> {
        let mut b = Builder {
            nodes: Vec::new(),
            seen: HashMap::new(),
        };
        let root = b.add(e)? as usize;
        let mut nodes = b.nodes;
        // nodes are created in "arguments first" traversal order → the root is the last of the reachable ones
        nodes.truncate(root + 1);
        let n = nodes.len();
        for i in 0..n {
            let args = nodes[i].args;
            for a in args.iter().filter(|a| **a != NONE) {
                nodes[*a as usize].last_use = i;
            }
        }
        nodes[n - 1].last_use = usize::MAX;
        let mut columns: Vec<u32> = nodes
            .iter()
            .filter_map(|x| if let Op::Col(c) = x.op { Some(c) } else { None })
            .collect();
        columns.sort_unstable();
        // maximum simultaneously live vectors — for reserving query memory
        let (mut live, mut max_live) = (0usize, 0usize);
        for i in 0..n {
            live += 1;
            max_live = max_live.max(live);
            let args = nodes[i].args;
            for (k, a) in args.iter().enumerate().filter(|(_, a)| **a != NONE) {
                // the same argument may occur twice (a + a) — it is released once
                if nodes[*a as usize].last_use == i && !args[..k].contains(a) {
                    live = live.saturating_sub(1);
                }
            }
        }
        Ok(CompiledExpr {
            nodes,
            columns,
            max_live,
        })
    }
    pub fn is_bool(&self) -> bool {
        self.nodes.last().is_some_and(|n| n.is_bool)
    }
    /// Columns the expression reads.
    pub fn columns(&self) -> &[u32] {
        &self.columns
    }
    /// Number of nodes after common subexpression elimination.
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }
    /// Maximum simultaneously live vectors during evaluation.
    pub fn max_live(&self) -> usize {
        self.max_live
    }
    /// [`Self::compile`], with the columns checked against the schema: one that is not there is not a column of nulls.
    pub fn compile_for(e: &Expr, schema: &crate::schema::TableSchema) -> Result<CompiledExpr> {
        let c = Self::compile(e)?;
        for id in c.columns() {
            if schema.ty(*id)? == rdb_format::ColType::Keyword {
                return Err(keyword_in_arithmetic(*id));
            }
        }
        Ok(c)
    }
    /// Memory estimate of the evaluator for a block of `rows` rows.
    pub fn memory_estimate(&self, rows: usize) -> usize {
        (self.max_live + 2) * (rows * 8 + rows / 4 + 64)
    }
    pub fn evaluator(&self) -> Evaluator<'_> {
        Evaluator {
            e: self,
            regs: (0..self.nodes.len()).map(|_| Reg::Empty).collect(),
            pool: Vec::new(),
            scratch: Vec::new(),
        }
    }
}

/// Source of block columns for the evaluator.
pub trait ColSource {
    fn rows(&self) -> usize;
    /// Load a column into `out`; return validity (`None` — everything set) or `Loaded::AllNull`.
    fn load(&mut self, col: u32, out: &mut Vec<f64>) -> Result<Loaded>;
}
pub enum Loaded {
    Values(Option<Bitmap>),
    AllNull,
}

fn keyword_in_arithmetic(col: u32) -> Error {
    Error::invalid(format!(
        "column {col} is a keyword column and cannot be used in arithmetic"
    ))
}

struct BlockSource<'a> {
    view: &'a SegmentView,
    block: usize,
}
impl ColSource for BlockSource<'_> {
    fn rows(&self) -> usize {
        self.view.reader.rows_in_block(self.block)
    }
    fn load(&mut self, col: u32, out: &mut Vec<f64>) -> Result<Loaded> {
        let Some(meta) = self.view.reader.column(col)? else {
            return Ok(Loaded::AllNull);
        };
        if meta.ty == rdb_format::ColType::Keyword {
            return Err(keyword_in_arithmetic(col));
        }
        let blk = self.view.reader.block(&meta, self.block)?;
        if blk.all_null() {
            return Ok(Loaded::AllNull);
        }
        rdb_common::stage::timed(rdb_common::stage::Stage::Decode, || blk.decode_f64(out))?;
        Ok(Loaded::Values(blk.validity()))
    }
}

/// Source of "only the selected rows of a block": values are taken by point access to the encoded blocks.
/// Needed when the filter left few rows in a block: decompressing the blocks of all expression columns
/// (and there may be thousands) for them is pointless.
struct GatherSource<'a> {
    view: &'a SegmentView,
    block: usize,
    rows: &'a [u32],
}
impl ColSource for GatherSource<'_> {
    fn rows(&self) -> usize {
        self.rows.len()
    }
    fn load(&mut self, col: u32, out: &mut Vec<f64>) -> Result<Loaded> {
        let Some(meta) = self.view.reader.column(col)? else {
            return Ok(Loaded::AllNull);
        };
        if meta.ty == rdb_format::ColType::Keyword {
            return Err(keyword_in_arithmetic(col));
        }
        let blk = self.view.reader.block(&meta, self.block)?;
        if blk.all_null() {
            return Ok(Loaded::AllNull);
        }
        let n = self.rows.len();
        if blk.gather_f64_dense(self.rows, out) {
            let has_nulls = meta.blocks.get(self.block).is_some_and(|b| b.null_count > 0);
            if !has_nulls {
                return Ok(Loaded::Values(None));
            }
            let valid = Bitmap::from_fn(n, |k| blk.is_valid(self.rows[k] as usize));
            return Ok(Loaded::Values((!valid.all()).then_some(valid)));
        }
        out.clear();
        let mut valid = Bitmap::new(n, true);
        for (k, r) in self.rows.iter().enumerate() {
            match blk.get_f64(*r as usize)? {
                Some(v) => out.push(v),
                None => {
                    out.push(0.0);
                    valid.clear(k);
                }
            }
        }
        Ok(Loaded::Values((!valid.all()).then_some(valid)))
    }
}

/// Columns in memory (tests, naive cross-check).
pub struct SliceSource<'a> {
    pub rows: usize,
    pub cols: &'a dyn Fn(u32, usize) -> Option<f64>,
}
impl ColSource for SliceSource<'_> {
    fn rows(&self) -> usize {
        self.rows
    }
    fn load(&mut self, col: u32, out: &mut Vec<f64>) -> Result<Loaded> {
        out.clear();
        let mut valid = Bitmap::new(self.rows, true);
        for i in 0..self.rows {
            match (self.cols)(col, i) {
                Some(v) => out.push(v),
                None => {
                    out.push(0.0);
                    valid.clear(i);
                }
            }
        }
        Ok(Loaded::Values((!valid.all()).then_some(valid)))
    }
}

enum Reg {
    Empty,
    Num {
        vals: Vec<f64>,
        valid: Option<Bitmap>,
    },
    /// Scalar (literal or null), not materialized into a vector.
    Const(Option<f64>),
    Bool {
        bits: Bitmap,
        valid: Option<Bitmap>,
    },
}

pub struct Evaluator<'a> {
    e: &'a CompiledExpr,
    regs: Vec<Reg>,
    pool: Vec<Vec<f64>>,
    scratch: Vec<f64>,
}

fn and_valid(a: Option<&Bitmap>, b: Option<&Bitmap>) -> Option<Bitmap> {
    match (a, b) {
        (None, None) => None,
        (Some(x), None) | (None, Some(x)) => Some(x.clone()),
        (Some(x), Some(y)) => {
            let mut r = x.clone();
            r.and_assign(y);
            Some(r)
        }
    }
}

macro_rules! zip_num {
    ($a:expr, $b:expr, $out:expr, $n:expr, |$x:ident, $y:ident| $f:expr) => {{
        $out.clear();
        match ($a, $b) {
            (Opnd::V(a), Opnd::V(b)) => $out.extend(a.iter().zip(b.iter()).map(|(&$x, &$y)| $f)),
            (Opnd::V(a), Opnd::C(c)) => {
                let $y = c;
                $out.extend(a.iter().map(|&$x| $f))
            }
            (Opnd::C(c), Opnd::V(b)) => {
                let $x = c;
                $out.extend(b.iter().map(|&$y| $f))
            }
            (Opnd::C(c), Opnd::C(d)) => {
                let ($x, $y) = (c, d);
                $out.resize($n, $f)
            }
        }
    }};
}

#[derive(Clone, Copy)]
enum Opnd<'a> {
    V(&'a [f64]),
    C(f64),
}

impl Opnd<'_> {
    #[inline(always)]
    fn at(&self, i: usize) -> f64 {
        match self {
            Opnd::V(v) => v[i],
            Opnd::C(c) => *c,
        }
    }
}

fn bool_const(n: usize, v: Option<bool>) -> Reg {
    match v {
        Some(b) => Reg::Bool {
            bits: Bitmap::new(n, b),
            valid: None,
        },
        None => Reg::Bool {
            bits: Bitmap::new(n, false),
            valid: Some(Bitmap::new(n, false)),
        },
    }
}

impl Evaluator<'_> {
    fn take_buf(&mut self) -> Vec<f64> {
        self.pool.pop().unwrap_or_default()
    }

    fn release(&mut self, i: usize) {
        if let Reg::Num { vals, .. } = std::mem::replace(&mut self.regs[i], Reg::Empty) {
            self.pool.push(vals);
        }
    }

    /// Evaluate all nodes for one block; the result stays in the root register.
    fn run(&mut self, src: &mut dyn ColSource) -> Result<()> {
        let n = src.rows();
        self.release(self.e.nodes.len() - 1);
        for i in 0..self.e.nodes.len() {
            let node = self.e.nodes[i].clone();
            let [a, b, c] = node.args.map(|x| x as usize);
            let reg = match node.op {
                Op::Lit(bits) => Reg::Const(Some(f64::from_bits(bits))),
                Op::Null => Reg::Const(None),
                Op::Col(col) => {
                    let mut buf = self.take_buf();
                    match src.load(col, &mut buf)? {
                        Loaded::Values(valid) => {
                            if buf.len() != n {
                                return Err(Error::corrupt(format!(
                                    "column {col}: block has {} values, expected {n}",
                                    buf.len()
                                )));
                            }
                            Reg::Num { vals: buf, valid }
                        }
                        Loaded::AllNull => {
                            self.pool.push(buf);
                            Reg::Const(None)
                        }
                    }
                }
                Op::Add | Op::Sub | Op::Mul | Op::Div => {
                    let mut out = self.take_buf();
                    let r = match (&self.regs[a], &self.regs[b]) {
                        (Reg::Const(None), _) | (_, Reg::Const(None)) => None,
                        (Reg::Const(Some(x)), Reg::Const(Some(y))) => Some(Reg::Const(match node.op {
                            Op::Add => Some(x + y),
                            Op::Sub => Some(x - y),
                            Op::Mul => Some(x * y),
                            _ => (*y != 0.0).then(|| x / y),
                        })),
                        (ra, rb) => {
                            let (oa, va) = opnd(ra)?;
                            let (ob, vb) = opnd(rb)?;
                            let mut valid = and_valid(va, vb);
                            match node.op {
                                Op::Add => zip_num!(oa, ob, out, n, |x, y| x + y),
                                Op::Sub => zip_num!(oa, ob, out, n, |x, y| x - y),
                                Op::Mul => zip_num!(oa, ob, out, n, |x, y| x * y),
                                _ => {
                                    // division: with a zero divisor the result is null (placeholder value 0)
                                    zip_num!(oa, ob, out, n, |x, y| if y != 0.0 { x / y } else { 0.0 });
                                    let zeros = match ob {
                                        Opnd::V(v) => v.contains(&0.0),
                                        Opnd::C(y) => y == 0.0,
                                    };
                                    if zeros {
                                        let mut words = vec![0u64; n.div_ceil(64)];
                                        for (w, word) in words.iter_mut().enumerate() {
                                            let base = w * 64;
                                            let mut bits = 0u64;
                                            for k in 0..(n - base).min(64) {
                                                bits |= ((ob.at(base + k) != 0.0) as u64) << k;
                                            }
                                            *word = bits;
                                        }
                                        let mut nz = Bitmap::from_words(words, n);
                                        if let Some(v) = &valid {
                                            nz.and_assign(v);
                                        }
                                        valid = Some(nz);
                                    }
                                }
                            }
                            Some(Reg::Num {
                                vals: std::mem::take(&mut out),
                                valid,
                            })
                        }
                    };
                    match r {
                        Some(r @ Reg::Num { .. }) => r,
                        other => {
                            self.pool.push(out);
                            other.unwrap_or(Reg::Const(None))
                        }
                    }
                }
                Op::Neg => match &self.regs[a] {
                    Reg::Const(c) => Reg::Const(c.map(|x| -x)),
                    Reg::Num { vals, valid } => {
                        let valid = valid.clone();
                        let mut out = self.pool.pop().unwrap_or_default();
                        out.clear();
                        out.extend(vals.iter().map(|x| -x));
                        Reg::Num { vals: out, valid }
                    }
                    _ => return Err(Error::invalid("neg: operand is not numeric")),
                },
                Op::Cmp(op) => match (&self.regs[a], &self.regs[b]) {
                    (Reg::Const(None), _) | (_, Reg::Const(None)) => bool_const(n, None),
                    (ra, rb) => {
                        let (oa, va) = opnd(ra)?;
                        let (ob, vb) = opnd(rb)?;
                        let mut words = vec![0u64; n.div_ceil(64)];
                        macro_rules! cmp_loop {
                            ($f:expr) => {
                                for (w, word) in words.iter_mut().enumerate() {
                                    let mut bits = 0u64;
                                    let base = w * 64;
                                    for k in 0..(n - base).min(64) {
                                        let (x, y): (f64, f64) = (oa.at(base + k), ob.at(base + k));
                                        bits |= ($f(x, y) as u64) << k;
                                    }
                                    *word = bits;
                                }
                            };
                        }
                        match op {
                            CmpOp::Lt => cmp_loop!(|x, y| x < y),
                            CmpOp::Le => cmp_loop!(|x, y| x <= y),
                            CmpOp::Gt => cmp_loop!(|x, y| x > y),
                            CmpOp::Ge => cmp_loop!(|x, y| x >= y),
                            CmpOp::Eq => cmp_loop!(|x, y| x == y),
                            CmpOp::Ne => cmp_loop!(|x, y| x != y),
                        }
                        Reg::Bool {
                            bits: Bitmap::from_words(words, n),
                            valid: and_valid(va, vb),
                        }
                    }
                },
                Op::And | Op::Or => {
                    let (Reg::Bool { bits: ab, valid: av }, Reg::Bool { bits: bb, valid: bv }) =
                        (&self.regs[a], &self.regs[b])
                    else {
                        return Err(Error::invalid("and/or: operands are not boolean"));
                    };
                    // three-valued logic via (true, false) pairs
                    let tf = |bits: &Bitmap, valid: &Option<Bitmap>| {
                        let mut t = bits.clone();
                        let mut f = bits.clone();
                        f.not_assign();
                        if let Some(v) = valid {
                            t.and_assign(v);
                            f.and_assign(v);
                        }
                        (t, f)
                    };
                    let ((at, af), (bt, bf)) = (tf(ab, av), tf(bb, bv));
                    let (mut t, mut f) = (at, af);
                    if node.op == Op::And {
                        t.and_assign(&bt);
                        f.or_assign(&bf);
                    } else {
                        t.or_assign(&bt);
                        f.and_assign(&bf);
                    }
                    let mut valid = t.clone();
                    valid.or_assign(&f);
                    Reg::Bool {
                        bits: t,
                        valid: (!valid.all()).then_some(valid),
                    }
                }
                Op::Not => {
                    let Reg::Bool { bits, valid } = &self.regs[a] else {
                        return Err(Error::invalid("not: operand is not boolean"));
                    };
                    let mut nb = bits.clone();
                    nb.not_assign();
                    if let Some(v) = valid {
                        nb.and_assign(v);
                    }
                    Reg::Bool {
                        bits: nb,
                        valid: valid.clone(),
                    }
                }
                Op::IsNull => match &self.regs[a] {
                    Reg::Const(c) => bool_const(n, Some(c.is_none())),
                    Reg::Num { valid, .. } | Reg::Bool { valid, .. } => match valid {
                        None => bool_const(n, Some(false)),
                        Some(v) => {
                            let mut b = v.clone();
                            b.not_assign();
                            Reg::Bool { bits: b, valid: None }
                        }
                    },
                    Reg::Empty => return Err(Error::invalid("is_null: operand missing")),
                },
                Op::If | Op::Coalesce => {
                    // pick[i] = take the first operand
                    let (x, y, pick) = if node.op == Op::If {
                        let Reg::Bool { bits, valid } = &self.regs[a] else {
                            return Err(Error::invalid("if: condition is not boolean"));
                        };
                        let mut p = bits.clone();
                        if let Some(v) = valid {
                            p.and_assign(v);
                        }
                        (b, c, p)
                    } else {
                        let p = match &self.regs[a] {
                            Reg::Const(c) => Bitmap::new(n, c.is_some()),
                            Reg::Num { valid, .. } => valid.clone().unwrap_or_else(|| Bitmap::new(n, true)),
                            _ => return Err(Error::invalid("coalesce: operand is not numeric")),
                        };
                        (a, b, p)
                    };
                    let (ox, vx) = opnd_or_null(&self.regs[x])?;
                    let (oy, vy) = opnd_or_null(&self.regs[y])?;
                    let mut out = self.pool.pop().unwrap_or_default();
                    // selection by bitmap words: no per-element bit access, a branch-free loop
                    out.clear();
                    out.resize(n, 0.0);
                    let pw = pick.words();
                    macro_rules! select {
                        ($a:expr, $b:expr) => {
                            for (w, chunk) in out.chunks_mut(64).enumerate() {
                                let (bits, base) = (pw[w], w * 64);
                                for (k, o) in chunk.iter_mut().enumerate() {
                                    let (x, y): (f64, f64) = ($a(base + k), $b(base + k));
                                    *o = if (bits >> k) & 1 == 1 { x } else { y };
                                }
                            }
                        };
                    }
                    match (ox, oy) {
                        (Opnd::V(a), Opnd::V(b)) => select!(|i: usize| a[i], |i: usize| b[i]),
                        (Opnd::V(a), Opnd::C(c)) => select!(|i: usize| a[i], |_| c),
                        (Opnd::C(c), Opnd::V(b)) => select!(|_| c, |i: usize| b[i]),
                        (Opnd::C(c), Opnd::C(d)) => select!(|_| c, |_| d),
                    }
                    let words: Vec<u64> = pw
                        .iter()
                        .enumerate()
                        .map(|(w, p)| (p & vx.word(w)) | (!p & vy.word(w)))
                        .collect();
                    let valid = Bitmap::from_words(words, n);
                    Reg::Num {
                        vals: out,
                        valid: (!valid.all()).then_some(valid),
                    }
                }
            };
            self.regs[i] = reg;
            for arg in node.args.iter().filter(|x| **x != NONE) {
                if self.e.nodes[*arg as usize].last_use == i {
                    self.release(*arg as usize);
                }
            }
        }
        Ok(())
    }

    /// Evaluate a numeric expression on an arbitrary source: (values, validity).
    pub fn eval_num(&mut self, src: &mut dyn ColSource) -> Result<(&[f64], Option<&Bitmap>)> {
        if self.e.is_bool() {
            return Err(Error::invalid("expected a numeric expression"));
        }
        let n = src.rows();
        self.run(src)?;
        let root = self.e.nodes.len() - 1;
        if let Reg::Const(c) = &self.regs[root] {
            let c = *c;
            self.scratch = self.take_buf();
            self.scratch.clear();
            self.scratch.resize(n, c.unwrap_or(0.0));
            self.regs[root] = Reg::Num {
                vals: std::mem::take(&mut self.scratch),
                valid: c.is_none().then(|| Bitmap::new(n, false)),
            };
        }
        match &self.regs[root] {
            Reg::Num { vals, valid } => Ok((vals, valid.as_ref())),
            _ => Err(Error::invalid("expression did not produce a numeric vector")),
        }
    }

    /// Boolean expression: a map of rows where the result is true (null → false).
    pub fn eval_bool(&mut self, src: &mut dyn ColSource) -> Result<Bitmap> {
        if !self.e.is_bool() {
            return Err(Error::invalid("expected a boolean expression"));
        }
        self.run(src)?;
        match &self.regs[self.e.nodes.len() - 1] {
            Reg::Bool { bits, valid } => {
                let mut b = bits.clone();
                if let Some(v) = valid {
                    b.and_assign(v);
                }
                Ok(b)
            }
            _ => Err(Error::invalid("expression did not produce a boolean vector")),
        }
    }

    /// Evaluate the expression only for the listed rows of a block (numbers within the block, ascending):
    /// columns are read by point access, without decompressing blocks. The result is one value per row in `rows`.
    pub fn eval_num_rows(
        &mut self,
        view: &SegmentView,
        block: usize,
        rows: &[u32],
    ) -> Result<(&[f64], Option<&Bitmap>)> {
        self.eval_num(&mut GatherSource { view, block, rows })
    }
    pub fn eval_num_block(&mut self, view: &SegmentView, block: usize) -> Result<(&[f64], Option<&Bitmap>)> {
        self.eval_num(&mut BlockSource { view, block })
    }
    pub fn eval_bool_block(&mut self, view: &SegmentView, block: usize) -> Result<Bitmap> {
        self.eval_bool(&mut BlockSource { view, block })
    }
}

fn opnd(r: &Reg) -> Result<(Opnd<'_>, Option<&Bitmap>)> {
    match r {
        Reg::Num { vals, valid } => Ok((Opnd::V(vals), valid.as_ref())),
        Reg::Const(Some(c)) => Ok((Opnd::C(*c), None)),
        _ => Err(Error::invalid("operand is not a numeric vector")),
    }
}

enum Validity<'a> {
    All,
    None,
    Map(&'a Bitmap),
}
impl Validity<'_> {
    /// Word `w` of the set-ness bitmap (64 rows).
    #[inline]
    fn word(&self, w: usize) -> u64 {
        match self {
            Validity::All => !0,
            Validity::None => 0,
            Validity::Map(b) => b.words().get(w).copied().unwrap_or(0),
        }
    }
}

fn opnd_or_null(r: &Reg) -> Result<(Opnd<'_>, Validity<'_>)> {
    match r {
        Reg::Num { vals, valid } => Ok((Opnd::V(vals), valid.as_ref().map_or(Validity::All, Validity::Map))),
        Reg::Const(Some(c)) => Ok((Opnd::C(*c), Validity::All)),
        Reg::Const(None) => Ok((Opnd::C(0.0), Validity::None)),
        _ => Err(Error::invalid("operand is not numeric")),
    }
}

/// Scalar (row-by-row) evaluation — the reference for cross-checking the vector engine.
pub fn eval_scalar(e: &Expr, col: &dyn Fn(u32) -> Option<f64>) -> ScalarVal {
    use ScalarVal::*;
    let num = |x: &Expr| match eval_scalar(x, col) {
        Num(v) => v,
        Bool(_) => None,
    };
    let boolean = |x: &Expr| match eval_scalar(x, col) {
        Bool(v) => v,
        Num(_) => None,
    };
    match e {
        Expr::Col(c) => Num(col(*c)),
        Expr::Lit(v) => Num(Some(*v)),
        Expr::Null => Num(None),
        Expr::Add(a, b) => Num(num(a).zip(num(b)).map(|(x, y)| x + y)),
        Expr::Sub(a, b) => Num(num(a).zip(num(b)).map(|(x, y)| x - y)),
        Expr::Mul(a, b) => Num(num(a).zip(num(b)).map(|(x, y)| x * y)),
        Expr::Div(a, b) => Num(num(a).zip(num(b)).and_then(|(x, y)| (y != 0.0).then(|| x / y))),
        Expr::Neg(a) => Num(num(a).map(|x| -x)),
        Expr::Cmp(op, a, b) => Bool(num(a).zip(num(b)).map(|(x, y)| match op {
            CmpOp::Lt => x < y,
            CmpOp::Le => x <= y,
            CmpOp::Gt => x > y,
            CmpOp::Ge => x >= y,
            CmpOp::Eq => x == y,
            CmpOp::Ne => x != y,
        })),
        Expr::And(a, b) => Bool(match (boolean(a), boolean(b)) {
            (Some(false), _) | (_, Some(false)) => Some(false),
            (Some(true), Some(true)) => Some(true),
            _ => None,
        }),
        Expr::Or(a, b) => Bool(match (boolean(a), boolean(b)) {
            (Some(true), _) | (_, Some(true)) => Some(true),
            (Some(false), Some(false)) => Some(false),
            _ => None,
        }),
        Expr::Not(a) => Bool(boolean(a).map(|x| !x)),
        Expr::IsNull(a) => Bool(Some(match eval_scalar(a, col) {
            Num(v) => v.is_none(),
            Bool(v) => v.is_none(),
        })),
        Expr::If(c, a, b) => Num(if boolean(c) == Some(true) { num(a) } else { num(b) }),
        Expr::Coalesce(a, b) => Num(num(a).or_else(|| num(b))),
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ScalarVal {
    Num(Option<f64>),
    Bool(Option<bool>),
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn c(i: u32) -> Expr {
        Expr::col(i)
    }

    #[test]
    fn cse_and_liveness() {
        // (a/b) is used three times, including with swapped arguments of commutative operations
        let r = c(0).div(c(1));
        let e = r.clone().add(c(2)).mul(c(2).add(r.clone())).sub(r);
        let ce = CompiledExpr::compile(&e).unwrap();
        // nodes: a, b, a/b, c, (a/b)+c, mul, sub = 7 (without CSE it would be 13)
        assert_eq!(ce.node_count(), 7);
        assert_eq!(ce.columns(), &[0, 1, 2]);
        // sum of 1000 ratios: few live vectors, although there are 2000 columns
        let mut big = c(0).div(c(1));
        for i in 1..1000 {
            big = big.add(c(2 * i).div(c(2 * i + 1)));
        }
        let ce = CompiledExpr::compile(&big).unwrap();
        assert_eq!(ce.columns().len(), 2000);
        assert!(ce.max_live() <= 4, "max_live = {}", ce.max_live());
        assert!(
            CompiledExpr::compile(&c(0).add(c(1).cmp(CmpOp::Lt, c(2)))).is_err(),
            "type: number + bool"
        );
        assert!(CompiledExpr::compile(&c(0).and(c(1))).is_err());
    }

    #[test]
    fn division_by_zero_is_null() {
        let e = c(0).div(c(1));
        let ce = CompiledExpr::compile(&e).unwrap();
        let data = [[6.0, 2.0], [1.0, 0.0], [0.0, 0.0], [5.0, -0.0]];
        let f = |col: u32, row: usize| Some(data[row][col as usize]);
        let mut ev = ce.evaluator();
        let (vals, valid) = ev.eval_num(&mut SliceSource { rows: 4, cols: &f }).unwrap();
        let valid = valid.unwrap();
        assert_eq!(vals[0], 3.0);
        assert!(valid.get(0) && !valid.get(1) && !valid.get(2) && !valid.get(3));
        assert!(vals.iter().all(|v| v.is_finite()), "no inf/NaN from division by zero");
    }

    fn arb_expr() -> impl Strategy<Value = Expr> {
        let leaf = prop_oneof![
            (0u32..4).prop_map(Expr::Col),
            (-3i32..4).prop_map(|v| Expr::Lit(v as f64)),
            Just(Expr::Null)
        ];
        leaf.prop_recursive(5, 40, 3, |inner| {
            let b = (inner.clone(), inner.clone(), 0u8..6).prop_map(|(a, b, op)| {
                a.cmp(
                    [CmpOp::Lt, CmpOp::Le, CmpOp::Gt, CmpOp::Ge, CmpOp::Eq, CmpOp::Ne][op as usize],
                    b,
                )
            });
            let b2 = prop_oneof![
                b.clone(),
                (b.clone(), b.clone()).prop_map(|(x, y)| x.and(y)),
                (b.clone(), b.clone()).prop_map(|(x, y)| x.or(y)),
                b.clone().prop_map(|x| x.not()),
                inner.clone().prop_map(|x| x.is_null()),
            ];
            prop_oneof![
                (inner.clone(), inner.clone()).prop_map(|(a, b)| a.add(b)),
                (inner.clone(), inner.clone()).prop_map(|(a, b)| a.sub(b)),
                (inner.clone(), inner.clone()).prop_map(|(a, b)| a.mul(b)),
                (inner.clone(), inner.clone()).prop_map(|(a, b)| a.div(b)),
                inner.clone().prop_map(|a| a.neg()),
                (inner.clone(), inner.clone()).prop_map(|(a, b)| a.coalesce(b)),
                (b2, inner.clone(), inner).prop_map(|(c, a, b)| Expr::if_else(c, a, b)),
            ]
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(400))]
        /// The vector engine matches the row-by-row reference bit for bit, including null.
        #[test]
        fn vector_matches_scalar(e in arb_expr(), rows in proptest::collection::vec(proptest::collection::vec(proptest::option::weighted(0.8, -3i32..4), 4), 1..130)) {
            let f = |col: u32, row: usize| rows[row][col as usize].map(|v| v as f64);
            let ce = CompiledExpr::compile(&e).unwrap();
            let mut ev = ce.evaluator();
            for _pass in 0..2 { // the second pass — with reused buffers
                let (vals, valid) = ev.eval_num(&mut SliceSource { rows: rows.len(), cols: &f }).unwrap();
                for i in 0..rows.len() {
                    let want = match eval_scalar(&e, &|c| f(c, i)) { ScalarVal::Num(v) => v, _ => unreachable!() };
                    let got = valid.is_none_or(|v| v.get(i)).then(|| vals[i]);
                    prop_assert_eq!(got.map(f64::to_bits), want.map(f64::to_bits), "row {} expr {:?}", i, e);
                }
            }
            // and as a boolean condition
            let be = e.clone().cmp(CmpOp::Gt, Expr::lit(0.0)).or(e.clone().is_null());
            let cb = CompiledExpr::compile(&be).unwrap();
            let bits = cb.evaluator().eval_bool(&mut SliceSource { rows: rows.len(), cols: &f }).unwrap();
            for i in 0..rows.len() {
                let want = eval_scalar(&be, &|c| f(c, i)) == ScalarVal::Bool(Some(true));
                prop_assert_eq!(bits.get(i), want);
            }
        }
    }
}
