//! A script that was checked: types are resolved, variables have places, casts are written out.
use std::cell::Cell;
use std::rc::Rc;

use super::regex::Regex;
use super::types::{Class, Member, Prim, Ty};
use super::V;

pub struct X {
    pub at: u32,
    pub k: Xk,
}

impl X {
    /// What a cast that changes nothing is of.
    pub fn bare(&self) -> &X {
        match &self.k {
            Xk::Here(a) => a.bare(),
            _ => self,
        }
    }
}

/// The place of a variable in its function.
pub type Slot = u32;

/// What Java calls a variable where it says that it is null: its number among those of its method.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Named {
    pub n: u16,
    pub param: bool,
    /// one from around a lambda
    pub taken: bool,
}

/// What arithmetic is done in.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum N {
    Int,
    Long,
    Float,
    Double,
    Bool,
    /// by what the values are
    Def,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Op {
    Add,
    Sub,
    Mul,
    Div,
    Rem,
    And,
    Or,
    Xor,
    Shl,
    Shr,
    Ushr,
}

impl Op {
    pub fn of(s: &str) -> Option<Op> {
        Some(match s {
            "+" => Op::Add,
            "-" => Op::Sub,
            "*" => Op::Mul,
            "/" => Op::Div,
            "%" => Op::Rem,
            "&" => Op::And,
            "|" => Op::Or,
            "^" => Op::Xor,
            "<<" => Op::Shl,
            ">>" => Op::Shr,
            ">>>" => Op::Ushr,
            _ => return None,
        })
    }

    pub fn sign(self) -> &'static str {
        match self {
            Op::Add => "+",
            Op::Sub => "-",
            Op::Mul => "*",
            Op::Div => "/",
            Op::Rem => "%",
            Op::And => "&",
            Op::Or => "|",
            Op::Xor => "^",
            Op::Shl => "<<",
            Op::Shr => ">>",
            Op::Ushr => ">>>",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Rel {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl Rel {
    pub fn sign(self) -> &'static str {
        match self {
            Rel::Eq => "==",
            Rel::Ne => "!=",
            Rel::Lt => "<",
            Rel::Le => "<=",
            Rel::Gt => ">",
            Rel::Ge => ">=",
        }
    }
}

/// How a value becomes one of another type.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Conv {
    /// a number (boxed or not) as another
    To(Prim),
    /// a value of no known type as a primitive one: whether the script says so, and whether it may be null
    Def(Prim, bool, bool),
    /// as a text; whether the script says so
    Text(bool),
    /// one of a class
    Class(Ty),
    /// a text of one letter as the letter
    Letter,
    /// a letter as a text
    Word,
    /// what it was made of: a value of no known type stays of the type of what it replaces
    Like,
}

/// The method a call of no known type came to last: the class, and what it has there.
#[derive(Default)]
pub struct Site(pub Cell<Option<(Ty, Option<&'static Member>)>>);

pub enum Place {
    Local(Slot),
    /// `x.name` of what has no known type
    Def(X, Rc<str>),
    /// `x[i]` of it
    DefAt(X, X, Ty),
    Array(X, X, Ty),
    List(X, X),
    Map(X, X),
    /// a method that sets it, and the one that reads it
    Bean(X, Option<&'static Member>, &'static Member),
}

/// `x op= y`, `x++`
pub struct Change {
    /// the sides, as they are put together
    pub op: Op,
    /// `None`: texts
    pub n: Option<N>,
    pub before: Option<Conv>,
    pub after: Option<Conv>,
    /// the value before is the result
    pub old: bool,
}

pub enum Xk {
    Lit(V),
    Local(Slot, Named),
    /// what the null-safe access around it is of
    It,
    Conv(Conv, Box<X>),
    /// a cast that changes nothing but has a place (there are none once [`super::place`] was here)
    Here(Box<X>),
    Neg(N, Box<X>),
    /// `+x` of what has no known type
    Plus(Box<X>),
    Flip(N, Box<X>),
    Not(Box<X>),
    Math(Op, N, Box<X>, Box<X>),
    /// texts put together
    Cat(Box<X>, Box<X>),
    /// `true`: by `equals`; numbers and letters by their value
    Cmp(Rel, Option<N>, Box<X>, Box<X>),
    /// `===`; `true`: `!==`
    Same(bool, Box<X>, Box<X>),
    And(Box<X>, Box<X>),
    Or(Box<X>, Box<X>),
    Tern(Box<X>, Box<X>, Box<X>),
    Elvis(Box<X>, Box<X>),
    /// `x?.y`: `y` of [`Xk::It`]
    Safe(Box<X>, Box<X>),
    List(Vec<X>),
    Map(Vec<(X, X)>),
    /// the type of the array, and its sizes
    Array(Ty, Vec<X>),
    ArrayOf(Ty, Vec<X>),
    New(&'static Member, Vec<X>),
    Static(&'static Member, Vec<X>),
    Const(&'static Member),
    Call(Box<X>, &'static Member, Vec<X>),
    /// a call by name, with the types the arguments are known to have
    CallDef(Box<X>, Rc<str>, Vec<X>, Vec<Ty>, Site),
    Get(Box<X>, Rc<str>, Site),
    At(Box<X>, Box<X>, Ty),
    /// of an array of the type
    ArrayAt(Box<X>, Box<X>, Ty),
    ListAt(Box<X>, Box<X>),
    MapAt(Box<X>, Box<X>),
    Length(Box<X>),
    Set(Box<Place>, Option<Change>, Box<X>),
    /// with the variables it takes, there and in it
    Lambda(Rc<Closure>, Vec<(Slot, Slot)>, Option<&'static Class>),
    /// `String::length`: the class and the name; `this::f`: a function of the script
    Ref(Ty, Rc<str>, Option<&'static Class>),
    /// `x::name` of a variable
    RefOf(Box<X>, Rc<str>, Option<&'static Class>),
    RefOwn(u32, Rc<str>, Option<&'static Class>),
    Is(Option<Ty>, Box<X>),
    Pattern(Rc<Regex>),
    /// `x =~ p`; `true`: `==~`
    Find(bool, Box<X>, Box<X>),
    /// a function of the script
    Own(u32, Vec<X>),
    /// one of the context, by its name
    Host(&'static str, Vec<X>),
}

pub struct Closure {
    /// its number in the script
    pub n: u32,
    pub params: Vec<Ty>,
    pub slots: u32,
    pub body: Vec<St>,
    pub at: u32,
}

pub struct Func {
    pub name: Rc<str>,
    pub params: Vec<Ty>,
    pub ret: Ty,
    pub slots: u32,
    pub body: Vec<St>,
}

pub struct St {
    pub at: u32,
    pub k: Stk,
}

pub enum Stk {
    Expr(X),
    Let(Slot, X),
    If(X, Vec<St>, Vec<St>),
    /// `do body while (cond)` if the flag is set
    While(Option<X>, Vec<St>, Option<X>, bool),
    /// over an array or what has an iterator, each made of the type of the variable
    Each(Slot, X, Option<Conv>, Vec<St>),
    Return(Option<X>),
    Break,
    Continue,
    Try(Vec<St>, Vec<(Ty, Slot, Vec<St>)>),
    Throw(X),
    /// (statements that are one where one stands)
    Block(Vec<St>),
}
