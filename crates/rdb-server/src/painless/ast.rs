//! A script as it is written.
use std::rc::Rc;

pub struct E {
    /// where Elasticsearch sees it: its first word, or the dot or bracket after what it is a part of
    pub at: u32,
    pub k: Ek,
}

/// The name of a type as it is written, its array brackets included.
pub type TyName = Rc<str>;

pub enum Ek {
    Null,
    Bool(bool),
    Int(Box<str>),
    Dec(Box<str>),
    Str(Rc<str>),
    Regex(Box<str>, Box<str>),
    Name(Rc<str>),
    /// `x.name`, `x?.name`
    Dot(Box<E>, Rc<str>, bool),
    /// `x.name(..)`, `x?.name(..)`
    Call(Box<E>, Rc<str>, Vec<E>, bool),
    /// `name(..)`
    Own(Rc<str>, Vec<E>),
    /// `x[i]`
    Brace(Box<E>, Box<E>),
    List(Vec<E>),
    Map(Vec<(E, E)>),
    New(TyName, Vec<E>),
    /// `new int[a][b]`
    NewArray(TyName, Vec<E>),
    /// `new int[] {a, b}`: the type of the array
    ArrayOf(TyName, Vec<E>),
    Lambda(Rc<Lambda>),
    /// `of::name`
    Ref(TyName, Rc<str>),
    Un(&'static str, Box<E>),
    Bin(&'static str, Box<E>, Box<E>),
    Tern(Box<E>, Box<E>, Box<E>),
    Assign(Box<E>, Option<&'static str>, Box<E>),
    /// `++x`, `x--`: by how much, and whether the value before is the result
    Step(Box<E>, i32, bool),
    Cast(TyName, Box<E>),
    Is(Box<E>, TyName),
}

pub struct Lambda {
    pub params: Vec<(Option<TyName>, Rc<str>)>,
    pub body: Block,
    /// the body is an expression
    pub short: bool,
}

pub struct S {
    pub at: u32,
    pub k: Sk,
}

pub enum Sk {
    If(E, Block, Option<Block>),
    /// (a loop may have no body: `while (f());`)
    While(E, Option<Block>),
    Do(Block, E),
    For(Option<Box<S>>, Option<E>, Option<E>, Option<Block>),
    Each(TyName, Rc<str>, E, Block),
    Decl(TyName, Vec<(u32, Rc<str>, Option<E>)>),
    Return(Option<E>),
    Break,
    Continue,
    Try(Block, Vec<Catch>),
    Throw(E),
    Expr(E),
    /// (only this node knew them)
    Block(Block),
}

pub struct Catch {
    pub at: u32,
    pub class: TyName,
    pub name: Rc<str>,
    pub body: Block,
}

pub struct Block {
    pub at: u32,
    pub body: Vec<S>,
}

pub struct Function {
    pub at: u32,
    pub ret: TyName,
    pub name: Rc<str>,
    pub params: Vec<(TyName, Rc<str>)>,
    pub body: Block,
}

pub struct Script {
    pub functions: Vec<Function>,
    pub body: Block,
}
