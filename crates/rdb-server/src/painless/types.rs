//! What scripts may use of Java: the classes with their constructors, methods and fields, by context (`allow.txt`).
use std::sync::OnceLock;

use rustc_hash::FxHashMap;

/// A type as scripts see it: the place of a class in the table (or one of the constants here), and the dimensions of an
/// array of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Ty(pub u16, pub u8);

impl Ty {
    pub const DEF: Ty = Ty(u16::MAX, 0);
    /// one a script cannot name
    pub const OTHER: Ty = Ty(u16::MAX - 1, 0);

    pub fn is_def(self) -> bool {
        self == Ty::DEF
    }

    pub fn array(self) -> Ty {
        Ty(self.0, self.1 + 1)
    }

    /// What is in an array of the type.
    pub fn item(self) -> Ty {
        Ty(self.0, self.1.saturating_sub(1))
    }

    pub fn prim(self) -> Option<Prim> {
        table().prim(self)
    }

    /// The class behind it, unless it is an array.
    pub fn class(self) -> Option<&'static Class> {
        (self.1 == 0).then(|| table().classes.get(self.0 as usize)).flatten()
    }

    /// Its name in errors: `java.util.Map.Entry`, `int[]`.
    pub fn name(self) -> String {
        let base = match self.0 {
            u16::MAX => "def".to_string(),
            n => table()
                .classes
                .get(n as usize)
                .map_or("java.lang.Object".into(), |c| c.name.replace('$', ".")),
        };
        base + &"[]".repeat(self.1 as usize)
    }

    /// Whether a value of `from` is one of this type without a cast.
    pub fn takes(self, from: Ty) -> bool {
        self == from || table().extends(from, self)
    }
}

/// The primitive types, in the order they widen.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Prim {
    Void,
    Bool,
    Byte,
    Short,
    Char,
    Int,
    Long,
    Float,
    Double,
}

pub struct Class {
    /// `java.util.Map$Entry`
    pub name: &'static str,
    /// may be written without its package
    imported: bool,
    ctx: u64,
    pub supers: Vec<u16>,
    /// allowed, and nothing here knows it
    absent: bool,
    /// the name of its only method, if it is a functional interface
    pub fun: Option<&'static str>,
    pub made: Vec<Member>,
    pub statics: Vec<Member>,
    pub methods: Vec<Member>,
    pub consts: Vec<Member>,
    pub fields: Vec<Member>,
}

/// A constructor, a method or a field.
#[derive(Debug)]
pub struct Member {
    pub name: &'static str,
    pub ret: Ty,
    pub params: Vec<Ty>,
    ctx: u64,
    /// the class it is written at
    pub of: u16,
}

pub struct Table {
    pub classes: Vec<Class>,
    contexts: Vec<&'static str>,
    /// by the name in scripts
    named: FxHashMap<String, u16>,
    prims: [u16; 9],
    /// of each class, whether it is a primitive type, and a bit for all that is above it
    lines: Vec<(Option<Prim>, Box<[u64]>)>,
    pub known: Known,
}

/// The classes the language itself knows.
#[derive(Clone, Copy, Debug)]
pub struct Known {
    pub object: Ty,
    pub string: Ty,
    pub list: Ty,
    pub array_list: Ty,
    pub map: Ty,
    pub hash_map: Ty,
    pub pattern: Ty,
    pub iterable: Ty,
    pub exception: Ty,
    pub number: Ty,
    /// `Boolean` to `Double`, as [`Prim`]
    pub boxes: [Ty; 9],
}

pub fn table() -> &'static Table {
    static TABLE: OnceLock<Table> = OnceLock::new();
    TABLE.get_or_init(|| Table::read(include_str!("allow.txt"), include_str!("absent.txt")))
}

pub fn known() -> &'static Known {
    &table().known
}

const PRIMS: [&str; 9] = [
    "void", "boolean", "byte", "short", "char", "int", "long", "float", "double",
];

fn ty(s: &str) -> Ty {
    let base = s.trim_end_matches('*');
    let n = match base {
        "d" => Ty::DEF.0,
        "o" => Ty::OTHER.0,
        n => n.parse().unwrap_or(Ty::OTHER.0),
    };
    Ty(n, (s.len() - base.len()) as u8)
}

impl Table {
    fn read(text: &'static str, absent: &str) -> Table {
        let mut classes: Vec<Class> = Vec::new();
        let mut contexts = Vec::new();
        for line in text.lines() {
            let mut w = line.split(' ');
            let kind = w.next().unwrap_or("#");
            match kind {
                "@" => contexts = w.collect(),
                "C" => {
                    let mut next = || w.next().unwrap_or("-");
                    let (name, imported, _, ctx, supers, fun) = (next(), next(), next(), next(), next(), next());
                    classes.push(Class {
                        name,
                        imported: imported == "i",
                        ctx: u64::from_str_radix(ctx, 16).unwrap_or(u64::MAX),
                        supers: supers.split(',').filter_map(|s| s.parse().ok()).collect(),
                        absent: false,
                        fun: Some(fun).filter(|f| *f != "-"),
                        made: Vec::new(),
                        statics: Vec::new(),
                        methods: Vec::new(),
                        consts: Vec::new(),
                        fields: Vec::new(),
                    });
                }
                "c" | "s" | "m" | "S" | "f" => {
                    let of = classes.len() as u16 - 1;
                    let class = &mut classes[of as usize];
                    let mut m = Member {
                        name: "<init>",
                        ret: Ty(of, 0),
                        params: Vec::new(),
                        ctx: class.ctx,
                        of,
                    };
                    if kind != "c" {
                        m.name = w.next().unwrap_or_default();
                        m.ret = ty(w.next().unwrap_or("o"));
                    }
                    for p in w {
                        match p.strip_prefix('@') {
                            Some(ctx) => m.ctx = u64::from_str_radix(ctx, 16).unwrap_or(0),
                            None => m.params.push(ty(p)),
                        }
                    }
                    match kind {
                        "c" => &mut class.made,
                        "s" => &mut class.statics,
                        "m" => &mut class.methods,
                        "S" => &mut class.consts,
                        _ => &mut class.fields,
                    }
                    .push(m);
                }
                _ => {}
            }
        }
        let mut named = FxHashMap::default();
        for (i, c) in classes.iter().enumerate() {
            let full = c.name.replace('$', ".");
            if c.imported {
                let simple = &c.name[c.name.rfind('.').map_or(0, |d| d + 1)..];
                named.insert(simple.replace('$', "."), i as u16);
            }
            named.insert(full, i as u16);
        }
        for name in absent.lines().filter(|l| !l.starts_with('#')) {
            if let Some(c) = classes.iter_mut().find(|c| c.name == name) {
                c.absent = true;
            }
        }
        let at = |name: &str| Ty(named.get(name).copied().unwrap_or(Ty::OTHER.0), 0);
        let boxes = [
            "Void",
            "Boolean",
            "Byte",
            "Short",
            "Character",
            "Integer",
            "Long",
            "Float",
            "Double",
        ];
        let known = Known {
            object: at("java.lang.Object"),
            string: at("java.lang.String"),
            list: at("java.util.List"),
            array_list: at("java.util.ArrayList"),
            map: at("java.util.Map"),
            hash_map: at("java.util.HashMap"),
            pattern: at("java.util.regex.Pattern"),
            iterable: at("java.lang.Iterable"),
            exception: at("java.lang.Exception"),
            number: at("java.lang.Number"),
            boxes: boxes.map(|b| at(&format!("java.lang.{b}"))),
        };
        let prims = PRIMS.map(|p| at(p).0);
        let mut all = Table {
            classes,
            contexts,
            named,
            prims,
            lines: Vec::new(),
            known,
        };
        all.lines = (0..all.classes.len() as u16)
            .map(|c| {
                const ALL: [Prim; 9] = {
                    use Prim::*;
                    [Void, Bool, Byte, Short, Char, Int, Long, Float, Double]
                };
                let mut bits = vec![0u64; all.classes.len().div_ceil(64)];
                all.above(c).for_each(|a| bits[a as usize / 64] |= 1 << (a % 64));
                (all.prims.iter().position(|p| *p == c).map(|i| ALL[i]), bits.into())
            })
            .collect();
        all
    }

    /// Whether `m` is of a class that is allowed and is not here.
    pub fn absent(&self, m: &Member) -> bool {
        self.classes.get(m.of as usize).is_some_and(|c| c.absent)
    }

    /// The bit of a context.
    pub fn context(&self, name: &str) -> u64 {
        1 << self.contexts.iter().position(|c| *c == name).unwrap_or(63)
    }

    fn prim(&self, t: Ty) -> Option<Prim> {
        match t.1 {
            0 => self.lines.get(t.0 as usize)?.0,
            _ => None,
        }
    }

    pub fn of_prim(&self, p: Prim) -> Ty {
        Ty(self.prims[p as usize], 0)
    }

    /// The type a script writes as `name` (`Map.Entry`, `int[]`, `java.util.List`).
    pub fn named(&self, name: &str, ctx: u64) -> Option<Ty> {
        let base = name.trim_end_matches("[]");
        let dims = u8::try_from((name.len() - base.len()) / 2).ok()?;
        if base == "def" {
            return Some(Ty(Ty::DEF.0, dims));
        }
        let at = *self.named.get(base)?;
        (self.classes[at as usize].ctx & ctx != 0).then_some(Ty(at, dims))
    }

    /// The class of a full name.
    pub fn full(&self, name: &str) -> Ty {
        Ty(self.named.get(name).copied().unwrap_or(Ty::OTHER.0), 0)
    }

    /// `b` is a class or interface above `a`.
    pub fn extends(&self, a: Ty, b: Ty) -> bool {
        if self.prim(a).is_some() || self.prim(b).is_some() || a.is_def() || b.is_def() {
            return a == b;
        }
        if b == self.known.object {
            return true;
        }
        if a.1 != 0 || b.1 != 0 {
            // (arrays of objects are such of any class above theirs)
            let inside = |t: Ty| Ty(t.0, t.1.saturating_sub(1));
            return a == b || a.1 > 0 && b.1 > 0 && self.extends(inside(a), inside(b));
        }
        let above = |l: &(Option<Prim>, Box<[u64]>)| l.1[b.0 as usize / 64] >> (b.0 % 64) & 1 == 1;
        a == b || self.lines.get(a.0 as usize).is_some_and(above)
    }

    /// The classes above one, the nearest first (some twice).
    fn above(&self, of: u16) -> impl Iterator<Item = u16> + '_ {
        let mut next: std::collections::VecDeque<u16> = self.supers(of).collect();
        std::iter::from_fn(move || {
            let c = next.pop_front()?;
            next.extend(self.supers(c));
            Some(c)
        })
    }

    fn supers(&self, of: u16) -> impl Iterator<Item = u16> + '_ {
        self.classes
            .get(of as usize)
            .into_iter()
            .flat_map(|c| c.supers.iter().copied())
    }

    /// The method `name` of so many arguments that values of `of` have, their own or that of what they extend.
    pub fn method(&self, of: Ty, name: &str, args: usize, ctx: u64) -> Option<&Member> {
        let mine = |c: u16| {
            let l = &self.classes.get(c as usize)?.methods;
            l.iter()
                .find(|m| m.name == name && m.params.len() == args && m.ctx & ctx != 0)
        };
        if of.1 != 0 || self.prim(of).is_some() {
            return None;
        }
        let found = mine(of.0).or_else(|| self.above(of.0).find_map(mine));
        found.or_else(|| mine(self.known.object.0))
    }

    /// Whether a class that extends `of` has such a method.
    pub fn below(&self, of: Ty, name: &str, args: usize, ctx: u64) -> bool {
        let all = (0..self.classes.len() as u16).map(|c| Ty(c, 0));
        all.filter(|c| self.extends(*c, of))
            .any(|c| self.method(c, name, args, ctx).is_some())
    }

    pub fn fixed(&self, of: Ty, name: &str, args: usize, ctx: u64) -> Option<&Member> {
        let l = &of.class()?.statics;
        l.iter()
            .find(|m| m.name == name && m.params.len() == args && m.ctx & ctx != 0)
    }

    pub fn maker(&self, of: Ty, args: usize, ctx: u64) -> Option<&Member> {
        of.class()?
            .made
            .iter()
            .find(|m| m.params.len() == args && m.ctx & ctx != 0)
    }

    pub fn constant(&self, of: Ty, name: &str) -> Option<&Member> {
        of.class()?.consts.iter().find(|m| m.name == name)
    }

    /// The method that reads `x.name`: `getName` or `isName`.
    pub fn getter(&self, of: Ty, name: &str, ctx: u64) -> Option<&Member> {
        let cap = capital(name);
        let get = self.method(of, &format!("get{cap}"), 0, ctx);
        get.or_else(|| self.method(of, &format!("is{cap}"), 0, ctx))
    }

    pub fn setter(&self, of: Ty, name: &str, ctx: u64) -> Option<&Member> {
        self.method(of, &format!("set{}", capital(name)), 1, ctx)
    }

    /// The method of a functional interface.
    pub fn function(&self, of: Ty) -> Option<&Member> {
        let name = of.class()?.fun?;
        let mine = |c: u16| self.classes[c as usize].methods.iter().find(|m| m.name == name);
        mine(of.0).or_else(|| self.above(of.0).find_map(mine))
    }
}

fn capital(name: &str) -> String {
    let mut c = name.chars();
    c.next()
        .map_or(String::new(), |f| f.to_uppercase().collect::<String>() + c.as_str())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What is allowed and is not here is refused before a script runs.
    #[test]
    fn a_class_that_is_not_here_does_not_compile() {
        let t = table();
        let listed = include_str!("absent.txt").lines().filter(|l| !l.starts_with('#'));
        for name in listed {
            let c = t.classes.iter().find(|c| c.name == name).expect(name);
            let name = name.replace('$', ".");
            let some = |m: &Member| vec!["0"; m.params.len()].join(", ");
            let made = c.made.iter().map(|m| format!("new {name}({})", some(m)));
            let statics = c.statics.iter().map(|m| format!("{name}.{}({})", m.name, some(m)));
            let consts = c.consts.iter().map(|m| format!("{name}.{}", m.name));
            let all: Vec<String> = made.chain(statics).chain(consts).collect();
            assert!(!all.is_empty(), "{name}");
            for src in all {
                // (in a branch that is never run)
                let e = crate::painless::tried(&format!("if (1 > 2) {{ def x = {src}; }} return 1")).unwrap_err();
                let e = crate::painless::said(&e);
                assert!(
                    e.starts_with("compile error") && e.contains("not supported by this server"),
                    "{src}: {e}"
                );
            }
        }
        assert!(crate::painless::tried("return Collections.EMPTY_LIST").is_ok());
    }

    #[test]
    fn the_table_is_read() {
        let t = table();
        let all = u64::MAX;
        let list = t.named("ArrayList", all).unwrap();
        assert_eq!(list.name(), "java.util.ArrayList");
        assert!(t.method(list, "add", 1, all).is_some());
        // (one that Elasticsearch adds, and one of `Object`)
        assert!(t.method(list, "findAll", 1, all).is_some());
        assert!(t.method(list, "hashCode", 0, all).is_some());
        assert!(known().iterable.takes(list));
        assert!(!list.takes(known().list));
        let int = t.named("int[]", all).unwrap();
        assert_eq!((int.name(), int.item().prim()), ("int[]".into(), Some(Prim::Int)));
        assert_eq!(t.named("Map.Entry", all).unwrap().name(), "java.util.Map.Entry");
        // (the functions of SQL are there for some contexts only)
        assert!(t.named("InternalSqlScriptUtils", t.context("update")).is_none());
        assert!(t.named("InternalSqlScriptUtils", t.context("filter")).is_some());
        assert_eq!(t.function(t.full("java.util.Comparator")).unwrap().name, "compare");
    }
}
