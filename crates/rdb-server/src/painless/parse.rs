//! Reads the words of a script into its tree, as the grammar of Elasticsearch has it, and says what is wrong the way its
//! parser does.
use std::rc::Rc;

use super::ast::*;
use super::fault::Fault;
use super::lex::{lex, Tok, T};
use super::{stack_low, MAX_CHAINED, MAX_DEPTH};

type R<X> = Result<X, Box<Fault>>;

struct Parser {
    t: Vec<Tok>,
    i: usize,
    depth: usize,
    /// operators of chains in the statement so far
    chained: usize,
    /// the most any statement of the block of a lambda had: the block is a part of the expression around it
    high: usize,
    /// also what this node took before it read scripts as Elasticsearch does
    free: bool,
}

/// What may stand after a statement at the end of which a semicolon is missing.
const ENDS: &str = "{<EOF>, ';'}";

pub fn parse(src: &str, free: bool) -> R<Script> {
    let mut p = Parser {
        t: lex(src, free)?,
        i: 0,
        depth: 0,
        chained: 0,
        high: 0,
        free,
    };
    let mut functions = Vec::new();
    while let Some(after) = p.at_function() {
        functions.push(p.function(after)?);
    }
    let mut body = Vec::new();
    while p.peek() != &T::End {
        if !body.is_empty() && !p.begins() {
            return Err(p.expecting("<EOF>"));
        }
        let (s, open) = p.statement()?;
        body.extend(s);
        if open && !p.eat(";") && p.peek() != &T::End {
            return Err(p.expecting(ENDS));
        }
    }
    Ok(Script {
        functions,
        body: Block { at: 0, body },
    })
}

impl Parser {
    fn peek(&self) -> &T {
        &self.t[self.i].t
    }

    fn ahead(&self, n: usize) -> &T {
        self.t.get(self.i + n).map_or(&T::End, |t| &t.t)
    }

    fn at(&self) -> u32 {
        self.t[self.i].at
    }

    fn is(&self, op: &str) -> bool {
        matches!(self.peek(), T::Op(o) if *o == op)
    }

    fn is_at(&self, n: usize, op: &str) -> bool {
        matches!(self.t.get(n), Some(Tok { t: T::Op(o), .. }) if *o == op)
    }

    fn next(&mut self) {
        self.i = (self.i + 1).min(self.t.len() - 1);
    }

    fn eat(&mut self, op: &str) -> bool {
        let there = self.is(op);
        if there {
            self.next();
        }
        there
    }

    /// The words from the place on, or from `i`, are not the beginning of anything.
    fn no_way_at(&self, i: usize) -> Box<Fault> {
        let t = &self.t[i.min(self.t.len() - 1)];
        let reason = match t.t {
            T::End => "unexpected end of script.".to_string(),
            _ => format!("invalid sequence of tokens near ['{}'].", t.text),
        };
        Fault::illegal(reason, t.at).because("no_viable_alt_exception", None)
    }

    fn no_way(&self) -> Box<Fault> {
        self.no_way_at(self.i)
    }

    fn expecting(&self, what: &str) -> Box<Fault> {
        let t = &self.t[self.i];
        Fault::illegal(
            format!("unexpected token ['{}'] was expecting one of [{what}].", t.text),
            t.at,
        )
    }

    /// A word the grammar has no choice at.
    fn expect(&mut self, op: &str) -> R<()> {
        match self.eat(op) {
            true => Ok(()),
            false => Err(self.expecting(&format!("'{op}'"))),
        }
    }

    /// One it has a choice at.
    fn close(&mut self, op: &str) -> R<()> {
        match self.eat(op) {
            true => Ok(()),
            false => Err(self.no_way()),
        }
    }

    fn id(&mut self) -> Option<Rc<str>> {
        let T::Id(w) = self.peek() else { return None };
        let w = w.clone();
        self.next();
        Some(w)
    }

    fn name(&mut self) -> R<Rc<str>> {
        self.id().ok_or_else(|| self.expecting("ID"))
    }

    fn deeper(&mut self) -> R<()> {
        self.depth += 1;
        if self.depth > MAX_DEPTH || stack_low() {
            return Err(Fault::illegal("the script is nested too deeply", self.at()));
        }
        Ok(())
    }

    /// [`Parser::deeper`] for an operator that takes the expression before it as its operand. Such chains in
    /// parentheses, one in another, make a tree of the height of all of them.
    fn taller(&mut self) -> R<()> {
        self.chained += 1;
        if self.chained > MAX_CHAINED {
            return Err(Fault::illegal("the script is nested too deeply", self.at()));
        }
        self.deeper()
    }

    /// One of expressions beside each other: the highest of them counts for [`Parser::taller`], not all together.
    /// `(before, top)`: what was counted before the first, and with the highest so far.
    fn beside(&mut self, (before, top): (usize, &mut usize)) -> R<E> {
        self.chained = before;
        let e = self.expr()?;
        *top = self.chained.max(*top);
        self.chained = *top;
        Ok(e)
    }

    /// The place after the type that begins at `i`, if one does.
    fn past_type(&self, mut i: usize) -> Option<usize> {
        match self.t.get(i).map(|t| &t.t)? {
            T::Type(_) => i += 1,
            T::Id(_) => {
                i += 1;
                while self.is_at(i, ".") && matches!(self.t.get(i + 1).map(|t| &t.t), Some(T::Id(_))) {
                    i += 2;
                }
            }
            _ => return None,
        }
        if self.free && self.is_at(i, "<") {
            i = self.past_generics(i)?;
        }
        while self.is_at(i, "[") && self.is_at(i + 1, "]") {
            i += 2;
        }
        Some(i)
    }

    fn past_generics(&self, mut i: usize) -> Option<usize> {
        let most = i + 64;
        let mut depth = 0usize;
        loop {
            match self.t.get(i).map(|t| &t.t)? {
                // (no type is so long: each argument would be read up to the end of the script)
                _ if i > most => return None,
                T::Op("<") => depth += 1,
                T::Op(o @ (">" | ">>" | ">>>")) => depth = depth.saturating_sub(o.len()),
                T::Id(_) | T::Type(_) | T::Op("," | "." | "?" | "[" | "]") => {}
                _ => return None,
            }
            i += 1;
            if depth == 0 {
                return Some(i);
            }
        }
    }

    /// Reads the type up to `end` (see [`Parser::past_type`]).
    fn type_to(&mut self, end: usize) -> TyName {
        let mut name = String::new();
        let mut inside = 0usize;
        for t in &self.t[self.i..end] {
            match &t.t {
                T::Op("<") => inside += 1,
                T::Op(o @ (">" | ">>" | ">>>")) => inside = inside.saturating_sub(o.len()),
                _ if inside == 0 => name.push_str(&t.text),
                _ => {}
            }
        }
        self.i = end;
        name.into()
    }

    /// `int f(`: where its name is.
    fn at_function(&self) -> Option<usize> {
        let void = matches!(self.peek(), T::Id(w) if &**w == "void");
        let i = if void { self.i + 1 } else { self.past_type(self.i)? };
        (matches!(self.t.get(i)?.t, T::Id(_)) && self.is_at(i + 1, "(")).then_some(i)
    }

    fn function(&mut self, named: usize) -> R<Function> {
        let at = self.at();
        let ret = self.type_to(named);
        let name = self.name()?;
        self.expect("(")?;
        let mut params = Vec::new();
        if !self.is(")") {
            loop {
                let Some(end) = self.past_type(self.i) else {
                    return Err(match params.is_empty() {
                        true => self.expecting("')'"),
                        false => self.no_way(),
                    });
                };
                let ty = self.type_to(end);
                params.push((ty, self.name()?));
                if !self.eat(",") {
                    break;
                }
            }
        }
        self.expect(")")?;
        let body = self.block()?;
        Ok(Function {
            at,
            ret,
            name,
            params,
            body,
        })
    }

    fn block(&mut self) -> R<Block> {
        let at = self.at();
        self.expect("{")?;
        let mut body = Vec::new();
        while !self.eat("}") {
            let (s, open) = self.statement()?;
            body.extend(s);
            if open && !self.eat(";") && !self.is("}") {
                return Err(self.no_way());
            }
        }
        Ok(Block { at, body })
    }

    /// A block or a single statement.
    fn trailer(&mut self) -> R<Block> {
        if self.is("{") {
            return self.block();
        }
        let at = self.at();
        let (s, open) = self.statement()?;
        if open && !self.eat(";") && self.peek() != &T::End && !(self.free && self.is("}")) {
            return Err(self.expecting(ENDS));
        }
        Ok(Block {
            at,
            body: s.into_iter().collect(),
        })
    }

    /// The body of a loop, which may be nothing.
    fn body(&mut self) -> R<Option<Block>> {
        match self.eat(";") {
            true => Ok(None),
            false => self.trailer().map(Some),
        }
    }

    /// Whether a statement can begin here.
    fn begins(&self) -> bool {
        match self.peek() {
            T::End => false,
            T::Op(o) => {
                matches!(
                    *o,
                    "if" | "while"
                        | "do"
                        | "for"
                        | "continue"
                        | "break"
                        | "return"
                        | "new"
                        | "try"
                        | "throw"
                        | "true"
                        | "false"
                        | "null"
                        | "$"
                        | "("
                        | "["
                        | "!"
                        | "~"
                        | "+"
                        | "-"
                        | "++"
                        | "--"
                ) || self.free && matches!(*o, "{" | ";")
            }
            _ => true,
        }
    }

    /// A type and a name begin a declaration; where the name is.
    fn at_declaration(&self) -> R<Option<usize>> {
        let word = matches!(self.peek(), T::Id(_));
        let Some(end) = self.past_type(self.i) else {
            return match self.peek() {
                T::Type(_) => Err(self.no_way_at(self.i + 1)),
                _ => Ok(None),
            };
        };
        let after = |i: usize| self.t.get(i).map_or(&T::End, |t| &t.t);
        if !matches!(after(end), T::Id(_)) {
            let kind = matches!(self.peek(), T::Type(_));
            // (a word that neither a declaration nor an expression goes on with)
            let on = match after(end) {
                T::Op(o) => !matches!(
                    *o,
                    "{" | "->"
                        | "::"
                        | "!"
                        | "~"
                        | "$"
                        | "if"
                        | "in"
                        | "else"
                        | "while"
                        | "do"
                        | "for"
                        | "continue"
                        | "break"
                        | "return"
                        | "new"
                        | "try"
                        | "catch"
                        | "throw"
                        | "this"
                        | "true"
                        | "false"
                        | "null"
                ),
                T::End | T::Regex(..) => true,
                _ => false,
            };
            let plain = matches!(after(self.i + 1), T::Op("("));
            return match (kind || !on) && !(word && plain) {
                true if self.is_at(end, "[") && kind => Err(self.no_way_at(end + 1)),
                true => Err(self.no_way_at(end)),
                false => Ok(None),
            };
        }
        match after(end + 1) {
            T::End | T::Op("=" | "," | ";" | "}" | ":" | "in" | "(" | ")") => Ok(Some(end)),
            _ => Err(self.no_way_at(end + 1)),
        }
    }

    fn declaration(&mut self, named: usize) -> R<S> {
        let at = self.at();
        let ty = self.type_to(named);
        let mut vars = Vec::new();
        let (before, mut top) = (self.chained, self.chained);
        loop {
            let at = self.at();
            let name = self.name()?;
            let init = match self.eat("=") {
                true => Some(self.beside((before, &mut top))?),
                false => None,
            };
            vars.push((at, name, init));
            if !self.eat(",") {
                break;
            }
        }
        Ok(S {
            at,
            k: Sk::Decl(ty, vars),
        })
    }

    /// A statement (`None`: an empty one), and whether it is one a semicolon ends.
    fn statement(&mut self) -> R<(Option<S>, bool)> {
        self.deeper()?;
        let before = self.chained;
        let s = self.statement_inner();
        self.high = self.high.max(self.chained);
        self.chained = before;
        self.depth -= 1;
        s
    }

    fn statement_inner(&mut self) -> R<(Option<S>, bool)> {
        let at = self.at();
        let done = |k: Sk| Ok((Some(S { at, k }), false));
        let open = |k: Sk| Ok((Some(S { at, k }), true));
        let word = match self.peek() {
            T::Op(o) => *o,
            _ => "",
        };
        if self.free {
            if self.eat(";") {
                return Ok((None, false));
            }
            if word == "{" {
                return done(Sk::Block(self.block()?));
            }
        }
        if !self.begins() {
            return Err(self.no_way());
        }
        match word {
            "if" => {
                self.next();
                self.expect("(")?;
                let cond = self.expr()?;
                self.expect(")")?;
                let then = self.trailer()?;
                let other = match self.eat("else") {
                    true => Some(self.trailer()?),
                    false => None,
                };
                done(Sk::If(cond, then, other))
            }
            "while" => {
                self.next();
                self.expect("(")?;
                let cond = self.expr()?;
                self.expect(")")?;
                done(Sk::While(cond, self.body()?))
            }
            "for" => {
                self.next();
                self.expect("(")?;
                done(self.for_loop()?)
            }
            "try" => {
                self.next();
                let body = self.block()?;
                let mut traps = Vec::new();
                while self.is("catch") {
                    let at = self.at();
                    self.next();
                    self.expect("(")?;
                    let Some(end) = self.past_type(self.i) else {
                        return Err(self.no_way());
                    };
                    let class = self.type_to(end);
                    let name = self.name()?;
                    self.expect(")")?;
                    let body = self.block()?;
                    traps.push(Catch { at, class, name, body });
                }
                if traps.is_empty() {
                    return Err(self.expecting("'catch'"));
                }
                done(Sk::Try(body, traps))
            }
            "do" => {
                self.next();
                let body = self.block()?;
                self.expect("while")?;
                self.expect("(")?;
                let cond = self.expr()?;
                self.expect(")")?;
                open(Sk::Do(body, cond))
            }
            "return" => {
                self.next();
                let value = match self.begins() || matches!(self.peek(), T::Op("return")) {
                    true if self.value_begins() => Some(self.expr()?),
                    _ => None,
                };
                open(Sk::Return(value))
            }
            "break" => {
                self.next();
                open(Sk::Break)
            }
            "continue" => {
                self.next();
                open(Sk::Continue)
            }
            "throw" => {
                self.next();
                open(Sk::Throw(self.expr()?))
            }
            _ => match self.at_declaration()? {
                Some(named) => self.declaration(named).map(|s| (Some(s), true)),
                None => open(Sk::Expr(self.expr()?)),
            },
        }
    }

    fn for_loop(&mut self) -> R<Sk> {
        // `for (x in l)`
        if let (T::Id(name), T::Op("in")) = (self.peek().clone(), self.ahead(1)) {
            self.next();
            self.next();
            let items = self.expr()?;
            self.expect(")")?;
            return Ok(Sk::Each("def".into(), name, items, self.trailer()?));
        }
        let mut init = None;
        if !self.is(";") {
            let at = self.at();
            init = Some(Box::new(match self.at_declaration()? {
                Some(named) if self.is_at(named + 1, ":") => {
                    let ty = self.type_to(named);
                    let name = self.name()?;
                    self.next();
                    let items = self.expr()?;
                    self.expect(")")?;
                    return Ok(Sk::Each(ty, name, items, self.trailer()?));
                }
                Some(named) => {
                    if matches!(self.t[named + 1].t, T::Op("in" | ")") | T::End) {
                        return Err(self.no_way_at(named + 1));
                    }
                    self.declaration(named)?
                }
                None => {
                    if matches!(self.peek(), T::Id(_)) && matches!(self.ahead(1), T::Op(")" | ":")) {
                        return Err(self.no_way_at(self.i + 1));
                    }
                    let k = Sk::Expr(self.expr()?);
                    S { at, k }
                }
            }));
        }
        self.expect(";")?;
        let cond = if self.is(";") { None } else { Some(self.expr()?) };
        self.expect(";")?;
        let step = if self.is(")") { None } else { Some(self.expr()?) };
        self.expect(")")?;
        Ok(Sk::For(init, cond, step, self.body()?))
    }

    fn value_begins(&self) -> bool {
        match self.peek() {
            T::End | T::Type(_) => false,
            T::Op(o) => matches!(
                *o,
                "new" | "true" | "false" | "null" | "$" | "(" | "[" | "!" | "~" | "+" | "-" | "++" | "--"
            ),
            _ => true,
        }
    }

    fn expr(&mut self) -> R<E> {
        self.deeper()?;
        let e = self.assignment();
        self.depth -= 1;
        e
    }

    fn assignment(&mut self) -> R<E> {
        let at = self.at();
        let to = self.ternary()?;
        let T::Op(op) = self.peek() else { return Ok(to) };
        let op = match *op {
            "=" => None,
            "+=" => Some("+"),
            "-=" => Some("-"),
            "*=" => Some("*"),
            "/=" => Some("/"),
            "%=" => Some("%"),
            "&=" => Some("&"),
            "|=" => Some("|"),
            "^=" => Some("^"),
            "<<=" => Some("<<"),
            ">>=" => Some(">>"),
            ">>>=" => Some(">>>"),
            _ => return Ok(to),
        };
        self.next();
        let value = self.expr()?;
        Ok(E {
            at,
            k: Ek::Assign(Box::new(to), op, Box::new(value)),
        })
    }

    fn ternary(&mut self) -> R<E> {
        let at = self.at();
        let cond = self.elvis()?;
        let is = |k: Ek| Ok(E { at, k });
        if self.eat("?") {
            let a = self.expr()?;
            self.expect(":")?;
            let b = self.expr()?;
            return is(Ek::Tern(Box::new(cond), Box::new(a), Box::new(b)));
        }
        Ok(cond)
    }

    /// `a ?: b ?: c`, which belongs together more closely than `a ? b : c`.
    fn elvis(&mut self) -> R<E> {
        let at = self.at();
        let of = self.binary(0)?;
        if !self.eat("?:") {
            return Ok(of);
        }
        self.deeper()?;
        // (scripts of before 1.4 mean all that follows)
        let other = if self.free { self.ternary()? } else { self.elvis()? };
        self.depth -= 1;
        Ok(E {
            at,
            k: Ek::Bin("?:", Box::new(of), Box::new(other)),
        })
    }

    fn binary(&mut self, min: u8) -> R<E> {
        let at = self.at();
        let mut left = self.unary()?;
        // every operator applied in this loop makes the (left-deep) tree one level taller
        let mut chain = 0;
        while let T::Op(op) = self.peek() {
            let op = *op;
            let prec = match op {
                "||" => 1,
                "&&" => 2,
                "|" => 3,
                "^" => 4,
                "&" => 5,
                "==" | "!=" | "===" | "!==" => 6,
                "instanceof" => 7,
                "<" | "<=" | ">" | ">=" => 8,
                "<<" | ">>" | ">>>" => 9,
                "=~" | "==~" => 10,
                "+" | "-" => 11,
                "*" | "/" | "%" => 12,
                _ => break,
            };
            if prec <= min {
                break;
            }
            self.taller()?;
            chain += 1;
            self.next();
            let k = if op == "instanceof" {
                let Some(end) = self.past_type(self.i) else {
                    return Err(self.no_way());
                };
                Ek::Is(Box::new(left), self.type_to(end))
            } else {
                Ek::Bin(op, Box::new(left), Box::new(self.binary(prec)?))
            };
            left = E { at, k };
        }
        self.depth -= chain;
        Ok(left)
    }

    fn unary(&mut self) -> R<E> {
        self.deeper()?;
        let e = self.unary_inner();
        self.depth -= 1;
        e
    }

    /// `(Type)` before a value: where the type ends.
    fn at_cast(&self) -> Option<usize> {
        if !self.is("(") {
            return None;
        }
        let end = self.past_type(self.i + 1).filter(|e| self.is_at(*e, ")"))?;
        let known = matches!(self.ahead(1), T::Type(_));
        let value = match self.t.get(end + 1).map(|t| &t.t)? {
            T::End => known,
            T::Type(_) => false,
            T::Op(o) => {
                matches!(*o, "new" | "true" | "false" | "null" | "$" | "(" | "!" | "~")
                    || *o == "[" && self.is_literal(end + 1)
                    || known && matches!(*o, "+" | "-" | "++" | "--" | "[")
                    || self.free
                        && *o == "-"
                        && end == self.i + 2
                        && matches!(self.ahead(1), T::Id(w) if super::types::table().named(w, u64::MAX).is_some())
            }
            _ => true,
        };
        value.then_some(end)
    }

    /// Whether the bracket at `i` begins a list or a map that is written out, which no index is: `[]`, `[:]`, `[a, b]`,
    /// `[a: b]`.
    fn is_literal(&self, i: usize) -> bool {
        if self.is_at(i + 1, "]") || self.is_at(i + 1, ":") {
            return true;
        }
        let (mut depth, mut choices) = (0, 0);
        for t in &self.t[i..] {
            match &t.t {
                T::Op("[" | "(" | "{") => depth += 1,
                T::Op("]" | ")" | "}") => {
                    depth -= 1;
                    if depth == 0 {
                        return false;
                    }
                }
                T::Op(",") if depth == 1 => return true,
                T::Op("?") if depth == 1 => choices += 1,
                T::Op(":") if depth == 1 => match choices {
                    0 => return true,
                    _ => choices -= 1,
                },
                _ => {}
            }
        }
        false
    }

    fn unary_inner(&mut self) -> R<E> {
        let at = self.at();
        let T::Op(op) = self.peek() else { return self.chain() };
        match *op {
            op @ ("-" | "+" | "!" | "~") => {
                self.next();
                let x = self.unary()?;
                Ok(E {
                    at,
                    k: Ek::Un(op, Box::new(x)),
                })
            }
            op @ ("++" | "--") => {
                self.next();
                let x = self.chain()?;
                let by = if op == "++" { 1 } else { -1 };
                Ok(E {
                    at,
                    k: Ek::Step(Box::new(x), by, false),
                })
            }
            "(" => match self.at_cast() {
                Some(end) => {
                    self.next();
                    let ty = self.type_to(end);
                    self.next();
                    let x = self.unary()?;
                    Ok(E {
                        at,
                        k: Ek::Cast(ty, Box::new(x)),
                    })
                }
                None => {
                    // (after a type of the language there is no way but its end)
                    if let (T::Type(_), false) = (self.ahead(1), self.free) {
                        if let Some(end) = self.past_type(self.i + 1).filter(|e| !self.is_at(*e, ")")) {
                            if !self.is_at(end, ".") {
                                return Err(self.no_way_at(end));
                            }
                        }
                    }
                    self.chain()
                }
            },
            _ => self.chain(),
        }
    }

    fn chain(&mut self) -> R<E> {
        let start = self.at();
        let mut e = self.primary()?;
        // each of what follows (`.f`, `[i]`, `()`, `++`) nests the expression one level deeper
        let mut chain = 0;
        loop {
            let at = self.at();
            let T::Op(op) = self.peek() else { break };
            let op = *op;
            if !matches!(op, "." | "?." | "[" | "++" | "--") {
                break;
            }
            self.taller()?;
            chain += 1;
            self.next();
            let of = Box::new(e);
            e = match op {
                "." | "?." => {
                    let safe = op == "?.";
                    let name = match self.peek() {
                        T::Id(w) => w.clone(),
                        T::Int(n) => Rc::from(&**n),
                        _ => return Err(self.no_way()),
                    };
                    let word = matches!(self.peek(), T::Id(_));
                    self.next();
                    let k = match word && self.eat("(") {
                        true => Ek::Call(of, name, self.arguments()?, safe),
                        false => Ek::Dot(of, name, safe),
                    };
                    E { at, k }
                }
                "[" => {
                    let i = self.expr()?;
                    self.close("]")?;
                    let k = Ek::Brace(of, Box::new(i));
                    E { at, k }
                }
                op => {
                    let by = if op == "++" { 1 } else { -1 };
                    let k = Ek::Step(of, by, true);
                    e = E { at: start, k };
                    // (nothing can be asked of what it gives)
                    if self.free {
                        continue;
                    }
                    break;
                }
            };
        }
        self.depth -= chain;
        Ok(e)
    }

    /// The parameters of a function that begins here, up to its arrow: `x ->`, `(a, b) ->`, `(String a, int b) ->`.
    fn parameters(&mut self) -> R<Option<Vec<(Option<TyName>, Rc<str>)>>> {
        // (one of a type needs no parentheses)
        let one = match (self.peek(), self.ahead(1)) {
            (T::Id(_), T::Op("->")) => Some(self.i),
            _ => self
                .past_type(self.i)
                .filter(|e| matches!(self.t[*e].t, T::Id(_)) && self.is_at(e + 1, "->")),
        };
        if let Some(named) = one {
            let ty = (named > self.i).then(|| self.type_to(named));
            let name = self.name()?;
            self.next();
            return Ok(Some(vec![(ty, name)]));
        }
        if !self.is("(") {
            return Ok(None);
        }
        let mut i = self.i + 1;
        let mut found = Vec::new();
        if self.is_at(i, ")") {
            i += 1;
        } else {
            loop {
                let Some(end) = self.past_type(i) else {
                    return match found.is_empty() {
                        true => Ok(None),
                        false => Err(self.no_way_at(i)),
                    };
                };
                let named = match self.t.get(end).map(|t| &t.t) {
                    Some(T::Id(_)) => end,
                    _ if end == i + 1 && matches!(self.t[i].t, T::Id(_)) => i,
                    _ if !found.is_empty() => return Err(self.no_way_at(end)),
                    _ => return Ok(None),
                };
                found.push((i, named));
                i = named + 1;
                match self.t.get(i).map(|t| &t.t) {
                    Some(T::Op(",")) => i += 1,
                    Some(T::Op(")")) => {
                        i += 1;
                        break;
                    }
                    _ if found.len() > 1 => return Err(self.no_way_at(i)),
                    _ => return Ok(None),
                }
            }
        }
        if !self.is_at(i, "->") {
            return match found.len() {
                1 => Ok(None),
                _ => Err(self.no_way_at(i)),
            };
        }
        let mut out = Vec::new();
        for (from, named) in found {
            self.i = from;
            let ty = (named > from).then(|| self.type_to(named));
            out.push((ty, self.name()?));
        }
        self.i = i + 1;
        Ok(Some(out))
    }

    /// `String::length`, `this::f`, `int[]::new`.
    fn reference(&mut self) -> Option<Ek> {
        let end = match self.is("this") {
            true => self.i + 1,
            false => self.past_type(self.i)?,
        };
        if !self.is_at(end, "::") {
            return None;
        }
        let name: Rc<str> = match &self.t.get(end + 1)?.t {
            T::Id(w) => w.clone(),
            T::Op("new") => "new".into(),
            _ => return None,
        };
        let of = self.type_to(end);
        self.i = end + 2;
        Some(Ek::Ref(of, name))
    }

    /// Arguments after an opening parenthesis.
    fn arguments(&mut self) -> R<Vec<E>> {
        let mut args = Vec::new();
        let (before, mut top) = (self.chained, self.chained);
        if self.eat(")") {
            return Ok(args);
        }
        loop {
            let at = self.at();
            if let Some(params) = self.parameters()? {
                let short = !self.is("{");
                self.chained = before;
                let around = std::mem::replace(&mut self.high, before);
                let body = match short {
                    true => {
                        let e = self.expr()?;
                        Block {
                            at: e.at,
                            body: vec![S {
                                at: e.at,
                                k: Sk::Return(Some(e)),
                            }],
                        }
                    }
                    false => self.block()?,
                };
                top = top.max(self.chained).max(self.high);
                (self.chained, self.high) = (top, around);
                let k = Ek::Lambda(Rc::new(Lambda { params, body, short }));
                args.push(E { at, k });
            } else if let Some(k) = self.reference() {
                args.push(E { at, k });
            } else {
                args.push(self.beside((before, &mut top))?);
            }
            if !self.eat(",") {
                break;
            }
        }
        self.close(")")?;
        Ok(args)
    }

    fn primary(&mut self) -> R<E> {
        let at = self.at();
        let is = |k: Ek| Ok(E { at, k });
        let word = self.peek().clone();
        let start = self.i;
        self.next();
        match word {
            T::Int(s) => is(Ek::Int(s)),
            T::Dec(s) => is(Ek::Dec(s)),
            T::Str(s) => is(Ek::Str(s)),
            T::Regex(p, f) => is(Ek::Regex(p, f)),
            T::Id(name) => match self.eat("(") {
                true => is(Ek::Own(name, self.arguments()?)),
                false => is(Ek::Name(name)),
            },
            T::Op("$") => {
                self.close("(")?;
                is(Ek::Own("$".into(), self.arguments()?))
            }
            T::Op("true") => is(Ek::Bool(true)),
            T::Op("false") => is(Ek::Bool(false)),
            T::Op("null") => is(Ek::Null),
            T::Op("(") => {
                let e = self.expr()?;
                self.close(")")?;
                Ok(e)
            }
            // `[]` a list, `[:]` an empty map, `[k: v]` a map
            T::Op("[") => {
                if self.eat("]") {
                    return is(Ek::List(vec![]));
                }
                if self.is(":") && self.is_at(self.i + 1, "]") {
                    self.i += 2;
                    return is(Ek::Map(vec![]));
                }
                let (before, mut top) = (self.chained, self.chained);
                let first = self.beside((before, &mut top))?;
                if self.eat(":") {
                    let mut l = vec![(first, self.beside((before, &mut top))?)];
                    while self.eat(",") {
                        let k = self.beside((before, &mut top))?;
                        self.close(":")?;
                        l.push((k, self.beside((before, &mut top))?));
                    }
                    self.close("]")?;
                    return is(Ek::Map(l));
                }
                let mut l = vec![first];
                while self.eat(",") {
                    l.push(self.beside((before, &mut top))?);
                }
                self.close("]")?;
                is(Ek::List(l))
            }
            T::Op("new") => {
                // (the brackets of an array hold its sizes)
                let begin = self.i;
                let mut end = match self.peek() {
                    T::Type(_) => self.i + 1,
                    T::Id(_) => {
                        let mut i = self.i + 1;
                        while self.is_at(i, ".") && matches!(self.t.get(i + 1).map(|t| &t.t), Some(T::Id(_))) {
                            i += 2;
                        }
                        i
                    }
                    _ => return Err(self.no_way()),
                };
                if self.free && self.is_at(end, "<") {
                    end = self.past_generics(end).ok_or_else(|| self.no_way_at(end))?;
                }
                debug_assert_eq!(begin, self.i);
                let ty = self.type_to(end);
                if self.eat("(") {
                    return is(Ek::New(ty, self.arguments()?));
                }
                self.close("[")?;
                if self.eat("]") {
                    self.close("{")?;
                    let mut l = Vec::new();
                    let (before, mut top) = (self.chained, self.chained);
                    if !self.eat("}") {
                        loop {
                            l.push(self.beside((before, &mut top))?);
                            if !self.eat(",") {
                                break;
                            }
                        }
                        self.close("}")?;
                    }
                    return is(Ek::ArrayOf(format!("{ty}[]").into(), l));
                }
                let mut sizes = Vec::new();
                loop {
                    sizes.push(self.expr()?);
                    self.close("]")?;
                    if !self.eat("[") {
                        break;
                    }
                }
                is(Ek::NewArray(ty, sizes))
            }
            _ => Err(self.no_way_at(start)),
        }
    }
}
