//! Where an error of a value that is known only when a script runs is said to be. Elasticsearch asks the byte code it made
//! of the script: a place is written down there before some of the instructions, and one that fails is at the place
//! written last. That is most often the start of a call or a cast near it, and sometimes one before.
use super::ir::*;

/// The place of what fails before any was written down.
pub const UNKNOWN: u32 = u32::MAX - 1;

/// Gives the parts of a function the places they fail at. `more`: how many variables Java has
/// before those that were numbered.
pub fn settle(body: &mut [St], more: u16) {
    Places { cur: UNKNOWN, more }.block(body);
}

struct Places {
    /// the place written last
    cur: u32,
    more: u16,
}

impl Places {
    fn block(&mut self, l: &mut [St]) {
        l.iter_mut().for_each(|s| self.stmt(s));
    }

    fn stmt(&mut self, s: &mut St) {
        match &mut s.k {
            Stk::Expr(e) | Stk::Let(_, e) | Stk::Return(Some(e)) => self.expr(e),
            Stk::Throw(e) => {
                self.expr(e);
                self.leaf(e);
            }
            Stk::If(c, a, b) => {
                self.expr(c);
                self.block(a);
                self.block(b);
            }
            Stk::While(c, b, step, _) => {
                c.iter_mut().for_each(|c| self.expr(c));
                self.cur = s.at;
                self.block(b);
                step.iter_mut().for_each(|c| self.expr(c));
            }
            Stk::Each(_, items, _, b) => {
                self.expr(items);
                items.at = self.cur;
                self.cur = s.at;
                self.block(b);
            }
            Stk::Try(b, traps) => {
                self.block(b);
                traps.iter_mut().for_each(|t| self.block(&mut t.2));
            }
            Stk::Block(b) => self.block(b),
            Stk::Return(None) | Stk::Break | Stk::Continue => {}
        }
    }

    fn all(&mut self, l: &mut [X]) {
        l.iter_mut().for_each(|x| self.expr(x));
    }

    /// A part that is only read where something else fails: it says where that is.
    fn leaf(&self, x: &mut X) {
        if let Xk::Local(..) | Xk::Lit(_) = x.k {
            x.at = self.cur;
        }
    }

    fn expr(&mut self, x: &mut X) {
        if let Xk::Here(a) = &mut x.k {
            let mut inner = std::mem::replace(&mut **a, X { at: x.at, k: Xk::It });
            self.expr(&mut inner);
            self.cur = x.at;
            *x = inner;
            self.leaf(x);
            return;
        }
        let at = x.at;
        match &mut x.k {
            Xk::Local(_, named) => {
                if !named.taken {
                    named.n += self.more;
                }
                return;
            }
            Xk::Lit(_) | Xk::It | Xk::Const(_) | Xk::Pattern(_) | Xk::Here(_) => return,
            Xk::Conv(_, a) => {
                self.expr(a);
                self.cur = at;
            }
            Xk::Neg(_, a) | Xk::Plus(a) | Xk::Flip(_, a) => {
                self.cur = at;
                self.expr(a);
            }
            Xk::Math(_, _, a, b) | Xk::Cat(a, b) | Xk::Cmp(_, _, a, b) | Xk::Same(_, a, b) | Xk::Find(_, a, b) => {
                self.cur = at;
                self.expr(a);
                self.expr(b);
            }
            Xk::Not(a) | Xk::Is(_, a) => self.expr(a),
            Xk::And(a, b) | Xk::Or(a, b) | Xk::Elvis(a, b) | Xk::Safe(a, b) => {
                self.expr(a);
                self.expr(b);
            }
            Xk::Tern(c, a, b) => {
                self.expr(c);
                self.expr(a);
                self.expr(b);
            }
            Xk::List(l)
            | Xk::Array(_, l)
            | Xk::ArrayOf(_, l)
            | Xk::New(_, l)
            | Xk::Static(_, l)
            | Xk::Own(_, l)
            | Xk::Host(_, l) => {
                self.cur = at;
                self.all(l);
            }
            Xk::Map(l) => {
                self.cur = at;
                for (k, v) in l {
                    self.expr(k);
                    self.expr(v);
                }
            }
            Xk::Call(of, _, l) | Xk::CallDef(of, _, l, ..) => {
                self.expr(of);
                self.cur = at;
                self.all(l);
            }
            Xk::Get(of, ..) | Xk::Length(of) => {
                self.expr(of);
                self.cur = at;
            }
            Xk::At(of, i, _) => {
                self.expr(of);
                self.expr(i);
                self.leaf(i);
                self.cur = at;
            }
            Xk::ArrayAt(of, i, _) | Xk::ListAt(of, i) | Xk::MapAt(of, i) => {
                self.expr(of);
                self.cur = at;
                self.expr(i);
            }
            Xk::Set(place, change, v) => {
                let math = change.is_some();
                match &mut **place {
                    Place::Local(_) => {
                        if math {
                            self.cur = at;
                        }
                        self.expr(v);
                    }
                    Place::Def(of, _) | Place::Bean(of, ..) => {
                        self.expr(of);
                        if math {
                            self.cur = at;
                        }
                        self.expr(v);
                        self.leaf(v);
                        self.cur = at;
                    }
                    Place::DefAt(of, i, _) => {
                        self.expr(of);
                        self.expr(i);
                        self.leaf(i);
                        if math {
                            self.cur = at;
                        }
                        self.expr(v);
                        self.leaf(v);
                        self.cur = at;
                    }
                    Place::Array(of, i, _) | Place::List(of, i) | Place::Map(of, i) => {
                        self.expr(of);
                        self.cur = at;
                        self.expr(i);
                        let text = match &v.k {
                            Xk::Here(l) => matches!(&l.k, Xk::Lit(super::V::Str(_))),
                            k => matches!(k, Xk::Lit(super::V::Str(_))),
                        };
                        let said = v.at;
                        self.expr(v);
                        self.leaf(v);
                        self.cur = if text { said } else { at };
                    }
                }
            }
            // (its body was settled when it was read)
            Xk::Lambda(..) => self.cur = at,
            Xk::Ref(..) | Xk::RefOwn(..) => self.cur = at,
            Xk::RefOf(a, ..) => {
                self.expr(a);
                self.cur = at;
            }
        }
        x.at = self.cur;
    }
}
