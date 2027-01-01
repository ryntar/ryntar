//! What a list, a map, a function or an object of a script is kept in. Two things are true of all of them, whatever they
//! are: none is ever in itself, as everything that is put into one comes through [`Shared::putting`]; and the last holder
//! of one frees what is in it level by level.
use super::fault::{self, thrown};
use super::{work_checked, V};
use crate::error::EsResult;
use std::cell::{Cell, Ref, RefCell, RefMut};
use std::rc::{Rc, Weak};

/// What a list or map holds.
pub trait Holds {
    /// The lists and maps directly in it, taken out.
    fn take_inner(&mut self) -> Vec<V>;
}

/// What kind of list or map one is, where it is not the usual one of Java.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Kind {
    #[default]
    Usual,
    /// it cannot be changed
    Fixed,
    /// nor can this: it is in the document a condition of a pipeline looks at
    Ingest,
    LinkedList,
    ArrayDeque,
    Vector,
    Stack,
    /// `PriorityQueue`: the least first
    Heap,
    Hashtable,
    IdentityMap,
    /// a `GeoPoint`: `lat` and `lon`, in order
    Point,
}

#[derive(Default)]
pub struct Held<T> {
    cell: RefCell<T>,
    kind: Cell<Kind>,
    /// the comparator of a queue that has one
    by: Cell<Option<Box<V>>>,
}

/// A list, map or set, which more than one variable or value may hold. Its last holder frees what is in it level by level:
/// a script can nest hundreds of thousands of them, more than there is stack for one call in another.
#[derive(Default)]
pub struct Shared<T: Holds>(Rc<Held<T>>);

/// One that is held by others, or by none any more.
pub struct Known<T>(Weak<Held<T>>);

/// (it is told by its place: what is in it may be deep)
impl<T: Holds> std::fmt::Debug for Shared<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:p}", self.ptr())
    }
}

impl<T> std::fmt::Debug for Known<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:p}", self.0.as_ptr())
    }
}

impl<T: Holds> Known<T> {
    pub fn there(&self) -> Option<Shared<T>> {
        self.0.upgrade().map(Shared)
    }
}

impl<T: Holds> Clone for Shared<T> {
    fn clone(&self) -> Self {
        Shared(self.0.clone())
    }
}

impl<T: Holds> Shared<T> {
    pub fn new(of: T) -> Self {
        #[cfg(test)]
        ALIVE.set(ALIVE.get() + 1);
        // (here for all there are, whoever makes one: an empty one takes as much. The next look at the limit sees it)
        super::made(std::mem::size_of::<Held<T>>());
        Shared(Rc::new(Held {
            cell: RefCell::new(of),
            kind: Cell::default(),
            by: Cell::default(),
        }))
    }

    pub fn ptr(&self) -> *const () {
        Rc::as_ptr(&self.0) as *const ()
    }

    pub fn holders(&self) -> usize {
        Rc::strong_count(&self.0)
    }

    pub fn known(&self) -> Known<T> {
        Known(Rc::downgrade(&self.0))
    }

    pub fn same(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.0, &other.0)
    }

    pub fn kind(&self) -> Kind {
        self.0.kind.get()
    }

    /// Makes it one of another kind.
    pub fn of_kind(self, kind: Kind) -> Self {
        self.0.kind.set(kind);
        self
    }

    /// Gives a queue its comparator. (It is in the queue like an element: a function may hold what it orders.)
    pub fn ordered(self, by: V) -> Self {
        self.0.by.set(Some(Box::new(by)));
        self
    }

    pub fn by(&self) -> Option<V> {
        let by = self.0.by.take();
        let out = by.as_deref().cloned();
        self.0.by.set(by);
        out
    }

    /// An error if it cannot be changed.
    pub fn open(&self) -> EsResult<()> {
        match self.kind() {
            Kind::Fixed => Err(thrown("unsupported_operation_exception", fault::NO_REASON)),
            Kind::Ingest => Err(thrown(
                "unsupported_operation_exception",
                "Mutating ingest documents in conditionals is not supported",
            )),
            _ => Ok(()),
        }
    }

    /// What is in it, taken out: it is empty then.
    pub fn taken(&self) -> EsResult<T>
    where
        T: Default,
    {
        Ok(std::mem::take(&mut *self.inside()?))
    }

    /// (An error of the script, raised, if it is being changed: what changes it asked the script something.)
    pub fn borrow(&self) -> Ref<'_, T> {
        match self.0.cell.try_borrow() {
            Ok(r) => r,
            Err(_) => crate::memgov::raise(thrown("concurrent_modification_exception", fault::NO_REASON)),
        }
    }

    /// `None`: it is being changed.
    pub fn try_borrow(&self) -> Option<Ref<'_, T>> {
        self.0.cell.try_borrow().ok()
    }

    /// To put `all` into it, which is the only way in for a value that may hold others: an error if this one is in any
    /// of them, as nothing would ever free the two. `alone`: this one is held by one variable and by the call under way
    /// only, so no other value has it.
    pub fn putting<'v>(&self, alone: bool, all: impl IntoIterator<Item = &'v V>) -> EsResult<RefMut<'_, T>> {
        self.open()?;
        for v in all {
            v.not_in(self.ptr(), alone)?;
        }
        self.changing()
    }

    /// To take something out of it, to order it, or to put in what holds no others (a number, a text, a key).
    pub fn changing(&self) -> EsResult<RefMut<'_, T>> {
        self.open()?;
        self.inside()
    }

    /// The same whether a script may change it or not. See [`Watch`].
    pub fn inside(&self) -> EsResult<RefMut<'_, T>> {
        WATCHED.with_borrow_mut(|w| {
            if let Some((all, changed)) = w {
                *changed = *changed || all.contains(&(self.ptr() as usize));
            }
        });
        let there = self.0.cell.try_borrow_mut();
        there.map_err(|_| thrown("concurrent_modification_exception", fault::NO_REASON))
    }
}

#[cfg(test)]
thread_local! {
    /// How many there are of this thread: none of those a script made may be left after it.
    pub static ALIVE: Cell<usize> = const { Cell::new(0) };
}

impl<T> Drop for Held<T> {
    fn drop(&mut self) {
        #[cfg(test)]
        ALIVE.set(ALIVE.get() - 1);
        super::dropped_bytes(std::mem::size_of::<Self>());
    }
}

impl V {
    /// Refuses to put `self` into the list or map at `home` when that one is in it: nothing would ever free them.
    /// `alone`: `home` is held by one variable and by the call under way only.
    fn not_in(&self, home: *const (), alone: bool) -> EsResult<()> {
        let itself = || {
            thrown(
                "illegal_argument_exception",
                "Iterable object is self-referencing itself",
            )
        };
        if self.home() == Some(home) {
            return Err(itself());
        }
        // (nothing holds it but a variable, so no other value has it in it)
        if !self.is_container() || alone && !matches!(self, V::Entry(_) | V::Fn(_) | V::Obj(_)) {
            return Ok(());
        }
        let mut todo: Vec<V> = vec![self.clone()];
        // (one that is there many times is looked at once; for a few it is not worth to remember them)
        let mut seen = rustc_hash::FxHashSet::default();
        let mut n = 0;
        while let Some(v) = todo.pop() {
            n += 1;
            if n > 16 && v.home().is_some_and(|p| !seen.insert(p)) {
                continue;
            }
            work_checked(match &v {
                V::List(l) | V::Arr(l, _) => 1 + l.borrow().len(),
                V::Map(m) | V::View(m, _) => 1 + m.borrow().len(),
                _ => 1,
            })?;
            // (what one that is at work has is not known: a function it calls would put it somewhere)
            let mut there = v.at_work();
            v.inner(|x| {
                there = there || x.home() == Some(home);
                if x.is_container() {
                    todo.push(x.clone());
                }
            });
            if there {
                return Err(itself());
            }
        }
        Ok(())
    }
}

thread_local! {
    /// The containers of a value that is watched, and whether one was changed.
    static WATCHED: RefCell<Option<(rustc_hash::FxHashSet<usize>, bool)>> = const { RefCell::new(None) };
}

/// A value several runs of a script are given, with the lists and maps in it: they may share it as long as none changes
/// it.
pub struct Watch {
    of: V,
    all: rustc_hash::FxHashSet<usize>,
}

impl Watch {
    pub fn new(of: V) -> Watch {
        let mut all = rustc_hash::FxHashSet::default();
        let mut next = vec![of.clone()];
        while let Some(v) = next.pop() {
            super::work(1);
            if v.home().is_some_and(|p| !all.insert(p as usize)) {
                continue;
            }
            v.inner(|x| next.push(x.clone()));
        }
        Watch { of, all }
    }

    /// What `f` makes of the value, and whether the value is still as it was.
    pub fn during<R>(&mut self, f: impl FnOnce(&V) -> R) -> (R, bool) {
        /// (also when `f` ends by a panic)
        struct End;
        impl Drop for End {
            fn drop(&mut self) {
                WATCHED.with_borrow_mut(|w| *w = None);
            }
        }
        let all = std::mem::take(&mut self.all);
        WATCHED.with_borrow_mut(|w| *w = Some((all, false)));
        let end = End;
        let out = f(&self.of);
        let (all, changed) = WATCHED.with_borrow_mut(Option::take).unwrap_or_default();
        drop(end);
        self.all = all;
        (out, !changed)
    }
}

thread_local! {
    /// The lists and maps that wait to be freed, while some are.
    static GRAVE: RefCell<Option<Vec<V>>> = const { RefCell::new(None) };
}

impl<T: Holds> Drop for Shared<T> {
    fn drop(&mut self) {
        let _firm = rdb_common::sync::Firm::new();
        // (those that only know of it, as an entry does of its map, do not keep it)
        if Rc::strong_count(&self.0) != 1 {
            return;
        }
        let Ok(mut held) = self.0.cell.try_borrow_mut() else {
            return;
        };
        let mut inner = held.take_inner();
        drop(held);
        inner.extend(self.0.by.take().map(|b| *b));
        if inner.is_empty() {
            return;
        }
        let first = GRAVE.try_with(|g| match &mut *g.borrow_mut() {
            Some(waiting) => {
                waiting.append(&mut inner);
                false
            }
            none => {
                *none = Some(std::mem::take(&mut inner));
                true
            }
        });
        if first == Ok(true) {
            while let Some(v) = GRAVE.with(|g| g.borrow_mut().as_mut().and_then(Vec::pop)) {
                drop(v);
            }
            GRAVE.with(|g| g.borrow_mut().take());
        }
    }
}
