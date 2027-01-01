//! The memory of one JavaScript interpreter: it ends with the interpreter.
//!
//! QuickJS does not give back everything when it runs out of memory halfway through something (a text on its way out of it
//! is lost where its copy does not fit), and programs reach their limit all the time. So each block is in a list, and those
//! that are still there when the interpreter is gone are freed. Every block is taken from the allocator of the server, which
//! counts it; where the server has no room for it the program gets an error, like past its own limit.
//!
//! What a program does may be refused a block anywhere. The compiler may not: it goes on as if it had it, and the process
//! ends. So code is only compiled before it runs, with room for all that takes ([`compile`]), and a program finds neither
//! `eval` nor the constructors of functions.
use rquickjs::allocator::Allocator;
use rquickjs::{Ctx, Value};
use std::alloc::Layout;
use std::cell::Cell;
use std::ptr::null_mut;
use std::rc::Rc;

/// Before each block. Its size is a multiple of the alignment, so that what follows is aligned, too.
#[repr(C, align(16))]
struct Head {
    before: *mut Head,
    after: *mut Head,
    size: usize,
}

const HEAD: usize = std::mem::size_of::<Head>();
const ALIGN: usize = std::mem::align_of::<Head>();
/// So many bytes are taken before the memory of the server is looked at again.
const LOOK: usize = 256 << 10;

pub struct Heap {
    first: *mut Head,
    /// since the memory of the server was looked at
    taken: usize,
    limit: Rc<Limit>,
}

/// What an interpreter may take.
pub struct Limit {
    used: Cell<usize>,
    most: Cell<usize>,
    /// beside that, for a text on its way out
    extra: Cell<usize>,
    /// The server has room for `most`: it is not looked at.
    sure: Cell<bool>,
    /// (of a test) so many blocks are given before one is not
    #[cfg(test)]
    blocks: Cell<Option<usize>>,
}

impl Limit {
    /// From now on the program runs, and may have `most` bytes.
    pub fn run(&self, most: usize) {
        self.most.set(most);
        self.sure.set(false);
    }

    /// There is room for `n` bytes more until [`Limit::told`]: a text leaves the interpreter.
    pub fn tells(&self, n: usize) {
        self.extra.set(n);
    }

    pub fn told(&self) {
        self.extra.set(0);
    }

    fn has(&self, n: usize) -> bool {
        #[cfg(test)]
        if let Some(left) = self.blocks.get() {
            self.blocks.set(left.checked_sub(1));
            if left == 0 {
                return false;
            }
        }
        self.used.get().saturating_add(n) <= self.most.get().saturating_add(self.extra.get())
    }
}

/// So much is asked for, and given, for each byte of code: most code takes 145 times its length or less, functions deep in
/// each other that use the variables of the outer ones several hundred times as much.
const COMPILED: usize = 500;
/// What an interpreter takes before there is any code, and more.
const EMPTY: usize = 4 << 20;

/// Compiles the program `code`; it has not run then. The memory for it is there ([`room_to_compile`]).
pub fn compile<'js>(ctx: &Ctx<'js>, code: &str) -> rquickjs::Result<Compiled<'js>> {
    use rquickjs::qjs;
    let mut text = code.as_bytes().to_vec();
    text.push(0);
    let flags = qjs::JS_EVAL_TYPE_GLOBAL | qjs::JS_EVAL_FLAG_STRICT | qjs::JS_EVAL_FLAG_COMPILE_ONLY;
    // SAFETY: the text ends with a zero that its length does not count, as it has to; the value is owned by the `Value`.
    let made = unsafe {
        let v = qjs::JS_Eval(
            ctx.as_raw().as_ptr(),
            text.as_ptr().cast(),
            code.len() as _,
            c"eval_script".as_ptr(),
            flags as i32,
        );
        Value::from_raw(ctx.clone(), v)
    };
    match made.is_exception() {
        true => Err(rquickjs::Error::Exception),
        false => Ok(Compiled(made)),
    }
}

/// A program that has not run.
pub struct Compiled<'js>(Value<'js>);

impl<'js> Compiled<'js> {
    pub fn run(self) -> rquickjs::Result<Value<'js>> {
        let ctx = self.0.ctx().clone();
        // SAFETY: it is what `JS_Eval` made for this, and the call takes a reference of its own, which `dup` adds.
        let made = unsafe {
            let raw = ctx.as_raw().as_ptr();
            let code = rquickjs::qjs::JS_DupValue(raw, self.0.as_raw());
            Value::from_raw(ctx.clone(), rquickjs::qjs::JS_EvalFunction(raw, code))
        };
        match made.is_exception() {
            true => Err(rquickjs::Error::Exception),
            false => Ok(made),
        }
    }
}

/// Runs the next thing that stands in the queue of the interpreter (what follows an `await`); false: there is none.
pub fn next_job(ctx: &Ctx<'_>) -> rquickjs::Result<bool> {
    use rquickjs::qjs;
    let mut of = std::ptr::null_mut();
    // SAFETY: the context is alive and in use by this thread, as it is for everything else the program does; `of`, where
    // the job ran, is written to and outlives the call.
    let n = unsafe { qjs::JS_ExecutePendingJob(qjs::JS_GetRuntime(ctx.as_raw().as_ptr()), &mut of) };
    match n {
        0 => Ok(false),
        1.. => Ok(true),
        _ => Err(rquickjs::Error::Exception),
    }
}

/// What has to be there before `bytes` of code are compiled.
pub fn room_to_compile(bytes: usize) -> usize {
    EMPTY + COMPILED * bytes
}

impl Heap {
    /// The heap of an interpreter for `bytes` of code, and its limit: at first what it takes to compile them.
    pub fn new(bytes: usize) -> (Heap, Rc<Limit>) {
        let limit = Rc::new(Limit {
            used: Cell::new(0),
            most: Cell::new(EMPTY + COMPILED * bytes),
            extra: Cell::new(0),
            sure: Cell::new(true),
            #[cfg(test)]
            blocks: Cell::new(None),
        });
        let heap = Heap {
            first: null_mut(),
            taken: 0,
            limit: limit.clone(),
        };
        (heap, limit)
    }

    fn layout(size: usize) -> Option<Layout> {
        Layout::from_size_align(size.checked_add(HEAD)?, ALIGN).ok()
    }

    /// Whether `n` more bytes may be taken.
    fn may(&mut self, n: usize) -> bool {
        if !self.limit.has(n) {
            return false;
        }
        self.taken = self.taken.saturating_add(n);
        if self.taken < LOOK || self.limit.sure.get() {
            return true;
        }
        self.taken = 0;
        crate::memgov::left() > n.saturating_add(LOOK)
    }

    fn counted(&self, more: usize, less: usize) {
        let used = &self.limit.used;
        used.set((used.get() + more).saturating_sub(less));
    }

    fn take(&mut self, size: usize, zeroed: bool) -> *mut u8 {
        let Some(layout) = Heap::layout(size).filter(|_| self.may(size)) else {
            return null_mut();
        };
        // SAFETY: the layout has the size of the head at least; a block that was given is as large as it says.
        unsafe {
            let p = match zeroed {
                true => std::alloc::alloc_zeroed(layout),
                false => std::alloc::alloc(layout),
            }
            .cast::<Head>();
            if p.is_null() {
                return null_mut();
            }
            p.write(Head {
                before: null_mut(),
                after: self.first,
                size,
            });
            self.link(p);
            self.counted(size + HEAD, 0);
            p.cast::<u8>().add(HEAD)
        }
    }

    /// The neighbours of `p` point to it, where it is now.
    ///
    /// SAFETY: `p` is a block of this list, or one whose `after` is the first of it.
    unsafe fn link(&mut self, p: *mut Head) {
        let (before, after) = ((*p).before, (*p).after);
        match before.is_null() {
            true => self.first = p,
            false => (*before).after = p,
        }
        if !after.is_null() {
            (*after).before = p;
        }
    }

    /// SAFETY: `p` is a block of this list.
    unsafe fn free(&mut self, p: *mut Head) {
        let Head { before, after, size } = p.read();
        self.counted(0, size + HEAD);
        match before.is_null() {
            true => self.first = after,
            false => (*before).after = after,
        }
        if !after.is_null() {
            (*after).before = before;
        }
        // (it was allocated with it)
        if let Some(layout) = Heap::layout(size) {
            std::alloc::dealloc(p.cast(), layout);
        }
    }
}

impl Drop for Heap {
    fn drop(&mut self) {
        while !self.first.is_null() {
            // SAFETY: the interpreter is gone, and nothing else knows its blocks.
            unsafe { self.free(self.first) };
        }
    }
}

// SAFETY: blocks have the size that was asked for and the alignment of `Head`, and `usable_size` is that size.
unsafe impl Allocator for Heap {
    fn alloc(&mut self, size: usize) -> *mut u8 {
        self.take(size, false)
    }

    fn calloc(&mut self, count: usize, size: usize) -> *mut u8 {
        match count.checked_mul(size) {
            Some(n) => self.take(n, true),
            None => null_mut(),
        }
    }

    unsafe fn dealloc(&mut self, ptr: *mut u8) {
        if !ptr.is_null() {
            self.free(ptr.sub(HEAD).cast());
        }
    }

    unsafe fn realloc(&mut self, ptr: *mut u8, new_size: usize) -> *mut u8 {
        if ptr.is_null() {
            return self.take(new_size, false);
        }
        let p = ptr.sub(HEAD).cast::<Head>();
        let old = (*p).size;
        let (Some(from), Some(to)) = (Heap::layout(old), Heap::layout(new_size)) else {
            return null_mut();
        };
        if new_size > old && !self.may(new_size - old) {
            return null_mut();
        }
        let p = std::alloc::realloc(p.cast(), from, to.size()).cast::<Head>();
        if p.is_null() {
            return null_mut();
        }
        (*p).size = new_size;
        self.counted(new_size, old);
        self.link(p);
        p.cast::<u8>().add(HEAD)
    }

    unsafe fn usable_size(ptr: *mut u8) -> usize {
        match ptr.is_null() {
            true => 0,
            false => (*ptr.sub(HEAD).cast::<Head>()).size,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rquickjs::{CatchResultExt, Context, Function, Runtime};

    const CODE: &str = r#"
        class A { #p = 1; constructor() { this.x = [1, 2, { y: 'a'.repeat(100) }]; } get z() { return this.x.length + this.#p; } }
        class B extends A { constructor() { super(); this.w = new Proxy({}, { get: (t, k) => k }); } }
        const m = new Map(), s = new Set(), w = new WeakMap(), all = [];
        for (let i = 0; i < 20; i++) {
            const a = new B(); a.me = a; m.set(a, i); w.set(a, a); s.add('k' + i); all.push(() => a.z + i);
        }
        const o = JSON.parse(JSON.stringify({ a: [...s], b: { c: 1.5, d: null, e: 'я'.repeat(50) } }));
        function* g() { yield* all.map((f) => f()); }
        async function h(x) { await null; for await (const y of [x]) return y; }
        h(1).then((x) => x + 1);
        let e; try { null.x } catch (x) { e = x.stack; }
        const { b: { c, ...rest }, ...more } = o;
        const re = new RegExp('(?<n>[a-я]+)|\\d{1,3}', 'gu');
        const parts = [
            'я'.repeat(300), o.b.e.replace(/я/gu, (x) => x + 'b'), [...g()].sort((a, b) => b - a).join(''), e,
            new Date(0).toISOString(), new Uint8Array(100).map((x, i) => i), `${10n ** 40n}`, Object.entries(rest).flat(),
            [...'abя12'.matchAll(re)].map((x) => x.groups.n), 'a,b,c'.split(','), Object.keys(more), [3, 1, 2].toSorted(),
            encodeURIComponent('я/ '), 'abc'.normalize('NFD').padEnd(50, '-'), Array.from({ length: 50 }, (_, i) => ({ i })),
            Symbol('x').toString(), structured(o), (1234.5678).toFixed(2), parseFloat('1e10'), Math.max(...[1, 2, 3]),
        ];
        function structured(x) { return x && typeof x === 'object' ? Object.fromEntries(Object.entries(x).map(([k, v]) => [k, structured(v)])) : x; }
        take(parts.join('|'))"#;

    /// Small blocks of all sizes, `pads` of each.
    const PADS: &str = "for (let n = 8; n < 512; n += 8) for (let i = 0; i < pads; i++) hold.push('x'.repeat(n) + i);";

    fn run(pads: i32, set: impl Fn(&Limit)) -> bool {
        let (heap, limit) = Heap::new(CODE.len());
        let rt = Runtime::new_with_alloc(heap).expect("an interpreter");
        let ctx = Context::full(&rt).expect("its globals");
        let done = ctx.with(|ctx| {
            let take = Function::new(ctx.clone(), |s: String| s.len()).expect("a function");
            ctx.globals().set("take", take).expect("a global");
            ctx.globals().set("pads", pads).expect("a global");
            ctx.eval::<(), _>(format!("globalThis.hold = []; {PADS}"))
                .expect("the pads");
            let code = compile(&ctx, CODE).expect("a program");
            set(&limit);
            let done = code.run().catch(&ctx).is_ok();
            limit.blocks.set(None);
            done
        });
        drop((ctx, rt));
        done
    }

    /// Whichever block a program is refused, once or from then on, the interpreter goes on. It takes small blocks 4 KB at a
    /// time, so the small ones that are there before (`pads`) are what moves the refusal to each place of the program.
    #[test]
    fn a_program_may_be_refused_any_block() {
        assert!(run(0, |l| l.run(1 << 30)));
        let mut refused = 0;
        for pads in 0..60 {
            let mut fine = 0;
            for at in 0..5000 {
                match run(pads, |l| {
                    l.run(1 << 30);
                    l.blocks.set(Some(at));
                }) {
                    true => fine += 1,
                    false => (refused, fine) = (refused + 1, 0),
                }
                // (far behind the last one, which the interpreter can do without as some others)
                if fine > 60 {
                    break;
                }
            }
            for most in (0..300_000).step_by(4096) {
                refused += usize::from(!run(pads, |l| l.run(l.used.get() + most)));
            }
        }
        assert!(refused > 3000, "{refused}");
    }

    #[test]
    fn what_a_program_loses_comes_back() {
        let (heap, limit) = Heap::new(100);
        let rt = Runtime::new_with_alloc(heap).expect("an interpreter");
        let ctx = Context::full(&rt).expect("its globals");
        ctx.with(|ctx| {
            let code = compile(&ctx, "globalThis.x = 'я'.repeat(100000); x.length").expect("a program");
            limit.run(1 << 20);
            assert_eq!(code.run().expect("it runs").as_int(), Some(100_000));
            limit.run(limit.used.get());
            let x: rquickjs::Result<String> = ctx.globals().get("x");
            assert!(x.is_err());
        });
        drop((ctx, rt));
        assert_eq!(Rc::strong_count(&limit), 1);
        assert_eq!(limit.used.get(), 0);
    }
}
