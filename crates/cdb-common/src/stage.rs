//! Учёт времени по стадиям запроса (чтение, декодирование, фильтр, сортировка, агрегация, выборка страницы).
//! Счётчики потоко-локальные: рабочая задача снимает разницу «до/после» и добавляет её в профиль запроса.
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum Stage {
    Read = 0,
    Decode = 1,
    Filter = 2,
    Sort = 3,
    Aggregate = 4,
    Fetch = 5,
}
pub const STAGES: [&str; 6] = ["read", "decode", "filter", "sort", "aggregate", "fetch"];

thread_local! {
    static LOCAL: Cell<[u64; 6]> = const { Cell::new([0; 6]) };
}

#[inline]
pub fn add(stage: Stage, ns: u64) {
    LOCAL.with(|l| {
        let mut v = l.get();
        v[stage as usize] += ns;
        l.set(v);
    });
}

/// Замерить замыкание и отнести время к стадии.
#[inline]
pub fn timed<T>(stage: Stage, f: impl FnOnce() -> T) -> T {
    let t = Instant::now();
    let r = f();
    add(stage, t.elapsed().as_nanos() as u64);
    r
}

pub fn snapshot() -> [u64; 6] {
    LOCAL.with(|l| l.get())
}

/// Профиль одного запроса: суммы по стадиям со всех рабочих потоков.
#[derive(Default, Debug)]
pub struct Profile {
    ns: [AtomicU64; 6],
}
impl Profile {
    pub fn new() -> Self {
        Self::default()
    }
    /// Выполнить листовую задачу и добавить её времена в профиль.
    pub fn scope<T>(&self, f: impl FnOnce() -> T) -> T {
        let before = snapshot();
        let r = f();
        let after = snapshot();
        for i in 0..6 {
            self.ns[i].fetch_add(after[i].saturating_sub(before[i]), Ordering::Relaxed);
        }
        r
    }
    pub fn get(&self, s: Stage) -> u64 {
        self.ns[s as usize].load(Ordering::Relaxed)
    }
    pub fn all(&self) -> [u64; 6] {
        std::array::from_fn(|i| self.ns[i].load(Ordering::Relaxed))
    }
}
