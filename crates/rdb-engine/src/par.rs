//! Adaptive parallelism: the same code runs either through the rayon pool or on the calling thread.
//!
//! When many queries run at once, splitting each into pool tasks is harmful: the cores are already busy
//! with other queries, and wakeups and task stealing only add latency. Then a query runs
//! entirely on the client thread, and throughput grows with the number of clients.
use rayon::prelude::*;

/// `f(i)` for `i` in `0..n`; result order is preserved.
pub fn map_range<R: Send>(par: bool, n: usize, f: impl Fn(usize) -> R + Sync + Send) -> Vec<R> {
    if par && n > 1 {
        (0..n).into_par_iter().map(f).collect()
    } else {
        (0..n).map(f).collect()
    }
}

/// The size of the parts for [`map_chunks`] when each part has a state of its own that lives until all are
/// merged: small parts share the work evenly, but there are never many times more of them than threads, or the
/// states would take memory in proportion to the rows. One part of a query that runs on its own thread (which is not
/// to be asked how many threads its pool has: rayon would start one for it).
pub fn chunk_of_state(par: bool, items: usize, small: usize) -> usize {
    if !par {
        return items.max(1);
    }
    let threads = rayon::current_num_threads().max(1);
    (items / (threads * 2)).clamp(1, small).max(items.div_ceil(threads * 8))
}

/// `f(part)` for slice parts of `chunk` elements (in sequential mode — a single part).
pub fn map_chunks<T: Sync, R: Send>(
    par: bool,
    items: &[T],
    chunk: usize,
    f: impl Fn(&[T]) -> R + Sync + Send,
) -> Vec<R> {
    if par && items.len() > chunk {
        items.par_chunks(chunk.max(1)).map(f).collect()
    } else if items.is_empty() {
        Vec::new()
    } else {
        vec![f(items)]
    }
}

/// How many parts [`map_chunks`] makes.
pub fn parts_of(par: bool, items: usize, chunk: usize) -> usize {
    if par {
        items.div_ceil(chunk.max(1))
    } else {
        items.min(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn states_do_not_follow_the_number_of_items() {
        let pool = rayon::ThreadPoolBuilder::new().num_threads(4).build().unwrap();
        pool.install(|| {
            for items in [1, 7, 100, 12_000, 1_000_000] {
                for small in [1, 8, 16] {
                    let parts = parts_of(true, items, chunk_of_state(true, items, small));
                    assert!((1..=32).contains(&parts), "{items} items: {parts} parts");
                }
            }
        });
        assert_eq!(parts_of(false, 12_000, chunk_of_state(false, 12_000, 8)), 1);
    }
}
