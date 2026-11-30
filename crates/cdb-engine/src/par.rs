//! Адаптивный параллелизм: один и тот же код идёт либо через пул rayon, либо на вызывающем потоке.
//!
//! Когда одновременно выполняется много запросов, дробить каждый на задачи пула вредно: ядра уже заняты
//! другими запросами, а пробуждения и кража задач только добавляют задержку. Тогда запрос выполняется
//! целиком на потоке клиента, и пропускная способность растёт с числом клиентов.
use rayon::prelude::*;

/// `f(i)` для `i` в `0..n`; порядок результатов сохраняется.
pub fn map_range<R: Send>(par: bool, n: usize, f: impl Fn(usize) -> R + Sync + Send) -> Vec<R> {
    if par && n > 1 {
        (0..n).into_par_iter().map(f).collect()
    } else {
        (0..n).map(f).collect()
    }
}

/// `f(часть)` для частей среза по `chunk` элементов (в последовательном режиме — одна часть).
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
