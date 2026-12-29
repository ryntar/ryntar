//! What patterns found in a column of a segment, kept for the next request with the same pattern.
//!
//! A pattern that does not begin with a text has to look at every value of the dictionary, which takes tens of milliseconds
//! where there are millions of them. A segment never changes, so what was found stays right for as long as it is there;
//! the rows that were deleted since are not known here, and who asks takes them out. What is kept is an entry of
//! [`crate::index::STRUCTS`]: it counts as memory, goes when that is short, and goes with the segment.
use crate::index::STRUCTS;
use crate::multiterm::Source;
use rdb_common::sync::Mutex;
use rdb_engine::scan::Pred;
use roaring::RoaringBitmap;
use std::sync::Arc;

/// What a pattern found.
pub enum Found {
    /// the values, as ranges (`None`: there are none)
    Values(Option<Arc<Pred>>),
    /// the rows, where the values are too many for that, deleted ones too
    Rows(RoaringBitmap),
}

/// The least number of values to look at for which it is kept. (Tests: always.)
const LEAST: u32 = if cfg!(test) { 1 } else { 4096 };

/// The most bytes of one pattern, and of all of a column.
const ONE: usize = 4 << 20;
const ALL: usize = 16 << 20;

type Kept = Mutex<Vec<(Source, Arc<Found>)>>;

/// What `find` finds for the pattern `of` in the column `col` of the file, which has `n` values to look at; it gives the
/// bytes of that too.
pub fn known<E>(
    file: u64,
    col: u32,
    n: u32,
    of: &Source,
    find: impl FnOnce() -> Result<(Found, usize), E>,
) -> Result<Arc<Found>, E>
where
    E: From<crate::error::EsError>,
{
    if n < LEAST {
        return Ok(Arc::new(find()?.0));
    }
    let key = (file, 23, col);
    if let Some(all) = STRUCTS.get::<Kept>(key) {
        let all = all.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(x) = all.iter().find(|x| x.0 == *of) {
            return Ok(x.1.clone());
        }
    }
    let (found, bytes) = find()?;
    let (found, bytes) = (Arc::new(found), bytes + of.len() + 96);
    if bytes > ONE {
        return Ok(found);
    }
    // (which of them are asked for is not written down: when they are too many, all go, and those that are come again)
    if STRUCTS.size_of(key).is_some_and(|w| w + bytes > ALL) {
        STRUCTS.remove(key);
    }
    let all = STRUCTS.get_or_build(key, || Ok((Kept::default(), 64)))?;
    let new = {
        let mut all = all.lock().unwrap_or_else(|p| p.into_inner());
        let new = all.iter().all(|x| x.0 != *of);
        if new {
            all.push((of.clone(), found.clone()));
        }
        new
    };
    // (told of outside the lock: it may push others out)
    if new {
        STRUCTS.grow(key, bytes);
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::EsError;
    use crate::regress::{call, good};
    use serde_json::json;

    fn rows(n: u32) -> Result<(Found, usize), EsError> {
        Ok((Found::Rows((0..n).collect()), 1 << 20))
    }

    fn of(text: &str) -> Source {
        crate::multiterm::TermMatcher::wildcard(text, false).source().clone()
    }

    #[test]
    fn a_pattern_is_looked_for_once() {
        let file = u64::MAX - 77;
        let len = |f: &Found| match f {
            Found::Rows(r) => r.len(),
            Found::Values(_) => 0,
        };
        let none = || -> Result<(Found, usize), EsError> { panic!("known") };
        assert_eq!(len(&known(file, 1, 9, &of("*a*"), || rows(5)).unwrap()), 5);
        assert_eq!(len(&known(file, 1, 9, &of("*a*"), none).unwrap()), 5);
        // (another column, another pattern, another case)
        assert_eq!(len(&known(file, 2, 9, &of("*a*"), || rows(6)).unwrap()), 6);
        assert_eq!(len(&known(file, 1, 9, &of("*b*"), || rows(7)).unwrap()), 7);
        let any = crate::multiterm::TermMatcher::wildcard("*a*", true);
        assert_eq!(len(&known(file, 1, 9, any.source(), || rows(8)).unwrap()), 8);
        // however many there are, what is held has an end
        for i in 0..100 {
            let p = of(&format!("*x{i}*"));
            assert_eq!(len(&known(file, 1, 9, &p, || rows(i)).unwrap()), i as u64);
            assert_eq!(len(&known(file, 1, 9, &p, none).unwrap()), i as u64);
            assert!(STRUCTS.size_of((file, 23, 1)).unwrap() <= ALL + 64);
        }
        // one that is too large is not kept, and a failure is none
        let p = of("*large*");
        known(file, 1, 9, &p, || Ok::<_, EsError>((rows(1)?.0, ONE + 1))).unwrap();
        assert!(known(file, 1, 9, &p, || Err(EsError::illegal("no"))).is_err());
        assert_eq!(len(&known(file, 1, 9, &p, || rows(3)).unwrap()), 3);
        STRUCTS.purge(file);
        assert!(STRUCTS.size_of((file, 23, 1)).is_none());
    }

    /// Rows that are deleted or written after a pattern was asked for the first time.
    #[test]
    fn a_known_pattern_sees_what_changed() {
        let s = crate::oracle::server();
        good(&s, "PUT /pk", r#"{"mappings":{"properties":{"k":{"type":"keyword"}}}}"#);
        let mut bulk = String::new();
        for i in 0..1200 {
            // (every other value: more runs than are made ranges of)
            let k = json!({"k": [format!("v{i:04}{}", ["x", "y"][i % 2]), format!("w{}", i % 3)]});
            bulk += &format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{k}\n");
        }
        good(&s, "POST /pk/_bulk?refresh=true", &bulk);
        let count = |p: &str| {
            let q = json!({"query": {"wildcard": {"k": p}}}).to_string();
            call(&s, "POST /pk/_count", &q).1["count"].as_u64().unwrap()
        };
        for _ in 0..2 {
            assert_eq!((count("*x"), count("*1"), count("*none*")), (600, 400, 0));
        }
        // (4 ends with `x` and has `w1`)
        good(&s, "DELETE /pk/_doc/4?refresh=true", "");
        assert_eq!((count("*x"), count("*1"), count("*none*")), (599, 399, 0));
        good(&s, "PUT /pk/_doc/1?refresh=true", r#"{"k":"anonex"}"#);
        assert_eq!((count("*x"), count("*1"), count("*none*")), (600, 398, 1));
        good(&s, "POST /pk/_forcemerge?max_num_segments=1", "");
        assert_eq!((count("*x"), count("*1"), count("*none*")), (600, 398, 1));
    }
}
