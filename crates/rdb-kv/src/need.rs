//! What the keys of a dump take when they are in memory, told from its records before they are put there.
//!
//! [`crate::types::Value::mem`] is what `maxmemory` goes by: the bytes and a little for each thing, as in Redis. What is
//! asked of the memory there is has to be all of it: a table has places for twice as many things as it had when it was full,
//! and while it grows the old one is there, too. `tests/needs.rs` holds this against an allocator that counts.
use crate::types::Bytes;

/// An entry of the store with its key: the bucket, the value and what shares it.
const KEY: usize = 290;

/// The records of one key that make the same kind of value: a dump has them one after the other.
#[derive(Default)]
struct Run {
    command: Bytes,
    key: Bytes,
    /// Words after the key, and their bytes.
    n: usize,
    bytes: usize,
}

/// Adds up what records need.
#[derive(Default)]
pub(crate) struct Need {
    run: Run,
    all: usize,
    /// The most that a value takes for a moment while it grows.
    grows: usize,
}

/// The places of a hash table for `n` things.
fn places(n: usize) -> usize {
    match n {
        0 => 0,
        1..=3 => 4,
        4..=7 => 8,
        n => (n * 8).div_ceil(7).next_power_of_two(),
    }
}

/// A table of the standard library with `n` things of `size` bytes.
fn table(n: usize, size: usize) -> usize {
    places(n) * (size + 1) + 16
}

/// A list that has grown to `n` things of `size` bytes.
fn grown(n: usize, size: usize) -> usize {
    n.next_power_of_two().max(4) * size
}

impl Run {
    /// What the value takes, and what it takes beside that while it grows.
    fn takes(&self) -> (usize, usize) {
        let (n, bytes) = (self.n, self.bytes);
        // (`indexmap`: places of eight bytes, and the things in a list with as much room as the table has)
        let indexed = |n: usize, size: usize| {
            let things = places(n) / 8 * 7 * size + 4 * size;
            (table(n, 8) + things, things / 2)
        };
        let (value, grows) = match self.command.as_slice() {
            b"SET" => (bytes, 0),
            b"RPUSH" => {
                let list = grown(n, 24);
                (bytes + list, list / 2)
            }
            b"SADD" => {
                let (all, grows) = indexed(n, 32);
                (bytes + all, grows)
            }
            // (names and values, scores and members)
            b"HSET" => {
                let (all, grows) = indexed(n / 2, 56);
                (bytes + all, grows)
            }
            b"ZADD" => {
                let n = n / 2;
                let by_member = table(n, 32);
                // (the chunks of a set that is made in order are full)
                let by_score = if n <= 64 { grown(n, 32) } else { n * 33 };
                (2 * bytes + by_member + by_score + 560, by_member / 2)
            }
            _ => (bytes + 64 * n, 0),
        };
        (self.key.len() + KEY + value, grows)
    }
}

/// How many values the JSON text has, about; what is in its strings is none.
fn places_in(text: &[u8]) -> usize {
    use crate::json::J;
    // (the first item of an array makes room for four, the first of an object for a table)
    let (list, table) = (4 * std::mem::size_of::<J>() + 32, J::table(1) + 64);
    let (mut n, mut quoted, mut i) = (0, false, 0);
    while let Some(b) = text.get(i) {
        match b {
            b'"' => quoted = !quoted,
            b'\\' if quoted => i += 1,
            b'[' if !quoted => n += list,
            b'{' if !quoted => n += table,
            // (a list that grows has room for twice as many)
            b',' | b':' if !quoted => n += 160,
            _ => {}
        }
        i += 1;
    }
    n
}

impl Need {
    pub fn add(&mut self, r: &[Bytes]) {
        let [command, key, rest @ ..] = r else {
            self.all += r.iter().map(Vec::len).sum::<usize>();
            return;
        };
        if self.run.command != *command || self.run.key != *key {
            self.close();
            self.run.command.clone_from(command);
            self.run.key.clone_from(key);
        }
        self.run.n += rest.len();
        self.run.bytes += rest.iter().map(Vec::len).sum::<usize>();
        // (each value of JSON has a place of its own, however short its text is)
        if let (b"JSON.SET", [_, v]) = (command.as_slice(), rest) {
            self.all += 160 + places_in(v);
        }
    }

    fn close(&mut self) {
        let run = std::mem::take(&mut self.run);
        if run.command.is_empty() {
            return;
        }
        let (all, grows) = run.takes();
        self.all += all;
        self.grows = self.grows.max(grows);
    }

    /// All that is needed, `more` beside it.
    pub fn all(mut self, more: usize) -> usize {
        self.close();
        self.all + self.grows + more
    }
}
