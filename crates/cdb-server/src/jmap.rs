//! The iteration order of a Java `HashMap` with string keys, where a response of Elasticsearch shows it: the
//! `fields` and `highlight` of a hit, the `meta` of an aggregation. (The order of sub-aggregations follows
//! another way of filling the map: `aggs::suborder`.)
use serde_json::{Map, Value as J};

fn hash(s: &str) -> usize {
    let h = s
        .encode_utf16()
        .fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(c as i32)) as u32;
    (h ^ (h >> 16)) as usize
}

/// The keys of a `HashMap` filled by `put` and `putAll`.
#[derive(Default)]
pub struct JavaMap {
    slots: Vec<Vec<String>>,
    len: usize,
    /// all keys, once many stand in one slot: those with one hash code stay together however wide the table is
    all: Option<std::collections::HashSet<String>>,
}

/// Keys of a slot that are looked through one by one.
const FEW: usize = 32;

impl JavaMap {
    /// Twice the slots; the entries of each keep their order.
    fn grow(&mut self) {
        let mut wide = vec![Vec::new(); self.slots.len() * 2];
        for k in self.slots.drain(..).flatten() {
            let at = hash(&k) & (wide.len() - 1);
            wide[at].push(k);
        }
        self.slots = wide;
    }

    fn full_at(&self) -> usize {
        self.slots.len() * 3 / 4
    }

    /// `put`: a new key goes to the end of its slot; the table grows after it is over its threshold.
    pub fn put(&mut self, key: &str) {
        if self.slots.is_empty() {
            self.slots = vec![Vec::new(); 16];
        }
        let at = hash(key) & (self.slots.len() - 1);
        let there = match &mut self.all {
            Some(all) => !all.insert(key.to_string()),
            None => self.slots[at].iter().any(|k| k == key),
        };
        if there {
            return;
        }
        // (a slot over eight entries makes a small table grow instead of becoming a tree)
        let crowded = self.slots[at].len() >= 8 && self.slots.len() < 64;
        self.slots[at].push(key.to_string());
        self.len += 1;
        if self.all.is_none() && self.slots[at].len() > FEW {
            self.all = Some(self.slots.iter().flatten().cloned().collect());
        }
        if crowded {
            self.grow();
        }
        if self.len > self.full_at() {
            self.grow();
        }
    }

    /// `putAll`: an empty map gets just the slots the other one needs.
    pub fn put_all(&mut self, other: JavaMap) {
        if other.len == 0 {
            return;
        }
        if self.slots.is_empty() {
            let need = (other.len as f64 / 0.75).ceil() as usize;
            self.slots = vec![Vec::new(); need.next_power_of_two()];
        } else {
            while other.len > self.full_at() {
                self.grow();
            }
        }
        other.keys().for_each(|k| self.put(&k));
    }

    /// The keys in the order of the map's iteration.
    pub fn keys(self) -> impl Iterator<Item = String> {
        self.slots.into_iter().flatten()
    }
}

impl<S: AsRef<str>> FromIterator<S> for JavaMap {
    fn from_iter<I: IntoIterator<Item = S>>(keys: I) -> JavaMap {
        let mut m = JavaMap::default();
        keys.into_iter().for_each(|k| m.put(k.as_ref()));
        m
    }
}

/// The members of `o` in the order of `m` (those `m` does not have are left out).
pub fn arrange(mut o: Map<String, J>, m: JavaMap) -> Map<String, J> {
    if o.len() < 2 {
        return o;
    }
    m.keys().filter_map(|k| o.remove_entry(&k)).collect()
}

/// An object read into Java maps (`XContentParser.map()`), at every level.
pub fn unordered(v: &J) -> J {
    match v {
        J::Object(o) => {
            let inner = o.iter().map(|(k, x)| (k.clone(), unordered(x))).collect();
            J::Object(arrange(inner, o.keys().collect()))
        }
        J::Array(a) => J::Array(a.iter().map(unordered).collect()),
        x => x.clone(),
    }
}

/// Settings as `Settings.toXContent` prints them, nested: every level is a map that starts with four slots and is
/// filled in the order of the sorted names; every value is a string.
pub fn settings(v: &J) -> J {
    match v {
        J::Object(o) => {
            let mut keys: Vec<&String> = o.keys().collect();
            keys.sort();
            let mut m = JavaMap {
                slots: vec![Vec::new(); 4],
                ..Default::default()
            };
            keys.into_iter().for_each(|k| m.put(k));
            let inner = o.iter().map(|(k, x)| (k.clone(), settings(x))).collect();
            J::Object(arrange(inner, m))
        }
        J::Array(a) => J::Array(a.iter().map(settings).collect()),
        J::Number(_) | J::Bool(_) => J::String(v.to_string()),
        x => x.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The settings of an index as Elasticsearch 9.5.7 answers them (seven names), and as versions did that had no
    /// tier preference (six names, a smaller table).
    #[test]
    fn order_of_settings() {
        let order = |names: &[&str]| {
            let o: Map<String, J> = names.iter().map(|n| (n.to_string(), J::from(1))).collect();
            settings(&J::Object(o))
                .as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect::<Vec<_>>()
        };
        let mut names = [
            "routing",
            "number_of_shards",
            "provided_name",
            "creation_date",
            "number_of_replicas",
            "uuid",
            "version",
        ];
        let es = names;
        names.sort();
        assert_eq!(order(&names), es);
        let old = [
            "creation_date",
            "number_of_shards",
            "number_of_replicas",
            "uuid",
            "version",
            "provided_name",
        ];
        assert_eq!(order(&old), old);
        assert_eq!(order(&["location", "readonly"]), ["readonly", "location"]);
    }

    fn order(m: JavaMap) -> String {
        m.keys().collect::<Vec<_>>().join(" ")
    }

    /// (the order of the two keys ES 9.5.7 answered for a hit with `docvalue_fields` and `fields`)
    #[test]
    fn order_of_puts() {
        let dv = || ["k", "o.f\u{1F600}"].iter().collect::<JavaMap>();
        assert_eq!(order(dv()), "o.f\u{1F600} k");
        let mut hit = dv();
        hit.put_all(dv());
        assert_eq!(order(hit), "o.f\u{1F600} k");
        // a map that was empty takes four slots for two keys, where "a" (97) comes after "h" (104)
        let two = || ["a", "h"].iter().collect::<JavaMap>();
        assert_eq!(order(two()), "a h");
        let mut hit = JavaMap::default();
        hit.put_all(two());
        assert_eq!((hit.slots.len(), order(hit)), (4, "h a".to_string()));
    }

    #[test]
    fn growth() {
        // single letters hash to themselves: thirteen of them need 32 slots
        let letters: Vec<String> = ('a'..='m').map(|c| c.to_string()).collect();
        let m: JavaMap = letters.iter().rev().take(12).collect();
        assert_eq!((m.slots.len(), m.len), (16, 12));
        let m: JavaMap = letters.iter().rev().collect();
        assert_eq!((m.slots.len(), order(m)), (32, "a b c d e f g h i j k l m".to_string()));
        // "Aa" and "BB" share their hash: first in, first out
        assert_eq!(order(["BB", "Aa", "BB"].iter().collect()), "BB Aa");
    }
}
