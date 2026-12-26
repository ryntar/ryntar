//! The ordered maps and sets of the server: see [`rdb_common::btree`].
pub use rdb_common::btree::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(clippy::disallowed_types)]
    fn as_those_of_the_standard_library() {
        let mut m: BTreeMap<String, Vec<u32>> = BTreeMap::new();
        for i in 0..1000u32 {
            m.entry(format!("k{}", i % 100)).or_default().push(i);
        }
        assert_eq!(m.len(), 100);
        assert_eq!(m["k7"].len(), 10);
        let text = serde_json::to_string(&m).unwrap();
        let std: std::collections::BTreeMap<String, Vec<u32>> = crate::jsonin::from_str(&text).unwrap();
        assert_eq!(serde_json::to_string(&std).unwrap(), text);
        assert_eq!(crate::jsonin::from_str::<BTreeMap<String, Vec<u32>>>(&text).unwrap(), m);
        let bytes = bincode::serialize(&m).unwrap();
        assert_eq!(bincode::serialize(&std).unwrap(), bytes);
        assert_eq!(bincode::deserialize::<BTreeMap<String, Vec<u32>>>(&bytes).unwrap(), m);
        let mut copy = m.clone();
        let mut more: BTreeMap<_, _> = [("a".to_string(), vec![]), ("k1".to_string(), vec![5])].into();
        copy.append(&mut more);
        assert!(more.is_empty());
        assert_eq!((copy.len(), copy["k1"].len()), (101, 1));
        let s: BTreeSet<u32> = (0..100).rev().chain(0..50).collect();
        assert_eq!(s.iter().copied().collect::<Vec<_>>(), (0..100).collect::<Vec<_>>());
        assert_eq!(
            crate::jsonin::from_str::<BTreeSet<u32>>(&serde_json::to_string(&s).unwrap()).unwrap(),
            s
        );
    }
}
