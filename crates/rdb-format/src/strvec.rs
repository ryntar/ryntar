//! String vector in the Arrow layout (offsets + data).

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StrVec {
    offsets: Vec<u32>,
    bytes: Vec<u8>,
}

impl StrVec {
    pub fn new() -> Self {
        StrVec {
            offsets: vec![0],
            bytes: Vec::new(),
        }
    }
    pub fn with_capacity(n: usize, bytes: usize) -> Self {
        let mut offsets = Vec::with_capacity(n + 1);
        offsets.push(0);
        StrVec {
            offsets,
            bytes: Vec::with_capacity(bytes),
        }
    }
    /// From the offsets (`0` first, ascending) and the bytes they point into.
    pub fn from_parts(offsets: Vec<u32>, bytes: Vec<u8>) -> Self {
        debug_assert!(offsets.first() == Some(&0) && offsets.windows(2).all(|w| w[0] <= w[1]));
        debug_assert!(offsets.last().is_some_and(|&e| e as usize <= bytes.len()));
        StrVec { offsets, bytes }
    }
    pub fn from_iter<'a>(it: impl IntoIterator<Item = &'a [u8]>) -> Self {
        let mut s = Self::new();
        for x in it {
            s.push(x);
        }
        s
    }
    #[inline]
    pub fn push(&mut self, s: &[u8]) {
        if self.offsets.is_empty() {
            self.offsets.push(0);
        }
        self.bytes.extend_from_slice(s);
        // (stopping is better than strings that are read back wrong)
        assert!(
            self.bytes.len() <= u32::MAX as usize,
            "more than 4 GiB of strings in one list"
        );
        self.offsets.push(self.bytes.len() as u32);
    }
    /// [`Self::push`] for lists whose size nobody has bounded: one of more than 4 GiB is an error.
    pub fn try_push(&mut self, s: &[u8]) -> rdb_common::Result<()> {
        if self.bytes.len() + s.len() > u32::MAX as usize {
            return Err(rdb_common::Error::Unsupported(
                "more than 4 GiB of strings in one list".into(),
            ));
        }
        self.push(s);
        Ok(())
    }
    #[inline]
    pub fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    #[inline]
    pub fn get(&self, i: usize) -> &[u8] {
        match (self.offsets.get(i), self.offsets.get(i + 1)) {
            (Some(&a), Some(&b)) => self.bytes.get(a as usize..b as usize).unwrap_or(&[]),
            _ => &[],
        }
    }
    pub fn iter(&self) -> impl Iterator<Item = &[u8]> + '_ {
        (0..self.len()).map(|i| self.get(i))
    }
    pub fn heap_bytes(&self) -> usize {
        self.offsets.capacity() * 4 + self.bytes.capacity()
    }
    pub fn data_len(&self) -> usize {
        self.bytes.len()
    }
    /// Buffers in the Arrow Utf8 layout: (offsets, data).
    pub fn arrow_buffers(&self) -> (&[u32], &[u8]) {
        (&self.offsets, &self.bytes)
    }
}
