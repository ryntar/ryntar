//! Bitmap: u64 words, least significant bit first — byte-for-byte identical to the Apache Arrow validity buffer.

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Bitmap {
    words: Vec<u64>,
    len: usize,
}

impl Bitmap {
    pub fn new(len: usize, value: bool) -> Self {
        let mut b = Bitmap {
            words: vec![if value { !0 } else { 0 }; len.div_ceil(64)],
            len,
        };
        b.mask_tail();
        b
    }
    pub fn from_words(words: Vec<u64>, len: usize) -> Self {
        let mut b = Bitmap { words, len };
        b.words.resize(len.div_ceil(64), 0);
        b.mask_tail();
        b
    }
    pub fn from_fn(len: usize, f: impl Fn(usize) -> bool) -> Self {
        let mut b = Bitmap::new(len, false);
        for i in 0..len {
            if f(i) {
                b.set(i);
            }
        }
        b
    }
    /// From bytes (LSB-first); extra bits are zeroed.
    pub fn from_bytes(bytes: &[u8], len: usize) -> Self {
        let mut words = vec![0u64; len.div_ceil(64)];
        for (i, c) in bytes.chunks(8).enumerate().take(words.len()) {
            let mut t = [0u8; 8];
            t[..c.len()].copy_from_slice(c);
            words[i] = u64::from_le_bytes(t);
        }
        Bitmap::from_words(words, len)
    }
    pub fn to_bytes(&self, out: &mut Vec<u8>) {
        let nbytes = self.len.div_ceil(8);
        let start = out.len();
        for w in &self.words {
            out.extend_from_slice(&w.to_le_bytes());
        }
        out.truncate(start + nbytes);
    }
    fn mask_tail(&mut self) {
        let r = self.len % 64;
        if r != 0 {
            if let Some(last) = self.words.last_mut() {
                *last &= (1u64 << r) - 1;
            }
        }
    }
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    #[inline]
    pub fn get(&self, i: usize) -> bool {
        self.words.get(i >> 6).is_some_and(|w| w >> (i & 63) & 1 == 1)
    }
    #[inline]
    pub fn set(&mut self, i: usize) {
        // (the last word may have room for more: what is past the end stays zero)
        if let Some(w) = self.words.get_mut(i >> 6).filter(|_| i < self.len) {
            *w |= 1 << (i & 63);
        }
    }
    #[inline]
    pub fn clear(&mut self, i: usize) {
        if let Some(w) = self.words.get_mut(i >> 6) {
            *w &= !(1 << (i & 63));
        }
    }
    /// Set the bits of the range [from, to).
    pub fn set_range(&mut self, from: usize, to: usize) {
        let to = to.min(self.len);
        let mut i = from;
        while i < to {
            let w = i >> 6;
            let lo = i & 63;
            let n = (64 - lo).min(to - i);
            let mask = if n == 64 { !0 } else { ((1u64 << n) - 1) << lo };
            self.words[w] |= mask;
            i += n;
        }
    }
    pub fn count_ones(&self) -> usize {
        self.words.iter().map(|w| w.count_ones() as usize).sum()
    }
    pub fn all(&self) -> bool {
        self.count_ones() == self.len
    }
    pub fn none(&self) -> bool {
        self.words.iter().all(|w| *w == 0)
    }
    pub fn words(&self) -> &[u64] {
        &self.words
    }
    pub fn words_mut(&mut self) -> &mut [u64] {
        &mut self.words
    }
    pub fn and_assign(&mut self, o: &Bitmap) {
        debug_assert_eq!(self.words.len(), o.words.len(), "bitmap length mismatch");
        for (a, b) in self.words.iter_mut().zip(&o.words) {
            *a &= b;
        }
    }
    pub fn or_assign(&mut self, o: &Bitmap) {
        debug_assert_eq!(self.words.len(), o.words.len(), "bitmap length mismatch");
        for (a, b) in self.words.iter_mut().zip(&o.words) {
            *a |= b;
        }
    }
    pub fn and_not_assign(&mut self, o: &Bitmap) {
        for (a, b) in self.words.iter_mut().zip(&o.words) {
            *a &= !b;
        }
    }
    pub fn not_assign(&mut self) {
        for a in &mut self.words {
            *a = !*a;
        }
        self.mask_tail();
    }
    /// Indices of the set bits in ascending order.
    pub fn iter_ones(&self) -> impl Iterator<Item = usize> + '_ {
        self.words.iter().enumerate().flat_map(|(wi, &w)| {
            let mut w = w;
            std::iter::from_fn(move || {
                if w == 0 {
                    None
                } else {
                    let t = w.trailing_zeros() as usize;
                    w &= w - 1;
                    Some(wi * 64 + t)
                }
            })
        })
    }
    /// Number of set bits in [0, i).
    pub fn rank(&self, i: usize) -> usize {
        let i = i.min(self.len);
        let full: usize = self.words[..i >> 6].iter().map(|w| w.count_ones() as usize).sum();
        let r = i & 63;
        full + if r == 0 {
            0
        } else {
            (self.words[i >> 6] & ((1u64 << r) - 1)).count_ones() as usize
        }
    }
    pub fn heap_bytes(&self) -> usize {
        self.words.len() * 8
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn basics() {
        let mut b = Bitmap::new(130, false);
        assert!(b.none());
        b.set(0);
        b.set(64);
        b.set(129);
        b.set(500); // out of range — ignored
        assert_eq!(b.iter_ones().collect::<Vec<_>>(), vec![0, 64, 129]);
        assert_eq!(b.rank(65), 2);
        assert_eq!(b.rank(1000), 3);
        b.set_range(60, 70);
        assert_eq!(b.count_ones(), 12);
        let mut n = b.clone();
        n.not_assign();
        assert_eq!(n.count_ones(), 130 - 12);
        let mut bytes = Vec::new();
        b.to_bytes(&mut bytes);
        assert_eq!(bytes.len(), 17);
        assert_eq!(Bitmap::from_bytes(&bytes, 130), b);
        assert!(Bitmap::new(130, true).all());
        assert!(!b.get(100000));
        // short/garbage bytes do not break it
        assert_eq!(Bitmap::from_bytes(&[0xff], 130).count_ones(), 8);
        assert_eq!(Bitmap::from_bytes(&[0xff; 64], 3).count_ones(), 3);
    }
}
