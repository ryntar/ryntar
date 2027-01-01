//! A queue that grows where nothing can be refused any more.
use std::collections::VecDeque;

/// What waits, in the order it came. One table for all would be copied into one twice as large when it is full: millions
/// of bytes at once, for a message of a few, after the change it is about. Pieces take what is in them.
pub(crate) struct Queue<T> {
    /// (none is empty but one that is alone: it is kept for the next that comes)
    pieces: VecDeque<VecDeque<T>>,
    len: usize,
}

impl<T> Default for Queue<T> {
    fn default() -> Queue<T> {
        Queue {
            pieces: VecDeque::new(),
            len: 0,
        }
    }
}

impl<T> Queue<T> {
    const PIECE: usize = 1024;

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn push(&mut self, x: T) {
        if self.pieces.back().is_none_or(|p| p.len() == Self::PIECE) {
            // (most have a few)
            let size = if self.pieces.is_empty() { 0 } else { Self::PIECE };
            self.pieces.push_back(VecDeque::with_capacity(size));
        }
        if let Some(p) = self.pieces.back_mut() {
            p.push_back(x);
            self.len += 1;
        }
    }

    /// The one that waits longest.
    pub fn pop(&mut self) -> Option<T> {
        let first = self.pieces.front_mut()?;
        let x = first.pop_front()?;
        self.len -= 1;
        if first.is_empty() && self.pieces.len() > 1 {
            self.pieces.pop_front();
        }
        Some(x)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_came_first_goes_first() {
        let (mut q, mut there) = (Queue::default(), VecDeque::new());
        let mut next = 0;
        // (it grows over several pieces, and empties, a few times)
        for (push, pop) in [
            (1, 1),
            (1, 2),
            (3000, 500),
            (700, 3200),
            (2048, 2048),
            (1024, 1023),
            (5, 9),
        ] {
            for _ in 0..push {
                q.push(next);
                there.push_back(next);
                next += 1;
            }
            for _ in 0..pop {
                assert_eq!(q.pop(), there.pop_front());
                assert_eq!((q.len(), q.is_empty()), (there.len(), there.is_empty()));
            }
        }
        assert!(q.pieces.len() <= 1);
    }

    #[test]
    fn no_piece_grows_over_its_size() {
        let mut q = Queue::default();
        (0..100_000).for_each(|x| q.push(x));
        assert!(q.pieces.iter().all(|p| p.capacity() <= 2 * Queue::<i32>::PIECE));
        assert!(q.pieces.capacity() < 1000);
    }
}
