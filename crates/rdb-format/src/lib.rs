//! On-disk format: storage, segments, dictionaries, indexes, block cache, manifests.
pub mod cache;
pub mod faults;
pub mod manifest;
pub mod pack;
pub mod segment;
pub mod storage;
pub mod strvec;
pub mod view;

pub use cache::BlockCache;
pub use segment::{ColType, KeywordOpts, PreparedCol, SegmentReader, SegmentWriter, SortedKeys, WriteOpts};
pub use storage::{Advice, FaultyStorage, LocalFs, Mapped, MemStorage, Storage, StorageWrite};
pub use strvec::StrVec;
