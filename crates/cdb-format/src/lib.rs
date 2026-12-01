//! On-disk format: storage, segments, dictionaries, indexes, block cache, manifests.
pub mod cache;
pub mod manifest;
pub mod segment;
pub mod storage;
pub mod strvec;

pub use cache::BlockCache;
pub use segment::{ColType, KeywordOpts, SegmentReader, SegmentWriter, WriteOpts};
pub use storage::{FaultyStorage, LocalFs, MemStorage, Storage, StorageWrite};
pub use strvec::StrVec;
