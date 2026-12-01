//! Engine: batches, expressions, scanning, top-N, aggregations, tables, sharding, replication.
pub mod agg;
pub mod batch;
pub mod cluster;
pub mod datagen;
pub mod expr;
pub mod hll;
pub mod naive;
pub mod par;
pub mod query;
pub mod scan;
pub mod schema;
pub mod segbuild;
pub mod table;
pub mod text;
pub mod topn;

pub use batch::{Array, Batch};
pub use expr::Expr;
pub use scan::{Pred, SegmentView};
pub use schema::{ColumnDef, TableSchema, Value};
