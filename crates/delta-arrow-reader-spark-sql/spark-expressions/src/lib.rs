//! Spark logical calls and physical evaluation, independent of SQL parsing.
mod concat;
mod execution;

pub use concat::{Concat, ConcatSupport};
pub use execution::NullPropagatingExpr;

#[cfg(feature = "sail-compat")]
mod compat;
#[cfg(feature = "sail-compat")]
pub use compat::SparkConcat;
