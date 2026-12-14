//! Shared real-Parquet integration-test fixtures.

#[path = "support/real_parquet_delta_table.rs"]
mod real_parquet_delta_table;

pub(crate) use real_parquet_delta_table::RealParquetDeltaTable;

// Kernel can inspect this feature, but DAR cannot scan it.
pub(crate) fn variant_protocol() -> serde_json::Value {
    serde_json::json!({"protocol": {
        "minReaderVersion": 3, "minWriterVersion": 7,
        "readerFeatures": ["variantType"], "writerFeatures": ["variantType"]
    }})
}
