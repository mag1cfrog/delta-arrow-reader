//! Compare entry expressions to the captured Spark rows and fields.
#[path = "support/map_entry_layouts.rs"]
mod layouts;

#[tokio::test]
async fn map_entry_expressions_use_spark_field_names()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    layouts::check_forms(&[
        "map_entries",
        "map_from_entries",
        "inline",
        "inline_outer",
        "transform",
        "filter",
        "entry_key",
        "entry_value",
        "cast",
    ])
    .await
}
