//! Compare generator output rows and required fields with Spark 4.2.0.
#[path = "support/spark_results.rs"]
mod spark_results;

use std::io::Cursor;
use std::sync::Arc;

use arrow::ipc::reader::StreamReader;
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use delta_arrow_reader_spark_sql::configure_spark_sql;
use flate2::read::GzDecoder;
use serde_json::Value;
use spark_results::{TestResult, capture_executed_query_result};

#[tokio::test]
async fn collection_generators_preserve_required_output_fields() -> TestResult {
    let table = include_bytes!("fixtures/generator-fields/bench.arrow");
    let reader = StreamReader::try_new(Cursor::new(table), None)?;
    let schema = reader.schema();
    let batches = reader.collect::<Result<Vec<_>, _>>()?;
    let state = configure_spark_sql(
        SessionStateBuilder::new()
            .with_default_features()
            .with_config(SessionConfig::new().with_target_partitions(1)),
    )
    .build();
    let session = SessionContext::new_with_state(state);
    session.register_table("bench", Arc::new(MemTable::try_new(schema, vec![batches])?))?;

    let reference = include_bytes!("fixtures/generator-fields/spark.json.gz");
    let reference: Value = serde_json::from_reader(GzDecoder::new(&reference[..]))?;
    assert_eq!(reference["spark_version"], "4.2.0");
    let mut checked = 0;
    for case in reference["cases"].as_array().ok_or("missing cases")? {
        let id = case["id"].as_str().ok_or("missing case name")?;
        if case.get("error").is_some()
            || id.starts_with("variant_explode")
            || matches!(
                id,
                "inline-optional_records" | "inline_outer-optional_records"
            )
        {
            continue;
        }
        let actual = capture_executed_query_result(&session, case).await?;
        assert_eq!(actual["rows"], case["rows"], "{id}, ANSI {}", case["ansi"]);
        assert_eq!(
            actual["schema"], case["schema"],
            "{id}, ANSI {}",
            case["ansi"]
        );
        checked += 1;
    }
    assert_eq!(checked, 116);
    Ok(())
}
