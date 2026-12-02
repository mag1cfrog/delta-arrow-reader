//! Compare literal JSON_TUPLE field names to Spark's typed results.
#[path = "support/spark_results.rs"]
mod spark_results;

use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use delta_arrow_reader_spark_sql::configure_spark_sql;
use flate2::read::GzDecoder;
use serde_json::{Value, json};
use spark_results::{TestResult, capture_executed_query_result};

#[tokio::test]
async fn long_field_name_matches_spark_in_both_ansi_modes() -> TestResult {
    let state = configure_spark_sql(
        SessionStateBuilder::new()
            .with_default_features()
            .with_config(SessionConfig::new().with_target_partitions(1)),
    )
    .build();
    let session = SessionContext::new_with_state(state);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("json_s", DataType::Utf8, true),
    ]));
    let mut batches = Vec::new();
    for start in (0..8192).step_by(256) {
        let ids = start..start + 256;
        batches.push(RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(ids.clone().map(|i| i as i64))),
                Arc::new(StringArray::from_iter_values(ids.map(|_| "{}"))),
            ],
        )?);
    }
    session.register_table("bench", Arc::new(MemTable::try_new(schema, vec![batches])?))?;
    let field_name = "x".repeat(262_144);
    let sql = format!("SELECT id, json_tuple(json_s, '{field_name}') AS value FROM bench");
    for bytes in [
        include_bytes!("fixtures/json-tuple-fields/json-tuple-false.json.gz").as_slice(),
        include_bytes!("fixtures/json-tuple-fields/json-tuple-true.json.gz").as_slice(),
    ] {
        let reference: Value = serde_json::from_reader(GzDecoder::new(bytes))?;
        assert_eq!(reference["spark_version"], "4.2.0");
        let actual = capture_executed_query_result(
            &session,
            &json!({"ansi":reference["ansi"], "ordered":true, "sql":sql}),
        )
        .await?;
        assert_eq!(actual["schema"], reference["executed_schema"]);
        let rows = actual["rows"].as_array().ok_or("missing query rows")?;
        let expected = reference["rows"]
            .as_array()
            .ok_or("missing captured rows")?;
        assert_eq!(rows.len(), expected.len());
        for (row, captured) in rows.iter().zip(expected) {
            let id = captured[0].as_i64().ok_or("missing captured id")?;
            let value = &captured[1];
            assert_eq!(*row, json!([id.to_string(), value]));
        }
    }
    Ok(())
}
