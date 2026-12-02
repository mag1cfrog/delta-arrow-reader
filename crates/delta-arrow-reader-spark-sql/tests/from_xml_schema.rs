//! Compare the XML fixture to Spark's typed results with a scalar schema.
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

// Match the #1391 input for the 8,192 captured IDs.
fn xml_input(id: usize) -> Option<String> {
    if id.is_multiple_of(16) {
        return None;
    }
    let mut v = (id as u64).wrapping_add(0x1391_5eed_2026_1119);
    v = (v ^ (v >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    v = (v ^ (v >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    Some(format!("<r><x>{}</x></r>", (v ^ (v >> 31)) % 31))
}

#[tokio::test]
async fn padded_schema_matches_spark_in_both_ansi_modes() -> TestResult {
    let state = configure_spark_sql(
        SessionStateBuilder::new()
            .with_default_features()
            .with_config(SessionConfig::new().with_target_partitions(1)),
    )
    .build();
    let session = SessionContext::new_with_state(state);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("xml_s", DataType::Utf8, true),
    ]));
    let mut batches = Vec::new();
    for start in (0..8192).step_by(256) {
        let ids = start..start + 256;
        batches.push(RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(ids.clone().map(|i| i as i64))),
                Arc::new(StringArray::from_iter(ids.map(xml_input))),
            ],
        )?);
    }
    session.register_table("bench", Arc::new(MemTable::try_new(schema, vec![batches])?))?;
    let padding = " ".repeat(262_144 - "x BIGINT".len());
    let sql = format!("SELECT id, from_xml(xml_s, 'x BIGINT{padding}') AS value FROM bench");
    for bytes in [
        include_bytes!("fixtures/from-xml-schema/from-xml-false.json.gz").as_slice(),
        include_bytes!("fixtures/from-xml-schema/from-xml-true.json.gz").as_slice(),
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
            let value = captured[1]["x"].as_i64().map(|v| vec![v.to_string()]);
            assert_eq!(*row, json!([id.to_string(), value]));
        }
    }
    Ok(())
}
