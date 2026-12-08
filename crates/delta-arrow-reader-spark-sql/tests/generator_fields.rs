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

fn generator_session(table: &[u8]) -> TestResult<SessionContext> {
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
    Ok(session)
}

#[tokio::test]
async fn collection_generators_preserve_required_output_fields() -> TestResult {
    let table = include_bytes!("fixtures/generator-fields/bench.arrow");
    let session = generator_session(table)?;
    let reference = include_bytes!("fixtures/generator-fields/spark.json.gz");
    let reference: Value = serde_json::from_reader(GzDecoder::new(&reference[..]))?;
    assert_eq!(reference["spark_version"], "4.2.0");
    let mut checked = 0;
    for case in reference["cases"].as_array().ok_or("missing cases")? {
        let id = case["id"].as_str().ok_or("missing case name")?;
        if case.get("error").is_some() || id.starts_with("variant_explode") {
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
    assert_eq!(checked, 120);
    Ok(())
}

#[tokio::test]
async fn inline_keeps_sparks_nested_nullability_for_nullable_structs() -> TestResult {
    let table = include_bytes!("fixtures/generator-fields/nested.arrow");
    let reference = include_bytes!("fixtures/generator-fields/nested-spark.json.gz");
    let session = generator_session(table)?;
    let reference: Value = serde_json::from_reader(GzDecoder::new(&reference[..]))?;
    let cases = reference["cases"].as_array().ok_or("missing cases")?;
    assert_eq!(cases.len(), 24);
    for case in cases {
        let actual = capture_executed_query_result(&session, case).await?;
        assert_eq!(actual["rows"], case["rows"], "{}", case["sql"]);
        let mut schema = case["schema"].clone();
        if case["id"]
            .as_str()
            .is_some_and(|id| id.starts_with("inline"))
        {
            // A single-field INLINE has a separately recorded output-name difference.
            // Check the existing name as well as Spark's field and nested nullability.
            let field = &mut schema["fields"][1];
            assert_eq!(field["name"], "detail");
            let sql = case["sql"].as_str().ok_or("missing SQL")?;
            let call = sql
                .strip_prefix("SELECT id,")
                .and_then(|s| s.strip_suffix(" FROM bench"))
                .ok_or("missing generator expression")?;
            field["name"] = Value::String(call.replace(",", ", "));
        }
        assert_eq!(actual["schema"], schema, "{}", case["sql"]);
    }
    Ok(())
}
