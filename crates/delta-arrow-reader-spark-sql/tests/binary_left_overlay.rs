//! Byte-oriented Spark string functions retain arbitrary binary data.
#[expect(
    dead_code,
    reason = "These literal cases use the capture helper without its input tables."
)]
#[path = "support/string_binary.rs"]
mod string_binary;

use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use delta_arrow_reader_spark_sql::configure_spark_sql;
use flate2::read::GzDecoder;
use serde_json::{Value, json};
use string_binary::{TestResult, capture_result};

async fn compare(function: &str) -> TestResult {
    let ctx = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let cases: Vec<Value> = serde_json::from_reader(GzDecoder::new(
        include_bytes!("fixtures/binary-string-signatures/spark.json.gz").as_slice(),
    ))?;
    let cases: Vec<_> = cases.iter().filter(|r| r["function"] == function).collect();
    assert!(!cases.is_empty());
    for case in cases {
        let actual = capture_result(&ctx, case).await?;
        assert_eq!(
            actual["physical_schema"]["fields"][0]["type"], case["type"],
            "{case}"
        );
        let rows: Vec<_> = case["rows"]
            .as_array()
            .ok_or("missing reference rows")?
            .iter()
            .map(|v| json!([v]))
            .collect();
        assert_eq!(actual["rows"], json!(rows), "{case}");
    }
    Ok(())
}

#[tokio::test]
async fn binary_left_matches_spark() -> TestResult {
    compare("left").await
}

#[tokio::test]
async fn binary_overlay_matches_spark() -> TestResult {
    compare("overlay").await
}
