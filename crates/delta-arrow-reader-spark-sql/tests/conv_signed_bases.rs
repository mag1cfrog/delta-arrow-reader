//! Compare signed radix conversions against the Spark 4.2.0 fixture.
#[path = "support/spark_results.rs"]
mod spark_results;

use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use delta_arrow_reader_spark_sql::configure_spark_sql;
use flate2::read::GzDecoder;
use serde_json::{Value, json};
use spark_results::{TestResult, capture_executed_query_result};

#[tokio::test]
async fn signed_bases_match_spark() -> TestResult {
    let ctx = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let cases: Vec<Value> = serde_json::from_reader(GzDecoder::new(
        include_bytes!("fixtures/conv-signed-bases/spark.json.gz").as_slice(),
    ))?;
    for mut case in cases {
        case["ordered"] = json!(true);
        let result = capture_executed_query_result(&ctx, &case).await;
        if let Some(condition) = case["error"].as_str() {
            let err = result.err().ok_or("expected a conversion error")?;
            assert!(err.to_string().contains(condition), "{case}: {err}");
        } else {
            let actual = result?;
            assert_eq!(
                actual["schema"]["fields"][0]["type"], case["type"],
                "{case}"
            );
            let expected: Vec<_> = case["rows"]
                .as_array()
                .ok_or("missing reference rows")?
                .iter()
                .map(|v| json!([v]))
                .collect();
            assert_eq!(actual["rows"], json!(expected), "{case}");
        }
    }
    Ok(())
}
