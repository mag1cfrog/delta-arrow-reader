//! Compare malformed URI lookups against the Spark 4.2.0 fixture.
#[path = "support/spark_results.rs"]
mod spark_results;

use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use delta_arrow_reader_spark_sql::configure_spark_sql;
use flate2::read::GzDecoder;
use serde_json::{Value, json};
use spark_results::{TestResult, capture_executed_query_result};

#[tokio::test]
async fn invalid_uri_parts_match_spark() -> TestResult {
    let ctx = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let fixture: Value = serde_json::from_reader(GzDecoder::new(
        include_bytes!("fixtures/try-parse-url-syntax/spark.json.gz").as_slice(),
    ))?;
    for case in fixture["cases"]
        .as_array()
        .ok_or("missing cases")?
        .iter()
        .filter(|c| c["group"] == "invalid")
    {
        let mut case = case.clone();
        case["ordered"] = json!(true);
        let actual = capture_executed_query_result(&ctx, &case).await?;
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
    Ok(())
}
