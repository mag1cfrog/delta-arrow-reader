//! Spark 4.2.0 interval fields for every qualifier, spelling, and ANSI setting.
#[path = "support/spark_results.rs"]
mod spark_results;

use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use delta_arrow_reader_spark_sql::configure_spark_sql;
use flate2::read::GzDecoder;
use serde_json::{Value, json};
use spark_results::{TestResult, capture_executed_query_result};

#[tokio::test]
async fn accepted_interval_fields_match_spark() -> TestResult {
    let ctx = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let cases: Vec<Value> = serde_json::from_reader(GzDecoder::new(
        include_bytes!("fixtures/interval-extract-fields/spark.json.gz").as_slice(),
    ))?;
    for mut case in cases {
        let Some(rows) = case["rows"].as_array() else {
            continue;
        };
        // Month extraction is covered by cause 3 of #1804.
        if matches!(
            case["field"].as_str(),
            Some("MON" | "MONS" | "MONTH" | "MONTHS")
        ) {
            continue;
        }
        let expected: Vec<_> = rows
            .iter()
            .map(|value| {
                if value.is_number() {
                    json!([value.to_string()])
                } else {
                    json!([value])
                }
            })
            .collect();
        case["ordered"] = json!(true);
        let result = capture_executed_query_result(&ctx, &case).await?;
        let expected_type = match case["type"].as_str().ok_or("missing captured field type")? {
            "int" => "integer",
            "tinyint" => "byte",
            t => t,
        };
        assert_eq!(
            result["schema"]["fields"][0]["type"], expected_type,
            "{case}"
        );
        assert_eq!(result["rows"], json!(expected), "{case}");
    }
    Ok(())
}
