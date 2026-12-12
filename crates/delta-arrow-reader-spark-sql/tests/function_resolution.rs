//! Check the names, types, nullability and rows produced by resolved SQL functions.

use std::collections::BTreeSet;

use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use delta_arrow_reader_spark_sql::configure_spark_sql;
use serde_json::{Value, json};

#[path = "support/spark_results.rs"]
mod spark_results;

use spark_results::{TestResult, capture_executed_query_result};

async fn check_queries(queries: &str, reference: &str) -> TestResult {
    let queries: Value = serde_json::from_str(queries)?;
    let queries = queries.as_object().ok_or("missing queries")?;
    let mut reference: Value = serde_json::from_str(reference)?;
    assert_eq!(reference["spark_version"], "4.2.0");
    assert_eq!(reference["timezone"], "UTC");
    let session = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let mut seen = BTreeSet::new();
    let mut differences = Vec::new();
    for case in reference["cases"].as_array_mut().ok_or("missing cases")? {
        let id = case["id"].as_str().ok_or("missing id")?.to_owned();
        let ansi = case["ansi"].as_bool().ok_or("missing ANSI mode")?;
        assert!(seen.insert((id.clone(), ansi)));
        case["sql"] = queries.get(&id).ok_or("unknown case")?.clone();
        let expected = json!({"schema":case["schema"], "rows":case["rows"]});
        let actual = capture_executed_query_result(&session, case)
            .await
            .unwrap_or_else(|error| json!({"error":error.to_string()}));
        if actual != expected {
            differences.push(format!(
                "{id} ANSI={ansi}: expected {expected}, got {actual}"
            ));
        }
    }
    assert_eq!(seen.len(), 2 * queries.len());
    assert!(differences.is_empty(), "{}", differences.join("\n"));
    Ok(())
}

#[tokio::test]
async fn aggregates_distinguish_casts_with_the_same_internal_name() -> TestResult {
    check_queries(
        include_str!("fixtures/function-resolution/aggregate-names.sql.json"),
        include_str!("fixtures/function-resolution/aggregate-names.spark.json"),
    )
    .await
}
