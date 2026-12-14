//! Targeted SQL regressions from the Sail comparison, checked against Spark 4.2.0.

use std::collections::{BTreeMap, BTreeSet};

use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use delta_arrow_reader_spark_sql::configure_spark_sql;
use serde_json::{Value, json};

#[path = "support/spark_results.rs"]
mod spark_results;

use spark_results::{TestResult, capture_executed_query_result};

async fn compare(inputs: &str, reference: &str) -> TestResult {
    let inputs: Vec<Value> = serde_json::from_str(inputs)?;
    let by_id = inputs
        .iter()
        .map(|q| Ok((q["id"].as_str().ok_or("missing ID")?, q)))
        .collect::<TestResult<BTreeMap<_, _>>>()?;
    assert_eq!(by_id.len(), inputs.len());
    let reference: Value = serde_json::from_str(reference)?;
    assert_eq!(reference["spark_version"], "4.2.0");
    assert_eq!(reference["timezone"], "UTC");
    let session = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let mut seen = BTreeSet::new();
    for case in reference["cases"].as_array().ok_or("missing cases")? {
        let id = case["id"].as_str().ok_or("missing case ID")?;
        let ansi = case["ansi"].as_bool().ok_or("missing ANSI mode")?;
        assert!(seen.insert((id, ansi)));
        let mut input = by_id[id].clone();
        input["ansi"] = json!(ansi);
        let actual = capture_executed_query_result(&session, &input).await;
        if let Some(condition) = case["condition"].as_str() {
            let error = actual.err().ok_or("expected Spark failure")?.to_string();
            assert!(
                error.contains(&format!("[{condition}]")),
                "{id} ANSI={ansi}: {condition}"
            );
        } else {
            let actual = actual?;
            assert_eq!(actual["schema"], case["schema"], "{id} ANSI={ansi}");
            assert_eq!(actual["rows"], case["rows"], "{id} ANSI={ansi}");
        }
    }
    assert_eq!(seen.len(), 2 * inputs.len());
    Ok(())
}

#[tokio::test]
async fn grouping_cast_names() -> TestResult {
    compare(
        include_str!("fixtures/sail-regressions/2934.sql.json"),
        include_str!("fixtures/sail-regressions/2934.spark.json"),
    )
    .await
}

#[tokio::test]
async fn floating_point_decimal_rounding() -> TestResult {
    compare(
        include_str!("fixtures/sail-regressions/3024.sql.json"),
        include_str!("fixtures/sail-regressions/3024.spark.json"),
    )
    .await
}

#[tokio::test]
async fn nested_case_intervals() -> TestResult {
    compare(
        include_str!("fixtures/sail-regressions/2955.sql.json"),
        include_str!("fixtures/sail-regressions/2955.spark.json"),
    )
    .await
}

#[tokio::test]
async fn correlated_aggregate_outer_fields() -> TestResult {
    compare(
        include_str!("fixtures/sail-regressions/3029.sql.json"),
        include_str!("fixtures/sail-regressions/3029.spark.json"),
    )
    .await
}

#[tokio::test]
async fn sliding_bit_xor() -> TestResult {
    compare(
        include_str!("fixtures/sail-regressions/3134.sql.json"),
        include_str!("fixtures/sail-regressions/3134.spark.json"),
    )
    .await
}

#[tokio::test]
async fn typed_dotted_map_access() -> TestResult {
    compare(
        include_str!("fixtures/sail-regressions/2962.sql.json"),
        include_str!("fixtures/sail-regressions/2962.spark.json"),
    )
    .await
}

#[tokio::test]
async fn literal_map_alias_distinguishes_present_null_and_missing_fields() -> TestResult {
    let session = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    for ansi in [false, true] {
        let actual = capture_executed_query_result(
            &session,
            &json!({
                "sql": "SELECT map('a', 1, 'b', CAST(NULL AS INT)) AS m, m.a, m.b, m.missing",
                "ansi": ansi,
            }),
        )
        .await?;
        let fields = &actual["schema"]["fields"];
        assert_eq!(fields[1]["nullable"], false);
        assert_eq!(fields[2]["nullable"], true);
        assert_eq!(fields[3]["nullable"], true);
        assert_eq!(
            actual["rows"],
            json!([[[["a", "1"], ["b", null]], "1", null, null]])
        );
    }
    Ok(())
}

#[tokio::test]
async fn date_range_interval_types() -> TestResult {
    compare(
        include_str!("fixtures/sail-regressions/3200.sql.json"),
        include_str!("fixtures/sail-regressions/3200.spark.json"),
    )
    .await
}
