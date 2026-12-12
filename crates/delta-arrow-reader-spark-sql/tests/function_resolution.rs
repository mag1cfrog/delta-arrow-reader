//! Check the names, types, nullability and rows produced by resolved SQL functions.

use std::collections::BTreeSet;

use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};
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
        if let Some(condition) = case["condition"].as_str() {
            let options = SparkSqlOptions {
                ansi_mode: ansi,
                ..Default::default()
            };
            let error = plan_query(
                &session,
                case["sql"].as_str().ok_or("missing SQL")?,
                &options,
            )
            .await
            .err()
            .map(|error| error.to_string());
            if !error
                .as_deref()
                .is_some_and(|e| e.contains(&format!("[{condition}]")))
            {
                differences.push(format!(
                    "{id} ANSI={ansi}: expected [{condition}], got {error:?}"
                ));
            }
            continue;
        }
        if let Some(condition) = case["execution_error"].as_str() {
            let error = capture_executed_query_result(&session, case)
                .await
                .err()
                .map(|error| error.to_string());
            // The native integer DIV kernel reports Arrow's typed failure.
            let matched = error.as_deref().is_some_and(|message| match condition {
                "DIVIDE_BY_ZERO" => message.contains("Arrow error: Divide by zero error"),
                _ => message.contains(&format!("[{condition}]")),
            });
            if !matched {
                differences.push(format!("{id} ANSI={ansi}: expected failure [{condition}]"));
            }
            continue;
        }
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

#[tokio::test]
async fn btrim_accepts_binary_source_and_trim_set() -> TestResult {
    check_queries(
        include_str!("fixtures/function-resolution/btrim.sql.json"),
        include_str!("fixtures/function-resolution/btrim.spark.json"),
    )
    .await
}

#[tokio::test]
async fn btrim_keeps_the_documented_utf8_boundary() -> TestResult {
    let queries: Value = serde_json::from_str(include_str!(
        "fixtures/function-resolution/btrim-malformed.sql.json"
    ))?;
    let reference: Value = serde_json::from_str(include_str!(
        "fixtures/function-resolution/btrim-malformed.spark.json"
    ))?;
    let session = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let cases = reference["cases"].as_array().ok_or("missing cases")?;
    assert_eq!(cases.len(), 4);
    for case in cases {
        let id = case["id"].as_str().ok_or("missing case ID")?;
        // Spark can keep malformed bytes in STRING. Arrow cannot represent
        // that result. Never replace those bytes or silently return NULL.
        assert!(case["rows"][0][0].is_string());
        let input = json!({"sql":queries[id], "ansi":case["ansi"]});
        let error = capture_executed_query_result(&session, &input)
            .await
            .expect_err("malformed binary input must fail the checked cast");
        assert!(
            error.to_string().contains("invalid utf-8 sequence"),
            "{id}: {error}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn named_arguments_bind_only_to_their_generator_parameter() -> TestResult {
    check_queries(
        include_str!("fixtures/function-resolution/generators.sql.json"),
        include_str!("fixtures/function-resolution/generators.spark.json"),
    )
    .await
}

#[tokio::test]
async fn map_lambdas_match_spark() -> TestResult {
    check_queries(
        include_str!("fixtures/function-resolution/map-lambdas.sql.json"),
        include_str!("fixtures/function-resolution/map-lambdas.spark.json"),
    )
    .await
}

#[tokio::test]
async fn zip_lambdas_match_spark() -> TestResult {
    check_queries(
        include_str!("fixtures/function-resolution/zip-lambdas.sql.json"),
        include_str!("fixtures/function-resolution/zip-lambdas.spark.json"),
    )
    .await
}

#[tokio::test]
async fn interval_percentiles_match_spark() -> TestResult {
    check_queries(
        include_str!("fixtures/function-resolution/interval-percentiles.sql.json"),
        include_str!("fixtures/function-resolution/interval-percentiles.spark.json"),
    )
    .await
}
