//! Compare parsed VARIANT numbers, aggregate schema merging and numeric readers with Spark.
#[path = "support/spark_results.rs"]
mod spark_results;

use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use delta_arrow_reader_spark_sql::configure_spark_sql;
use flate2::read::GzDecoder;
use serde_json::{Value, json};
use spark_results::{TestResult, capture_executed_query_result};

#[tokio::test]
async fn captured_variant_numbers_match_spark() -> TestResult {
    let ctx = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let open: Value = serde_json::from_str(include_str!(
        "fixtures/variant-number-schema/open-controls.json"
    ))?;
    for (group, capture) in [
        (
            "grouped",
            include_bytes!("fixtures/variant-number-schema/spark.json.gz").as_slice(),
        ),
        (
            "consumers",
            include_bytes!("fixtures/variant-number-schema/consumers.json.gz").as_slice(),
        ),
    ] {
        let cases: Vec<Value> = serde_json::from_reader(GzDecoder::new(capture))?;
        let mut checked = [0; 2];
        for mut case in cases {
            let sql = case["sql"].as_str().ok_or("missing SQL")?.to_owned();
            if sql.contains(" OVER ")
                || open[group]
                    .as_array()
                    .ok_or("missing control list")?
                    .contains(&case["sql"])
            {
                continue;
            }
            checked[usize::from(case["ansi"].as_bool().ok_or("missing mode")?)] += 1;
            case["ordered"] = json!(true);
            let observed = capture_executed_query_result(&ctx, &case).await;
            if let Some(condition) = case["error"].as_str() {
                let error = observed.err().ok_or("expected Spark failure")?;
                assert!(error.to_string().contains(condition), "{sql}: {error}");
                continue;
            }
            let observed = observed?;
            let spark_type = case["type"].as_str().ok_or("missing Spark type")?;
            let field_type = match spark_type {
                "tinyint" => "byte",
                "smallint" => "short",
                "int" => "integer",
                "bigint" => "long",
                other => other,
            };
            assert_eq!(
                observed["schema"]["fields"][0]["type"], field_type,
                "{case}"
            );
            let expected = case["rows"].as_array().ok_or("missing Spark rows")?;
            let actual = observed["rows"].as_array().ok_or("missing rows")?;
            assert_eq!(actual.len(), expected.len(), "{case}");
            for (row, expected) in actual.iter().zip(expected) {
                let value = &row[0];
                if expected.is_null() {
                    assert!(value.is_null(), "{case}");
                    continue;
                }
                let text = expected
                    .as_str()
                    .ok_or("expected a formatted Spark value")?;
                match spark_type {
                    "float" | "double" => {
                        let expected = text.parse::<f64>()?;
                        let bits = if spark_type == "float" {
                            format!("{:08x}", (expected as f32).to_bits())
                        } else {
                            format!("{:016x}", expected.to_bits())
                        };
                        assert_eq!(value.as_str(), Some(bits.as_str()), "{case}");
                    }
                    "boolean" => assert_eq!(
                        value.as_bool().or_else(|| value.as_str()?.parse().ok()),
                        Some(text == "True"),
                        "{case}"
                    ),
                    _ => assert_eq!(
                        value
                            .as_str()
                            .map(str::to_owned)
                            .unwrap_or_else(|| value.to_string()),
                        text,
                        "{case}"
                    ),
                }
            }
        }
        assert_eq!(
            checked,
            if group == "grouped" {
                [38, 38]
            } else {
                [33, 33]
            }
        );
    }
    Ok(())
}
