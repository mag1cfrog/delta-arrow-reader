//! Compare executed Arrow types and every returned value with Spark 4.2.0.
use std::error::Error;

use arrow::datatypes::DataType;
use arrow::util::display::array_value_to_string;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};
use flate2::read::GzDecoder;
use serde::Deserialize;
use serde_json::Value;

type TestResult = Result<(), Box<dyn Error + Send + Sync>>;

#[derive(Deserialize)]
struct Case {
    ansi: bool,
    sql: String,
    #[serde(rename = "type")]
    result_type: String,
    rows: Vec<Value>,
}

#[derive(Deserialize)]
struct OpenValueDifference {
    sql: String,
    spark_rows: Vec<Value>,
    staging_rows: Vec<Value>,
}

async fn compare(capture: &[u8], open: &[OpenValueDifference]) -> TestResult {
    let session = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let cases: Vec<Case> = serde_json::from_reader(GzDecoder::new(capture))?;
    let mut checked = [0; 2];
    for case in cases {
        let options = SparkSqlOptions {
            ansi_mode: case.ansi,
            ..Default::default()
        };
        let plan = plan_query(&session, &case.sql, &options)
            .await?
            .create_physical_plan(&session)
            .await?;
        let dtype = match case.result_type.as_str() {
            "bigint" => DataType::Int64,
            "int" => DataType::Int32,
            "date" => DataType::Date32,
            other => return Err(format!("unexpected Spark type {other}").into()),
        };
        assert_eq!(plan.schema().field(0).data_type(), &dtype, "{}", case.sql);
        let mut rows = Vec::new();
        for batch in collect(plan, session.task_ctx()).await? {
            let column = batch.column(0);
            assert_eq!(column.data_type(), &dtype);
            for i in 0..batch.num_rows() {
                rows.push(if column.is_null(i) {
                    None
                } else {
                    Some(array_value_to_string(column, i)?)
                });
            }
        }
        // Retain the separately recorded value differences while checking the Spark type on every row.
        let reference = if let Some(known) = open.iter().find(|known| known.sql == case.sql) {
            assert_eq!(case.rows, known.spark_rows, "{}", case.sql);
            &known.staging_rows
        } else {
            &case.rows
        };
        let expected: Vec<_> = reference
            .iter()
            .map(|v| match v {
                Value::Null => None,
                Value::String(s) => Some(s.clone()),
                n => Some(n.to_string()),
            })
            .collect();
        assert_eq!(rows, expected, "{}", case.sql);
        checked[usize::from(case.ansi)] += 1;
    }
    assert!(checked[0] > 0 && checked[0] == checked[1]);
    Ok(())
}

#[tokio::test]
async fn regression_count_returns_bigint() -> TestResult {
    compare(
        include_bytes!("fixtures/ordinary-integer-types/regr-count/spark.json.gz"),
        &[],
    )
    .await
}

#[tokio::test]
async fn bitmap_coordinates_return_bigint() -> TestResult {
    compare(
        include_bytes!("fixtures/ordinary-integer-types/bitmap-integers/spark.json.gz"),
        &[],
    )
    .await
}

#[tokio::test]
async fn regex_counts_and_positions_return_int() -> TestResult {
    let open: Vec<OpenValueDifference> = serde_json::from_str(include_str!(
        "fixtures/ordinary-integer-types/regexp-integers/open-values.json"
    ))?;
    compare(
        include_bytes!("fixtures/ordinary-integer-types/regexp-integers/spark.json.gz"),
        &open,
    )
    .await
}
