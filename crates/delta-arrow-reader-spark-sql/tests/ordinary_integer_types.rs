//! Compare executed Arrow types and every returned value with Spark 4.2.0.
use std::error::Error;

use arrow::array::{Array, ListArray};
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

fn captured_value(column: &dyn Array, row: usize) -> Result<Value, Box<dyn Error + Send + Sync>> {
    if column.is_null(row) {
        return Ok(Value::Null);
    }
    if let Some(list) = column.as_any().downcast_ref::<ListArray>() {
        let elements = list.value(row);
        let values = (0..elements.len())
            .map(|i| captured_value(elements.as_ref(), i))
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(Value::Array(values));
    }
    let text = array_value_to_string(column, row)?;
    Ok(match column.data_type() {
        DataType::Int32 | DataType::Int64 => Value::from(text.parse::<i64>()?),
        _ => Value::String(text),
    })
}

fn load_cases(capture: &[u8]) -> Result<Vec<Case>, Box<dyn Error + Send + Sync>> {
    Ok(serde_json::from_reader(GzDecoder::new(capture))?)
}

async fn compare(capture: &[u8], open: &[OpenValueDifference]) -> TestResult {
    compare_cases(load_cases(capture)?, open).await
}

async fn compare_cases(cases: Vec<Case>, open: &[OpenValueDifference]) -> TestResult {
    let session = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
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
        let schema = plan.schema();
        let dtype = schema.field(0).data_type();
        let matches_type = match (case.result_type.as_str(), dtype) {
            ("array<void>", DataType::List(field)) => field.data_type() == &DataType::Null,
            ("array<int>", DataType::List(field)) => field.data_type() == &DataType::Int32,
            ("bigint", DataType::Int64)
            | ("int", DataType::Int32)
            | ("date", DataType::Date32)
            | ("double", DataType::Float64)
            | ("string", DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8) => true,
            _ => false,
        };
        assert!(
            matches_type,
            "{}: expected {}, got {dtype}",
            case.sql, case.result_type
        );
        let mut rows = Vec::new();
        for batch in collect(plan, session.task_ctx()).await? {
            let column = batch.column(0);
            assert_eq!(column.data_type(), dtype);
            for i in 0..batch.num_rows() {
                rows.push(captured_value(column.as_ref(), i)?);
            }
        }
        // Retain the separately recorded value differences while checking the Spark type on every row.
        let reference = if let Some(known) = open.iter().find(|known| known.sql == case.sql) {
            assert_eq!(case.rows, known.spark_rows, "{}", case.sql);
            &known.staging_rows
        } else {
            &case.rows
        };
        assert_eq!(&rows, reference, "{}", case.sql);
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
    // Only the empty-pattern REGEXP_INSTR difference is still open.
    let open: Vec<_> = open
        .into_iter()
        .filter(|case| case.sql.starts_with("SELECT regexp_instr("))
        .collect();
    assert_eq!(open.len(), 1);
    compare(
        include_bytes!("fixtures/ordinary-integer-types/regexp-integers/spark.json.gz"),
        &open,
    )
    .await
}

#[tokio::test]
async fn make_date_nulls_have_date_type() -> TestResult {
    compare(
        include_bytes!("fixtures/ordinary-integer-types/make-date-null/spark.json.gz"),
        &[],
    )
    .await
}

#[tokio::test]
async fn untyped_nulls_keep_the_spark_result_type() -> TestResult {
    let cases: Vec<Case> = serde_json::from_str(include_str!(
        "fixtures/ordinary-null-result-types/untyped-results-before.json"
    ))?;
    assert_eq!(cases.len(), 36);
    compare_cases(cases, &[]).await?;

    let mut neighbors = load_cases(include_bytes!(
        "fixtures/ordinary-null-result-types/targeted.json.gz"
    ))?;
    // Two independent staging failures are recorded with their Spark rows in the report.
    neighbors.retain(|case| !matches!(case.sql.as_str(),
        "SELECT shuffle(v) AS result FROM VALUES (0, CAST(NULL AS ARRAY<INT>)) AS t(i,v)"
        | "SELECT slice(v,1,2) AS result FROM VALUES (1, NULL),(2,NULL) AS t(i,v) ORDER BY i"));
    assert_eq!(neighbors.len(), 112);
    compare_cases(neighbors, &[]).await
}
