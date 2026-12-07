//! Differential results for three-argument extrema on Spark 4.2.0.

use arrow::datatypes::DataType;
use arrow::json::ArrayWriter;
use datafusion::common::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};
use serde_json::Value;

fn spark_type(data_type: &DataType) -> String {
    match data_type {
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => "string".into(),
        DataType::Int32 => "int".into(),
        DataType::Null => "void".into(),
        DataType::List(f) | DataType::ListView(f) | DataType::LargeList(f) => {
            format!("array<{}>", spark_type(f.data_type()))
        }
        other => other.to_string(),
    }
}

async fn execute(ctx: &SessionContext, sql: &str, ansi_mode: bool) -> Result<(String, Vec<Value>)> {
    let options = SparkSqlOptions {
        ansi_mode,
        ..Default::default()
    };
    let logical = plan_query(ctx, sql, &options).await?;
    let physical = logical.create_physical_plan(ctx).await?;
    let schema = physical.schema();
    let result_type = spark_type(schema.field(0).data_type());
    let mut json = ArrayWriter::new(Vec::new());
    for batch in collect(physical, ctx.task_ctx()).await? {
        assert_eq!(
            batch.schema().field(0).data_type(),
            schema.field(0).data_type()
        );
        json.write(&batch)?;
    }
    json.finish()?;
    let rows: Vec<Value> = serde_json::from_slice(&json.into_inner()).unwrap();
    Ok((
        result_type,
        rows.into_iter().map(|r| r["result"].clone()).collect(),
    ))
}

#[tokio::test]
async fn three_argument_extrema_match_spark() {
    let ctx = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let capture: Value =
        serde_json::from_str(include_str!("fixtures/top-by-count/spark.json")).unwrap();
    for case in capture["cases"].as_array().unwrap() {
        let sql = case["sql"].as_str().unwrap();
        let ansi = case["ansi"].as_bool().unwrap();
        let result = execute(&ctx, sql, ansi).await;
        if let Some(condition) = case["error"].as_str() {
            let err = result.expect_err(sql).to_string();
            assert!(
                err.contains(condition),
                "{sql}, ANSI={ansi}: expected {condition}, got {err}"
            );
        } else {
            let (data_type, rows) =
                result.unwrap_or_else(|err| panic!("{sql}, ANSI={ansi}: {err}"));
            assert_eq!(case["type"], data_type, "{sql}, ANSI={ansi}");
            assert_eq!(case["rows"], Value::Array(rows), "{sql}, ANSI={ansi}");
        }
    }
}
