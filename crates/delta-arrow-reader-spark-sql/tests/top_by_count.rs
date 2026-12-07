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
    let rows: Vec<Value> = serde_json::from_slice(&json.into_inner())
        .map_err(|err| datafusion::common::DataFusionError::External(Box::new(err)))?;
    Ok((
        result_type,
        rows.into_iter().map(|r| r["result"].clone()).collect(),
    ))
}

#[derive(serde::Deserialize)]
struct Capture {
    cases: Vec<Case>,
}

#[derive(serde::Deserialize)]
struct Case {
    sql: String,
    ansi: bool,
    error: Option<String>,
    #[serde(rename = "type")]
    result_type: Option<String>,
    #[serde(default)]
    rows: Vec<Value>,
}

#[tokio::test]
async fn three_argument_extrema_match_spark() -> Result<(), Box<dyn std::error::Error>> {
    let ctx = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let capture: Capture = serde_json::from_str(include_str!("fixtures/top-by-count/spark.json"))?;
    for Case {
        sql,
        ansi,
        error,
        result_type,
        rows,
    } in capture.cases
    {
        let result = execute(&ctx, &sql, ansi).await;
        if let Some(condition) = error {
            let err = result
                .err()
                .ok_or_else(|| format!("{sql}, ANSI={ansi}: expected {condition}"))?
                .to_string();
            assert!(
                err.contains(&condition),
                "{sql}, ANSI={ansi}: expected {condition}, got {err}"
            );
        } else {
            let (actual_type, actual_rows) =
                result.map_err(|err| format!("{sql}, ANSI={ansi}: {err}"))?;
            assert_eq!(
                result_type.as_deref(),
                Some(actual_type.as_str()),
                "{sql}, ANSI={ansi}"
            );
            assert_eq!(rows, actual_rows, "{sql}, ANSI={ansi}");
        }
    }
    Ok(())
}
