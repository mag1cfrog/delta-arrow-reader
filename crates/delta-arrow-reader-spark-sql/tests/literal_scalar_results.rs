//! Verify the compact STRING and BINARY results captured in Spark 4.2.0.
use std::sync::Arc;

use arrow::array::{Array, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};
use serde::Deserialize;

#[derive(Deserialize)]
struct Reference {
    rows: usize,
    literal_bytes: usize,
    cases: Vec<Case>,
}

#[derive(Deserialize)]
struct Case {
    name: String,
    input: String,
    position: usize,
    expression: String,
    modes: Vec<Mode>,
}

#[derive(Deserialize)]
struct Mode {
    ansi: bool,
    types: Vec<String>,
    value: serde_json::Value,
}

#[tokio::test]
async fn compact_literals_match_spark() -> Result<(), Box<dyn std::error::Error>> {
    let reference: Reference = serde_json::from_str(include_str!(
        "../benches/fourth_order/literal_coverage/spark.json"
    ))?;
    let config = SessionConfig::new().with_batch_size(reference.rows);
    let state = configure_spark_sql(
        SessionStateBuilder::new()
            .with_config(config)
            .with_default_features(),
    )
    .build();
    let ctx = SessionContext::new_with_state(state);
    let ids = Int64Array::from_iter_values(0..i64::try_from(reference.rows)?);
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(ids)],
    )?;
    ctx.register_batch("bench", batch)?;
    let string = format!("'{}'", "a".repeat(reference.literal_bytes));
    let binary = format!("X'{}'", "61".repeat(reference.literal_bytes));
    for case in &reference.cases {
        let literal = match case.input.as_str() {
            "string" => &string,
            "binary" => &binary,
            _ => return Err("unknown input type".into()),
        };
        let sql = format!(
            "SELECT id, {} AS value FROM bench",
            case.expression.replace("{literal}", literal)
        );
        for mode in &case.modes {
            let label = format!(
                "{} {} argument {} ANSI {}",
                case.name, case.input, case.position, mode.ansi
            );
            let options = SparkSqlOptions {
                ansi_mode: mode.ansi,
                ..Default::default()
            };
            let query = plan_query(&ctx, &sql, &options)
                .await
                .map_err(|_| format!("planning failed for {label}"))?;
            let plan = query
                .create_physical_plan(&ctx)
                .await
                .map_err(|_| format!("physical planning failed for {label}"))?;
            let printed = displayable(plan.as_ref()).indent(false).to_string();
            if printed.len() > 4096 {
                return Err(format!("unfolded literal in {label}").into());
            }
            let schema = plan.schema();
            let types = schema
                .fields()
                .iter()
                .map(|f| match f.data_type() {
                    DataType::Int64 => "bigint",
                    DataType::Int32 => "int",
                    DataType::Boolean => "boolean",
                    _ => "unexpected",
                })
                .collect::<Vec<_>>();
            assert_eq!(types, mode.types, "{label}");
            let batches = collect(plan, ctx.task_ctx())
                .await
                .map_err(|_| format!("execution failed for {label}"))?;
            assert_eq!(batches.len(), 1, "{label}");
            let result = &batches[0];
            assert_eq!(result.num_rows(), reference.rows, "{label}");
            let result_ids = result
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("unexpected ID column")?;
            assert_eq!(result_ids.null_count(), 0, "{label}");
            let expected = mode.value.to_string();
            for i in 0..reference.rows {
                assert_eq!(result_ids.value(i), i64::try_from(i)?, "{label}");
                assert_eq!(
                    array_value_to_string(result.column(1), i)?,
                    expected,
                    "{label} row {i}"
                );
            }
        }
    }
    Ok(())
}
