//! Scratch integration-test driver for the fixed Spark documentation corpus.
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;

use arrow::array::IntervalYearMonthArray;
use arrow::datatypes::{DataType, IntervalUnit};
use arrow::ipc::writer::StreamWriter;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize)]
struct Example {
    id: String,
    sql: String,
}

async fn execute(
    ctx: &SessionContext,
    sql: &str,
    options: &SparkSqlOptions,
    output: &Path,
) -> Result<(), &'static str> {
    let query = plan_query(ctx, sql, options)
        .await
        .map_err(|_| "analysis")?;
    let plan = query
        .create_physical_plan(ctx)
        .await
        .map_err(|_| "physical_planning")?;
    let schema = plan.schema();
    let batches = collect(plan, ctx.task_ctx())
        .await
        .map_err(|_| "execution")?;
    if batches.iter().map(|b| b.num_rows()).sum::<usize>() > 64 {
        return Err("outside_row_bound");
    }
    // PyArrow can read this IPC type's schema but cannot expose the value array.
    if schema.fields().len() == 1
        && schema.field(0).data_type() == &DataType::Interval(IntervalUnit::YearMonth)
    {
        let mut months = Vec::new();
        for batch in &batches {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<IntervalYearMonthArray>()
                .unwrap();
            months.extend(values.iter());
        }
        let file =
            File::create(output.with_extension("months.json")).expect("create interval output");
        serde_json::to_writer(file, &months).expect("write months");
    }
    let file = File::create(output).expect("create output");
    let mut writer = StreamWriter::try_new(file, &schema).map_err(|_| "ipc")?;
    for batch in batches {
        writer.write(&batch).map_err(|_| "ipc")?;
    }
    writer.finish().map_err(|_| "ipc")
}

#[tokio::test]
async fn documented_examples() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::env::current_dir()?;
    let examples: Vec<Example> = serde_json::from_reader(File::open(root.join("queries.json"))?)?;
    let directory = root.join("arrow");
    fs::create_dir_all(&directory)?;
    let ctx = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let mut verdicts = BufWriter::new(File::create(root.join("staging.jsonl"))?);
    for ansi in [false, true] {
        let options = SparkSqlOptions {
            ansi_mode: ansi,
            ..Default::default()
        };
        for (ordinal, example) in examples.iter().enumerate() {
            let name = format!("{ordinal}-{ansi}.arrow");
            let result = execute(&ctx, &example.sql, &options, &directory.join(&name)).await;
            let status = result.err().unwrap_or("ok");
            serde_json::to_writer(
                &mut verdicts,
                &json!({
                    "id": example.id, "ansi": ansi, "status": status, "file": name
                }),
            )?;
            writeln!(verdicts)?;
            verdicts.flush()?;
        }
    }
    Ok(())
}
