//! Standalone SQL timing driver used by the paired #1990 comparison.
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{self, BufRead, Write};
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{ArrayRef, BooleanArray, Decimal128Array, Int32Array, Int64Array, RecordBatch};
use arrow::compute::filter;
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext};
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};

const BATCH: usize = 8192;
const BATCHES: usize = 128;

#[cfg(target_os = "macos")]
fn qos() {
    const USER_INTERACTIVE: u32 = 0x21;
    unsafe extern "C" {
        fn pthread_set_qos_class_self_np(class: u32, relative_priority: i32) -> i32;
        fn qos_class_self() -> u32;
    }
    // SAFETY: These functions configure and query the calling thread only.
    unsafe {
        assert_eq!(pthread_set_qos_class_self_np(USER_INTERACTIVE, 0), 0);
        assert_eq!(qos_class_self(), USER_INTERACTIVE);
    }
}
#[cfg(not(target_os = "macos"))]
fn qos() {}

fn input() -> Result<MemTable, Box<dyn std::error::Error>> {
    let values = |start: usize, step: usize, modulus: usize| {
        (start..start + BATCH).map(move |i| ((i * step) % modulus) as i64 + 1)
    };
    let mut batches = Vec::new();
    for start in (0..BATCH * BATCHES).step_by(BATCH) {
        let x = values(start, 7, 997);
        let y = values(start, 13, 113);
        let decimal = |values: Vec<i128>| -> arrow::error::Result<ArrayRef> {
            Ok(Arc::new(
                Decimal128Array::from(values).with_precision_and_scale(16, 2)?,
            ))
        };
        let nullable = Decimal128Array::from_iter(
            y.clone()
                .enumerate()
                .map(|(i, v)| (i % 13 != 0).then_some(i128::from(v))),
        )
        .with_precision_and_scale(16, 2)?;
        batches.push(RecordBatch::try_from_iter([
            ("a", decimal(x.clone().map(i128::from).collect())?),
            ("nb", Arc::new(nullable) as ArrayRef),
            ("b", decimal(y.clone().map(i128::from).collect())?),
            (
                "x",
                Arc::new(Int64Array::from_iter_values(x.clone())) as ArrayRef,
            ),
            (
                "y",
                Arc::new(Int64Array::from_iter_values(y.clone())) as ArrayRef,
            ),
            (
                "yr",
                Arc::new(Int32Array::from_iter_values(x.map(|v| v as i32))) as ArrayRef,
            ),
            (
                "mo",
                Arc::new(Int32Array::from_iter_values(y.map(|v| v as i32))) as ArrayRef,
            ),
        ])?);
    }
    Ok(MemTable::try_new(batches[0].schema(), vec![batches])?)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    qos();
    let builder = SessionStateBuilder::new()
        .with_default_features()
        .with_config(
            SessionConfig::new()
                .with_batch_size(BATCH)
                .with_target_partitions(1),
        );
    let session = SessionContext::new_with_state(configure_spark_sql(builder).build());
    session.register_table("t", Arc::new(input()?))?;
    // Warm and timed calls both use the same protocol. Verify output outside the timer.
    for line in io::stdin().lock().lines() {
        let line = line?;
        let (ansi, expr) = line
            .split_once(' ')
            .ok_or("expected ANSI flag and expression")?;
        let options = SparkSqlOptions {
            ansi_mode: ansi.parse()?,
            session_timezone: "UTC".into(),
            ..SparkSqlOptions::default()
        };
        let sql = format!("SELECT {expr} AS v FROM t");
        let start = Instant::now();
        let plan = plan_query(&session, &sql, &options)
            .await?
            .create_physical_plan(&session)
            .await?;
        let planned = start.elapsed().as_nanos();
        let result = collect(plan, session.task_ctx()).await?;
        let total = start.elapsed().as_nanos();
        let mut hash = DefaultHasher::new();
        result[0].schema().hash(&mut hash);
        let mut rows = 0;
        for batch in &result {
            rows += batch.num_rows();
            let column = batch.column(0);
            // Arrow may leave different bytes behind a NULL. Compare the
            // validity mask and just the values visible to the SQL caller.
            let data = if let Some(nulls) = column.nulls().filter(|n| n.null_count() > 0) {
                hash.write(nulls.inner().sliced().as_slice());
                let valid = BooleanArray::new(nulls.inner().clone(), None);
                filter(column.as_ref(), &valid)?.to_data()
            } else {
                column.to_data()
            };
            for buffer in data.buffers() {
                hash.write(buffer.as_slice());
            }
        }
        assert_eq!(rows, BATCHES * BATCH);
        println!("{:016x} {planned} {total}", hash.finish());
        io::stdout().flush()?;
    }
    Ok(())
}
