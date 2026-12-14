//! The original Utf8 argument broadcast fails before the Spark parser runs.

use std::error::Error;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use arrow::array::{ArrayRef, StringArray};
use arrow::record_batch::RecordBatch;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext};
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};
use futures_util::FutureExt;

#[tokio::test]
async fn oversized_url_parts_preserve_broadcast_failure() -> Result<(), Box<dyn Error + Send + Sync>>
{
    let rows = 8192;
    let session = SessionContext::new_with_state(
        configure_spark_sql(
            SessionStateBuilder::new()
                .with_default_features()
                .with_config(
                    SessionConfig::new()
                        .with_batch_size(rows)
                        .with_target_partitions(1),
                ),
        )
        .build(),
    );
    let values: ArrayRef = Arc::new(StringArray::from(vec!["https://example.test/path"; rows]));
    session.register_batch("texts", RecordBatch::try_from_iter([("value", values)])?)?;
    let part = "HOST".to_owned() + &" ".repeat(262_144 - "HOST".len());
    for function in ["parse_url", "try_parse_url"] {
        let sql = format!("SELECT {function}(value, '{part}') FROM texts");
        for ansi_mode in [false, true] {
            let options = SparkSqlOptions {
                ansi_mode,
                ..Default::default()
            };
            let query = plan_query(&session, &sql, &options).await?;
            let plan = query.create_physical_plan(&session).await?;
            let Err(panic) = AssertUnwindSafe(collect(plan, session.task_ctx()))
                .catch_unwind()
                .await
            else {
                return Err(format!(
                    "expected Utf8 URL part broadcast failure, {function}, ANSI {ansi_mode}"
                )
                .into());
            };
            let message = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied());
            assert_eq!(
                message,
                Some("offset overflow: 2147483648 does not fit in i32")
            );
        }
    }
    Ok(())
}
