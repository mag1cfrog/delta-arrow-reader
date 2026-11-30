//! Preserve the oversized literal schema failure of the original FROM_JSON adapter.

use arrow::array::{ArrayRef, StringArray};
use arrow::record_batch::RecordBatch;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext};
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};
use futures_util::FutureExt;
use std::error::Error;
use std::sync::Arc;
type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

#[tokio::test]
async fn oversized_literal_json_schema_preserves_broadcast_failure() -> TestResult {
    let batch_size = 8192;
    let session = SessionContext::new_with_state(
        configure_spark_sql(
            SessionStateBuilder::new()
                .with_default_features()
                .with_config(
                    SessionConfig::new()
                        .with_batch_size(batch_size)
                        .with_target_partitions(1),
                ),
        )
        .build(),
    );
    let records: ArrayRef = Arc::new(StringArray::from(vec![r#"{"x":1}"#; batch_size]));
    session.register_batch(
        "json_boundary",
        RecordBatch::try_from_iter([("json_s", records)])?,
    )?;
    let schema = "x BIGINT".to_owned() + &" ".repeat(262_144 - "x BIGINT".len());
    let sql = format!("SELECT from_json(json_s, '{schema}') FROM json_boundary");
    for ansi_mode in [false, true] {
        let options = SparkSqlOptions {
            ansi_mode,
            ..Default::default()
        };
        let query = plan_query(&session, &sql, &options).await?;
        let physical = query.create_physical_plan(&session).await?;
        let outcome = std::panic::AssertUnwindSafe(collect(physical, session.task_ctx()))
            .catch_unwind()
            .await;
        let Err(panic) = outcome else {
            return Err(format!("expected Utf8 schema broadcast failure, ANSI {ansi_mode}").into());
        };
        let message = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied());
        assert_eq!(message, Some("offset overflow"));
    }
    Ok(())
}
