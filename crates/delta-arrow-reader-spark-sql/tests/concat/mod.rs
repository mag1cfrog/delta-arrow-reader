//! Shared session and result helpers for Spark CONCAT execution tests.

use std::error::Error;
use std::sync::Arc;

use arrow::array::Array;
use arrow::util::display::array_value_to_string;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};

pub(super) type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

pub(super) fn builder(batch_size: usize) -> SessionStateBuilder {
    configure_spark_sql(
        SessionStateBuilder::new()
            .with_default_features()
            .with_config(
                SessionConfig::new()
                    .with_target_partitions(2)
                    .with_batch_size(batch_size),
            ),
    )
}

pub(super) async fn plan(
    ctx: &SessionContext,
    sql: &str,
    ansi_mode: bool,
) -> TestResult<Arc<dyn ExecutionPlan>> {
    let query = plan_query(
        ctx,
        sql,
        &SparkSqlOptions {
            ansi_mode,
            ..Default::default()
        },
    )
    .await?;
    Ok(query.create_physical_plan(ctx).await?)
}

pub(super) fn text(value: &str) -> Option<String> {
    Some(value.to_owned())
}

pub(super) async fn rows(
    ctx: &SessionContext,
    physical: Arc<dyn ExecutionPlan>,
) -> TestResult<Vec<Vec<Option<String>>>> {
    let mut rows = Vec::new();
    for batch in collect(physical, ctx.task_ctx()).await? {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        if column.is_null(row) {
                            Ok(None)
                        } else {
                            array_value_to_string(column.as_ref(), row).map(Some)
                        }
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
    }
    rows.sort();
    Ok(rows)
}
