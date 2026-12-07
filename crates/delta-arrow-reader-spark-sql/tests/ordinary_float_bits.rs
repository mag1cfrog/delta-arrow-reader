//! Record the native DOUBLE result for each documented #1804 floating-point query.
use std::error::Error;
use std::io::Write;

use arrow::array::{Array, Float64Array};
use arrow::datatypes::DataType;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};
use serde::Deserialize;

#[derive(Deserialize)]
struct Query {
    id: String,
    sql: String,
}

#[tokio::test]
async fn report_documented_double_bits() -> Result<(), Box<dyn Error + Send + Sync>> {
    let session = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let queries: Vec<Query> =
        serde_json::from_str(include_str!("fixtures/ordinary-float-bits/queries.json"))?;
    for ansi_mode in [false, true] {
        let options = SparkSqlOptions {
            ansi_mode,
            ..Default::default()
        };
        for query in &queries {
            let planned = plan_query(&session, &query.sql, &options).await?;
            let physical = planned.create_physical_plan(&session).await?;
            assert_eq!(physical.schema().field(0).data_type(), &DataType::Float64);
            let mut bits = Vec::new();
            for batch in collect(physical, session.task_ctx()).await? {
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or("expected a DOUBLE result")?;
                assert_eq!(values.null_count(), 0);
                bits.extend(
                    values
                        .values()
                        .iter()
                        .map(|v| format!("{:016x}", v.to_bits())),
                );
            }
            assert!(!bits.is_empty());
            writeln!(
                std::io::stdout().lock(),
                "spark-1804-bits {} {} {} {}",
                std::env::consts::OS,
                ansi_mode,
                query.id,
                bits.join(",")
            )?;
        }
    }
    Ok(())
}
