//! Compare public ENCODE results and field metadata across the two releases.

use std::sync::Arc;

use arrow::array::{Array, AsArray, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::SessionContext;
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};
use serde_json::{Value, json};

fn describe(field: &Field, name: &str) -> Value {
    json!([
        name,
        field.data_type().to_string(),
        field.is_nullable(),
        field.metadata()
    ])
}

#[tokio::test]
async fn encode_fields_across_the_public_planner() -> Result<(), Box<dyn std::error::Error>> {
    let session = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let mut records = Vec::new();
    for marked in [false, true] {
        let field = Field::new("s", DataType::Utf8, true);
        let field = if marked {
            field.with_metadata([("source".to_owned(), "fixture".to_owned())].into())
        } else {
            field
        };
        let table = if marked { "marked_text" } else { "plain_text" };
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                field,
                Field::new("charset", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec![Some("abc"), None, Some("é")])),
                Arc::new(StringArray::from(vec![Some("UTF-8"), Some("utf-8"), None])),
            ],
        )?;
        session.register_batch(table, batch)?;
        for ansi in [false, true] {
            let options = SparkSqlOptions {
                ansi_mode: ansi,
                session_timezone: "UTC".into(),
                ..Default::default()
            };
            for (case, arg) in [
                ("literal", "'  uTf-8  '"),
                ("dynamic", "charset"),
                ("null", "CAST(NULL AS STRING)"),
            ] {
                let query = plan_query(
                    &session,
                    &format!("SELECT encode(s, {arg}) FROM {table}"),
                    &options,
                )
                .await?;
                let analyzed =
                    describe(query.logical_plan.schema().field(0), &query.column_names[0]);
                let physical = query.create_physical_plan(&session).await?;
                let display = displayable(physical.as_ref()).indent(false).to_string();
                let field = physical.schema().field(0).clone();
                let executed = describe(&field, field.name());
                let mut visible = Vec::new();
                for batch in collect(physical, session.task_ctx()).await? {
                    let bytes = batch.column(0).as_binary::<i32>();
                    visible.extend(
                        (0..bytes.len())
                            .map(|i| bytes.is_valid(i).then(|| bytes.value(i).to_vec())),
                    );
                }
                records.push(json!({"marked":marked,"ansi":ansi,"case":case,
                    "analyzed":analyzed,"executed":executed,"rows":visible,
                    "bound":display.contains("spark_encode_utf8_column(")}));
            }
        }
    }
    println!(
        "encode-field-observations {}",
        serde_json::to_string(&records)?
    );
    Ok(())
}
