//! Compare Spark-visible map entry names and types for two Arrow layouts.
#[path = "spark_results.rs"]
mod spark_results;

use std::sync::Arc;

use arrow::array::{Array, Int64Array, Int64Builder, MapBuilder, MapFieldNames, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use delta_arrow_reader_spark_sql::configure_spark_sql;
use serde::Deserialize;
use serde_json::{Value, json};
use spark_results::{TestResult, capture_executed_query_result};

#[derive(Deserialize)]
struct Reference {
    inputs: Vec<Input>,
    cases: Vec<Case>,
}

#[derive(Deserialize)]
struct Input(i64, Option<Vec<(String, Option<i64>)>>);

#[derive(Deserialize)]
struct Case {
    name: String,
    sql: String,
    modes: Vec<Value>,
}

fn session(inputs: &[Input], fields: Option<MapFieldNames>) -> TestResult<SessionContext> {
    let state = configure_spark_sql(
        SessionStateBuilder::new()
            .with_default_features()
            .with_config(SessionConfig::new().with_target_partitions(1)),
    )
    .build();
    let session = SessionContext::new_with_state(state);
    let mut builder = MapBuilder::new(fields, StringBuilder::new(), Int64Builder::new());
    for Input(_, entries) in inputs {
        if let Some(entries) = entries {
            for (key, value) in entries {
                builder.keys().append_value(key);
                builder.values().append_option(*value);
            }
        }
        builder.append(entries.is_some())?;
    }
    let map = builder.finish();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("m", map.data_type().clone(), true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(inputs.iter().map(|r| r.0))),
            Arc::new(map),
        ],
    )?;
    session.register_table(
        "bench",
        Arc::new(MemTable::try_new(schema, vec![vec![batch]])?),
    )?;
    Ok(session)
}

pub(crate) async fn check_forms(names: &[&str]) -> TestResult {
    let reference: Reference = serde_json::from_str(include_str!(
        "../fixtures/map-entry-layouts/spark-reference.json"
    ))?;
    let arrow = session(&reference.inputs, None)?;
    let spark = session(
        &reference.inputs,
        Some(MapFieldNames {
            key: "key".into(),
            value: "value".into(),
            ..Default::default()
        }),
    )?;
    for &name in names {
        let case = reference
            .cases
            .iter()
            .find(|c| c.name == name)
            .ok_or("missing Spark case")?;
        for expected in &case.modes {
            let statement = json!({"sql":case.sql, "ansi":expected["ansi"], "ordered":true});
            let left = capture_executed_query_result(&arrow, &statement).await?;
            let right = capture_executed_query_result(&spark, &statement).await?;
            assert_eq!(left["rows"], right["rows"], "{name} layout rows");
            assert_eq!(left["schema"], right["schema"], "{name} layout schema");
            assert_eq!(left["rows"], expected["rows"], "{name} Spark rows");
            if left["schema"] != expected["schema"] {
                // Non-outer generator fields can still be marked nullable on
                // both layouts. See #168, comment 7340084021.
                let fields: &[&str] = match name {
                    "explode" => &["k"],
                    "posexplode" => &["k", "pos"],
                    "inline" => &["key"],
                    _ => &[],
                };
                let mut known = expected["schema"].clone();
                for field in known["fields"].as_array_mut().ok_or("missing fields")? {
                    if fields.contains(&field["name"].as_str().ok_or("missing field name")?) {
                        assert_eq!(field["nullable"], false);
                        field["nullable"] = Value::Bool(true);
                    }
                }
                assert_eq!(left["schema"], known, "{name} executed schema");
            }
        }
    }
    Ok(())
}
