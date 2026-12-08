//! Collect executed schemas and row counts for the #1802 corpus.
use std::fs::File;
use std::io::{BufWriter, Write};

use arrow::datatypes::{DataType, Field, Fields};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};
use sail_common_datafusion::variant::is_variant_storage_field;
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
struct Example {
    id: String,
    sql: String,
}

fn public_name(name: &str, i: usize) -> String {
    if [
        "id", "pos", "key", "value", "col", "r", "result", "v", "x", "y", "a", "b", "c", "m", "k",
        "detail", "start", "end", "name", "data", "item", "count", "min", "max", "sum", "element",
        "year", "month", "day", "hour", "minute", "second",
    ]
    .contains(&name)
    {
        name.to_owned()
    } else {
        format!("field_{i}")
    }
}

fn schema(fields: &Fields) -> Value {
    json!({"type":"struct","fields":fields.iter().enumerate().map(|(i,f)|
        json!({"name":public_name(f.name(),i),"nullable":f.is_nullable(),"type":field_type(f)})).collect::<Vec<_>>()})
}

fn field_type(field: &Field) -> Value {
    if is_variant_storage_field(field) {
        return json!("variant");
    }
    match field.data_type() {
        DataType::Struct(fields) => schema(fields),
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::FixedSizeList(item, _)
        | DataType::ListView(item)
        | DataType::LargeListView(item) => {
            json!({"type":"array","containsNull":item.is_nullable(),"elementType":field_type(item)})
        }
        DataType::Map(entries, _) => {
            let DataType::Struct(f) = entries.data_type() else {
                return json!("invalid_map");
            };
            let [k, v] = f.as_ref() else {
                return json!("invalid_map");
            };
            json!({"type":"map","keyType":field_type(k),"valueType":field_type(v),"valueContainsNull":v.is_nullable()})
        }
        DataType::Dictionary(_, v) => field_type(&Field::new("", v.as_ref().clone(), true)),
        other if !other.is_nested() => json!(other.to_string()),
        _ => json!("unmapped_nested_type"),
    }
}

async fn observe(ctx: &SessionContext, sql: &str, ansi: bool) -> Result<Value, &'static str> {
    let opt = SparkSqlOptions {
        ansi_mode: ansi,
        ..SparkSqlOptions::default()
    };
    let plan = plan_query(ctx, sql, &opt)
        .await
        .map_err(|_| "analysis")?
        .create_physical_plan(ctx)
        .await
        .map_err(|_| "physical_planning")?;
    let fields = plan.schema();
    let batches = collect(plan, ctx.task_ctx())
        .await
        .map_err(|_| "execution")?;
    let rows = batches.iter().map(|b| b.num_rows()).sum::<usize>();
    Ok(json!({"status":"ok","rows":rows,"schema":schema(fields.fields())}))
}

#[tokio::test]
async fn documented_schemas() -> Result<(), Box<dyn std::error::Error>> {
    let examples: Vec<Example> = serde_json::from_reader(File::open("queries.json")?)?;
    assert_eq!(examples.len(), 1432);
    let ctx = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let mut out = BufWriter::new(File::create("staging-schemas.jsonl")?);
    for ansi in [false, true] {
        for q in &examples {
            let mut row = observe(&ctx, &q.sql, ansi)
                .await
                .unwrap_or_else(|reason| json!({"status":reason}));
            row["id"] = json!(q.id);
            row["ansi"] = json!(ansi);
            serde_json::to_writer(&mut out, &row)?;
            writeln!(out)?;
        }
    }
    out.flush()?;
    Ok(())
}
