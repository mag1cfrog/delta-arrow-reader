//! Compare generator output rows and required fields with Spark 4.2.0.
#[path = "support/spark_results.rs"]
mod spark_results;

use std::io::Cursor;
use std::sync::Arc;

use arrow::ipc::reader::StreamReader;
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use delta_arrow_reader_spark_sql::configure_spark_sql;
use flate2::read::GzDecoder;
use serde_json::Value;
use spark_results::{TestResult, capture_executed_query_result};

fn generator_session(table: &[u8]) -> TestResult<SessionContext> {
    let reader = StreamReader::try_new(Cursor::new(table), None)?;
    let schema = reader.schema();
    let batches = reader.collect::<Result<Vec<_>, _>>()?;
    let state = configure_spark_sql(
        SessionStateBuilder::new()
            .with_default_features()
            .with_config(SessionConfig::new().with_target_partitions(1)),
    )
    .build();
    let session = SessionContext::new_with_state(state);
    session.register_table("bench", Arc::new(MemTable::try_new(schema, vec![batches])?))?;
    Ok(session)
}

#[tokio::test]
async fn collection_generators_preserve_required_output_fields() -> TestResult {
    let table = include_bytes!("fixtures/generator-fields/bench.arrow");
    let session = generator_session(table)?;
    let reference = include_bytes!("fixtures/generator-fields/spark.json.gz");
    let reference: Value = serde_json::from_reader(GzDecoder::new(&reference[..]))?;
    assert_eq!(reference["spark_version"], "4.2.0");
    let mut checked = 0;
    for case in reference["cases"].as_array().ok_or("missing cases")? {
        let id = case["id"].as_str().ok_or("missing case name")?;
        if case.get("error").is_some() || id.starts_with("variant_explode") {
            continue;
        }
        let actual = capture_executed_query_result(&session, case).await?;
        assert_eq!(actual["rows"], case["rows"], "{id}, ANSI {}", case["ansi"]);
        assert_eq!(
            actual["schema"], case["schema"],
            "{id}, ANSI {}",
            case["ansi"]
        );
        checked += 1;
    }
    assert_eq!(checked, 120);
    Ok(())
}

#[tokio::test]
async fn inline_keeps_sparks_nested_nullability_for_nullable_structs() -> TestResult {
    let table = include_bytes!("fixtures/generator-fields/nested.arrow");
    let reference = include_bytes!("fixtures/generator-fields/nested-spark.json.gz");
    let session = generator_session(table)?;
    let reference: Value = serde_json::from_reader(GzDecoder::new(&reference[..]))?;
    let cases = reference["cases"].as_array().ok_or("missing cases")?;
    assert_eq!(cases.len(), 24);
    for case in cases {
        let actual = capture_executed_query_result(&session, case).await?;
        assert_eq!(actual["rows"], case["rows"], "{}", case["sql"]);
        let mut schema = case["schema"].clone();
        if case["id"]
            .as_str()
            .is_some_and(|id| id.starts_with("inline"))
        {
            // A single-field INLINE has a separately recorded output-name difference.
            // Check the existing name as well as Spark's field and nested nullability.
            let field = &mut schema["fields"][1];
            assert_eq!(field["name"], "detail");
            let sql = case["sql"].as_str().ok_or("missing SQL")?;
            let call = sql
                .strip_prefix("SELECT id,")
                .and_then(|s| s.strip_suffix(" FROM bench"))
                .ok_or("missing generator expression")?;
            field["name"] = Value::String(call.replace(",", ", "));
        }
        assert_eq!(actual["schema"], schema, "{}", case["sql"]);
    }
    Ok(())
}
#[tokio::test]
async fn variant_tables_declare_the_position_and_value_they_emit() -> TestResult {
    use arrow::array::Array;
    use datafusion::logical_expr::ColumnarValue;
    use datafusion::physical_plan::collect;
    use delta_arrow_reader_spark_sql::{SparkSqlOptions, plan_query};
    use sail_common_datafusion::variant::is_variant_storage_field;
    use sail_function::scalar::variant::spark_variant_to_json::variant_to_json_columnar;
    use serde_json::json;

    let session = generator_session(include_bytes!("fixtures/generator-fields/bench.arrow"))?;
    let reference = include_bytes!("fixtures/generator-fields/spark.json.gz");
    let reference: Value = serde_json::from_reader(GzDecoder::new(&reference[..]))?;
    let mut checked = 0;
    for case in reference["cases"].as_array().ok_or("missing cases")? {
        let id = case["id"].as_str().ok_or("missing case ID")?;
        if !id.starts_with("variant_explode") || case.get("error").is_some() {
            continue;
        }
        let ansi = case["ansi"].as_bool().ok_or("missing ANSI mode")?;
        let query = plan_query(
            &session,
            case["sql"].as_str().ok_or("missing SQL")?,
            &SparkSqlOptions {
                ansi_mode: ansi,
                ..Default::default()
            },
        )
        .await?;
        let plan = query.create_physical_plan(&session).await?;
        let schema = plan.schema();
        let expected = case["schema"]["fields"]
            .as_array()
            .ok_or("missing fields")?;
        assert_eq!(schema.fields().len(), expected.len());
        for (field, reference) in schema.fields().iter().zip(expected) {
            assert_eq!(
                field.name().as_str(),
                reference["name"].as_str().ok_or("missing name")?
            );
            assert_eq!(
                field.is_nullable(),
                reference["nullable"]
                    .as_bool()
                    .ok_or("missing nullability")?,
                "{id}, ANSI {ansi}"
            );
        }
        assert_eq!(
            schema.field(0).data_type(),
            &arrow::datatypes::DataType::Int32
        );
        assert_eq!(
            schema.field(1).data_type(),
            &arrow::datatypes::DataType::Utf8
        );
        assert!(
            is_variant_storage_field(schema.field(2)),
            "{id}: missing VARIANT storage"
        );
        let mut rows = vec![];
        for batch in collect(plan, session.task_ctx()).await? {
            let variant = batch.column(2);
            let strings = variant_to_json_columnar(&ColumnarValue::Array(Arc::clone(variant)))?
                .into_array(batch.num_rows())?;
            for i in 0..batch.num_rows() {
                let text = spark_results::encode_value(strings.as_ref(), i)?;
                assert!(
                    !variant.is_null(i),
                    "{id}: an emitted VARIANT entry is SQL NULL"
                );
                let value: Value =
                    serde_json::from_str(text.as_str().ok_or("missing variant JSON")?)?;
                rows.push(json!([
                    spark_results::encode_value(batch.column(0).as_ref(), i)?,
                    spark_results::encode_value(batch.column(1).as_ref(), i)?,
                    value
                ]));
            }
        }
        rows.sort_by_key(Value::to_string);
        if matches!(
            id,
            "variant_explode_outer-empty"
                | "variant_explode_outer-scalar"
                | "variant_explode_outer-sql-null"
        ) {
            // The row-count difference is recorded separately on #168.
            assert_eq!(case["rows"], json!([[null, null, null]]));
            assert!(rows.is_empty());
        } else {
            assert_eq!(json!(rows), case["rows"], "{id}, ANSI {ansi}");
        }
        checked += 1;
    }
    assert_eq!(checked, 20);
    Ok(())
}
