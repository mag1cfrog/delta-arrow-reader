//! Compare array membership with Spark and keep separately owned differences visible.

use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{
    Array, ArrayRef, AsArray, Int32Array, ListBuilder, NullArray, StringArray, StringBuilder,
};
use arrow::datatypes::{DataType, Field, Int32Type, Schema};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext};
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};
use serde::Deserialize;
use serde_json::{Value, json};

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

type InputRow<T> = (i32, Option<Vec<Option<T>>>, Option<T>);

#[derive(Deserialize)]
struct ReferenceInputs {
    spark_version: String,
    timezone: String,
    legacy_size_of_null: String,
    null_row_count: usize,
    integer_rows: Vec<InputRow<i32>>,
    string_rows: Vec<InputRow<String>>,
}

fn create_session(batch_size: usize) -> SessionContext {
    SessionContext::new_with_state(
        configure_spark_sql(
            SessionStateBuilder::new()
                .with_default_features()
                .with_config(
                    SessionConfig::new()
                        .with_batch_size(batch_size)
                        .with_target_partitions(2),
                ),
        )
        .build(),
    )
}

fn register_inputs(
    session: &SessionContext,
    inputs: &ReferenceInputs,
    batch_size: usize,
) -> TestResult {
    session.register_batch(
        "null_inputs",
        RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int32Array::from_iter_values(
                    0..i32::try_from(inputs.null_row_count)?,
                )) as ArrayRef,
            ),
            (
                "a",
                Arc::new(NullArray::new(inputs.null_row_count)) as ArrayRef,
            ),
        ])?,
    )?;
    let integers = arrow::array::ListArray::from_iter_primitive::<Int32Type, _, _>(
        inputs
            .integer_rows
            .iter()
            .map(|(_, array, _)| array.clone()),
    );
    let mut strings = ListBuilder::new(StringBuilder::new());
    for (_, array, _) in &inputs.string_rows {
        if let Some(values) = array {
            for value in values {
                strings.values().append_option(value.as_deref());
            }
        }
        strings.append(array.is_some());
    }
    for (name, ids, arrays, lookups) in [
        (
            "integer_inputs",
            Int32Array::from_iter_values(inputs.integer_rows.iter().map(|(id, _, _)| *id)),
            Arc::new(integers) as ArrayRef,
            Arc::new(Int32Array::from_iter(
                inputs.integer_rows.iter().map(|(_, _, lookup)| *lookup),
            )) as ArrayRef,
        ),
        (
            "string_inputs",
            Int32Array::from_iter_values(inputs.string_rows.iter().map(|(id, _, _)| *id)),
            Arc::new(strings.finish()) as ArrayRef,
            Arc::new(StringArray::from_iter(
                inputs
                    .string_rows
                    .iter()
                    .map(|(_, _, lookup)| lookup.as_deref()),
            )) as ArrayRef,
        ),
    ] {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("a", arrays.data_type().clone(), true),
            Field::new("n", lookups.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(ids), arrays, lookups])?;
        let batches = (0..batch.num_rows())
            .step_by(batch_size)
            .map(|start| batch.slice(start, batch_size.min(batch.num_rows() - start)))
            .collect();
        session.register_table(name, Arc::new(MemTable::try_new(schema, vec![batches])?))?;
    }
    Ok(())
}

async fn register_decimal_inputs(
    session: &SessionContext,
    inputs: &Value,
    batch_size: usize,
) -> TestResult {
    for (name, input) in inputs.as_object().ok_or("missing Decimal inputs")? {
        let rows: Vec<InputRow<String>> = serde_json::from_value(input["rows"].clone())?;
        let first = rows.first().ok_or("empty Decimal input")?;
        let padded = std::iter::once(first).chain(&rows).collect::<Vec<_>>();
        let mut arrays = ListBuilder::new(StringBuilder::new());
        for (_, array, _) in &padded {
            if let Some(values) = array {
                for value in values {
                    arrays.values().append_option(value.as_deref());
                }
            }
            arrays.append(array.is_some());
        }
        let raw = format!("{name}_strings");
        session.register_batch(
            &raw,
            RecordBatch::try_from_iter(vec![
                (
                    "id",
                    Arc::new(Int32Array::from_iter_values(padded.iter().map(|row| row.0)))
                        as ArrayRef,
                ),
                ("a", Arc::new(arrays.finish()) as ArrayRef),
                (
                    "n",
                    Arc::new(StringArray::from_iter(
                        padded.iter().map(|row| row.2.as_deref()),
                    )) as ArrayRef,
                ),
            ])?,
        )?;
        let frame = session
            .sql(&format!(
                "SELECT id,CAST(a AS {}[]) AS a,CAST(n AS {}) AS n FROM {raw}",
                input["element_type"]
                    .as_str()
                    .ok_or("missing element type")?,
                input["lookup_type"].as_str().ok_or("missing lookup type")?,
            ))
            .await?;
        let batches = frame.collect().await?;
        let schema = batches.first().ok_or("missing input batch")?.schema();
        let padded = arrow::compute::concat_batches(&schema, &batches)?;
        // Remove the extra leading row to exercise real offsets in typed arrays.
        let batch = padded.slice(1, rows.len());
        let batches = (0..batch.num_rows())
            .step_by(batch_size)
            .map(|start| batch.slice(start, batch_size.min(batch.num_rows() - start)))
            .collect();
        session.register_table(name, Arc::new(MemTable::try_new(schema, vec![batches])?))?;
    }
    Ok(())
}

async fn capture_query_outcome(session: &SessionContext, query: &Value) -> TestResult<Value> {
    let options = SparkSqlOptions {
        ansi_mode: query["ansi"].as_bool().ok_or("missing ANSI mode")?,
        ..SparkSqlOptions::default()
    };
    let planned = match plan_query(
        session,
        query["sql"].as_str().ok_or("missing SQL")?,
        &options,
    )
    .await
    {
        Ok(query) => query,
        Err(error) => {
            return Ok(json!({"status":"error", "stage":"planning", "error":error.to_string()}));
        }
    };
    let logical_nullable: Vec<_> = planned
        .logical_plan
        .schema()
        .fields()
        .iter()
        .map(|f| f.is_nullable())
        .collect();
    let plan = match planned.create_physical_plan(session).await {
        Ok(plan) => plan,
        Err(error) => {
            return Ok(
                json!({"status":"error", "stage":"physical_planning", "error":error.to_string()}),
            );
        }
    };
    let schema = plan.schema();
    let batches = match collect(plan, session.task_ctx()).await {
        Ok(batches) => batches,
        Err(error) => {
            return Ok(json!({"status":"error", "stage":"execution", "error":error.to_string()}));
        }
    };
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|col| {
                        if col.is_null(row) {
                            Ok(Value::Null)
                        } else {
                            array_value_to_string(col.as_ref(), row).map(Value::String)
                        }
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            );
        }
    }
    Ok(
        json!({"status":"ok", "rows":rows, "names":planned.column_names, "types":schema.fields().iter().map(|f| format!("{:?}", f.data_type())).collect::<Vec<_>>(), "logical_nullable":logical_nullable, "physical_nullable":schema.fields().iter().map(|f| f.is_nullable()).collect::<Vec<_>>()}),
    )
}

fn assert_spark_result(query: &Value, actual: &Value) -> TestResult {
    let expected = &query["expected"];
    let context = format!("{} ANSI={}: {actual}", query["id"], query["ansi"]);
    assert_eq!(actual["status"], expected["status"], "{context}");
    if expected["status"] == "error" {
        let message = actual["error"].as_str().ok_or("missing error message")?;
        match expected["condition"]
            .as_str()
            .ok_or("missing Spark error condition")?
        {
            "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE" => {
                assert_eq!(actual["stage"], "planning", "{context}");
                assert!(message.contains("does not support type Int32"), "{context}");
            }
            "INVALID_INLINE_TABLE.FAILED_SQL_EXPRESSION_EVALUATION" => {
                assert_eq!(actual["stage"], expected["stage"], "{context}");
                assert!(
                    message.contains("[INVALID_INLINE_TABLE.FAILED_SQL_EXPRESSION_EVALUATION]"),
                    "{context}"
                );
                assert!(
                    message.contains("[CAST_INVALID_INPUT]\ncaused by\nArrow error: Cast error: Cannot cast string 'bad' to value of Int32 type"),
                    "{context}"
                );
            }
            "CAST_INVALID_INPUT" => {
                assert!(
                    matches!(
                        actual["stage"].as_str(),
                        Some("physical_planning" | "execution")
                    ),
                    "{context}"
                );
                assert!(
                    message.contains("Cannot cast string 'bad' to value of Int32 type"),
                    "{context}"
                );
            }
            "SCALAR_SUBQUERY_TOO_MANY_ROWS" => {
                assert!(
                    message.contains("Scalar subquery returned more than one row"),
                    "{context}"
                );
            }
            "DIVIDE_BY_ZERO" => {
                assert!(
                    message.to_ascii_lowercase().contains("divide by zero")
                        || message.to_ascii_lowercase().contains("division by zero"),
                    "{context}"
                );
            }
            condition => return Err(format!("unhandled reference error {condition}").into()),
        }
        return Ok(());
    }
    let rows: Vec<Vec<Value>> = serde_json::from_value(expected["rows"].clone())?;
    let rows: Vec<Vec<Value>> = rows
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|value| match value {
                    Value::Null | Value::String(_) => value,
                    value => Value::String(value.to_string()),
                })
                .collect()
        })
        .collect();
    assert_eq!(actual["rows"], json!(rows), "{context}");
    let fields = expected["schema"]["fields"]
        .as_array()
        .ok_or("missing Spark fields")?;
    assert_eq!(
        actual["names"],
        json!(fields.iter().map(|f| &f["name"]).collect::<Vec<_>>()),
        "{context}"
    );
    let types = fields
        .iter()
        .map(|field| match field["type"].as_str() {
            Some("boolean") => Ok("Boolean"),
            Some("byte") => Ok("Int8"),
            Some("integer") => Ok("Int32"),
            Some("long") => Ok("Int64"),
            _ => Err("unhandled reference output type"),
        })
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(actual["types"], json!(types), "{context}");
    // Constant folding may narrow physical nullability; any returned NULL must
    // remain representable in both the logical and the physical output schema.
    for column in 0..fields.len() {
        if rows.iter().any(|row| row[column].is_null()) {
            assert_eq!(actual["logical_nullable"][column], true, "{context}");
            assert_eq!(actual["physical_nullable"][column], true, "{context}");
        }
    }
    Ok(())
}

fn assert_retained_difference(query: &Value, actual: &Value, null_rows: usize) -> TestResult {
    let context = format!("{} ANSI={}: {actual}", query["id"], query["ansi"]);
    match query["retained_difference"].as_str() {
        Some("null_type_admission") => {
            assert_eq!(
                query["expected"]["condition"],
                "DATATYPE_MISMATCH.NULL_TYPE"
            );
            assert_eq!(actual["status"], "ok", "{context}");
            let rows = if query["id"] == "registered_null_type_empty_batch" {
                0
            } else {
                null_rows
            };
            assert_eq!(
                actual["rows"],
                json!(vec![vec![Value::Null]; rows]),
                "{context}"
            );
            assert_eq!(actual["types"], json!(["Boolean"]), "{context}");
            assert_eq!(actual["logical_nullable"], json!([true]), "{context}");
            assert_eq!(actual["physical_nullable"], json!([true]), "{context}");
        }
        difference => return Err(format!("unhandled retained difference {difference:?}").into()),
    }
    Ok(())
}

#[tokio::test]
async fn array_contains_values_and_input_errors() -> TestResult {
    let mut lines = include_str!("../fixtures/array-contains-spark.jsonl").lines();
    let inputs: ReferenceInputs =
        serde_json::from_str(lines.next().ok_or("missing reference inputs")?)?;
    assert_eq!(inputs.spark_version, "4.2.0");
    assert_eq!(inputs.timezone, "UTC");
    assert_eq!(inputs.legacy_size_of_null, "true");
    let queries: Vec<Value> = lines.map(serde_json::from_str).collect::<Result<_, _>>()?;
    assert_eq!(queries.len(), 360);
    assert_eq!(
        queries
            .iter()
            .filter(|q| q.get("retained_difference").is_some())
            .count(),
        4
    );
    for batch_size in [1, 32] {
        let session = create_session(batch_size);
        register_inputs(&session, &inputs, batch_size)?;
        for query in &queries {
            let actual = capture_query_outcome(&session, query).await?;
            if query.get("retained_difference").is_some() {
                assert_retained_difference(query, &actual, inputs.null_row_count)?;
            } else {
                assert_spark_result(query, &actual)?;
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn array_contains_requires_two_arguments() -> TestResult {
    let session = create_session(32);
    for sql in [
        "SELECT ARRAY_CONTAINS(ARRAY(1))",
        "SELECT ARRAY_CONTAINS(ARRAY(1), 1, 2)",
    ] {
        assert!(
            plan_query(&session, sql, &SparkSqlOptions::default())
                .await
                .is_err(),
            "{sql}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn decimal_array_membership_matches_spark() -> TestResult {
    let records = include_str!("../fixtures/array-decimal-spark.jsonl")
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(records.len(), 325);
    assert_eq!(records[0]["spark_version"], "4.2.0");
    for batch_size in [1, 32] {
        let session = create_session(batch_size);
        register_decimal_inputs(&session, &records[0]["registered_inputs"], batch_size).await?;
        for query in &records[1..] {
            let actual = capture_query_outcome(&session, query).await?;
            if query["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("invalid_array_type"))
            {
                assert_eq!(query["expected"]["status"], "error");
                assert_eq!(actual["status"], "error", "{query}: {actual}");
                assert_eq!(actual["stage"], "planning", "{query}: {actual}");
                assert!(
                    actual["error"]
                        .as_str()
                        .ok_or("missing error")?
                        .contains("does not support type Decimal128(10, 2)"),
                    "{query}: {actual}"
                );
            } else {
                assert_spark_result(query, &actual)?;
            }
        }
        let native = session
            .sql("SELECT array_has(make_array(CAST(1.20 AS DECIMAL(10,2))), CAST(1.2 AS DECIMAL(8,1)))")
            .await;
        assert!(
            native.is_err(),
            "native type admission must remain unchanged"
        );
    }
    Ok(())
}

#[tokio::test]
async fn array_membership_evaluates_needed_operands_once() -> TestResult {
    let session = create_session(32);
    session.register_batch(
        "lookups",
        RecordBatch::try_from_iter(vec![(
            "n",
            Arc::new(Int32Array::from(vec![Some(1), None, Some(2)])) as ArrayRef,
        )])?,
    )?;
    let evaluated_rows = Arc::new(AtomicUsize::new(0));
    let counter = evaluated_rows.clone();
    session.register_udf(create_udf(
        "count_lookup",
        vec![DataType::Int32],
        DataType::Int32,
        Volatility::Volatile,
        Arc::new(move |arguments| {
            let arrays = ColumnarValue::values_to_arrays(arguments)?;
            counter.fetch_add(arrays[0].len(), Ordering::SeqCst);
            Ok(ColumnarValue::Array(Arc::clone(&arrays[0])))
        }),
    ));
    let counter = evaluated_rows.clone();
    session.register_udf(create_udf(
        "count_float_lookup",
        vec![DataType::Int32],
        DataType::Float64,
        Volatility::Volatile,
        Arc::new(move |arguments| {
            let arrays = ColumnarValue::values_to_arrays(arguments)?;
            counter.fetch_add(arrays[0].len(), Ordering::SeqCst);
            let values = arrays[0]
                .as_primitive::<Int32Type>()
                .iter()
                .map(|value| value.map(|value| if value == 1 { -0.0 } else { 1.0 }));
            Ok(ColumnarValue::Array(Arc::new(
                arrow::array::Float64Array::from_iter(values),
            )))
        }),
    ));
    let cases = [
        (
            "SELECT ARRAY_CONTAINS(ARRAY(CAST('0.0' AS DOUBLE),NULL), count_float_lookup(n)) AS r FROM lookups",
            vec![vec![Some(true), None, None]],
            3,
        ),
        (
            "SELECT ARRAY_CONTAINS(ARRAY(count_float_lookup(n),NULL),CAST('0.0' AS DOUBLE)) AS r FROM lookups",
            vec![vec![Some(true), None, None]],
            3,
        ),
        (
            "SELECT ARRAY_CONTAINS(CAST(ARRAY() AS ARRAY<DOUBLE>),count_float_lookup(n)) AS r FROM lookups",
            vec![vec![Some(false), None, Some(false)]],
            3,
        ),
        (
            "SELECT ARRAY_CONTAINS(a,n) AS r FROM (SELECT CAST(NULL AS ARRAY<DOUBLE>) AS a, count_float_lookup(n) AS n FROM lookups) t",
            vec![vec![None; 3]],
            0,
        ),
        (
            "SELECT ARRAY_CONTAINS(a,n) AS r FROM (SELECT ARRAY(count_float_lookup(n),NULL) AS a, CAST(NULL AS DOUBLE) AS n FROM lookups) t",
            vec![vec![None; 3]],
            0,
        ),
        (
            "SELECT ARRAY_CONTAINS(a,n) AS r, ARRAY_CONTAINS(ARRAY(CAST('0.0' AS DOUBLE),NULL),n) AS needed FROM (SELECT CAST(NULL AS ARRAY<DOUBLE>) AS a, count_float_lookup(n) AS n FROM lookups) t",
            vec![vec![None; 3], vec![Some(true), None, None]],
            3,
        ),
        (
            "SELECT ARRAY_CONTAINS(a,n) AS r, ARRAY_CONTAINS(a,CAST('0.0' AS DOUBLE)) AS needed FROM (SELECT ARRAY(count_float_lookup(n),NULL) AS a, CAST(NULL AS DOUBLE) AS n FROM lookups) t",
            vec![vec![None; 3], vec![Some(true), None, None]],
            3,
        ),
        (
            "SELECT ARRAY_CONTAINS(ARRAY(CAST('0.0' AS DOUBLE),NULL),count_float_lookup(n)) AS r FROM lookups WHERE false",
            vec![vec![]],
            0,
        ),
        (
            "SELECT ARRAY_CONTAINS(ARRAY(CAST(1 AS DECIMAL(8,2)),NULL), count_lookup(n)) AS r FROM lookups",
            vec![vec![Some(true), None, None]],
            3,
        ),
        (
            "SELECT ARRAY_CONTAINS(ARRAY(count_lookup(n),NULL), CAST(1 AS DECIMAL(8,2))) AS r FROM lookups",
            vec![vec![Some(true), None, None]],
            3,
        ),
        (
            "SELECT ARRAY_CONTAINS(CAST(NULL AS ARRAY<DECIMAL(8,2)>), count_lookup(n)) AS r FROM lookups",
            vec![vec![None; 3]],
            0,
        ),
        (
            "SELECT ARRAY_CONTAINS(ARRAY(count_lookup(n),NULL), CAST(NULL AS DECIMAL(8,2))) AS r FROM lookups",
            vec![vec![None; 3]],
            0,
        ),
        (
            "SELECT ARRAY_CONTAINS(CAST(ARRAY() AS ARRAY<INT>), count_lookup(n)) AS r FROM lookups",
            vec![vec![Some(false), None, Some(false)]],
            3,
        ),
        (
            "SELECT ARRAY_CONTAINS(ARRAY(1, NULL), count_lookup(n)) AS r FROM lookups",
            vec![vec![Some(true), None, None]],
            3,
        ),
        (
            "SELECT ARRAY_CONTAINS(a,n) AS r FROM (SELECT CAST(NULL AS ARRAY<INT>) AS a, count_lookup(n) AS n FROM lookups) t",
            vec![vec![None; 3]],
            0,
        ),
        (
            "SELECT ARRAY_CONTAINS(a,n) AS r FROM (SELECT a,n FROM (SELECT ARRAY(count_lookup(n),NULL) AS a, CAST(NULL AS INT) AS n FROM lookups) x) y",
            vec![vec![None; 3]],
            0,
        ),
        (
            "SELECT ARRAY_CONTAINS(a,n) AS r FROM (SELECT ARRAY(1,NULL) AS a, count_lookup(n) AS n FROM lookups) t",
            vec![vec![Some(true), None, None]],
            3,
        ),
        (
            "SELECT ARRAY_CONTAINS(a,n) AS r, ARRAY_CONTAINS(ARRAY(1,NULL),n) AS needed FROM (SELECT CAST(NULL AS ARRAY<INT>) AS a, count_lookup(n) AS n FROM lookups) t",
            vec![vec![None; 3], vec![Some(true), None, None]],
            3,
        ),
        (
            "SELECT ARRAY_CONTAINS(a,n) AS r, ARRAY_CONTAINS(a,1) AS needed FROM (SELECT ARRAY(count_lookup(n),NULL) AS a, CAST(NULL AS INT) AS n FROM lookups) t",
            vec![vec![None; 3], vec![Some(true), None, None]],
            3,
        ),
        (
            "SELECT ARRAY_CONTAINS(ARRAY(1,NULL),n) AS r, ARRAY_CONTAINS(ARRAY(2,NULL),n) AS other FROM (SELECT count_lookup(n) AS n FROM lookups) t",
            vec![vec![Some(true), None, None], vec![None, None, Some(true)]],
            3,
        ),
        (
            "SELECT l.n IS NULL AS r FROM (SELECT CAST(NULL AS ARRAY<INT>) AS a, count_lookup(n) AS n FROM lookups) l JOIN range(2) u ON ARRAY_CONTAINS(l.a,l.n)",
            vec![vec![]],
            0,
        ),
        (
            "SELECT l.n IS NULL AS r FROM (SELECT CAST(NULL AS ARRAY<INT>) AS a, count_lookup(n) AS n FROM lookups) l LEFT JOIN range(1) u ON ARRAY_CONTAINS(l.a,l.n) ORDER BY l.n NULLS LAST",
            vec![vec![Some(false), Some(false), Some(true)]],
            3,
        ),
        (
            "SELECT l.n IS NULL AS r FROM (SELECT ARRAY(1,2) AS a, count_lookup(n) AS n FROM lookups) l JOIN range(2) u ON ARRAY_CONTAINS(l.a,l.n)",
            vec![vec![Some(false); 4]],
            3,
        ),
        (
            "SELECT true AS r FROM lookups l LEFT JOIN (SELECT CAST(NULL AS ARRAY<INT>) AS a, count_lookup(n) AS n FROM lookups) u ON ARRAY_CONTAINS(u.a,u.n)",
            vec![vec![Some(true); 3]],
            0,
        ),
        (
            "SELECT ARRAY_CONTAINS(a,n) AS r FROM (SELECT CAST(NULL AS ARRAY<INT>) AS a, count_lookup(n) AS n FROM lookups WHERE n<0) t",
            vec![vec![]],
            0,
        ),
    ];
    for ansi_mode in [true, false] {
        for (sql, expected, expected_evaluated_rows) in &cases {
            evaluated_rows.store(0, Ordering::SeqCst);
            let query = plan_query(
                &session,
                sql,
                &SparkSqlOptions {
                    ansi_mode,
                    ..SparkSqlOptions::default()
                },
            )
            .await?;
            let plan = query.create_physical_plan(&session).await?;
            assert_eq!(
                evaluated_rows.load(Ordering::SeqCst),
                0,
                "planning must not evaluate a volatile input: {sql}"
            );
            let batches = collect(plan, session.task_ctx()).await?;
            let values: Vec<Vec<_>> = (0..expected.len())
                .map(|column| {
                    batches
                        .iter()
                        .flat_map(|batch| batch.column(column).as_boolean().iter())
                        .collect()
                })
                .collect();
            assert_eq!(&values, expected, "{sql}");
            assert_eq!(
                evaluated_rows.load(Ordering::SeqCst),
                *expected_evaluated_rows,
                "{sql}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn decimal_membership_accepts_arrow_list_layouts() -> TestResult {
    use arrow::array::{Decimal128Array, ListArray};
    use arrow::buffer::{NullBuffer, OffsetBuffer};
    use std::collections::HashMap;

    let field = Arc::new(
        Field::new("amount", DataType::Decimal128(8, 1), true).with_metadata(HashMap::from([(
            "source".to_owned(),
            "decimal-fixture".to_owned(),
        )])),
    );
    let values = Decimal128Array::from(vec![
        Some(99),
        Some(99),
        Some(12),
        None,
        Some(12),
        None,
        Some(12),
        Some(23),
        Some(12),
        Some(23),
        Some(12),
        Some(23),
        Some(-12),
        Some(-23),
    ])
    .with_precision_and_scale(8, 1)?;
    let lists = ListArray::try_new(
        field.clone(),
        OffsetBuffer::new(vec![0_i32, 2, 4, 6, 8, 10, 12, 14].into()),
        Arc::new(values),
        Some(NullBuffer::from(vec![
            true, true, true, true, false, true, true,
        ])),
    )?;
    let lookups = Decimal128Array::from(vec![
        Some(990),
        Some(120),
        Some(210),
        Some(210),
        Some(120),
        None,
        Some(-120),
    ])
    .with_precision_and_scale(10, 2)?;
    for (name, data_type) in [
        ("lists", DataType::List(field.clone())),
        ("large_lists", DataType::LargeList(field.clone())),
        ("fixed_lists", DataType::FixedSizeList(field.clone(), 2)),
        ("list_views", DataType::ListView(field.clone())),
        ("large_list_views", DataType::LargeListView(field.clone())),
    ] {
        let arrays = arrow::compute::cast(&lists, &data_type)?;
        let batch = RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int32Array::from_iter_values(0..7)) as ArrayRef,
            ),
            ("a", arrays),
            ("n", Arc::new(lookups.clone()) as ArrayRef),
        ])?
        .slice(1, 6);
        for batch_size in [1, 32] {
            let session = create_session(batch_size);
            let batches = (0..batch.num_rows())
                .step_by(batch_size)
                .map(|start| batch.slice(start, batch_size.min(batch.num_rows() - start)))
                .collect();
            session.register_table(
                name,
                Arc::new(MemTable::try_new(batch.schema(), vec![batches])?),
            )?;
            for ansi in [true, false] {
                for empty in [false, true] {
                    let suffix = if empty { " WHERE false" } else { "" };
                    let rows = if empty {
                        json!([])
                    } else {
                        json!([[true], [null], [false], [null], [null], [true]])
                    };
                    let query = json!({
                        "id": name, "ansi": ansi,
                        "sql": format!("SELECT ARRAY_CONTAINS(a,n) AS r FROM {name}{suffix} ORDER BY id"),
                        "expected": {"status":"ok", "rows":rows,
                            "schema":{"fields":[{"name":"r","type":"boolean"}]}},
                    });
                    let actual = capture_query_outcome(&session, &query).await?;
                    assert_spark_result(&query, &actual)?;
                }
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn floating_membership_matches_both_zero_signs() -> TestResult {
    let session = create_session(32);
    session.register_batch(
        "zeros",
        RecordBatch::try_from_iter(vec![(
            "v",
            Arc::new(arrow::array::Float64Array::from(vec![
                Some(0.0),
                Some(-0.0),
                Some(42.0),
                None,
            ])) as ArrayRef,
        )])?,
    )?;
    let nullable_list = "SELECT ARRAY_CONTAINS(ARRAY(CAST('0.0' AS DOUBLE), CAST(NULL AS DOUBLE)), v) AS r FROM zeros";
    let required_list = "SELECT ARRAY_CONTAINS(ARRAY(0D, 1D, 2D, 3D, 4D, 5D, 6D, 7D, 8D, 9D, 10D), v) AS r FROM zeros";
    for sql in [
        "SELECT ARRAY_CONTAINS(ARRAY(CAST('0.0' AS DOUBLE), CAST(NULL AS DOUBLE)), CAST('-0.0' AS DOUBLE)) AS r",
        "SELECT ARRAY_CONTAINS(ARRAY(CAST('-0.0' AS DOUBLE)), CAST('0.0' AS DOUBLE)) AS r",
        "SELECT ARRAY_CONTAINS(ARRAY(CAST('0.0' AS FLOAT)), CAST('-0.0' AS FLOAT)) AS r",
        nullable_list,
        required_list,
    ] {
        if sql.ends_with("FROM zeros") {
            let query = plan_query(&session, sql, &SparkSqlOptions::default()).await?;
            use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
            use datafusion::logical_expr::Expr;
            let optimized = session.state().optimize(&query.logical_plan)?;
            // DataFusion 56 keeps array_has when an element is NULL. Check both
            // the Spark fallback and the IN rewrite for a list without NULLs.
            let mut calls = 0;
            let mut in_lists = 0;
            optimized.apply(|plan| {
                plan.apply_expressions(|expression| {
                    expression.apply(|expression| {
                        match expression {
                            Expr::InList(_) => in_lists += 1,
                            Expr::ScalarFunction(call) if call.func.name() == "array_contains" => {
                                calls += 1
                            }
                            _ => {}
                        }
                        Ok(TreeNodeRecursion::Continue)
                    })
                })?;
                Ok(TreeNodeRecursion::Continue)
            })?;
            let expected = if sql == nullable_list { (1, 0) } else { (0, 1) };
            assert_eq!(
                (calls, in_lists),
                expected,
                "{}",
                optimized.display_indent()
            );
        }
        let actual = capture_query_outcome(&session, &json!({"sql":sql,"ansi":true})).await?;
        let expected = if sql == nullable_list {
            json!([["true"], ["true"], [null], [null]])
        } else if sql == required_list {
            json!([["true"], ["true"], ["false"], [null]])
        } else {
            json!([["true"]])
        };
        assert_eq!(actual["rows"], expected, "{sql}: {actual}");
    }
    Ok(())
}

#[derive(Deserialize)]
struct FloatingMembershipInput {
    sql_type: String,
    fixed: bool,
    rows: Vec<InputRow<String>>,
}

fn floating_batch_from_bits<T: arrow::datatypes::ArrowPrimitiveType>(
    rows: &[InputRow<String>],
    decode: impl Fn(&str) -> TestResult<T::Native>,
) -> TestResult<RecordBatch> {
    use arrow::array::PrimitiveBuilder;
    let mut arrays = ListBuilder::new(PrimitiveBuilder::<T>::new());
    let mut lookups = PrimitiveBuilder::<T>::new();
    let mut ids = Vec::new();
    for (id, values, lookup) in
        std::iter::once(rows.first().ok_or("empty floating input")?).chain(rows)
    {
        ids.push(*id);
        if let Some(values) = values {
            for value in values {
                arrays
                    .values()
                    .append_option(value.as_deref().map(&decode).transpose()?);
            }
        }
        arrays.append(values.is_some());
        lookups.append_option(lookup.as_deref().map(&decode).transpose()?);
    }
    Ok(RecordBatch::try_from_iter(vec![
        ("id", Arc::new(Int32Array::from(ids)) as ArrayRef),
        ("a", Arc::new(arrays.finish()) as ArrayRef),
        ("n", Arc::new(lookups.finish()) as ArrayRef),
    ])?)
}

#[tokio::test]
async fn floating_array_membership_matches_spark() -> TestResult {
    use arrow::datatypes::{Float32Type, Float64Type};
    let records = include_str!("../fixtures/array-floating-spark.jsonl")
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(records.len(), 97);
    assert_eq!(records[0]["spark_version"], "4.2.0");
    let inputs = records[0]["inputs"]
        .as_object()
        .ok_or("missing floating inputs")?;
    for layout in [
        "list",
        "large_list",
        "list_view",
        "large_list_view",
        "fixed_size_list",
    ] {
        for batch_size in [1, 32] {
            let session = create_session(batch_size);
            for (name, input) in inputs {
                let input: FloatingMembershipInput = serde_json::from_value(input.clone())?;
                if layout == "fixed_size_list" && !input.fixed {
                    continue;
                }
                let batch = match input.sql_type.as_str() {
                    "FLOAT" => floating_batch_from_bits::<Float32Type>(&input.rows, |bits| {
                        Ok(f32::from_bits(u32::from_str_radix(bits, 16)?))
                    })?,
                    "DOUBLE" => floating_batch_from_bits::<Float64Type>(&input.rows, |bits| {
                        Ok(f64::from_bits(u64::from_str_radix(bits, 16)?))
                    })?,
                    _ => return Err("unsupported floating input type".into()),
                };
                let DataType::List(field) = batch.column(1).data_type() else {
                    return Err("expected floating list".into());
                };
                let data_type = match layout {
                    "list" => DataType::List(field.clone()),
                    "large_list" => DataType::LargeList(field.clone()),
                    "list_view" => DataType::ListView(field.clone()),
                    "large_list_view" => DataType::LargeListView(field.clone()),
                    "fixed_size_list" => DataType::FixedSizeList(field.clone(), 2),
                    _ => return Err("unsupported list layout".into()),
                };
                let batch = RecordBatch::try_from_iter(vec![
                    ("id", batch.column(0).clone()),
                    ("a", arrow::compute::cast(batch.column(1), &data_type)?),
                    ("n", batch.column(2).clone()),
                ])?
                .slice(1, input.rows.len());
                let batches = (0..batch.num_rows())
                    .step_by(batch_size)
                    .map(|start| batch.slice(start, batch_size.min(batch.num_rows() - start)))
                    .collect();
                session.register_table(
                    name,
                    Arc::new(MemTable::try_new(batch.schema(), vec![batches])?),
                )?;
            }
            for query in &records[1..] {
                if layout == "fixed_size_list"
                    && let Some(name) = query["input"].as_str()
                    && inputs[name]["fixed"] != true
                {
                    continue;
                }
                let actual = capture_query_outcome(&session, query).await?;
                assert_spark_result(query, &actual)?;
            }
            let native = session.sql("SELECT array_has(make_array(CAST('0.0' AS DOUBLE)), CAST('-0.0' AS DOUBLE)) AS r").await?.collect().await?;
            assert!(!native[0].column(0).as_boolean().value(0));
        }
    }
    Ok(())
}
