//! Compare ordered TRY arithmetic values and executed field names and types with Spark.

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;

use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext};
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};
use futures_util::FutureExt;
use serde_json::{Value, json};

#[allow(dead_code)]
#[path = "support/spark_inputs.rs"]
mod spark_inputs;
#[allow(dead_code)]
#[path = "support/spark_results.rs"]
mod spark_results;

use spark_results::{
    TestResult, c06_receipts, capture_native_query_observation, capture_schema, encode_value,
    validate_batch,
};

const INPUTS: &str = include_str!("fixtures/try-numeric-arithmetic/inputs.json");
const SPARK: &str = include_str!("fixtures/try-numeric-arithmetic/spark-results.jsonl");
const TARGET_PARTITIONS: usize = 2;

fn references(manifest: &Value) -> TestResult<Vec<Value>> {
    let mut planned = BTreeMap::new();
    for case in manifest["cases"].as_array().ok_or("missing cases")? {
        let id = case["id"].as_str().ok_or("missing case ID")?;
        let sql = case["sql"].as_str().ok_or("missing SQL")?;
        let modes = case
            .get("ansi_modes")
            .unwrap_or(&manifest["ansi_modes"])
            .as_array()
            .ok_or("missing ANSI modes")?;
        assert!(!modes.is_empty(), "missing ANSI modes for {id}");
        for mode in modes {
            let ansi = mode.as_bool().ok_or("expected an ANSI boolean")?;
            assert!(planned.insert((id, ansi), sql).is_none(), "duplicate {id}");
        }
    }
    assert!(!planned.is_empty(), "missing Spark query matrix");
    let records = SPARK
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<Vec<Value>, _>>()?;
    for case in &records {
        let id = case["id"].as_str().ok_or("missing reference ID")?;
        let ansi = case["ansi"].as_bool().ok_or("missing ANSI mode")?;
        let sql = planned
            .remove(&(id, ansi))
            .ok_or_else(|| format!("unexpected Spark reference {id} ANSI={ansi}"))?;
        assert_eq!(case["sql"], sql, "{id} ANSI={ansi}");
        assert_eq!(case["status"], "ok", "{id} ANSI={ansi}");
        assert_eq!(
            case["effective_settings"]["spark.sql.ansi.enabled"],
            ansi.to_string(),
            "{id}"
        );
        assert_eq!(
            case["effective_settings"]["spark.sql.session.timeZone"], "UTC",
            "{id}"
        );
    }
    assert!(planned.is_empty(), "missing Spark references: {planned:?}");
    Ok(records)
}

fn result_fields(schema: &Value) -> TestResult<Vec<Value>> {
    schema["fields"]
        .as_array()
        .ok_or("missing executed fields")?
        .iter()
        .map(|field| {
            let name = field["name"].as_str().ok_or("missing field name")?;
            let data_type = field["type"].as_str().ok_or("missing scalar type")?;
            Ok(json!({"name": name, "type": data_type}))
        })
        .collect()
}

fn spark_rows(case: &Value, fields: &[Value]) -> TestResult<Value> {
    let mut rows = case["rows"].as_array().ok_or("missing Spark rows")?.clone();
    for row in &mut rows {
        let cells = row
            .as_array_mut()
            .ok_or("expected a positional Spark row")?;
        assert_eq!(cells.len(), fields.len(), "{}", case["id"]);
        for (cell, field) in cells.iter_mut().zip(fields) {
            if cell.is_null() {
                continue;
            }
            let text = cell.as_str().ok_or("expected Spark scalar text")?;
            // Compare floating point bits, including signed zero, in the shared Arrow encoding.
            *cell = match field["type"].as_str() {
                Some("float") => {
                    let value = text.parse::<f32>()?;
                    json!(if value.is_nan() {
                        "nan".into()
                    } else {
                        format!("{:08x}", value.to_bits())
                    })
                }
                Some("double") => {
                    let value = text.parse::<f64>()?;
                    json!(if value.is_nan() {
                        "nan".into()
                    } else {
                        format!("{:016x}", value.to_bits())
                    })
                }
                _ => continue,
            };
        }
    }
    Ok(json!(rows))
}

async fn observe(session: &SessionContext, sql: &str, ansi_mode: bool) -> Value {
    let mut actual = json!({});
    let mut phase = "plan_query";
    let result = AssertUnwindSafe(async {
        let query = plan_query(
            session,
            sql,
            &SparkSqlOptions {
                ansi_mode,
                session_timezone: "UTC".into(),
                ..SparkSqlOptions::default()
            },
        )
        .await?;
        phase = "create_physical_plan";
        let physical = query.create_physical_plan(session).await?;
        actual["before_collect"] = c06_receipts::schema(physical.schema().as_ref());
        phase = "collect";
        let batches = collect(physical.clone(), session.task_ctx()).await?;
        phase = "encode";
        let schema = physical.schema();
        for batch in &batches {
            validate_batch(schema.as_ref(), batch)?;
        }
        actual["output"] = c06_receipts::batches(&batches, encode_value)?;
        actual["executed_schema"] = capture_schema(schema.fields(), None)?;
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })
    .catch_unwind()
    .await;
    match result {
        Ok(Ok(())) => actual["status"] = json!("ok"),
        Ok(Err(error)) => {
            actual["status"] = json!("error");
            actual["error"] = c06_receipts::failure(error.as_ref(), phase);
        }
        Err(panic) => {
            let message = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied());
            actual["status"] = json!("panic");
            actual["panic"] = json!({"phase": phase, "message": message});
        }
    }
    actual
}

fn session(manifest: &Value, batch_size: usize, spark: bool) -> TestResult<SessionContext> {
    let builder = SessionStateBuilder::new()
        .with_default_features()
        .with_config(
            SessionConfig::new()
                .with_batch_size(batch_size)
                .with_target_partitions(TARGET_PARTITIONS),
        );
    let builder = if spark {
        configure_spark_sql(builder)
    } else {
        builder
    };
    let session = SessionContext::new_with_state(builder.build());
    spark_inputs::register_recorded_inputs(
        &session,
        &json!({"inputs": manifest["registered_inputs"]}),
        batch_size,
    )?;
    Ok(session)
}

#[tokio::test]
async fn try_numeric_arithmetic_matches_spark() -> TestResult {
    let manifest: Value = serde_json::from_str(INPUTS)?;
    assert_eq!(manifest["spark_version"], "4.2.0");
    assert_eq!(
        manifest["spark_revision"],
        "32f7299601108917fb01920a54e084595b7b3bf8"
    );
    assert_eq!(manifest["ansi_modes"], json!([false, true]));
    let references = references(&manifest)?;
    let expected = references
        .iter()
        .map(|case| {
            let fields = result_fields(&case["physical_schema"])?;
            let rows = spark_rows(case, &fields)?;
            Ok((fields, rows))
        })
        .collect::<TestResult<Vec<_>>>()?;
    let mut differences = Vec::new();
    for batch_size in [1, 32] {
        let session = session(&manifest, batch_size, true)?;
        for (case, (expected_fields, expected_rows)) in references.iter().zip(&expected) {
            let id = case["id"].as_str().ok_or("missing case ID")?;
            let sql = case["sql"].as_str().ok_or("missing SQL")?;
            let ansi = case["ansi"].as_bool().ok_or("missing ANSI mode")?;
            let actual = observe(&session, sql, ansi).await;
            let fields_match = result_fields(&actual["executed_schema"])
                .is_ok_and(|fields| &fields == expected_fields);
            let rows_match = actual["output"]["rows"] == *expected_rows;
            let matches = actual["status"] == "ok" && fields_match && rows_match;
            let record = json!({"id": id, "sql": sql, "ansi": ansi, "batch_size": batch_size,
                "target_partitions": TARGET_PARTITIONS, "matches": matches,
                "fields_match": fields_match, "rows_match": rows_match,
                "spark": case, "actual": actual});
            eprintln!("TRY_NUMERIC_ARITHMETIC {record}");
            if !matches {
                differences.push(format!("{id} ANSI={ansi} batch={batch_size}"));
            }
        }
    }
    assert!(
        differences.is_empty(),
        "{} differences\n{}",
        differences.len(),
        differences.join("\n")
    );
    Ok(())
}

#[tokio::test]
async fn native_sql_keeps_its_arithmetic_behavior() -> TestResult {
    let manifest: Value = serde_json::from_str(INPUTS)?;
    let native = session(&manifest, 1, false)?;
    let configured = session(&manifest, 1, true)?;
    let mut differences = Vec::new();
    let cases = manifest["native_cases"]
        .as_array()
        .ok_or("missing native cases")?;
    assert!(!cases.is_empty(), "missing native query controls");
    // DataFusion can choose a different equally close name from each function catalog.
    let without_suggestion = |observation: &Value| {
        let mut comparable = observation.clone();
        if let Some((message, suggestion)) = observation["error"]
            .as_str()
            .and_then(|error| error.split_once("\nDid you mean '"))
            && message.starts_with("Error during planning: Invalid function '")
            && suggestion.ends_with("'?")
            && !suggestion.contains('\n')
        {
            comparable["error"] = json!(message);
        }
        comparable
    };
    for case in cases {
        let id = case["id"].as_str().ok_or("missing native case ID")?;
        let sql = case["sql"].as_str().ok_or("missing native SQL")?;
        let native = capture_native_query_observation(&native, sql).await?;
        let configured = capture_native_query_observation(&configured, sql).await?;
        let matches = without_suggestion(&native) == without_suggestion(&configured);
        let record = json!({"id": id, "sql": sql, "matches": matches,
            "native_status": if native["error"].is_null() { "ok" } else { "error" },
            "configured_status": if configured["error"].is_null() { "ok" } else { "error" },
            "native": native, "configured": configured});
        eprintln!("TRY_NUMERIC_NATIVE {record}");
        if !matches {
            differences.push(sql);
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
    Ok(())
}

#[tokio::test]
async fn stored_integer_division_preserves_nullable_zero_divisors() -> TestResult {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch};

    let session = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    session.register_batch(
        "stored",
        RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from(vec![0, 1, 2, 3])) as ArrayRef,
            ),
            (
                "dividend",
                Arc::new(Int64Array::from(vec![None, Some(4), Some(5), Some(6)])),
            ),
            (
                "divisor",
                Arc::new(Int32Array::from(vec![Some(0), Some(2), Some(0), None])),
            ),
        ])?,
    )?;
    for ansi_mode in [false, true] {
        for filter in [" WHERE id < 2", ""] {
            let sql =
                format!("SELECT dividend / CAST(divisor AS BIGINT) AS result FROM stored{filter}");
            let query = plan_query(
                &session,
                &sql,
                &SparkSqlOptions {
                    ansi_mode,
                    ..Default::default()
                },
            )
            .await?;
            let physical = query.create_physical_plan(&session).await?;
            let result = collect(physical, session.task_ctx()).await;
            if ansi_mode && filter.is_empty() {
                assert!(result.unwrap_err().to_string().contains("Divide by zero"));
            } else {
                let values = result?
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .expect("executed FLOAT64 division")
                            .iter()
                    })
                    .collect::<Vec<_>>();
                let expected = if filter.is_empty() {
                    vec![None, Some(2.0), None, None]
                } else {
                    vec![None, Some(2.0)]
                };
                assert_eq!(values, expected, "{sql}, ANSI={ansi_mode}");
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn checked_scan_operands_preserve_null_selection_and_overflow() -> TestResult {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int32Array, Int64Array, RecordBatch};
    use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
    use datafusion::physical_plan::{ExecutionPlan, projection::ProjectionExec};

    fn expression_flags(expr: &dyn PhysicalExpr, flags: &mut Vec<bool>) {
        if let Some(checked) = expr.downcast_ref::<ScalarFunctionExpr>()
            && matches!(checked.name(), "spark_checked_add" | "spark_try_add")
        {
            flags.push(checked.fun().inner().short_circuits_on_null_first_arg());
        }
        for child in expr.children() {
            expression_flags(child.as_ref(), flags);
        }
    }

    fn plan_flags(plan: &dyn ExecutionPlan, flags: &mut Vec<bool>) {
        if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            for item in projection.expr() {
                expression_flags(item.expr.as_ref(), flags);
            }
        }
        for child in plan.children() {
            plan_flags(child.as_ref(), flags);
        }
    }

    let session = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    session.register_batch(
        "stored",
        RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4])) as ArrayRef,
            ),
            (
                "lhs",
                Arc::new(Int64Array::from(vec![
                    None,
                    Some(3),
                    Some(i64::MAX),
                    None,
                    Some(1),
                ])),
            ),
            (
                "rhs",
                Arc::new(Int32Array::from(vec![
                    Some(0),
                    Some(2),
                    Some(1),
                    Some(3),
                    None,
                ])),
            ),
        ])?,
    )?;
    for ansi_mode in [false, true] {
        let options = SparkSqlOptions {
            ansi_mode,
            ..Default::default()
        };
        for (sql, selection, expected, failure) in [
            (
                "SELECT TRY_ADD(lhs, CAST(rhs AS BIGINT)) AS result FROM stored",
                vec![false],
                vec![None, Some(5), None, None, None],
                false,
            ),
            (
                "SELECT lhs + CAST(rhs AS BIGINT) AS result FROM stored",
                if ansi_mode { vec![false] } else { vec![] },
                vec![None, Some(5), Some(i64::MIN), None, None],
                ansi_mode,
            ),
            (
                "SELECT TRY_ADD(lhs, CAST(CASE WHEN lhs IS NULL THEN 'bad' ELSE '1' END AS BIGINT)) AS result FROM stored WHERE id < 2",
                vec![true],
                vec![None, Some(4)],
                false,
            ),
        ] {
            let plan = plan_query(&session, sql, &options)
                .await?
                .create_physical_plan(&session)
                .await?;
            let mut flags = Vec::new();
            plan_flags(plan.as_ref(), &mut flags);
            assert_eq!(flags, selection, "{sql}, ANSI={ansi_mode}");
            let result = collect(plan, session.task_ctx()).await;
            if failure {
                let error = result.unwrap_err().to_string();
                assert!(error.contains("[ARITHMETIC_OVERFLOW]"), "{error}");
                assert!(error.contains("9223372036854775807 + 1"), "{error}");
            } else {
                let values = result?
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .expect("executed BIGINT arithmetic")
                            .iter()
                    })
                    .collect::<Vec<_>>();
                assert_eq!(values, expected, "{sql}, ANSI={ansi_mode}");
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn batch_overflow_matches_row_checks_at_each_integer_width() -> TestResult {
    use std::sync::Arc;

    use arrow::array::{Array, ArrayRef, ArrowPrimitiveType, AsArray, PrimitiveArray, RecordBatch};
    use arrow::buffer::NullBuffer;
    use arrow::compute::kernels::numeric::{
        add, add_wrapping, mul, mul_wrapping, sub, sub_wrapping,
    };
    use arrow::datatypes::{Int8Type, Int16Type, Int32Type, Int64Type};
    use arrow::error::ArrowError;

    type Kernel =
        fn(&dyn arrow::array::Datum, &dyn arrow::array::Datum) -> Result<ArrayRef, ArrowError>;

    async fn check<T: ArrowPrimitiveType>(
        session: &SessionContext,
        min: T::Native,
        max: T::Native,
        negative_one: T::Native,
        zero: T::Native,
        one: T::Native,
        two: T::Native,
    ) -> TestResult {
        for (op, try_fn, checked, wrapping, identity, overflow_pairs) in [
            (
                "+",
                "TRY_ADD",
                add as Kernel,
                add_wrapping as Kernel,
                zero,
                [(min, negative_one), (max, one)],
            ),
            (
                "-",
                "TRY_SUBTRACT",
                sub as Kernel,
                sub_wrapping as Kernel,
                zero,
                [(min, one), (max, negative_one)],
            ),
            (
                "*",
                "TRY_MULTIPLY",
                mul as Kernel,
                mul_wrapping as Kernel,
                one,
                [(min, negative_one), (max, two)],
            ),
        ] {
            for (a, b) in overflow_pairs {
                for overflow_at in [None, Some(0), Some(1), Some(2), Some(4)] {
                    // Slice a batch with NULLs on both sides. With no overflow,
                    // include both signed limits as live values. Index 1
                    // also exercises an overflow hidden by a NULL.
                    let mut left = vec![zero, min, max, two, max, max, zero];
                    let mut right = vec![identity; left.len()];
                    if let Some(index) = overflow_at {
                        left[index + 1] = a;
                        right[index + 1] = b;
                    }
                    let left = PrimitiveArray::<T>::new(
                        left.into(),
                        Some(NullBuffer::from(vec![
                            true, true, false, true, true, true, true,
                        ])),
                    )
                    .slice(1, 5);
                    let right = PrimitiveArray::<T>::new(
                        right.into(),
                        Some(NullBuffer::from(vec![
                            true, true, true, true, false, true, true,
                        ])),
                    )
                    .slice(1, 5);
                    session.deregister_table("limits")?;
                    session.register_batch(
                        "limits",
                        RecordBatch::try_from_iter([
                            ("lhs", Arc::new(left.clone()) as ArrayRef),
                            ("rhs", Arc::new(right.clone()) as ArrayRef),
                        ])?,
                    )?;

                    let expected_try = (0..left.len())
                        .map(|index| {
                            let value =
                                checked(&left.slice(index, 1), &right.slice(index, 1)).ok()?;
                            let value = value.as_primitive::<T>();
                            value.is_valid(0).then(|| value.value(0))
                        })
                        .collect::<PrimitiveArray<T>>();
                    for ansi_mode in [false, true] {
                        let options = SparkSqlOptions {
                            ansi_mode,
                            ..Default::default()
                        };
                        for (expr, expected, is_try) in [
                            (
                                format!("lhs {op} rhs"),
                                if ansi_mode {
                                    checked(&left, &right)
                                } else {
                                    wrapping(&left, &right)
                                },
                                false,
                            ),
                            (
                                format!("{try_fn}(lhs, rhs)"),
                                Ok(Arc::new(expected_try.clone()) as ArrayRef),
                                true,
                            ),
                        ] {
                            let sql = format!("SELECT {expr} AS value FROM limits");
                            let plan = plan_query(session, &sql, &options)
                                .await?
                                .create_physical_plan(session)
                                .await?;
                            assert_eq!(plan.schema().field(0).data_type(), &T::DATA_TYPE);
                            let actual = collect(plan, session.task_ctx()).await;
                            let case = (T::DATA_TYPE, &expr, ansi_mode, a, b, overflow_at);
                            match expected {
                                Ok(expected) => {
                                    let batches = actual?;
                                    let values = batches
                                        .iter()
                                        .flat_map(|batch| {
                                            batch.column(0).as_primitive::<T>().iter()
                                        })
                                        .collect::<Vec<_>>();
                                    assert_eq!(
                                        values,
                                        expected.as_primitive::<T>().iter().collect::<Vec<_>>(),
                                        "{case:?}"
                                    );
                                }
                                Err(error) => {
                                    assert!(
                                        !is_try && ansi_mode && overflow_at.is_some(),
                                        "{case:?}"
                                    );
                                    let actual = actual.unwrap_err().to_string();
                                    let condition = if matches!(
                                        T::DATA_TYPE,
                                        arrow::datatypes::DataType::Int8
                                            | arrow::datatypes::DataType::Int16
                                    ) {
                                        "[BINARY_ARITHMETIC_OVERFLOW]"
                                    } else {
                                        "[ARITHMETIC_OVERFLOW]"
                                    };
                                    assert!(actual.contains(condition), "{case:?}: {actual}");
                                    assert!(
                                        actual.contains(&error.to_string()),
                                        "{case:?}: {actual}"
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    let session = SessionContext::new_with_state(
        configure_spark_sql(
            SessionStateBuilder::new()
                .with_default_features()
                .with_config(SessionConfig::new().with_target_partitions(1)),
        )
        .build(),
    );
    check::<Int8Type>(&session, i8::MIN, i8::MAX, -1, 0, 1, 2).await?;
    check::<Int16Type>(&session, i16::MIN, i16::MAX, -1, 0, 1, 2).await?;
    check::<Int32Type>(&session, i32::MIN, i32::MAX, -1, 0, 1, 2).await?;
    check::<Int64Type>(&session, i64::MIN, i64::MAX, -1, 0, 1, 2).await
}

#[tokio::test]
async fn wide_integer_division_preserves_zero_policy_and_float_bits() -> TestResult {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int32Array, Int64Array, RecordBatch};

    let session = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    let divisors = [
        Some(i32::MIN),
        Some(i32::MAX),
        Some(0),
        None,
        Some(-1),
        Some(0),
    ];
    session.register_batch(
        "division_inputs",
        RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from_iter_values(0..6)) as ArrayRef,
            ),
            (
                "dividend",
                Arc::new(Int64Array::from(vec![
                    Some(i64::MAX),
                    Some(i64::MIN),
                    None,
                    Some(5),
                    Some(-7),
                    Some(8),
                ])),
            ),
            ("narrow", Arc::new(Int32Array::from(divisors.to_vec()))),
            (
                "wide",
                Arc::new(Int64Array::from_iter(
                    divisors.into_iter().map(|v| v.map(i64::from)),
                )),
            ),
        ])?,
    )?;

    for ansi in [false, true] {
        for filter in ["", " WHERE id < 5"] {
            let observe_division = |divisor| {
                format!(
                    "SELECT id, dividend / {divisor} AS value FROM division_inputs{filter} ORDER BY id"
                )
            };
            let old = observe(&session, &observe_division("wide"), ansi).await;
            let new = observe(&session, &observe_division("CAST(narrow AS BIGINT)"), ansi).await;
            assert_eq!(new, old, "ANSI={ansi}, filter={filter}");
            if ansi && filter.is_empty() {
                assert_eq!(new["status"], "error");
                assert!(new["error"].to_string().contains("Divide by zero"));
            } else {
                assert_eq!(new["status"], "ok");
                assert_eq!(result_fields(&new["executed_schema"])?[1]["type"], "double");
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn bigint_column_complement_matches_negate_then_subtract() -> TestResult {
    use arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch};
    use arrow::datatypes::Int64Type;
    use std::sync::Arc;
    let session = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    session.register_batch(
        "complement_values",
        RecordBatch::try_from_iter([(
            "i",
            Arc::new(Int64Array::from(vec![
                Some(i64::MIN),
                None,
                Some(-1),
                Some(0),
                Some(1),
                Some(i64::MAX),
            ])) as ArrayRef,
        )])?,
    )?;
    for ansi_mode in [false, true] {
        let options = SparkSqlOptions {
            ansi_mode,
            session_timezone: "UTC".into(),
            ..Default::default()
        };
        // Coalesce(i,i) has the same nullable values; it selects the original planner expression.
        let mut outcomes = Vec::new();
        for value in ["i", "coalesce(i,i)"] {
            let query = plan_query(
                &session,
                &format!("SELECT ~({value}) AS r FROM complement_values"),
                &options,
            )
            .await?;
            let plan = query.create_physical_plan(&session).await?;
            let field = plan.schema().field(0).clone();
            let batches = collect(plan, session.task_ctx()).await?;
            let mut rows = Vec::new();
            for batch in batches {
                rows.extend(batch.column(0).as_primitive::<Int64Type>().iter());
            }
            outcomes.push((field, rows));
        }
        assert_eq!(outcomes[0], outcomes[1]);
        assert_eq!(
            outcomes[0].1,
            vec![
                Some(i64::MAX),
                None,
                Some(0),
                Some(-1),
                Some(-2),
                Some(i64::MIN)
            ]
        );
        let candidate =
            "SELECT ~i AS r FROM (SELECT CAST('-9223372036854775808' AS BIGINT) AS i) t";
        let control = "SELECT ~(coalesce(i,i)) AS r FROM (SELECT CAST('-9223372036854775808' AS BIGINT) AS i) t";
        assert_eq!(
            observe(&session, candidate, ansi_mode).await,
            observe(&session, control, ansi_mode).await
        );
    }
    Ok(())
}

#[tokio::test]
async fn checked_widening_matches_computed_operand() -> TestResult {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, AsArray, Int32Array, Int64Array, RecordBatch};
    use arrow::datatypes::Int64Type;

    let session = SessionContext::new_with_state(
        configure_spark_sql(SessionStateBuilder::new().with_default_features()).build(),
    );
    session.register_batch(
        "widened_inputs",
        RecordBatch::try_from_iter([
            (
                "i",
                Arc::new(Int64Array::from(vec![
                    Some(i64::MIN),
                    Some(i64::MAX),
                    None,
                    Some(-7),
                    Some(2),
                    Some(7),
                ])) as ArrayRef,
            ),
            (
                "p",
                Arc::new(Int32Array::from(vec![
                    Some(0),
                    Some(0),
                    Some(i32::MAX),
                    None,
                    Some(i32::MIN),
                    Some(i32::MAX),
                ])) as ArrayRef,
            ),
        ])?,
    )?;
    for ansi_mode in [false, true] {
        let options = SparkSqlOptions {
            ansi_mode,
            session_timezone: "UTC".into(),
            ..Default::default()
        };
        for operation in ["+", "-", "*", "try_add", "try_subtract", "try_multiply"] {
            let mut outcomes = Vec::new();
            for input in ["p", "coalesce(p,p)"] {
                let right = format!("CAST({input} AS BIGINT)");
                let expr = if operation.starts_with("try_") {
                    format!("{operation}(i,{right})")
                } else {
                    format!("i {operation} {right}")
                };
                let query = plan_query(
                    &session,
                    &format!("SELECT {expr} AS r FROM widened_inputs"),
                    &options,
                )
                .await?;
                let plan = query.create_physical_plan(&session).await?;
                if ansi_mode || operation.starts_with("try_") {
                    let display = datafusion::physical_plan::displayable(plan.as_ref())
                        .indent(false)
                        .to_string();
                    if input == "p" {
                        assert!(display.contains("CAST(p@"), "{display}");
                        assert!(
                            !display.contains("spark_result_metadata(CAST(p@"),
                            "{display}"
                        );
                    } else {
                        assert!(display.contains("coalesce("), "{display}");
                    }
                }
                let field = plan.schema().field(0).clone();
                let mut rows = Vec::new();
                for batch in collect(plan, session.task_ctx()).await? {
                    rows.extend(batch.column(0).as_primitive::<Int64Type>().iter());
                }
                outcomes.push((field, rows));
            }
            assert_eq!(
                outcomes[0], outcomes[1],
                "operation {operation}, ANSI {ansi_mode}"
            );
        }
    }
    Ok(())
}
