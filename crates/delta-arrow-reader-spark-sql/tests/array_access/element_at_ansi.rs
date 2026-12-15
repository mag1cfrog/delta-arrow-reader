//! ELEMENT_AT respects ANSI mode while other array and map access keeps its contract.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray};
use arrow::datatypes::{ArrowPrimitiveType, Float64Type, Int32Type, Int64Type};
use arrow::record_batch::RecordBatch;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext};
use delta_arrow_reader_spark_sql::{SparkSqlOptions, configure_spark_sql, plan_query};
use serde_json::{Value, json};

#[allow(dead_code)]
#[path = "../support/spark_inputs.rs"]
mod spark_inputs;
#[allow(dead_code)]
#[path = "../support/spark_results.rs"]
mod spark_results;
use spark_results::{
    TestResult, capture_executed_query_result, capture_native_query_observation,
    remove_nullability_and_metadata,
};

fn references() -> TestResult<Vec<Value>> {
    let records = include_str!("../fixtures/element-at-ansi/spark-reference.jsonl")
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<Vec<Value>, _>>()?;
    assert_eq!(records[0]["spark_version"], "4.2.0");
    assert!(records[0]["spark_build"].as_str().is_some_and(|build| {
        build.contains("revision=32f7299601108917fb01920a54e084595b7b3bf8")
    }));
    let definitions = records[0]["cases"].as_array().ok_or("missing cases")?;
    assert_eq!(definitions.len(), 54);
    let mut identities = BTreeSet::new();
    for case in &records[1..] {
        let id = case["id"].as_str().ok_or("missing ID")?;
        let ansi = case["ansi"].as_bool().ok_or("missing ANSI mode")?;
        assert!(identities.insert((id, ansi)), "duplicate {id} ANSI={ansi}");
        let definition = definitions
            .iter()
            .find(|definition| definition["id"] == id)
            .ok_or("unknown case")?;
        assert_eq!(case["sql"], definition["sql"], "{id}");
        assert_eq!(case["scope"], definition["scope"], "{id}");
        if !ansi && case["scope"] == "element_at" {
            assert_eq!(case["status"], "ok", "ordinary ANSI-off input: {case}");
        }
    }
    assert_eq!(identities.len(), definitions.len() * 2);
    Ok(records)
}

fn result_types(schema: &Value) -> TestResult<Vec<Value>> {
    schema["fields"]
        .as_array()
        .ok_or("missing executed fields")?
        .iter()
        .map(|field| {
            let mut data_type = field["type"].clone();
            remove_nullability_and_metadata(&mut data_type);
            Ok(data_type)
        })
        .collect()
}

#[test]
fn raw_bigint_index_rejections_are_separate_from_valid_value_cases() -> TestResult {
    let records = references()?;
    let rejected = records[1..]
        .iter()
        .filter(|case| case["scope"] == "spark_rejected")
        .collect::<Vec<_>>();
    assert_eq!(rejected.len(), 8);
    for case in rejected {
        assert_eq!(case["status"], "error", "{case}");
        assert_eq!(
            case["condition"], "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
            "{case}"
        );
        assert!(case.get("rows").is_none(), "{case}");
    }
    Ok(())
}

#[tokio::test]
async fn element_at_matches_spark_values_and_executed_types() -> TestResult {
    let records = references()?;
    let native_sql = [
        "SELECT id, a[1] AS first, a[-1] AS last, array_element(a, 3) AS missing FROM element_inputs ORDER BY id",
        "SELECT id, array_element(a, 0) AS zero FROM element_inputs ORDER BY id",
    ];
    let mut differences = Vec::new();
    for batch_size in [1, 32] {
        let config = SessionConfig::new()
            .with_batch_size(batch_size)
            .with_target_partitions(1);
        let native = SessionContext::new_with_config(config.clone());
        let session = SessionContext::new_with_state(
            configure_spark_sql(
                SessionStateBuilder::new()
                    .with_default_features()
                    .with_config(config),
            )
            .build(),
        );
        for context in [&native, &session] {
            spark_inputs::register_recorded_inputs_with_partition_count(
                context,
                &records[0],
                batch_size,
                1,
            )?;
        }
        let mut native_before = Vec::new();
        for sql in native_sql {
            let expected = capture_native_query_observation(&native, sql).await?;
            let before = capture_native_query_observation(&session, sql).await?;
            assert_eq!(before, expected, "native before Spark: {sql}");
            assert!(before["error"].is_null(), "{before}");
            native_before.push(before);
        }
        assert_eq!(
            native_before[0]["rows"],
            json!([
                ["1", "7", "9", null],
                ["2", "7", null, null],
                ["3", "7", "7", null],
                ["4", null, null, null],
                ["5", null, null, null],
                ["6", null, null, null]
            ])
        );
        for case in &records[1..] {
            let result = capture_executed_query_result(&session, case).await;
            println!(
                "ELEMENT_AT_OBSERVATION {}",
                json!({"id":case["id"], "ansi":case["ansi"], "batch_size":batch_size,
                    "actual":result.as_ref().map_err(ToString::to_string)})
            );
            let matches = match (case["status"].as_str(), &result) {
                (Some("ok"), Ok(actual)) => {
                    actual["rows"] == case["rows"]
                        && result_types(&actual["schema"])? == result_types(&case["schema"])?
                }
                (Some("error"), Err(error)) => {
                    let id = case["id"].as_str().ok_or("missing ID")?;
                    let message = if case["scope"] == "spark_rejected" {
                        "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE"
                    } else if id == "try_zero" {
                        "try_element_at: the index 0 is invalid"
                    } else if id.contains("zero") {
                        "element_at: the index 0 is invalid"
                    } else {
                        "out of bounds"
                    };
                    error.to_string().contains(message)
                }
                _ => false,
            };
            if !matches {
                differences.push(format!(
                    "{} ANSI={} batch={batch_size}: expected {case}, got {result:?}",
                    case["id"], case["ansi"]
                ));
            }
        }
        for (sql, before) in native_sql.iter().zip(native_before) {
            let after = capture_native_query_observation(&session, sql).await?;
            assert_eq!(after, before, "native after both Spark ANSI modes: {sql}");
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
    Ok(())
}

fn lookup_session() -> SessionContext {
    SessionContext::new_with_state(
        configure_spark_sql(
            SessionStateBuilder::new()
                .with_default_features()
                .with_config(SessionConfig::new().with_target_partitions(1)),
        )
        .build(),
    )
}

async fn lookup<T: ArrowPrimitiveType>(
    session: &SessionContext,
    options: &SparkSqlOptions,
    sql: &str,
) -> datafusion::error::Result<Vec<Option<T::Native>>> {
    let query = plan_query(session, sql, options).await?;
    let plan = query.create_physical_plan(session).await?;
    assert_eq!(plan.schema().field(0).data_type(), &T::DATA_TYPE);
    let mut values = Vec::new();
    for batch in collect(plan, session.task_ctx()).await? {
        values.extend(batch.column(0).as_primitive::<T>().iter());
    }
    Ok(values)
}

#[tokio::test]
async fn array_indexes_allow_only_spark_int_and_its_narrower_signed_types() -> TestResult {
    let session = lookup_session();
    for ansi_mode in [false, true] {
        let options = SparkSqlOptions {
            ansi_mode,
            ..Default::default()
        };
        for function in ["element_at", "try_element_at"] {
            for index in ["1", "CAST(1 AS TINYINT)", "CAST(1 AS SMALLINT)"] {
                let sql = format!("SELECT {function}(array(7), {index})");
                assert_eq!(
                    lookup::<Int32Type>(&session, &options, &sql).await?,
                    [Some(7)],
                    "{sql}"
                );
            }
            for index in ["1L", "NULL", "true", "'1'", "1.0", "CAST(1 AS FLOAT)"] {
                let sql = format!("SELECT {function}(array(7), {index})");
                let error = plan_query(&session, &sql, &options)
                    .await
                    .err()
                    .ok_or_else(|| format!("expected an invalid index for {sql}"))?;
                assert!(
                    error
                        .to_string()
                        .contains("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE"),
                    "{sql}, ANSI={ansi_mode}: {error}"
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_folded_null_index_skips_a_fallible_array_on_a_registered_table() -> TestResult {
    let session = lookup_session();
    let z = Arc::new(arrow::array::Int32Array::from(vec![0, 1])) as ArrayRef;
    session.register_batch("numbers", RecordBatch::try_from_iter([("z", z)])?)?;
    for ansi_mode in [true, false] {
        let options = SparkSqlOptions {
            ansi_mode,
            ..Default::default()
        };
        for function in ["element_at", "try_element_at"] {
            for index in ["CAST(NULL AS INT)", "CAST(NULL AS TINYINT)", "nullif(1, 1)"] {
                let sql = format!("SELECT {function}(array(1/z), {index}) FROM numbers");
                assert_eq!(
                    lookup::<Float64Type>(&session, &options, &sql).await?,
                    [None, None],
                    "{sql}, ANSI={ansi_mode}"
                );
            }
            let sql = format!(
                "SELECT {function}(array(CAST(raise_error('skipped') AS INT)), CAST(NULL AS INT)) FROM numbers"
            );
            assert_eq!(
                lookup::<Int32Type>(&session, &options, &sql).await?,
                [None, None]
            );
            if ansi_mode {
                // Local VALUES must still check the division before the index folds.
                let sql = format!(
                    "SELECT {function}(array(1/z), CAST(NULL AS INT)) FROM VALUES (0) t(z)"
                );
                let error = lookup::<Float64Type>(&session, &options, &sql)
                    .await
                    .err()
                    .ok_or("expected a division error for local VALUES")?;
                assert!(
                    error.to_string().to_lowercase().contains("divide by zero"),
                    "{error}"
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn lookup_uses_the_sliced_list_range_and_child_validity() -> TestResult {
    use arrow::array::{
        FixedSizeListArray, Int32Array, LargeListArray, LargeListViewArray, ListArray,
        ListViewArray,
    };

    let session = lookup_session();
    let values = [
        Some(vec![Some(99), Some(98)]),
        Some(vec![Some(1), Some(2)]),
        Some(vec![None, Some(4)]),
        None,
        Some(vec![Some(5), Some(6)]),
    ];
    let lists: [ArrayRef; 5] = [
        Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
            values.clone(),
        )),
        Arc::new(LargeListArray::from_iter_primitive::<Int32Type, _, _>(
            values.clone(),
        )),
        Arc::new(ListViewArray::from_iter_primitive::<Int32Type, _, _>(
            values.clone(),
        )),
        Arc::new(LargeListViewArray::from_iter_primitive::<Int32Type, _, _>(
            values.clone(),
        )),
        Arc::new(FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
            values, 2,
        )),
    ];
    for (i, items) in lists.into_iter().enumerate() {
        let table = format!("sliced_{i}");
        let index = Int32Array::from(vec![Some(-1), Some(1), Some(0), None]);
        let input = RecordBatch::try_from_iter([
            ("items", items.slice(1, 4)),
            ("idx", Arc::new(index) as ArrayRef),
        ])?;
        session.register_batch(table.as_str(), input)?;
        let sql = format!("SELECT element_at(items, idx) FROM {table}");
        let options = SparkSqlOptions {
            ansi_mode: true,
            ..Default::default()
        };
        let actual = lookup::<Int32Type>(&session, &options, &sql).await?;
        assert_eq!(actual, [Some(2), None, None, None], "{}", items.data_type());
    }
    Ok(())
}

#[tokio::test]
async fn positive_literal_bigint_lookup_matches_the_general_lookup() -> TestResult {
    use arrow::array::{GenericListArray, Int64Array};
    use datafusion::physical_plan::displayable;

    let session = lookup_session();
    let values = [
        None,
        Some(vec![]),
        Some(vec![None, Some(7)]),
        Some(vec![Some(i64::MIN), Some(i64::MAX), Some(0)]),
    ];
    let ids = Arc::new(Int64Array::from_iter_values(0..values.len() as i64));
    for (table, items) in [
        (
            "list_input",
            Arc::new(GenericListArray::<i32>::from_iter_primitive::<
                Int64Type,
                _,
                _,
            >(values.clone())) as ArrayRef,
        ),
        (
            "large_list_input",
            Arc::new(GenericListArray::<i64>::from_iter_primitive::<
                Int64Type,
                _,
                _,
            >(values.clone())) as ArrayRef,
        ),
    ] {
        let columns: [(&str, ArrayRef); 2] = [("id", ids.clone()), ("items", items)];
        session.register_batch(table, RecordBatch::try_from_iter(columns)?)?;
        for ansi_mode in [false, true] {
            let options = SparkSqlOptions {
                ansi_mode,
                ..Default::default()
            };
            for function in ["element_at", "try_element_at"] {
                let shape = format!("SELECT {function}(items, 1) FROM {table}");
                let plan = plan_query(&session, &shape, &options)
                    .await?
                    .create_physical_plan(&session)
                    .await?;
                assert!(
                    displayable(plan.as_ref())
                        .indent(false)
                        .to_string()
                        .contains("spark_bigint_array_at_literal_index")
                );
                for index in [1, 3, i32::MAX] {
                    for id in 0..=values.len() {
                        let direct = format!(
                            "SELECT {function}(items, {index}) FROM {table} WHERE id = {id}"
                        );
                        let general = format!(
                            "SELECT {function}(CASE WHEN id >= 0 THEN items ELSE NULL END, {index})
                             FROM {table} WHERE id = {id}"
                        );
                        let direct = lookup::<Int64Type>(&session, &options, &direct).await;
                        let general = lookup::<Int64Type>(&session, &options, &general).await;
                        if id == 1 && ansi_mode && function == "element_at" {
                            assert!(direct.is_err());
                        }
                        let root = |error: datafusion::error::DataFusionError| {
                            error.find_root().to_string()
                        };
                        assert_eq!(
                            direct.map_err(root),
                            general.map_err(root),
                            "{table}, {function}, ANSI = {ansi_mode}, row {id}, index {index}"
                        );
                    }
                }
            }
        }
    }
    Ok(())
}
