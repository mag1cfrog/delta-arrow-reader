//! Spark 4.2.0 regressions in both ANSI modes and local execution safeguards.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{Array, ArrayRef, AsArray, Int32Array, ListArray, StringArray};
use arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::MemTable;
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
use datafusion::physical_plan::{Partitioning, collect, repartition::RepartitionExec};
use datafusion::prelude::{CsvReadOptions, SessionContext};

mod concat;
use concat::{TestResult, builder, plan, rows, text};

// The zero divisor is on the row where the first operand is NULL. Keep both
// rows in one batch except when a test needs a real shuffle.
fn masks(split_partitions: bool) -> TestResult<SessionContext> {
    let ctx = SessionContext::new_with_state(builder(32).build());
    let input = RecordBatch::try_from_iter([
        (
            "s",
            Arc::new(StringArray::from(vec![None, Some("a")])) as ArrayRef,
        ),
        ("z", Arc::new(Int32Array::from(vec![0, 1])) as ArrayRef),
    ])?;
    if split_partitions {
        let parts = vec![vec![input.slice(0, 1)], vec![input.slice(1, 1)]];
        ctx.register_table("masks", Arc::new(MemTable::try_new(input.schema(), parts)?))?;
    } else {
        ctx.register_batch("masks", input)?;
    }
    Ok(ctx)
}

#[tokio::test]
async fn merging_a_cte_projection_keeps_the_new_operand_behind_null() -> TestResult {
    let ctx = masks(false)?;
    for ansi in [true, false] {
        for (sql, live) in [
            (
                "SELECT concat('x', x) FROM (SELECT upper(s) AS x FROM masks)",
                "xA",
            ),
            (
                "WITH t AS (SELECT upper(s) AS x FROM masks) SELECT concat('x', x) FROM t",
                "xA",
            ),
            (
                "WITH t AS (SELECT s, 1/z AS x FROM masks) SELECT concat(s, x) FROM t",
                "a1.0",
            ),
        ] {
            let physical = plan(&ctx, sql, ansi).await?;
            assert!(matches!(
                physical.schema().field(0).data_type(),
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
            ));
            assert_eq!(
                rows(&ctx, physical).await?,
                [[None], [text(live)]],
                "{sql}, ANSI={ansi}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn mixed_operands_stop_at_the_first_null() -> TestResult {
    let ctx = masks(false)?;
    for ansi in [false, true] {
        for (arguments, live) in [
            ("s, CAST(1 / z AS INT)", "a1"),
            ("s, 1 / z", "a1.0"),
            ("'x', s, CAST(1 / z AS INT)", "xa1"),
            ("s, (1 / z) > 0", "atrue"),
        ] {
            let sql = format!("SELECT concat({arguments}) FROM masks");
            let actual = rows(&ctx, plan(&ctx, &sql, ansi).await?).await?;
            assert_eq!(actual, [[None], [text(live)]], "{sql}, ANSI={ansi}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn sql_null_is_distinct_from_the_string_null() -> TestResult {
    let ctx = masks(false)?;
    let sql = "SELECT concat(if(z=0, NULL, 'NU'), 'LL') FROM masks";
    assert_eq!(
        rows(&ctx, plan(&ctx, sql, true).await?).await?,
        [[None], [text("NULL")]]
    );
    Ok(())
}

#[tokio::test]
async fn a_large_literal_only_needs_space_for_live_rows() -> TestResult {
    const ROWS: usize = 8192;
    let ctx = SessionContext::new_with_state(builder(ROWS).build());
    let mut values = vec![None; ROWS];
    values[ROWS - 1] = Some("s");
    ctx.register_batch(
        "sparse",
        RecordBatch::try_from_iter([("s", Arc::new(StringArray::from(values)) as ArrayRef)])?,
    )?;
    // Broadcasting the suffix over the full batch would need 2^31 bytes,
    // one more than the largest signed Utf8 offset.
    let suffix = "x".repeat(262_144);
    let sql = format!("SELECT concat(upper(s), '{suffix}') AS k FROM sparse");
    for ansi in [true, false] {
        let physical = plan(&ctx, &sql, ansi).await?;
        let schema = physical.schema();
        let batches = collect(physical, ctx.task_ctx()).await?;
        let output = arrow::compute::concat_batches(&schema, &batches)?;
        let keys = output.column(0).as_string::<i32>();
        assert_eq!(keys.len(), ROWS);
        assert_eq!(keys.null_count(), ROWS - 1);
        assert!(keys.is_valid(ROWS - 1));
        assert_eq!(keys.value(ROWS - 1), format!("S{suffix}"));
    }
    Ok(())
}

#[tokio::test]
async fn array_operands_stop_at_the_first_null_including_nested_arrays() -> TestResult {
    let ctx = masks(false)?;
    for ansi in [false, true] {
        // In legacy mode Spark's size(NULL) returns -1.
        let missing = if ansi { None } else { text("-1") };
        for (arguments, live) in [
            ("if(z=0, NULL, array(1)), array(CAST(1/z AS INT))", "2"),
            (
                "array(1), if(z=0, NULL, array(1)), array(CAST(1/z AS INT))",
                "3",
            ),
            (
                "if(z=0, NULL, array(array(1))), array(array(CAST(1/z AS INT)))",
                "2",
            ),
        ] {
            let sql = format!("SELECT z, size(concat({arguments})) FROM masks");
            let actual = rows(&ctx, plan(&ctx, &sql, ansi).await?).await?;
            assert_eq!(
                actual,
                [[text("0"), missing.clone()], [text("1"), text(live)]],
                "{sql}, ANSI={ansi}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_later_null_cannot_suppress_an_earlier_ansi_failure() -> TestResult {
    let ctx = masks(false)?;
    for sql in [
        "SELECT concat(CAST(1/z AS INT), s) FROM masks",
        "SELECT size(concat(array(CAST(1/z AS INT)), if(z=0, NULL, array(1)))) FROM masks",
    ] {
        let physical = plan(&ctx, sql, true).await?;
        let error = rows(&ctx, physical)
            .await
            .err()
            .ok_or("expected ANSI division failure")?;
        assert!(
            error.to_string().to_lowercase().contains("divide by zero"),
            "{sql}: {error}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn literal_null_keeps_earlier_runtime_errors() -> TestResult {
    let ctx = masks(false)?;
    for (expr, legacy) in [
        ("concat(1/z, CAST(NULL AS STRING))", None),
        ("concat(1/z, NULL)", None),
        ("concat(CAST(1/z AS STRING), CAST(NULL AS STRING))", None),
        (
            "size(concat(array(CAST(1/z AS INT)), CAST(NULL AS ARRAY<INT>)))",
            text("-1"),
        ),
        (
            "size(concat(array(array(CAST(1/z AS INT))), CAST(NULL AS ARRAY<ARRAY<INT>>)))",
            text("-1"),
        ),
    ] {
        let sql = format!("SELECT {expr} FROM masks");
        // The zero divisor comes from a row. Planning must succeed in both modes.
        let physical = plan(&ctx, &sql, true).await?;
        let error = rows(&ctx, physical)
            .await
            .err()
            .ok_or("expected ANSI division failure")?;
        assert!(
            error.to_string().to_lowercase().contains("divide by zero"),
            "{sql}: {error}"
        );
        let actual = rows(&ctx, plan(&ctx, &sql, false).await?).await?;
        assert_eq!(actual, [[legacy.clone()], [legacy]], "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn literal_null_skips_only_the_unreachable_division() -> TestResult {
    let ctx = masks(false)?;
    for ansi in [true, false] {
        let size_of_null = if ansi { None } else { text("-1") };
        for (expr, expected) in [
            ("concat(CAST(NULL AS STRING), 1/z)", None),
            ("concat(CAST(NULL AS STRING), CAST(1/z AS STRING))", None),
            ("concat(s, CAST(NULL AS STRING), 1/z)", None),
            ("concat(concat(s, CAST(NULL AS STRING)), 1/z)", None),
            // On the zero row s is already NULL, so 1/z must still be skipped.
            ("concat(s, 1/z, CAST(NULL AS STRING))", None),
            (
                "size(concat(CAST(NULL AS ARRAY<INT>), array(CAST(1/z AS INT))))",
                size_of_null.clone(),
            ),
            (
                "size(concat(array(z), CAST(NULL AS ARRAY<INT>), array(CAST(1/z AS INT))))",
                size_of_null,
            ),
        ] {
            let sql = format!("SELECT {expr} FROM masks");
            let actual = rows(&ctx, plan(&ctx, &sql, ansi).await?).await?;
            assert_eq!(
                actual,
                [[expected.clone()], [expected]],
                "{sql}, ANSI={ansi}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn built_in_array_operands_keep_errors_before_a_literal_null() -> TestResult {
    let ctx = SessionContext::new_with_state(builder(32).build());
    let values = ListArray::from_iter_primitive::<Int64Type, _, _>([Some(vec![Some(1)])]);
    ctx.register_batch(
        "arrays",
        RecordBatch::try_from_iter([
            ("a", Arc::new(values) as ArrayRef),
            (
                "aa",
                Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([Some(
                    vec![Some(1.0)],
                )])) as ArrayRef,
            ),
            ("z", Arc::new(Int32Array::from(vec![0])) as ArrayRef),
        ])?,
    )?;
    for (args, message) in [
        ("1/z, NULL, element_at(a, 1)", "divide by zero"),
        ("1/z, NULL, element_at(a, 0)", "divide by zero"),
        (
            "1/z, NULL, arrays_overlap(aa, array(1.0D))",
            "divide by zero",
        ),
        ("1/z, NULL, size(slice(a, 1, z))", "divide by zero"),
        ("element_at(a, 3), NULL", "out of bounds"),
    ] {
        let sql = format!("SELECT concat({args}) FROM arrays");
        let physical = plan(&ctx, &sql, true).await?;
        let err = rows(&ctx, physical)
            .await
            .err()
            .ok_or_else(|| format!("expected {message} for {sql}"))?;
        assert!(
            err.to_string().to_lowercase().contains(message),
            "{sql}: {err}"
        );
        assert_eq!(
            rows(&ctx, plan(&ctx, &sql, false).await?).await?,
            [[None]],
            "{sql}"
        );
    }
    for ansi in [true, false] {
        for args in ["NULL, element_at(a, 3)", "NULL, size(slice(a, 0, z))"] {
            let sql = format!("SELECT concat({args}) FROM arrays");
            assert_eq!(rows(&ctx, plan(&ctx, &sql, ansi).await?).await?, [[None]]);
        }
    }
    // Spark still folds an independent constant division after NULL.
    let sql = "SELECT concat(NULL, 1/0, element_at(a, 1)) FROM arrays";
    let error = plan(&ctx, sql, true)
        .await
        .err()
        .ok_or("expected a planning failure")?;
    assert!(
        error.to_string().to_lowercase().contains("divide by zero"),
        "{error}"
    );
    assert_eq!(rows(&ctx, plan(&ctx, sql, false).await?).await?, [[None]]);
    Ok(())
}

#[tokio::test]
async fn slice_checks_completed_rows_before_a_later_concat_failure() -> TestResult {
    let input = RecordBatch::try_from_iter([
        (
            "s",
            Arc::new(StringArray::from(vec!["0", "bad"])) as ArrayRef,
        ),
        ("z", Arc::new(Int32Array::from(vec![0, 1])) as ArrayRef),
    ])?;
    for batches in [
        vec![input.clone()],
        vec![input.slice(0, 1), input.slice(1, 1)],
    ] {
        let ctx = SessionContext::new_with_state(builder(32).build());
        ctx.register_table(
            "t",
            Arc::new(MemTable::try_new(input.schema(), vec![batches])?),
        )?;
        for expr in [
            "slice(concat(array(CAST(s AS INT)), array(2)), z, 1)",
            "slice(array(1), CAST(concat(CAST(s AS INT), '') AS INT), 1)",
            "slice(array(1), CAST(concat(CAST(CAST(s AS INT) AS STRING), '') AS INT), 1)",
        ] {
            let sql = format!("SELECT {expr} FROM t");
            let physical = plan(&ctx, &sql, true).await?;
            let error = rows(&ctx, physical)
                .await
                .err()
                .ok_or("expected an invalid SLICE start")?;
            assert!(
                error
                    .to_string()
                    .contains("[INVALID_PARAMETER_VALUE.START]"),
                "{sql}: {error}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn slice_selects_rows_before_concat_reports_its_first_failure() -> TestResult {
    let ctx = SessionContext::new_with_state(builder(32).build());
    ctx.register_batch(
        "t",
        RecordBatch::try_from_iter([
            (
                "s",
                Arc::new(StringArray::from(vec!["first_bad", "0", "last_bad"])) as ArrayRef,
            ),
            ("z", Arc::new(Int32Array::from(vec![-1, 0, 1])) as ArrayRef),
        ])?,
    )?;
    // The first array is NULL, so its start is skipped. The second start
    // is zero and must fail before the last row's invalid cast.
    for argument in ["CAST(s AS INT)", "CAST(CAST(s AS INT) AS STRING)"] {
        let sql = format!(
            "SELECT slice(if(z < 0, CAST(NULL AS ARRAY<INT>), array(1)),
                                        CAST(concat({argument}, '') AS INT), 1) FROM t"
        );
        for ansi in [true, false] {
            let physical = plan(&ctx, &sql, ansi).await?;
            let error = rows(&ctx, physical)
                .await
                .err()
                .ok_or("expected an invalid SLICE start")?;
            assert!(
                error
                    .to_string()
                    .contains("[INVALID_PARAMETER_VALUE.START]"),
                "{sql}: {error}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn concat_preserves_constant_lookup_errors_and_skips_user_errors() -> TestResult {
    let ctx = masks(false)?;
    for ansi in [false, true] {
        for (operand, expected) in [
            ("element_at(array(1L), 3)", ansi.then_some("out of bounds")),
            ("element_at(array(1), 0)", Some("index 0 is invalid")),
            ("try_element_at(array(1), 0)", Some("index 0 is invalid")),
            ("element_at(CAST(NULL AS ARRAY<INT>), 0)", None),
            ("element_at(array(1), CAST(NULL AS INT))", None),
            ("try_element_at(array(1), 3)", None),
            ("CAST(raise_error('oops') AS INT)", None),
            (
                "element_at(array(CAST(raise_error('oops') AS INT)), 1)",
                None,
            ),
            (
                "element_at(array(1), CAST(raise_error('oops') AS INT))",
                None,
            ),
            (
                "CAST(raise_error('oops') AS INT), 1/0",
                ansi.then_some("Divide by zero"),
            ),
        ] {
            let sql = format!("SELECT concat(NULL, {operand}) FROM masks");
            let result = async { rows(&ctx, plan(&ctx, &sql, ansi).await?).await }.await;
            if let Some(message) = expected {
                let error = result
                    .err()
                    .ok_or_else(|| format!("expected {message} for {sql}"))?;
                assert!(error.to_string().contains(message), "{sql}: {error}");
            } else {
                assert_eq!(result?, [[None], [None]], "{sql}, ANSI={ansi}");
            }
        }
        let invalid = "concat(NULL, element_at(array(1), 0))";
        for sql in [
            format!("SELECT {invalid} FROM masks LIMIT 0"),
            format!("SELECT {invalid} FROM (SELECT * FROM masks LIMIT 0)"),
        ] {
            assert!(
                rows(&ctx, plan(&ctx, &sql, ansi).await?).await?.is_empty(),
                "{sql}"
            );
        }
        let sql = "SELECT concat(NULL, element_at(array(1), NULL))";
        let err = plan(&ctx, sql, ansi)
            .await
            .err()
            .ok_or("expected an untyped index error")?;
        assert!(
            err.to_string()
                .contains("DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE"),
            "{err}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn local_array_concat_skips_lookups_after_a_null() -> TestResult {
    let ctx = SessionContext::new_with_state(builder(32).build());
    let null = "CAST(NULL AS ARRAY<INT>)";
    for ansi in [true, false] {
        for lookup in [
            "element_at(array(1), 0)",
            "try_element_at(array(1), 0)",
            "element_at(array(1), 2)",
        ] {
            // A column anywhere in the call keeps DataFusion from folding
            // it as a unit. Its skipped lookup must stay skipped there too.
            for args in [
                format!("{null}, array({lookup})"),
                format!("{null}, array({lookup}), array(z)"),
                format!("if(z = 0, NULL, array(z)), array({lookup})"),
            ] {
                let sql = format!("SELECT concat({args}) FROM VALUES (0) AS t(z)");
                let physical = plan(&ctx, &sql, ansi).await?;
                assert!(matches!(
                    physical.schema().field(0).data_type(),
                    DataType::List(field) if field.data_type() == &DataType::Int32
                ));
                assert_eq!(rows(&ctx, physical).await?, [[None]], "{sql}, ANSI={ansi}");
            }
        }
        let sql = format!(
            "SELECT concat({null}, array(element_at(array(1), 0))) FROM VALUES (1) t(z) LIMIT 0"
        );
        assert!(rows(&ctx, plan(&ctx, &sql, ansi).await?).await?.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn local_checks_still_report_reachable_indexes_before_pruning() -> TestResult {
    let ctx = SessionContext::new_with_state(builder(32).build());
    for ansi in [true, false] {
        for sql in [
            "SELECT concat(array(element_at(array(1), 0)), CAST(NULL AS ARRAY<INT>))
             FROM VALUES (1) t(z)",
            "SELECT concat(if(z=0, NULL, array(z)), array(element_at(array(1), 0)))
             FROM VALUES (0), (1) t(z)",
            "SELECT concat(NULL, element_at(array(1), 0)) FROM VALUES (1) t(z)",
            "SELECT count(*) FROM (SELECT element_at(array(1), 0) FROM VALUES (1) t(z))",
        ] {
            let error = plan(&ctx, sql, ansi)
                .await
                .err()
                .ok_or_else(|| format!("expected a local index error for {sql}"))?;
            assert!(
                error.to_string().contains("index 0 is invalid"),
                "{sql}: {error}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn empty_scalar_subqueries_skip_constant_lookups_before_folding() -> TestResult {
    let ctx = masks(false)?;
    for ansi in [true, false] {
        for sql in [
            "SELECT (SELECT concat(NULL, element_at(array(1), 0)) LIMIT 0)",
            "SELECT (SELECT concat(NULL, element_at(array(1), 0)) FROM (SELECT 1 LIMIT 0))",
            "SELECT (SELECT element_at(array(1), 0) FROM (SELECT 1 LIMIT 0))",
        ] {
            assert_eq!(
                rows(&ctx, plan(&ctx, sql, ansi).await?).await?,
                [[None]],
                "{sql}, ANSI={ansi}"
            );
        }
        // Spark checks the constant before simplifying a false predicate.
        let sql = "SELECT (SELECT concat(NULL, element_at(array(1), 0))
                   FROM (SELECT * FROM masks WHERE false))";
        let error = plan(&ctx, sql, ansi)
            .await
            .err()
            .ok_or("expected an index error")?;
        assert!(error.to_string().contains("index 0 is invalid"), "{error}");
    }
    Ok(())
}

#[tokio::test]
async fn count_over_a_registered_table_prunes_unused_lookups_before_folding() -> TestResult {
    let ctx = masks(false)?;
    for ansi in [true, false] {
        for lookup in [
            "element_at(array(1), 0)",
            "concat(NULL, element_at(array(1), 0))",
        ] {
            let count = format!("SELECT count(*) FROM (SELECT {lookup} AS unused FROM masks)");
            for sql in [format!("SELECT ({count})"), count] {
                assert_eq!(
                    rows(&ctx, plan(&ctx, &sql, ansi).await?).await?,
                    [[text("2")]],
                    "{sql}, ANSI={ansi}"
                );
            }
        }
        let sql = "SELECT count(*) FROM (SELECT element_at(array(1), 0) AS x FROM masks) WHERE x=1";
        let error = plan(&ctx, sql, ansi)
            .await
            .err()
            .ok_or("expected a live lookup error")?;
        assert!(error.to_string().contains("index 0 is invalid"), "{error}");
    }
    Ok(())
}

#[tokio::test]
async fn a_lookup_evaluates_each_operand_once_per_live_row() -> TestResult {
    let ctx = masks(false)?;
    // Observe the array and index separately. The outer CONCAT can skip both,
    // and a NULL array can skip just the index.
    let observe = |name: &str, ty: DataType| {
        let count = Arc::new(AtomicUsize::new(0));
        let rows_read = count.clone();
        ctx.register_udf(create_udf(
            name,
            vec![ty.clone()],
            ty,
            Volatility::Volatile,
            Arc::new(move |args| {
                let rows = match &args[0] {
                    ColumnarValue::Array(array) => array.len(),
                    ColumnarValue::Scalar(_) => 1,
                };
                rows_read.fetch_add(rows, Ordering::Relaxed);
                Ok(args[0].clone())
            }),
        ));
        count
    };
    let arrays = observe("observed_array", DataType::new_list(DataType::Int32, true));
    let indexes = observe("observed_index", DataType::Int32);
    for ansi in [true, false] {
        for name in ["element_at", "try_element_at"] {
            for (expression, counts, expected) in [
                (
                    format!("{name}(observed_array(array(z, z)), observed_index(z + 1))"),
                    (2, 2),
                    [[text("0")], [text("1")]],
                ),
                (
                    format!("concat(s, {name}(observed_array(array(z)), observed_index(z)))"),
                    (1, 1),
                    [[None], [text("a1")]],
                ),
                (
                    format!("{name}(observed_array(if(z = 0, NULL, array(z))), observed_index(z))"),
                    (2, 1),
                    [[None], [text("1")]],
                ),
            ] {
                let sql = format!("SELECT {expression} FROM masks");
                let actual = rows(&ctx, plan(&ctx, &sql, ansi).await?).await?;
                let reads = (
                    arrays.swap(0, Ordering::Relaxed),
                    indexes.swap(0, Ordering::Relaxed),
                );
                assert_eq!(reads, counts, "{sql}, ANSI={ansi}");
                assert_eq!(actual, expected, "{sql}, ANSI={ansi}");
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_lookup_keeps_fallible_inputs_behind_null() -> TestResult {
    let ctx = masks(false)?;
    for ansi in [true, false] {
        for name in ["element_at", "try_element_at"] {
            for args in ["array(CAST(1/z AS INT)), 1", "array(1), CAST(1/z AS INT)"] {
                let sql = format!("SELECT concat(s, {name}({args})) FROM masks");
                assert_eq!(
                    rows(&ctx, plan(&ctx, &sql, ansi).await?).await?,
                    [[None], [text("a1")]],
                    "{sql}, ANSI={ansi}"
                );
            }
            let sql = format!("SELECT {name}(array(10, 20), length(s)) FROM masks");
            assert_eq!(
                rows(&ctx, plan(&ctx, &sql, ansi).await?).await?,
                [[None], [text("10")]],
                "{sql}, ANSI={ansi}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn array_constructors_with_a_column_need_a_live_row_to_fail() -> TestResult {
    // Follow Spark's generated CONCAT evaluation. See 2076-concat-join.md
    // for Spark 4.2's fallback when generated Java fails to compile.
    let ctx = masks(false)?;
    for ansi in [false, true] {
        for index in [0, 3] {
            let lookup = format!("element_at(array(z), {index})");
            let sql = format!("SELECT concat(NULL, {lookup}) FROM masks");
            assert_eq!(
                rows(&ctx, plan(&ctx, &sql, ansi).await?).await?,
                [[None], [None]]
            );
            let empty = format!("SELECT concat({lookup}, NULL) FROM masks WHERE z < 0");
            assert!(
                rows(&ctx, plan(&ctx, &empty, ansi).await?)
                    .await?
                    .is_empty()
            );
            let sql = format!("SELECT concat(1/z, NULL, {lookup}) FROM masks");
            let physical = plan(&ctx, &sql, ansi).await?;
            let result = rows(&ctx, physical).await;
            if ansi {
                let error = result.err().ok_or("the first row should divide by zero")?;
                assert!(
                    error.to_string().to_lowercase().contains("divide by zero"),
                    "{sql}: {error}"
                );
            } else {
                assert_eq!(result?, [[None], [None]]);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn constant_arrays_fold_in_spark_order() -> TestResult {
    let ctx = masks(false)?;
    let bad = "array(CAST(1/0 AS INT))";
    let null = "CAST(NULL AS ARRAY<INT>)";
    let user_error = "array(CAST(raise_error('oops') AS INT))";
    // Spark 4.2 folds an all-constant array CONCAT as a unit. With a column
    // present it first folds independent constants, including those after NULL.
    for (args, fails) in [
        (format!("{bad}, {null}"), true),
        (format!("{null}, {bad}"), false),
        (format!("array(1), {null}, {bad}"), false),
        (format!("if(true, {null}, array(1)), {bad}, {null}"), false),
        (format!("if(false, {null}, array(1)), {bad}, {null}"), true),
        (format!("array(z), {null}, {bad}"), true),
        (format!("{null}, array(z), {bad}"), true),
        (format!("{null}, {bad}, array(z)"), true),
        (format!("{null}, {user_error}, array(1)"), false),
        (format!("{null}, {user_error}, {bad}"), true),
        (format!("{null}, {bad}, {user_error}"), true),
        (
            format!("{null}, array(element_at({user_error}, 1)), {bad}"),
            true,
        ),
    ] {
        let sql = format!("SELECT size(concat({args})) FROM masks");
        let result = plan(&ctx, &sql, true).await;
        if fails {
            let error = result
                .err()
                .ok_or_else(|| format!("expected a planning failure for {sql}"))?;
            assert!(
                error.to_string().to_lowercase().contains("divide by zero"),
                "{sql}: {error}"
            );
        } else {
            let physical = result.map_err(|error| format!("{sql}: {error}"))?;
            assert_eq!(rows(&ctx, physical).await?, [[None], [None]], "{sql}");
        }
        let legacy = rows(&ctx, plan(&ctx, &sql, false).await?).await?;
        assert_eq!(legacy, [[text("-1")], [text("-1")]], "{sql}");
    }
    for ansi in [true, false] {
        let sql = format!("SELECT concat({null}, {user_error}, array(element_at(array(1), 0)))");
        let error = plan(&ctx, &sql, ansi)
            .await
            .err()
            .ok_or("expected a constant lookup error")?;
        assert!(error.to_string().contains("index 0 is invalid"), "{error}");
    }
    Ok(())
}

#[tokio::test]
async fn join_keys_and_residual_predicates_bind_to_their_own_inputs() -> TestResult {
    let ctx = masks(false)?;
    for ansi in [false, true] {
        for condition in [
            "k = concat(s, CAST(1/z AS INT))",
            "k < concat(s, CAST((pad + 1)/z AS STRING))",
            "pad = z AND k < concat(s, CAST(1/z AS STRING))",
        ] {
            let sql =
                format!("SELECT z FROM VALUES ('a1',1) AS l(k,pad) JOIN masks ON {condition}");
            assert_eq!(
                rows(&ctx, plan(&ctx, &sql, ansi).await?).await?,
                [[text("1")]],
                "{condition}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_filter_evaluates_the_division_only_on_surviving_rows() -> TestResult {
    let ctx = masks(false)?;
    let sql = "SELECT z FROM masks WHERE concat(s, CAST(1/z AS STRING)) = 'a1.0'";
    for ansi in [false, true] {
        assert_eq!(
            rows(&ctx, plan(&ctx, sql, ansi).await?).await?,
            [[text("1")]]
        );
    }
    Ok(())
}

#[tokio::test]
async fn csv_scan_leaves_computed_predicates_to_the_ordered_filter() -> TestResult {
    let ctx = SessionContext::new_with_state(builder(32).build());
    let schema = Schema::new(vec![
        Field::new("z", DataType::Int32, true),
        Field::new("s", DataType::Utf8, true),
    ]);
    ctx.register_csv(
        "csvdata",
        concat!(env!("CARGO_MANIFEST_DIR"), "/tests/concat/masks.csv"),
        CsvReadOptions::new().schema(&schema).has_header(true),
    )
    .await?;
    for predicate in [
        "concat(z + 1, 'x') = '2x'",
        "concat(z + 1, 'x') = '2x' OR concat(z + 1, 'x') = '3x'",
        "concat(s, CAST(1/z AS STRING)) = 'a1.0' AND concat(s, CAST(1/z AS STRING)) IS NOT NULL",
        "z > 0 AND concat(CAST(z AS STRING), 'x') = '1x'",
        "concat(s, CAST(1/z AS STRING)) = 'a1.0'",
    ] {
        let sql = format!("SELECT z FROM csvdata WHERE {predicate}");
        for ansi in [true, false] {
            assert_eq!(
                rows(&ctx, plan(&ctx, &sql, ansi).await?).await?,
                [[text("1")]],
                "{sql}, ANSI={ansi}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn exact_partition_filters_prune_files_for_unconditional_computations() -> TestResult {
    let ctx = SessionContext::new_with_state(builder(32).build());
    let schema = Schema::new(vec![Field::new("z", DataType::Int32, true)]);
    ctx.register_csv(
        "part",
        concat!(env!("CARGO_MANIFEST_DIR"), "/tests/concat/partitioned/"),
        CsvReadOptions::new()
            .schema(&schema)
            .has_header(true)
            .table_partition_cols(vec![("p".into(), DataType::Int32)]),
    )
    .await?;
    for ansi in [true, false] {
        for predicate in [
            "concat(p + 1, 'x') = '2x'",
            "concat(p + 1, 'x') = '2x' LIMIT 1",
            "concat(p + 1, 'x') = '2x' AND z > 0",
            "concat(p + 1, 'x') = '2x' AND p = 1",
            "concat('x', p + 1) = 'x2'",
            "concat('x', p + 1) = 'x2' LIMIT 1",
            "concat('x', 'y', p + 1) = 'xy2'",
            "concat('x', p + 1, 'z') = 'x2z'",
            "concat('x', CAST(p AS STRING)) = 'x1'",
            "concat('x', p, p + 1) = 'x12'",
        ] {
            let sql = format!("SELECT z FROM part WHERE {predicate}");
            let physical = plan(&ctx, &sql, ansi).await?;
            let mut files = vec![];
            physical.apply(|node| {
                if let Some(source) = node.downcast_ref::<DataSourceExec>()
                    && let Some(scan) = source.data_source().downcast_ref::<FileScanConfig>()
                {
                    for group in &scan.file_groups {
                        files.extend(
                            group
                                .files()
                                .iter()
                                .map(|file| file.object_meta.location.to_string()),
                        );
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            assert!(
                matches!(files.as_slice(), [file] if file.ends_with("/p=1/rows.csv")),
                "{sql}, ANSI={ansi}, {files:?}"
            );
            assert_eq!(rows(&ctx, physical).await?, [[text("1")]], "{sql}");
        }
        // Local safeguard. Spark 4.2.0 raises DIVIDE_BY_ZERO on this CSV
        // predicate in ANSI mode. Our filter skips 1/p on the NULL row.
        let sql = "SELECT z FROM part WHERE concat(if(p = 0, NULL, 'a'), 1/p) = 'a1.0'";
        assert_eq!(
            rows(&ctx, plan(&ctx, sql, ansi).await?).await?,
            [[text("1")]]
        );
        // Optimization can remove the only CONCAT and still leave the scan.
        let sql = "SELECT z FROM part WHERE concat('a','b') = 'ab' AND p = 1";
        assert_eq!(
            rows(&ctx, plan(&ctx, sql, ansi).await?).await?,
            [[text("1")]]
        );
    }
    Ok(())
}

#[tokio::test]
async fn aggregate_filters_run_before_their_arguments() -> TestResult {
    let ctx = masks(false)?;
    for ansi in [false, true] {
        // Use distinct divisions so both the argument and the predicate reach
        // the aggregate. Logical CSE can hoist a shared division before either.
        let sql = "SELECT max(concat('k', CAST(1/z AS STRING))) FILTER (WHERE z > 0),
                   count(*) FILTER (WHERE concat(s, CAST(2/z AS STRING)) IS NOT NULL)
                   FROM masks";
        assert_eq!(
            rows(&ctx, plan(&ctx, sql, ansi).await?).await?,
            [[text("k1.0"), text("1")]]
        );
        let grouped = "SELECT concat(s, CAST(1/z AS INT)), count(*) FROM masks
                       GROUP BY concat(s, CAST(1/z AS INT))";
        assert_eq!(
            rows(&ctx, plan(&ctx, grouped, ansi).await?).await?,
            [[None, text("1")], [text("a1"), text("1")]]
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_shared_concat_keeps_its_row_mask_after_logical_optimization() -> TestResult {
    let ctx = masks(false)?;
    for ansi in [false, true] {
        let sql = "SELECT max(concat(s, CAST(1/z AS STRING))) AS hi,
                   min(concat(s, CAST(1/z AS STRING))) AS lo FROM masks";
        assert_eq!(
            rows(&ctx, plan(&ctx, sql, ansi).await?).await?,
            [[text("a1.0"), text("a1.0")]]
        );
    }
    Ok(())
}

#[tokio::test]
async fn grouping_sets_keep_the_null_key_separate_from_the_total() -> TestResult {
    let ctx = masks(false)?;
    let key = "concat(s, CAST(1/z AS STRING))";
    for ansi in [false, true] {
        for grouping in [
            format!("ROLLUP({key})"),
            format!("GROUPING SETS (({key}), ())"),
        ] {
            let sql = format!("SELECT {key} AS k, count(*) AS c FROM masks GROUP BY {grouping}");
            assert_eq!(
                rows(&ctx, plan(&ctx, &sql, ansi).await?).await?,
                [
                    [None, text("1")],
                    [None, text("2")],
                    [text("a1.0"), text("1")]
                ],
                "{grouping}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn windows_can_share_the_same_computed_partition_key() -> TestResult {
    let ctx = masks(false)?;
    let sql = "SELECT z, max(z) OVER (PARTITION BY concat(s, CAST(1/z AS STRING))) AS hi,
               min(z) OVER (PARTITION BY concat(s, CAST(1/z AS STRING))) AS lo FROM masks";
    for ansi in [false, true] {
        let physical = plan(&ctx, sql, ansi).await?;
        assert_eq!(physical.schema().fields().len(), 3);
        assert_eq!(
            rows(&ctx, physical).await?,
            [
                [text("0"), text("0"), text("0")],
                [text("1"), text("1"), text("1")]
            ]
        );
    }
    Ok(())
}

#[tokio::test]
async fn window_inputs_preserve_case_branches_and_user_column_names() -> TestResult {
    let ctx = masks(false)?;
    for ansi in [false, true] {
        let sql = "SELECT __spark_input_1,
                   row_number() OVER (PARTITION BY concat(s, CAST(1/z AS STRING)) ORDER BY z) AS rn
                   FROM (SELECT s, z, z AS __spark_input_1 FROM masks)";
        let physical = plan(&ctx, sql, ansi).await?;
        assert_eq!(physical.schema().fields().len(), 2);
        assert_eq!(physical.schema().field(0).name(), "__spark_input_1");
        assert_eq!(
            rows(&ctx, physical).await?,
            [[text("0"), text("1")], [text("1"), text("1")]]
        );

        let sql =
            "SELECT z, max(CASE WHEN z=0 THEN 'a' ELSE concat('foo', CAST(1/z AS STRING)) END)
                   OVER (ORDER BY z) FROM masks";
        assert_eq!(
            rows(&ctx, plan(&ctx, sql, ansi).await?).await?,
            [[text("0"), text("a")], [text("1"), text("foo1.0")]]
        );
        let sql = "SELECT z FROM masks ORDER BY concat(s, CAST(1/z AS STRING)) DESC LIMIT 1";
        assert_eq!(
            rows(&ctx, plan(&ctx, sql, ansi).await?).await?,
            [[text("1")]]
        );
    }
    Ok(())
}

#[tokio::test]
async fn distribute_by_evaluates_a_masked_key_during_a_real_shuffle() -> TestResult {
    let ctx = masks(true)?;
    for ansi in [false, true] {
        let sql = "SELECT z FROM masks DISTRIBUTE BY concat(s, CAST(1/z AS STRING))";
        let physical = plan(&ctx, sql, ansi).await?;
        let shuffled = physical.exists(|node| {
            Ok(node
                .downcast_ref::<RepartitionExec>()
                .is_some_and(|shuffle| matches!(shuffle.partitioning(), Partitioning::Hash(_, 2))))
        })?;
        assert!(shuffled, "the test must exercise the hash partitioning key");
        assert_eq!(rows(&ctx, physical).await?, [[text("0")], [text("1")]]);
    }
    Ok(())
}

#[tokio::test]
async fn a_late_null_prevents_materializing_discarded_string_views() -> TestResult {
    use datafusion::common::ScalarValue;

    const ROWS: usize = 8192;
    // The views share a single 256 KiB string. Expanding the entire input
    // would exceed the 32-bit UTF-8 offset by one byte.
    let text = "x".repeat(262_144);
    let views = ScalarValue::Utf8View(Some(text.clone())).to_array_of_size(ROWS)?;
    for survivors in [0, 1] {
        let ctx = SessionContext::new_with_state(builder(ROWS).build());
        let mut suffixes = vec![None; ROWS];
        if survivors == 1 {
            suffixes[ROWS - 1] = Some("s");
        }
        ctx.register_batch(
            "views",
            RecordBatch::try_from_iter([
                ("v", views.clone()),
                ("s", Arc::new(StringArray::from(suffixes)) as ArrayRef),
            ])?,
        )?;
        for ansi in [true, false] {
            let sql = "SELECT concat(v, upper(s)) FROM views";
            let physical = plan(&ctx, sql, ansi).await?;
            let schema = physical.schema();
            let batches = collect(physical, ctx.task_ctx()).await?;
            let output = arrow::compute::concat_batches(&schema, &batches)?;
            let keys = output.column(0).as_string_view();
            assert_eq!(keys.len(), ROWS);
            assert_eq!(keys.null_count(), ROWS - survivors);
            if survivors == 1 {
                assert!(keys.is_valid(ROWS - 1));
                assert_eq!(keys.value(ROWS - 1), format!("{text}S"));
            }
        }
    }
    Ok(())
}
