//! Regression cases checked against Spark 4.2.0 with ANSI on and off.

use std::sync::Arc;

use arrow::array::{ArrayRef, Int32Array, StringArray};
use arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::TreeNode;
use datafusion::datasource::MemTable;
use datafusion::physical_plan::{Partitioning, repartition::RepartitionExec};
use datafusion::prelude::SessionContext;

mod concat;
use concat::{TestResult, builder, plan, rows};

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
            assert_eq!(actual, [["NULL"], [live]], "{sql}, ANSI={ansi}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn array_operands_stop_at_the_first_null_including_nested_arrays() -> TestResult {
    let ctx = masks(false)?;
    for ansi in [false, true] {
        // In legacy mode Spark's size(NULL) returns -1.
        let missing = if ansi { "NULL" } else { "-1" };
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
            assert_eq!(actual, [["0", missing], ["1", live]], "{sql}, ANSI={ansi}");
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
        ("concat(1/z, CAST(NULL AS STRING))", "NULL"),
        ("concat(1/z, NULL)", "NULL"),
        ("concat(CAST(1/z AS STRING), CAST(NULL AS STRING))", "NULL"),
        (
            "size(concat(array(CAST(1/z AS INT)), CAST(NULL AS ARRAY<INT>)))",
            "-1",
        ),
        (
            "size(concat(array(array(CAST(1/z AS INT))), CAST(NULL AS ARRAY<ARRAY<INT>>)))",
            "-1",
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
        assert_eq!(actual, [[legacy], [legacy]], "{sql}");
    }
    Ok(())
}

#[tokio::test]
async fn literal_null_skips_only_the_unreachable_division() -> TestResult {
    let ctx = masks(false)?;
    for ansi in [true, false] {
        let size_of_null = if ansi { "NULL" } else { "-1" };
        for (expr, expected) in [
            ("concat(CAST(NULL AS STRING), 1/z)", "NULL"),
            ("concat(CAST(NULL AS STRING), CAST(1/z AS STRING))", "NULL"),
            ("concat(s, CAST(NULL AS STRING), 1/z)", "NULL"),
            ("concat(concat(s, CAST(NULL AS STRING)), 1/z)", "NULL"),
            // On the zero row s is already NULL, so 1/z must still be skipped.
            ("concat(s, 1/z, CAST(NULL AS STRING))", "NULL"),
            (
                "size(concat(CAST(NULL AS ARRAY<INT>), array(CAST(1/z AS INT))))",
                size_of_null,
            ),
            (
                "size(concat(array(z), CAST(NULL AS ARRAY<INT>), array(CAST(1/z AS INT))))",
                size_of_null,
            ),
        ] {
            let sql = format!("SELECT {expr} FROM masks");
            let actual = rows(&ctx, plan(&ctx, &sql, ansi).await?).await?;
            assert_eq!(actual, [[expected], [expected]], "{sql}, ANSI={ansi}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn constant_arrays_fold_in_spark_order() -> TestResult {
    let ctx = masks(false)?;
    let bad = "array(CAST(1/0 AS INT))";
    let null = "CAST(NULL AS ARRAY<INT>)";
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
            assert_eq!(rows(&ctx, physical).await?, [["NULL"], ["NULL"]], "{sql}");
        }
        let legacy = rows(&ctx, plan(&ctx, &sql, false).await?).await?;
        assert_eq!(legacy, [["-1"], ["-1"]], "{sql}");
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
                [["1"]],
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
        assert_eq!(rows(&ctx, plan(&ctx, sql, ansi).await?).await?, [["1"]]);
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
            [["k1.0", "1"]]
        );
        let grouped = "SELECT concat(s, CAST(1/z AS INT)), count(*) FROM masks
                       GROUP BY concat(s, CAST(1/z AS INT))";
        assert_eq!(
            rows(&ctx, plan(&ctx, grouped, ansi).await?).await?,
            [["NULL", "1"], ["a1", "1"]]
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
            [["a1.0", "a1.0"]]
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
                [["NULL", "1"], ["NULL", "2"], ["a1.0", "1"]],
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
            [["0", "0", "0"], ["1", "1", "1"]]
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
        assert_eq!(rows(&ctx, physical).await?, [["0", "1"], ["1", "1"]]);

        let sql =
            "SELECT z, max(CASE WHEN z=0 THEN 'x' ELSE concat('foo', CAST(1/z AS STRING)) END)
                   OVER (ORDER BY z) FROM masks";
        assert_eq!(
            rows(&ctx, plan(&ctx, sql, ansi).await?).await?,
            [["0", "x"], ["1", "x"]]
        );
        let sql = "SELECT z FROM masks ORDER BY concat(s, CAST(1/z AS STRING)) DESC LIMIT 1";
        assert_eq!(rows(&ctx, plan(&ctx, sql, ansi).await?).await?, [["1"]]);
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
        assert_eq!(rows(&ctx, physical).await?, [["0"], ["1"]]);
    }
    Ok(())
}
