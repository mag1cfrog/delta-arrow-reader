//! Spark CONCAT must bind a computed equijoin key against its own input.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{ArrayRef, BinaryArray, Int32Array, StringArray};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use datafusion::datasource::MemTable;
use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
use datafusion::prelude::SessionContext;

mod concat;
use concat::{TestResult, builder, plan, rows, text};

const JOIN: &str = "SELECT * FROM VALUES ('1:', 0) AS l(k, pad)
    JOIN (VALUES (1)) AS r(n) ON l.k = CONCAT(CAST(r.n AS STRING), ':')";

#[tokio::test]
async fn computed_keys_use_the_input_schema_in_both_join_orders() -> TestResult {
    let ctx = SessionContext::new_with_state(builder(8192).build());
    for ansi in [false, true] {
        for sql in [
            JOIN,
            "SELECT k, pad, n FROM VALUES (1) AS r(n)
                JOIN (VALUES ('1:', 0)) AS l(k, pad) ON l.k = CONCAT(CAST(r.n AS STRING), ':')",
            "SELECT * FROM VALUES ('1:', 0) AS l(k, pad)
                JOIN (VALUES (1)) AS r(n) ON l.k = CONCAT(r.n, ':')",
        ] {
            let physical = plan(&ctx, sql, ansi).await?;
            let schema = physical.schema();
            assert_eq!(
                schema
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect::<Vec<_>>(),
                ["k", "pad", "n"]
            );
            assert!(matches!(
                schema.field(0).data_type(),
                DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8
            ));
            assert_eq!(schema.field(1).data_type(), &DataType::Int32);
            assert_eq!(schema.field(2).data_type(), &DataType::Int32);
            assert_eq!(
                rows(&ctx, physical).await?,
                [[text("1:"), text("0"), text("1")]]
            );
        }
        let narrow = "SELECT * FROM VALUES ('1:') AS l(k)
            JOIN (VALUES (1)) AS r(n) ON l.k = CONCAT(CAST(r.n AS STRING), ':')";
        assert_eq!(
            rows(&ctx, plan(&ctx, narrow, ansi).await?).await?,
            [[text("1:"), text("1")]]
        );
        let outer = "SELECT * FROM VALUES ('1:', 0), ('3:', 1), (NULL, 2) AS l(k, pad)
            LEFT JOIN (VALUES (1), (1), (NULL)) AS r(n) ON l.k = CONCAT(CAST(r.n AS STRING), ':')";
        assert_eq!(
            rows(&ctx, plan(&ctx, outer, ansi).await?).await?,
            [
                [None, text("2"), None],
                [text("1:"), text("0"), text("1")],
                [text("1:"), text("0"), text("1")],
                [text("3:"), text("1"), None]
            ]
        );
    }
    Ok(())
}

#[tokio::test]
async fn computed_join_keys_inside_scalar_subqueries() -> TestResult {
    let ctx = SessionContext::new_with_state(builder(8192).build());
    let inner = "SELECT pad FROM VALUES ('1:', 42) AS l(k, pad)
        JOIN (VALUES (1)) AS r(n) ON l.k = CONCAT(CAST(r.n AS STRING), ':')";
    for ansi in [false, true] {
        for sql in [
            format!("SELECT ({inner}) AS matched_pad"),
            format!("SELECT x FROM VALUES (42), (7) AS t(x) WHERE x = ({inner})"),
        ] {
            assert_eq!(
                rows(&ctx, plan(&ctx, &sql, ansi).await?).await?,
                [[text("42")]]
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn nested_concat_in_a_join_key_uses_the_same_input() -> TestResult {
    let ctx = SessionContext::new_with_state(builder(8192).build());
    // A rule that only inspects the root of each key misses the first call.
    for key in [
        "UPPER(CONCAT(CAST(r.n AS STRING), 'a', ':'))",
        "CONCAT(UPPER(CONCAT(CAST(r.n AS STRING), 'a')), ':')",
    ] {
        let sql = format!(
            "SELECT pad FROM VALUES ('1A:', 42) AS l(k, pad)
            JOIN (VALUES (1)) AS r(n) ON l.k = {key}"
        );
        for ansi in [false, true] {
            assert_eq!(
                rows(&ctx, plan(&ctx, &sql, ansi).await?).await?,
                [[text("42")]]
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn join_decodes_binary_concat_after_combining_the_bytes() -> TestResult {
    let ctx = SessionContext::new_with_state(builder(32).build());
    // C3 A9 encodes one UTF-8 character. Neither half is valid on its own.
    ctx.register_batch(
        "bin",
        RecordBatch::try_from_iter([
            (
                "x",
                Arc::new(BinaryArray::from(vec![&[0xc3][..], b"a"])) as ArrayRef,
            ),
            (
                "y",
                Arc::new(BinaryArray::from(vec![&[0xa9][..], b"b"])) as ArrayRef,
            ),
        ])?,
    )?;
    for suffix in ["1", "'1'"] {
        let sql = format!(
            "SELECT pad FROM VALUES ('é1', 42) AS l(k, pad)
             JOIN bin ON k = concat(concat(x, y), {suffix})"
        );
        for ansi in [false, true] {
            assert_eq!(
                rows(&ctx, plan(&ctx, &sql, ansi).await?).await?,
                [[text("42")]],
                "{sql}, ANSI={ansi}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn earlier_nulls_skip_only_later_failures() -> TestResult {
    for size in [1, 32] {
        let ctx = SessionContext::new_with_state(builder(size).build());
        ctx.register_batch(
            "masks",
            RecordBatch::try_from_iter([
                (
                    "s",
                    Arc::new(StringArray::from(vec![None, Some("a")])) as ArrayRef,
                ),
                ("z", Arc::new(Int32Array::from(vec![0, 1]))),
            ])?,
        )?;
        for ansi in [false, true] {
            for (args, fails) in [
                ("s, CAST(1 / z AS STRING)", false),
                ("CAST(1 / z AS STRING), s", ansi),
                ("s, UPPER(CONCAT(CAST(1 / z AS STRING), 'a'))", false),
                ("UPPER(CONCAT(s, CAST(1 / z AS STRING))), ':'", false),
            ] {
                let sql = format!(
                    "SELECT z FROM VALUES ('a1.0', 0), ('1.0a', 1), ('a1.0A', 2), ('A1.0:', 3) AS l(k, pad)
                    JOIN masks ON k = CONCAT({args})"
                );
                let physical = plan(&ctx, &sql, ansi).await?;
                let result = rows(&ctx, physical).await;
                if fails {
                    let error = result.err().ok_or("expected ANSI division failure")?;
                    assert!(
                        error.to_string().to_lowercase().contains("divide by zero"),
                        "{error}"
                    );
                } else {
                    assert_eq!(result?, [[text("1")]]);
                }
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn simple_and_annotated_string_columns_preserve_their_values() -> TestResult {
    let ctx = SessionContext::new_with_state(builder(32).build());
    // The one-argument identity can leave a metadata wrapper on the column.
    for operand in ["r.s", "CONCAT(r.s)"] {
        let sql = format!(
            "SELECT pad FROM VALUES ('1:', 42) AS l(k, pad)
            JOIN (VALUES ('1'), (NULL)) AS r(s) ON k = CONCAT({operand}, ':')"
        );
        for ansi in [false, true] {
            assert_eq!(
                rows(&ctx, plan(&ctx, &sql, ansi).await?).await?,
                [[text("42")]]
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn binary_concat_evaluates_volatile_arguments_once_per_surviving_row() -> TestResult {
    let ctx = SessionContext::new_with_state(builder(32).build());
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    ctx.register_udf(create_udf(
        "observed",
        vec![DataType::Binary],
        DataType::Binary,
        Volatility::Volatile,
        Arc::new(move |args| {
            let ColumnarValue::Array(values) = &args[0] else {
                return datafusion::common::internal_err!("expected binary column");
            };
            assert!(!values.is_empty(), "a fully masked batch must skip the UDF");
            count.fetch_add(values.len(), Ordering::SeqCst);
            Ok(args[0].clone())
        }),
    ));
    ctx.register_batch(
        "keys",
        RecordBatch::try_from_iter([
            (
                "k",
                Arc::new(BinaryArray::from(vec![&[255, 0, 12][..], &[65, 255][..]])) as ArrayRef,
            ),
            ("pad", Arc::new(Int32Array::from(vec![0, 1]))),
        ])?,
    )?;
    let parts = RecordBatch::try_from_iter([
        (
            "p",
            Arc::new(BinaryArray::from(vec![
                Some(&[255, 0][..]),
                None,
                Some(&[65][..]),
            ])) as ArrayRef,
        ),
        (
            "s",
            Arc::new(BinaryArray::from(vec![&[12][..], &[2][..], &[255][..]])),
        ),
    ])?;
    // Memory tables keep the supplied batch boundaries. Exercise a partially
    // masked batch followed by a live batch, and an entirely masked input.
    let batches = vec![parts.slice(0, 2), parts.slice(2, 1)];
    ctx.register_table(
        "parts",
        Arc::new(MemTable::try_new(parts.schema(), vec![batches])?),
    )?;
    ctx.register_batch("masked_parts", parts.slice(1, 1))?;
    for ansi in [false, true] {
        calls.store(0, Ordering::SeqCst);
        let sql = "SELECT pad FROM keys JOIN parts ON k = CONCAT(p, observed(s))";
        assert_eq!(
            rows(&ctx, plan(&ctx, sql, ansi).await?).await?,
            [[text("0")], [text("1")]]
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        calls.store(0, Ordering::SeqCst);
        let masked = "SELECT pad FROM keys JOIN masked_parts ON k = CONCAT(p, observed(s))";
        assert!(
            rows(&ctx, plan(&ctx, masked, ansi).await?)
                .await?
                .is_empty()
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
    Ok(())
}
