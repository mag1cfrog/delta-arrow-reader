//! Spark answers use the same logical rows. The reader scans real Delta snapshots.
use super::*;
use datafusion::common::TableReference;

async fn analytics_session(
    partitions: usize,
) -> TestResult<(
    SessionContext,
    [RealParquetDeltaTable; 2],
    Vec<Arc<RecordingLocalStore>>,
)> {
    let customers = RealParquetDeltaTable::new_with_partition_truth_table("release-customers")?;
    let active =
        RealParquetDeltaTable::new_with_two_files_and_deletion_vector("release-active", &[1])?;
    let ctx = context_with_partitions(QueryPath::Spark { ansi_mode: false }, partitions);
    let mut stores = Vec::new();
    for (name, fixture) in [
        ("customers", &customers),
        ("active", &active),
        ("testRegression", &customers),
    ] {
        let (uri, store) = RecordingLocalStore::register(fixture.path())?;
        stores.push(store);
        let table = DeltaTableBuilder::new(uri)
            .with_warmup(WarmupMode::QueryPlanning)
            .load_table()
            .await?;
        register_table(
            &ctx,
            name,
            table,
            ScanOptions {
                target_partitions: Some(partitions),
                ..Default::default()
            },
        )?;
    }
    ctx.register_table(
        TableReference::bare("EMP"),
        ctx.table_provider("customers").await?,
    )?;
    Ok((ctx, [customers, active], stores))
}

async fn run(ctx: &SessionContext, sql: &str, ansi_mode: bool) -> TestResult<Value> {
    let query = plan_query(
        ctx,
        sql,
        &SparkSqlOptions {
            ansi_mode,
            session_timezone: "UTC".into(),
            ..Default::default()
        },
    )
    .await?;
    let physical = query.create_physical_plan(ctx).await?;
    executed_rows(ctx, physical).await
}

async fn executed_rows(
    ctx: &SessionContext,
    physical: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
) -> TestResult<Value> {
    let schema = physical.schema();
    let batches = collect(physical, ctx.task_ctx()).await?;
    for batch in &batches {
        validate_batch(schema.as_ref(), batch)
            .map_err(|error| error as Box<dyn std::error::Error>)?;
    }
    // Preserve months, days and sub-day time independently. Converting a
    // calendar interval to a duration would lose the executed type.
    if let [field] = schema.fields().as_ref()
        && field.data_type() == &DataType::Interval(arrow::datatypes::IntervalUnit::MonthDayNano)
    {
        use arrow::array::{AsArray, types::IntervalMonthDayNanoType};
        let mut rows = vec![];
        for batch in &batches {
            for value in batch.column(0).as_primitive::<IntervalMonthDayNanoType>() {
                rows.push(json!([value.map(|v| (v.months, v.days, v.nanoseconds))]));
            }
        }
        return Ok(json!({"schema": [{"name": field.name(), "type":"interval"}], "rows": rows}));
    }
    let result: Outcome<QueryResult> =
        spark_sql_conformance::arrow_result!(arrow::ipc, schema, &batches)?.into_outcome()?;
    let Outcome::Success { result } = result else {
        return Err("failed to convert the executed result".into());
    };
    Ok(serde_json::to_value(result)?)
}

async fn verify(raw: &str) -> TestResult {
    verify_partitions(raw, &[1]).await
}

async fn verify_partitions(raw: &str, partitions: &[usize]) -> TestResult {
    let suite: Value = serde_json::from_str(raw)?;
    assert_eq!(suite["spark"], "4.2.0");
    assert_eq!(suite["timezone"], "UTC");
    assert!(!partitions.is_empty());
    let mut differences = Vec::new();
    for &count in partitions {
        let (ctx, _tables, _stores) = analytics_session(count).await?;
        let mut seen = BTreeSet::new();
        for case in suite["cases"].as_array().ok_or("no cases")? {
            let id = case["id"].as_str().ok_or("missing case ID")?;
            assert!(seen.insert(id));
            for ansi in [false, true] {
                let expected = if ansi {
                    case.get("ansi_on").unwrap_or(&case["expected"])
                } else {
                    &case["expected"]
                };
                let actual = run(&ctx, case["sql"].as_str().ok_or("missing SQL")?, ansi).await;
                let matches = match (&actual, expected.get("condition").and_then(Value::as_str)) {
                    (Ok(value), None) => value == expected,
                    (Err(error), Some(c)) => error.to_string().contains(&format!("[{c}]")),
                    _ => false,
                };
                if !matches {
                    differences.push(format!(
                    "partitions={count} case {id} ANSI={ansi} expected {expected}, got {actual:?}"
                ));
                }
            }
        }
        assert!(!seen.is_empty());
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
    Ok(())
}

#[tokio::test]
async fn registered_names() -> TestResult {
    verify(include_str!(
        "../fixtures/real-delta-integration/release/1904.sql.json"
    ))
    .await
}

#[tokio::test]
async fn exact_match_wins_and_ambiguous_spelling_fails() -> TestResult {
    let (ctx, _tables, _stores) = analytics_session(1).await?;
    ctx.register_table(
        TableReference::bare("emp"),
        ctx.table_provider("active").await?,
    )?;
    for ansi in [false, true] {
        assert_eq!(
            run(&ctx, "SELECT id FROM EMP ORDER BY id", ansi).await?,
            run(&ctx, "SELECT id FROM customers ORDER BY id", ansi).await?
        );
        assert_eq!(
            run(&ctx, "SELECT id FROM emp ORDER BY id", ansi).await?,
            run(&ctx, "SELECT id FROM active ORDER BY id", ansi).await?
        );
        let err = run(&ctx, "SELECT id FROM Emp", ansi)
            .await
            .expect_err("ambiguous table");
        assert!(err.to_string().contains("AMBIGUOUS_REFERENCE"));
    }
    Ok(())
}

#[tokio::test]
async fn regression_variance() -> TestResult {
    verify(include_str!(
        "../fixtures/real-delta-integration/release/1898.sql.json"
    ))
    .await
}

#[tokio::test]
async fn regexp_count_nulls() -> TestResult {
    verify(include_str!(
        "../fixtures/real-delta-integration/release/regexp.sql.json"
    ))
    .await
}

#[tokio::test]
async fn variant_outer_rows() -> TestResult {
    verify(include_str!(
        "../fixtures/real-delta-integration/release/variant.sql.json"
    ))
    .await
}

#[tokio::test]
async fn group_by_all() -> TestResult {
    verify(include_str!(
        "../fixtures/real-delta-integration/release/1901.sql.json"
    ))
    .await
}

#[tokio::test]
async fn qualify_windows() -> TestResult {
    verify(include_str!(
        "../fixtures/real-delta-integration/release/1900.sql.json"
    ))
    .await
}

#[tokio::test]
async fn correlated_join_predicates() -> TestResult {
    verify(include_str!(
        "../fixtures/real-delta-integration/release/1903.sql.json"
    ))
    .await
}

#[tokio::test]
async fn single_grouping_expressions() -> TestResult {
    verify(include_str!(
        "../fixtures/real-delta-integration/release/1902.sql.json"
    ))
    .await
}

#[tokio::test]
async fn try_calendar_interval() -> TestResult {
    verify(include_str!(
        "../fixtures/real-delta-integration/release/1899.sql.json"
    ))
    .await
}

#[tokio::test]
async fn ordinary_calendar_cast_literal() -> TestResult {
    verify_partitions(
        include_str!("../fixtures/real-delta-integration/release/1899-cast.sql.json"),
        &[1, 2, 4],
    )
    .await
}

#[tokio::test]
async fn bitwise_window_null_types() -> TestResult {
    verify(include_str!(
        "../fixtures/real-delta-integration/release/bitnull.sql.json"
    ))
    .await
}

#[tokio::test]
async fn group_by_all_having_names() -> TestResult {
    verify_partitions(
        include_str!("../fixtures/real-delta-integration/release/1915.sql.json"),
        &[1, 2, 4],
    )
    .await
}

#[tokio::test]
async fn grouped_sort_ties() -> TestResult {
    verify_partitions(
        include_str!("../fixtures/real-delta-integration/release/1916.sql.json"),
        &[1, 2, 4],
    )
    .await
}

#[tokio::test]
async fn native_grouped_sort_control() -> TestResult {
    let cases: Value = serde_json::from_str(include_str!(
        "../fixtures/real-delta-integration/release/1916.sql.json"
    ))?;
    let case = cases["cases"]
        .as_array()
        .ok_or("missing cases")?
        .iter()
        .find(|case| case["id"] == "order_delta_explicit")
        .ok_or("missing Delta control")?;
    // Pin native SQL literal widths to the types Spark infers for the same rows.
    let sql = "SELECT i, count(i) AS ci, f FROM (
        SELECT CAST(CASE id WHEN 3 THEN 1337 ELSE 42 END AS INT) AS i,
               CAST(CASE id WHEN 1 THEN '9.75' WHEN 3 THEN '1.2345' ELSE '13.37' END AS DECIMAL(6,4)) AS f
        FROM active
    ) t GROUP BY i, f ORDER BY i, ci, f";
    for n in [1, 2, 4] {
        let (spark, _tables, _stores) = analytics_session(n).await?;
        let native = context_with_partitions(QueryPath::Native, n);
        native.register_table("active", spark.table_provider("active").await?)?;
        let plan = native.sql(sql).await?.create_physical_plan().await?;
        assert_eq!(
            executed_rows(&native, plan).await?,
            case["expected"],
            "partitions={n}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn sample_aliases() -> TestResult {
    verify_partitions(
        include_str!("../fixtures/real-delta-integration/release/1914.sql.json"),
        &[1, 2, 4],
    )
    .await
}

#[tokio::test]
async fn partition_grouping() -> TestResult {
    verify_partitions(
        include_str!("../fixtures/real-delta-integration/release/partition-grouping.sql.json"),
        &[1, 2, 4],
    )
    .await
}

#[tokio::test]
async fn ordinary_calendar_cast_values() -> TestResult {
    verify_partitions(
        include_str!("../fixtures/real-delta-integration/release/calendar-cast.sql.json"),
        &[1, 2, 4],
    )
    .await
}

#[tokio::test]
async fn null_string_results() -> TestResult {
    verify_partitions(
        include_str!("../fixtures/real-delta-integration/release/null-string-results.sql.json"),
        &[1, 2, 4],
    )
    .await
}

#[tokio::test]
async fn conv_positive() -> TestResult {
    verify_partitions(
        include_str!("../fixtures/real-delta-integration/release/conv-positive.sql.json"),
        &[1, 2, 4],
    )
    .await
}

#[tokio::test]
async fn url_query_argument() -> TestResult {
    verify_partitions(
        include_str!("../fixtures/real-delta-integration/release/url-query-argument.sql.json"),
        &[1, 2, 4],
    )
    .await
}

#[tokio::test]
async fn variant_numeric_merge() -> TestResult {
    verify_partitions(
        include_str!("../fixtures/real-delta-integration/release/variant-numeric-merge.sql.json"),
        &[1, 2, 4],
    )
    .await
}

#[tokio::test]
async fn null_arithmetic() -> TestResult {
    verify_partitions(
        include_str!("../fixtures/real-delta-integration/release/null-arithmetic.sql.json"),
        &[1, 2, 4],
    )
    .await
}

#[tokio::test]
async fn null_number_format() -> TestResult {
    verify_partitions(
        include_str!("../fixtures/real-delta-integration/release/null-number-format.sql.json"),
        &[1, 2, 4],
    )
    .await
}
