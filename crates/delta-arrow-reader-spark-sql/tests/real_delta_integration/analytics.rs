//! Spark answers use the same logical rows. The reader scans real Delta snapshots.
use super::*;
use datafusion::common::TableReference;

async fn analytics_session() -> TestResult<(
    SessionContext,
    [RealParquetDeltaTable; 2],
    Vec<Arc<RecordingLocalStore>>,
)> {
    let customers = RealParquetDeltaTable::new_with_partition_truth_table("release-customers")?;
    let active =
        RealParquetDeltaTable::new_with_two_files_and_deletion_vector("release-active", &[1])?;
    let ctx = context(QueryPath::Spark { ansi_mode: false });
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
                target_partitions: Some(1),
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
    let schema = physical.schema();
    let batches = collect(physical, ctx.task_ctx()).await?;
    for batch in &batches {
        validate_batch(schema.as_ref(), batch)
            .map_err(|error| error as Box<dyn std::error::Error>)?;
    }
    let result: Outcome<QueryResult> = Outcome::from_arrow(schema.as_ref(), &batches)?;
    let Outcome::Success { result } = result else {
        return Err("failed to convert the executed result".into());
    };
    Ok(serde_json::to_value(result)?)
}

async fn verify(raw: &str) -> TestResult {
    let suite: Value = serde_json::from_str(raw)?;
    assert_eq!(suite["spark"], "4.2.0");
    assert_eq!(suite["timezone"], "UTC");
    let (ctx, _tables, _stores) = analytics_session().await?;
    let mut seen = BTreeSet::new();
    let mut differences = Vec::new();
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
                    "case {id} ANSI={ansi} expected {expected}, got {actual:?}"
                ));
            }
        }
    }
    assert!(!seen.is_empty());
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
    let (ctx, _tables, _stores) = analytics_session().await?;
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
