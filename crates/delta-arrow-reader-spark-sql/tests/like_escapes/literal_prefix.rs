//! Literal prefix LIKE agrees with the former case-sensitive matcher.

use arrow::compute::{cast, concat_batches};

use super::{
    Arc, ArrayRef, DataFusionResult, DataType, RecordBatch, SparkSqlOptions, StringArray, collect,
    plan_query, session,
};

#[tokio::test]
async fn literal_prefix_like_matches_the_default_escape_path() -> DataFusionResult<()> {
    let session = session(32);
    let values = StringArray::from(vec![
        Some("item"),
        Some("ITEM"),
        Some("item\n"),
        Some("itemé"),
        Some("éitem"),
        Some("item%tail"),
        Some("0123456789abcdefghijklmnopqrstuvw"),
        Some(""),
        None,
    ]);
    let inputs = [
        ("prefix_slices", Arc::new(values.slice(1, 8)) as ArrayRef),
        ("prefix_empty", Arc::new(values.slice(0, 0)) as ArrayRef),
        ("prefix_views", cast(&values, &DataType::Utf8View)?),
        ("prefix_strings", Arc::new(values) as ArrayRef),
    ];
    for (name, values) in &inputs {
        session.register_batch(
            *name,
            RecordBatch::try_from_iter([("s", Arc::clone(values))])?,
        )?;
    }
    let patterns = [
        ("'item%'", true),
        ("'ITEM%'", true),
        ("'i%'", true),
        ("'0123456789abcdefghijklmnopqrstuv%'", true),
        ("'0123456789abcdefghijklmnopqrstuvw%'", false),
        ("'%item%'", false),
        ("'i_em%'", false),
        (r"r'item\%%'", false),
        ("'é%'", false),
        ("'%'", false),
        ("''", false),
        ("CAST(NULL AS STRING)", false),
    ];
    for ansi_mode in [false, true] {
        let options = SparkSqlOptions {
            ansi_mode,
            ..Default::default()
        };
        for (name, _) in &inputs {
            for (pattern, prefix) in patterns {
                let mut results = Vec::new();
                let explicit_escape = if prefix { ", '!'" } else { r", r'\'" };
                for escape in ["", explicit_escape] {
                    let sql = format!("SELECT like(s, {pattern}{escape}) AS matched FROM {name}");
                    let query = plan_query(&session, &sql, &options).await?;
                    let plan = query.create_physical_plan(&session).await?;
                    let schema = plan.schema();
                    assert_eq!(schema.field(0).data_type(), &DataType::Boolean);
                    let batches = collect(plan, session.task_ctx()).await?;
                    results.push(concat_batches(&schema, &batches)?);
                }
                assert_eq!(results[0], results[1], "{name} {pattern}; ANSI={ansi_mode}");
            }
        }
        let sql = r"SELECT like(s, r'item\q%') AS matched FROM prefix_strings";
        let query = plan_query(&session, sql, &options).await?;
        let error = query.create_physical_plan(&session).await;
        assert!(
            matches!(error, Err(error) if error.to_string().contains("INVALID_FORMAT.ESC_IN_THE_MIDDLE"))
        );
        for escape in ["", ", '!'"] {
            let sql = format!(
                "SELECT assert_true(like(s, 'item%'{escape})) FROM (VALUES ('other')) t(s) LIMIT 0"
            );
            let query = plan_query(&session, &sql, &options).await?;
            let error = query.create_physical_plan(&session).await;
            assert!(
                matches!(error, Err(error) if error.to_string().contains("USER_RAISED_EXCEPTION"))
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn plain_prefix_like_uses_original_rows_and_preserves_masked_patterns() -> DataFusionResult<()>
{
    use datafusion::physical_expr::ScalarFunctionExpr;
    use datafusion::physical_plan::{ExecutionPlan, projection::ProjectionExec};

    fn accepts_null_source(plan: &dyn ExecutionPlan) -> Option<bool> {
        if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
            for expression in projection.expr() {
                if let Some(like) = expression.expr.downcast_ref::<ScalarFunctionExpr>()
                    && like.name() == "spark_like"
                {
                    assert!(like.fun().inner().short_circuits_on_null_first_arg());
                    return Some(
                        like.fun()
                            .kernel_accepts_null_first_arg(&[DataType::Utf8, DataType::Utf8]),
                    );
                }
            }
        }
        plan.children()
            .into_iter()
            .find_map(|child| accepts_null_source(child.as_ref()))
    }

    let session = session(32);
    let source = Arc::new(StringArray::from(vec![
        Some("item"),
        Some("itemé"),
        None,
        Some("Item"),
        Some("it"),
        Some("item🙂"),
    ]));
    let patterns = Arc::new(StringArray::from(vec![
        "item%", "item%", r"a\q", "item%", "item%", "item%",
    ]));
    session.register_batch(
        "prefix_rows",
        RecordBatch::try_from_iter([("s", source as ArrayRef), ("p", patterns as ArrayRef)])?,
    )?;

    for ansi_mode in [false, true] {
        let options = SparkSqlOptions {
            ansi_mode,
            ..Default::default()
        };
        let mut results = Vec::new();
        for (pattern, whole_batch) in [("'item%'", true), ("p", false)] {
            let sql = format!("SELECT like(s, {pattern}) AS matched FROM prefix_rows");
            let plan = plan_query(&session, &sql, &options)
                .await?
                .create_physical_plan(&session)
                .await?;
            assert_eq!(
                accepts_null_source(plan.as_ref()),
                Some(whole_batch),
                "ANSI={ansi_mode}, {sql}"
            );
            let schema = plan.schema();
            let rows = collect(plan, session.task_ctx()).await?;
            results.push(concat_batches(&schema, &rows)?);
        }
        assert_eq!(results[0], results[1], "ANSI={ansi_mode}");
    }

    Ok(())
}
