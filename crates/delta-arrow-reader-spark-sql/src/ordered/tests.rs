//! Inspect the physical expressions at the first host rule, before DataFusion
//! can merge projections or move expressions into other plan nodes.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::SparkOrderedExpr;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, ScalarValue, internal_err};
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::{
    LogicalPlan, ScalarUDF, col, lit,
    logical_plan::builder::{table_scan, table_scan_with_filters},
};
use datafusion::physical_expr::{
    LexOrdering, PhysicalExpr, PhysicalSortExpr, ScalarFunctionExpr,
    expressions::{CastExpr, Literal},
};
use datafusion::physical_optimizer::{
    PhysicalOptimizerRule, optimizer::PhysicalOptimizer, output_requirements::OutputRequirementExec,
};
use datafusion::physical_plan::{
    Distribution, ExecutionPlan, collect, empty::EmptyExec, projection::ProjectionExec,
    sorts::sort::SortExec,
};
use datafusion::prelude::SessionContext;
use sail_plan::function::SparkConcat;

use super::{BindOrderedCalls, plan_for_binding};
use crate::{SparkSqlOptions, configure_spark_sql, plan_query};

#[derive(Debug, Default)]
struct InspectJoinKeys {
    visits: AtomicUsize,
    replacements: AtomicUsize,
}

impl PhysicalOptimizerRule for InspectJoinKeys {
    fn name(&self) -> &str {
        "inspect_join_keys"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.visits.fetch_add(1, Ordering::Relaxed);
        plan.apply(|node| {
            if let Some(projection) = node.downcast_ref::<ProjectionExec>() {
                for item in projection.expr() {
                    item.expr.apply(|expr| {
                        if expr.downcast_ref::<SparkOrderedExpr>().is_some() {
                            self.replacements.fetch_add(1, Ordering::Relaxed);
                        }
                        Ok(TreeNodeRecursion::Continue)
                    })?;
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(plan)
    }
}

#[tokio::test]
async fn host_rules_see_replacements_only_for_computed_spark_keys() -> Result<()> {
    let inspector = Arc::new(InspectJoinKeys::default());
    let mut rules = PhysicalOptimizer::new().rules;
    rules.insert(0, inspector.clone());
    // Replace the entire rule list *after* Spark setup, as a host can do.
    let builder = configure_spark_sql(SessionStateBuilder::new().with_default_features());
    let ctx = SessionContext::new_with_state(builder.with_physical_optimizer_rules(rules).build());

    for (condition, expected) in [
        ("k = CONCAT(CAST(n AS STRING), ':')", 1),
        ("k = CONCAT(UPPER(CONCAT(CAST(n AS STRING), 'a')), ':')", 2),
        ("k = UPPER(CONCAT(CAST(n AS STRING), 'a', ':'))", 1),
        ("k = CONCAT(s, ':')", 0),
        ("k = CONCAT(n, ':')", 0),
        // A residual predicate belongs to the join filter, outside the projections.
        ("k < CONCAT(CAST(n AS STRING), ':')", 0),
    ] {
        let sql = format!(
            "SELECT pad FROM VALUES ('1:', 42), ('1A:', 43), ('0:', 44) AS l(k, pad)
             JOIN (VALUES (1, '1')) AS r(n, s) ON {condition}"
        );
        let query = plan_query(&ctx, &sql, &SparkSqlOptions::default()).await?;
        let plan = query.create_physical_plan(&ctx).await?;
        assert_eq!(inspector.visits.swap(0, Ordering::Relaxed), 1, "{sql}");
        assert_eq!(
            inspector.replacements.swap(0, Ordering::Relaxed),
            expected,
            "{sql}"
        );
        let batches = collect(plan, ctx.task_ctx()).await?;
        assert_eq!(
            batches.iter().map(|b| b.num_rows()).sum::<usize>(),
            1,
            "{sql}"
        );
    }

    let native = ctx
        .sql(
            "SELECT pad FROM (VALUES ('1:', 42)) AS l(k, pad)
         JOIN (VALUES (1)) AS r(n) ON k = concat(CAST(n AS VARCHAR), ':')",
        )
        .await?;
    let batches = native.collect().await?;
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    assert_eq!(inspector.visits.load(Ordering::Relaxed), 1);
    assert_eq!(inspector.replacements.load(Ordering::Relaxed), 0);
    Ok(())
}

fn first_ordered_call(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn PhysicalExpr>>> {
    let mut found = None;
    plan.apply(|node| {
        node.apply_expressions(&mut |root| {
            root.apply(|expr| {
                if expr.is::<SparkOrderedExpr>() {
                    found = Some(Arc::clone(expr));
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    Ok(found)
}

#[tokio::test]
async fn slice_coordinates_bind_concat_including_inside_a_lambda() -> Result<()> {
    let builder = configure_spark_sql(SessionStateBuilder::new().with_default_features());
    let ctx = SessionContext::new_with_state(builder.build());
    for expr in [
        "slice(array(1, 2), cast(concat('', cast(z as string)) as int), 1)",
        "transform(array(0, 1), x -> slice(array(1, 2),
             cast(concat('', cast(x + z as string)) as int), 1))",
    ] {
        let sql = format!("SELECT {expr} FROM VALUES (1), (2) AS t(z)");
        let query = plan_query(&ctx, &sql, &SparkSqlOptions::default()).await?;
        let plan = query.create_physical_plan(&ctx).await?;
        assert!(first_ordered_call(&plan)?.is_some(), "{sql}");
    }
    Ok(())
}

fn raw_concat(computed: bool) -> Result<Arc<dyn PhysicalExpr>> {
    let first: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Utf8(Some("a".into()))));
    let second: Arc<dyn PhysicalExpr> = if computed {
        Arc::new(CastExpr::new(
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
            DataType::Utf8,
            None,
        ))
    } else {
        first.clone()
    };
    Ok(Arc::new(ScalarFunctionExpr::try_new(
        Arc::new(ScalarUDF::from(
            SparkConcat::new().with_ordered_evaluation(),
        )),
        vec![first, second],
        &Schema::empty(),
        Default::default(),
    )?))
}

fn sort_key(computed: bool) -> Result<LexOrdering> {
    let key = PhysicalSortExpr::new_default(raw_concat(computed)?);
    let Some(ordering) = LexOrdering::new([key]) else {
        return internal_err!("expected a nonempty sort key");
    };
    Ok(ordering)
}

fn test_sort(input: Arc<dyn ExecutionPlan>, computed: bool) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(Arc::new(SortExec::new(sort_key(computed)?, input)))
}

fn assert_rejected(result: Result<Arc<dyn ExecutionPlan>>, context: &str) -> Result<()> {
    let Err(error) = result else {
        return internal_err!("expected an unbound CONCAT error in {context}");
    };
    let message = error.to_string();
    assert!(
        message.contains("unbound ordered Spark call") && message.contains(context),
        "{message}"
    );
    Ok(())
}

#[test]
fn rebuilding_an_annotated_projection_preserves_error_delivery() -> Result<()> {
    let input = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
    let projection = ProjectionExec::try_new([(raw_concat(true)?, "v".to_owned())], input)?
        .with_row_error_prefix(true);
    let bound = BindOrderedCalls.optimize(Arc::new(projection), &ConfigOptions::default())?;
    let Some(rebuilt) = bound.downcast_ref::<ProjectionExec>() else {
        return internal_err!("expected a rebuilt projection");
    };
    assert!(rebuilt.preserves_row_error_prefix());
    assert!(rebuilt.expr()[0].expr.is::<SparkOrderedExpr>());
    Ok(())
}

#[test]
fn sort_key_projection_skips_a_real_input_name_collision() -> Result<()> {
    let schema = Schema::new(vec![Field::new("__spark_input_1", DataType::Utf8, true)]);
    let input = col("t.__spark_input_1");
    let concat = ScalarUDF::from(SparkConcat::new().with_ordered_evaluation());
    let key = concat.call(vec![
        input.clone(),
        concat.call(vec![input.clone(), lit("!")]),
    ]);
    let plan = table_scan(Some("t"), &schema, None)?
        .sort([key.sort(true, true)])?
        .build()?;
    let Some(prepared) = plan_for_binding(&plan)? else {
        return internal_err!("expected a projected sort key");
    };
    let LogicalPlan::Projection(output) = prepared.as_ref() else {
        return internal_err!("expected original output columns");
    };
    assert_eq!(output.schema, *plan.schema());
    assert_eq!(output.expr, std::slice::from_ref(&input));
    let LogicalPlan::Sort(sort) = output.input.as_ref() else {
        return internal_err!("expected sort below output");
    };
    let LogicalPlan::Projection(projected) = sort.input.as_ref() else {
        return internal_err!("expected the key below the sort");
    };
    assert_eq!(projected.expr[0], input);
    assert_eq!(projected.schema.field(1).name(), "__spark_input_2");
    assert_eq!(sort.expr[0].expr.clone().unalias(), col("__spark_input_2"));
    Ok(())
}

#[test]
fn a_scan_cannot_consume_a_conditional_operand_before_binding() -> Result<()> {
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
    let concat = ScalarUDF::from(SparkConcat::new().with_ordered_evaluation());
    let scan = |arg| {
        let filter = concat.call(vec![col("s"), arg]).is_not_null();
        table_scan_with_filters(Some("t"), &schema, None, vec![filter])?.build()
    };
    plan_for_binding(&scan(lit("x"))?)?;
    let nested = concat.call(vec![col("s"), lit("x")]);
    let Err(error) = plan_for_binding(&scan(nested)?) else {
        return internal_err!("expected the scan to reject a computed argument");
    };
    let message = error.to_string();
    assert!(
        message.contains("unsupported ordered Spark call") && message.contains("TableScan"),
        "{message}"
    );
    Ok(())
}

#[test]
fn pushdown_keeps_independent_filters_in_their_original_positions() -> Result<()> {
    use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableSource};

    struct Source(TableProviderFilterPushDown);
    impl TableSource for Source {
        fn schema(&self) -> Arc<Schema> {
            Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]))
        }

        fn supports_filters_pushdown(
            &self,
            filters: &[&Expr],
        ) -> Result<Vec<TableProviderFilterPushDown>> {
            Ok(vec![self.0.clone(); filters.len()])
        }
    }

    let concat = ScalarUDF::from(SparkConcat::new().with_ordered_evaluation());
    let nested = concat.call(vec![col("t.s"), lit("!")]);
    let eager = concat.call(vec![nested.clone(), lit("x")]).eq(lit("a!x"));
    let prefixed = concat.call(vec![lit("x"), nested.clone()]).eq(lit("xa!"));
    let ordered = concat.call(vec![col("t.s"), nested.clone()]).eq(lit("aa!"));
    let nullable = concat
        .call(vec![lit("x"), col("t.s"), nested])
        .eq(lit("xaa!"));
    let nested_conditional = concat.call(vec![lit("x"), nullable.clone()]).is_not_null();
    let independent = col("t.s").is_not_null();
    use TableProviderFilterPushDown::{Exact, Inexact, Unsupported};
    for support in [Exact, Inexact] {
        let guarded = super::GuardedSource(Arc::new(Source(support.clone())));
        let mixed = independent.clone().or(ordered.clone());
        let eager_support = if support == Exact { Exact } else { Unsupported };
        assert_eq!(
            guarded.supports_filters_pushdown(&[&ordered, &independent, &mixed, &eager])?,
            [Unsupported, support, Unsupported, eager_support.clone()],
        );
        assert_eq!(
            guarded.supports_filters_pushdown(&[&prefixed, &nullable, &nested_conditional])?,
            [eager_support, Unsupported, Unsupported],
        );
    }
    Ok(())
}

#[test]
fn scan_arithmetic_must_handle_every_nullable_prefix() {
    use super::scan::needs_row_selection;

    let p = col("p");
    let q = col("q");
    let null = lit(ScalarValue::Int32(None));
    let add = p.clone() + lit(1);
    assert!(!needs_row_selection(&[lit("x"), p.clone(), add.clone()]));
    assert!(needs_row_selection(&[q.clone(), add.clone()]));
    assert!(needs_row_selection(&[q.clone(), p.clone(), add.clone()]));
    assert!(needs_row_selection(&[null, add.clone()]));
    assert!(needs_row_selection(&[p.clone(), p + (lit(1) / q)]));
    assert!(needs_row_selection(&[add.clone(), add]));
}

#[test]
fn unexpected_physical_site_fails_before_execution() -> Result<()> {
    let input = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
    let cfg = ConfigOptions::default();
    BindOrderedCalls.optimize(test_sort(input.clone(), false)?, &cfg)?;
    assert_rejected(
        BindOrderedCalls.optimize(test_sort(input, true)?, &cfg),
        "SortExec",
    )
}

#[test]
fn requirements_cannot_hide_computed_inputs() -> Result<()> {
    let input = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
    let distribution = Distribution::KeyPartitioned(vec![raw_concat(true)?]);
    let order = sort_key(true)?;
    for plan in [
        OutputRequirementExec::new(input.clone(), None, distribution, None),
        OutputRequirementExec::new(
            input.clone(),
            Some(order.into()),
            Distribution::UnspecifiedDistribution,
            None,
        ),
    ] {
        assert_rejected(
            BindOrderedCalls.optimize(Arc::new(plan), &ConfigOptions::default()),
            "OutputRequirement",
        )?;
    }
    Ok(())
}

#[derive(Debug)]
struct InsertLateCall;
impl PhysicalOptimizerRule for InsertLateCall {
    fn name(&self) -> &str {
        "insert_late_call"
    }
    fn schema_check(&self) -> bool {
        true
    }
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        test_sort(plan, true)
    }
}

#[tokio::test]
async fn host_reintroducing_a_raw_call_fails_at_final_check() -> Result<()> {
    let builder = configure_spark_sql(SessionStateBuilder::new().with_default_features());
    let ctx = SessionContext::new_with_state(
        builder
            .with_physical_optimizer_rule(Arc::new(InsertLateCall))
            .build(),
    );
    let q = plan_query(&ctx, "SELECT 1 AS n", &SparkSqlOptions::default()).await?;
    assert_rejected(
        q.create_physical_plan(&ctx).await,
        "after host optimization",
    )
}

#[test]
fn a_user_function_named_spark_concat_keeps_its_own_evaluation_rules() -> Result<()> {
    use datafusion::logical_expr::{Volatility, create_udf};

    let user_function = create_udf(
        "spark_concat",
        vec![DataType::Utf8],
        DataType::Utf8,
        Volatility::Immutable,
        Arc::new(|args| Ok(args[0].clone())),
    );
    let computed = datafusion::logical_expr::expr_fn::cast(lit(1), DataType::Utf8);
    assert!(!super::OrderedOperands::Any.found_in(&user_function.call(vec![computed]))?);
    let physical = ScalarFunctionExpr::try_new(
        Arc::new(user_function),
        vec![Arc::new(CastExpr::new(
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
            DataType::Utf8,
            None,
        ))],
        &Schema::empty(),
        Default::default(),
    )?;
    let input = Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
    let plan: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        [(Arc::new(physical) as Arc<dyn PhysicalExpr>, "v".to_owned())],
        input,
    )?);
    let bound = BindOrderedCalls.optimize(plan.clone(), &ConfigOptions::default())?;
    assert!(Arc::ptr_eq(&plan, &bound));
    super::validate_physical_plan(&bound)
}

#[tokio::test]
async fn ordered_concat_keeps_the_first_row_error_after_a_skipped_null() -> Result<()> {
    use datafusion::arrow::array::{Array, ArrayRef, StringArray};
    use datafusion::arrow::record_batch::RecordBatch;

    // The first cast fails at row 4. The next fails at selected row 1,
    // which is input row 2 because the NULL tag skips row 1.
    let batch = RecordBatch::try_from_iter([
        (
            "tag",
            Arc::new(StringArray::from(vec![
                Some("a"),
                None,
                Some("b"),
                Some("c"),
                Some("d"),
            ])) as ArrayRef,
        ),
        (
            "x",
            Arc::new(StringArray::from(vec!["1", "skip", "2", "3", "late"])) as ArrayRef,
        ),
        (
            "y",
            Arc::new(StringArray::from(vec!["7", "skip", "early", "4", "5"])) as ArrayRef,
        ),
    ])?;
    let builder = configure_spark_sql(SessionStateBuilder::new().with_default_features());
    let ctx = SessionContext::new_with_state(builder.build());
    ctx.register_batch("inputs", batch.clone())?;
    let sql = "SELECT concat(tag, CAST(CAST(x AS INT) AS STRING),
                                  CAST(CAST(y AS INT) AS STRING)) FROM inputs";
    let query = plan_query(
        &ctx,
        sql,
        &SparkSqlOptions {
            ansi_mode: true,
            ..Default::default()
        },
    )
    .await?;
    let plan = query.create_physical_plan(&ctx).await?;

    // Inspect the actual bound expression. Collecting the query would
    // discard the successful rows when the execution error surfaced.
    let Some(call) = first_ordered_call(&plan)? else {
        return internal_err!("expected the ordered CONCAT adapter");
    };
    let prefix = call.evaluate_rows_until_error(&batch)?;
    prefix.validate(batch.num_rows())?;
    let Some(failure) = prefix.failure else {
        return internal_err!("expected an ANSI cast failure");
    };
    assert_eq!(failure.row_index, 2);
    assert!(
        failure.error.to_string().contains("early"),
        "{}",
        failure.error
    );
    let values = prefix.values.into_array_of_size(2)?;
    assert_eq!(
        values.as_ref(),
        &StringArray::from(vec![Some("a17"), None]) as &dyn Array
    );
    Ok(())
}
