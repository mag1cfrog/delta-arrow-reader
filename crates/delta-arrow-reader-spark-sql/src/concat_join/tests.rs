//! Inspect the physical expressions at the first host rule, before DataFusion
//! can merge projections or move expressions into other plan nodes.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_optimizer::{PhysicalOptimizerRule, optimizer::PhysicalOptimizer};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;

use super::physical::ShortCircuitConcatExpr;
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
                        if expr.downcast_ref::<ShortCircuitConcatExpr>().is_some() {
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
        ("k = CONCAT(s, ':')", 0),
        ("k = CONCAT(n, ':')", 0),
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
