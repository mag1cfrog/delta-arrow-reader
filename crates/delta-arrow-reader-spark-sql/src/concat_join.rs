//! Evaluate computed CONCAT join keys against the input that supplies the key.
//!
//! Spark skips the remaining CONCAT arguments once a row produces NULL. Sail
//! normally generates lambdas for this. In a join, those lambdas can capture
//! positions from the combined schema. With two columns on the left, the first
//! column on the right is at position 2 in the join but 0 in its own input.
//!
//! 1. After logical optimization, mark eligible calls so Sail leaves their
//!    arguments visible instead of wrapping them in lambdas.
//! 2. Let DataFusion project each key onto its input and bind the columns.
//! 3. Before host rules can move the projection, replace each marker with a
//!    physical expression that skips later arguments on rows already NULL.
//!
//! See docs/decisions/2076-concat-join.md for the SQL and the projected schema.

mod physical;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, internal_err};
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    ColumnarValue, Expr, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature,
};
use datafusion::physical_plan::ExecutionPlan;
use sail_function::scalar::collection::spark_concat::SparkConcat;
use sail_plan::expression_errors::SparkSqlExpressionSemantics;
use sail_plan::physical_plan::SparkQueryPlanner;

use self::physical::ReplaceConcatJoinKeyMarkers;

#[derive(Debug)]
pub(super) struct ConcatJoinKeyPlanner;

#[async_trait]
impl QueryPlanner for ConcatJoinKeyPlanner {
    async fn create_physical_plan(
        &self,
        plan: &LogicalPlan,
        session: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let spark_query = session
            .config_options()
            .extensions
            .get::<SparkSqlExpressionSemantics>()
            .is_some();
        if !spark_query || !has_computed_concat_join_key(plan)? {
            return SparkQueryPlanner.create_physical_plan(plan, session).await;
        }

        let marked = plan
            .clone()
            .transform_up_with_subqueries(mark_concat_join_keys)?;
        if !marked.transformed {
            return SparkQueryPlanner.create_physical_plan(plan, session).await;
        }

        let state = session_with_marker_replacement(session)?;
        SparkQueryPlanner
            .create_physical_plan(&marked.data, &state)
            .await
    }
}

// Install the rule on this query alone. The host can replace its physical
// rules after configure_spark_sql, so take the current list at planning time.
fn session_with_marker_replacement(session: &dyn Session) -> Result<SessionState> {
    let Some(state) = session.as_any().downcast_ref::<SessionState>() else {
        return internal_err!("Spark query planning requires a DataFusion SessionState");
    };
    let mut builder = SessionStateBuilder::new_from_existing(state.clone())
        .with_session_id(state.session_id().to_owned());
    builder
        .physical_optimizers()
        .get_or_insert_with(Default::default)
        .rules
        .insert(0, Arc::new(ReplaceConcatJoinKeyMarkers));
    Ok(builder.build())
}

// Avoid cloning unrelated plans. Both walks must visit joins embedded in
// expressions such as SELECT (SELECT ... FROM a JOIN b ...).
fn has_computed_concat_join_key(plan: &LogicalPlan) -> Result<bool> {
    let visit = plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Join(join) = node
            && join
                .on
                .iter()
                .any(|(left, right)| [left, right].into_iter().any(is_concat_join_key))
        {
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(visit == TreeNodeRecursion::Stop)
}

fn is_concat_join_key(key: &Expr) -> bool {
    matches!(key, Expr::ScalarFunction(call) if is_computed_ordered_concat(call))
}

// The resolver selects ordered STRING/BINARY calls. Only bare columns and
// literals are known to be safe to evaluate eagerly here. Sail's private
// metadata wrappers stay intact, like any other opaque UDF. Matching them
// by name could silently skip a user function with the same name.
fn is_computed_ordered_concat(call: &ScalarFunction) -> bool {
    call.func
        .inner()
        .downcast_ref::<SparkConcat>()
        .is_some_and(SparkConcat::has_ordered_evaluation)
        && call
            .args
            .iter()
            .any(|arg| !matches!(arg, Expr::Column(_) | Expr::Literal(..)))
}

fn mark_concat_join_keys(mut plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Join(join) = &mut plan else {
        return Ok(Transformed::no(plan));
    };
    // Only equality keys get an input projection. Leave residual predicates
    // and keys containing async calls on DataFusion's normal planning path.
    let mut changed = false;
    for (left, right) in &mut join.on {
        for key in [left, right] {
            if is_concat_join_key(key) && !has_async_operand(key)? {
                *key = key.clone().transform_down(mark_concat)?.data;
                changed = true;
            }
        }
    }
    Ok(Transformed::new_transformed(plan, changed))
}

fn has_async_operand(key: &Expr) -> Result<bool> {
    key.exists(|expr| {
        Ok(matches!(expr, Expr::ScalarFunction(call) if call.func.as_async().is_some()))
    })
}

// A scalar function such as UPPER can separate two CONCAT calls. Both need
// markers, but a user lambda has its own binding scope outside this projection.
fn mark_concat(mut expr: Expr) -> Result<Transformed<Expr>> {
    if matches!(expr, Expr::Lambda(_) | Expr::HigherOrderFunction(_)) {
        return Ok(Transformed::new(expr, false, TreeNodeRecursion::Jump));
    }
    if let Expr::ScalarFunction(call) = &mut expr
        && is_computed_ordered_concat(call)
    {
        call.func = Arc::new(ScalarUDF::from(ConcatJoinKeyMarker {
            original_udf: Arc::clone(&call.func),
        }));
        return Ok(Transformed::yes(expr));
    }
    Ok(Transformed::no(expr))
}

/// Keep CONCAT's name and field information during planning. Sail recognizes
/// the original UDF by its Rust type, so this wrapper bypasses lambda generation.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ConcatJoinKeyMarker {
    original_udf: Arc<ScalarUDF>,
}

impl ScalarUDFImpl for ConcatJoinKeyMarker {
    fn name(&self) -> &str {
        self.original_udf.name()
    }

    fn signature(&self) -> &Signature {
        self.original_udf.signature()
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        self.original_udf.return_type(types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.original_udf.return_field_from_args(args)
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!("CONCAT join key marker reached execution without replacement")
    }
}
