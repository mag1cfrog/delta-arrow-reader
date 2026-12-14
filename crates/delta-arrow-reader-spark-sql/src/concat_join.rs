//! Bind computed CONCAT keys to their join input before selecting rows.

use std::any::TypeId;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{Array, BooleanArray, new_null_array};
use datafusion::arrow::compute::and;
use datafusion::arrow::datatypes::{DataType, FieldRef, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::Session;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Result, internal_err};
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::expr::ScalarFunction;
use datafusion::logical_expr::{
    ColumnarValue, Expr, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use sail_function::scalar::collection::spark_concat::SparkConcat;
use sail_plan::expression_errors::SparkSqlExpressionSemantics;
use sail_plan::physical_plan::SparkQueryPlanner;

pub(super) fn configure(mut builder: SessionStateBuilder) -> SessionStateBuilder {
    builder
        .physical_optimizers()
        .get_or_insert_with(Default::default)
        .rules
        .insert(0, Arc::new(BindConcatKeys));
    builder.with_query_planner(Arc::new(SparkSqlPlanner))
}

#[derive(Debug)]
struct SparkSqlPlanner;

#[async_trait]
impl QueryPlanner for SparkSqlPlanner {
    async fn create_physical_plan(
        &self,
        plan: &LogicalPlan,
        session: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if session
            .config_options()
            .extensions
            .get::<SparkSqlExpressionSemantics>()
            .is_none()
            || !plan.exists(|node| Ok(has_concat_key(node)))?
        {
            return SparkQueryPlanner.create_physical_plan(plan, session).await;
        }

        let marked = plan.clone().transform_up(mark_join_keys)?;
        if !marked.transformed {
            return SparkQueryPlanner.create_physical_plan(plan, session).await;
        }

        if session
            .physical_optimizers()
            .first()
            .is_some_and(|rule| rule.as_ref().type_id() == TypeId::of::<BindConcatKeys>())
        {
            return SparkQueryPlanner
                .create_physical_plan(&marked.data, session)
                .await;
        }

        // A host may replace its physical rules after configure_spark_sql.
        // Restore the binding step for this query while keeping its rule list.
        let Some(state) = session.as_any().downcast_ref::<SessionState>() else {
            return internal_err!("Spark query planning requires a DataFusion SessionState");
        };
        let builder = SessionStateBuilder::new_from_existing(state.clone())
            .with_session_id(state.session_id().to_owned());
        SparkQueryPlanner
            .create_physical_plan(&marked.data, &configure(builder).build())
            .await
    }
}

// Avoid copying plans that do not have a computed CONCAT as an equijoin key.
fn has_concat_key(plan: &LogicalPlan) -> bool {
    let LogicalPlan::Join(join) = plan else {
        return false;
    };
    join.on.iter().any(|(left, right)| {
        [left, right]
            .into_iter()
            .any(|key| matches!(key, Expr::ScalarFunction(call) if needs_binding(call)))
    })
}

fn needs_binding(call: &ScalarFunction) -> bool {
    call.func
        .inner()
        .downcast_ref::<SparkConcat>()
        .is_some_and(SparkConcat::has_ordered_evaluation)
        && call
            .args
            .iter()
            .any(|arg| !matches!(arg, Expr::Column(_) | Expr::Literal(..)))
}

fn mark_join_keys(mut plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Join(join) = &mut plan else {
        return Ok(Transformed::no(plan));
    };
    // DataFusion projects each computed equijoin key on its own input. Leave
    // residual predicates, aggregate arguments and other calls on the old path.
    let mut changed = false;
    for (left, right) in &mut join.on {
        for key in [left, right] {
            let Expr::ScalarFunction(call) = key else {
                continue;
            };
            if needs_binding(call) && !has_async_operand(call)? {
                call.func = Arc::new(ScalarUDF::from(PendingConcat(call.func.clone())));
                changed = true;
            }
        }
    }
    Ok(Transformed::new_transformed(plan, changed))
}

// Async UDFs must remain visible to DataFusion's async expression extraction.
fn has_async_operand(call: &ScalarFunction) -> Result<bool> {
    for arg in &call.args {
        if arg
            .exists(|e| Ok(matches!(e, Expr::ScalarFunction(f) if f.func.as_async().is_some())))?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

// Keep ordinary children visible to DataFusion's join projection. If Sail
// generated lambdas here, they could capture slots from the combined schema.
#[derive(Debug, PartialEq, Eq, Hash)]
struct PendingConcat(Arc<ScalarUDF>);

impl ScalarUDFImpl for PendingConcat {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn signature(&self) -> &Signature {
        self.0.signature()
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        self.0.return_type(types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.0.return_field_from_args(args)
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!("CONCAT join key was not bound in its input projection")
    }
}

#[derive(Debug)]
struct BindConcatKeys;

impl PhysicalOptimizerRule for BindConcatKeys {
    fn name(&self) -> &str {
        "bind_spark_concat_keys"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        options: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if options
            .extensions
            .get::<SparkSqlExpressionSemantics>()
            .is_none()
        {
            return Ok(plan);
        }
        Ok(plan
            .transform_up(|node| {
                let Some(projection) = node.downcast_ref::<ProjectionExec>() else {
                    return Ok(Transformed::no(node));
                };
                let mut exprs = None;
                for (index, item) in projection.expr().iter().enumerate() {
                    let Some(call) = item.expr.downcast_ref::<ScalarFunctionExpr>() else {
                        continue;
                    };
                    let Some(pending) = call.fun().inner().downcast_ref::<PendingConcat>() else {
                        continue;
                    };
                    let keys = exprs.get_or_insert_with(|| projection.expr().to_vec());
                    keys[index].expr = Arc::new(OrderedConcat {
                        kernel: pending.0.clone(),
                        inputs: call.args().to_vec(),
                        output: call.return_field(&projection.input().schema())?,
                        options: Arc::new(call.config_options().clone()),
                    });
                }
                let Some(exprs) = exprs else {
                    return Ok(Transformed::no(node));
                };
                let bound = ProjectionExec::try_new_with_schema_metadata(
                    exprs,
                    projection.input().clone(),
                    &projection.schema(),
                )?;
                Ok(Transformed::yes(Arc::new(bound) as Arc<dyn ExecutionPlan>))
            })?
            .data)
    }
}

#[derive(Debug)]
struct OrderedConcat {
    kernel: Arc<ScalarUDF>,
    inputs: Vec<Arc<dyn PhysicalExpr>>,
    output: FieldRef,
    options: Arc<ConfigOptions>,
}

impl PartialEq for OrderedConcat {
    fn eq(&self, other: &Self) -> bool {
        self.kernel == other.kernel && self.inputs == other.inputs && self.output == other.output
    }
}

impl Eq for OrderedConcat {}

impl Hash for OrderedConcat {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.kernel.hash(state);
        self.inputs.hash(state);
        self.output.hash(state);
    }
}

impl fmt::Display for OrderedConcat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OrderedConcat(")?;
        for (index, input) in self.inputs.iter().enumerate() {
            if index > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{input}")?;
        }
        write!(f, ")")
    }
}

impl PhysicalExpr for OrderedConcat {
    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }

    fn return_field(&self, _: &Schema) -> Result<FieldRef> {
        Ok(self.output.clone())
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.inputs.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        inputs: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(Arc::new(Self {
            inputs,
            kernel: self.kernel.clone(),
            output: self.output.clone(),
            options: self.options.clone(),
        }))
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let rows = batch.num_rows();
        let mut active: Option<BooleanArray> = None;
        let mut args = Vec::with_capacity(self.inputs.len());
        let mut arg_fields = Vec::with_capacity(self.inputs.len());
        for input in &self.inputs {
            if rows == 0 || active.as_ref().is_some_and(|mask| !mask.has_true()) {
                return Ok(ColumnarValue::Array(new_null_array(
                    self.output.data_type(),
                    rows,
                )));
            }
            // An earlier NULL suppresses errors and side effects only on that
            // row. Save each value for the kernel so volatile inputs run once.
            let value = match &active {
                None => input.evaluate(batch)?,
                Some(mask) => input.evaluate_selection(batch, mask)?,
            }
            .into_array(rows)?;
            if let Some(nulls) = value.logical_nulls().filter(|n| n.null_count() > 0) {
                let valid = BooleanArray::new(nulls.inner().clone(), None);
                active = Some(match active {
                    None => valid,
                    Some(mask) => and(&mask, &valid)?,
                });
            }
            args.push(ColumnarValue::Array(value));
            arg_fields.push(input.return_field(batch.schema_ref())?);
        }
        self.kernel.invoke_with_args(ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows: rows,
            return_field: self.output.clone(),
            config_options: self.options.clone(),
        })
    }
}
