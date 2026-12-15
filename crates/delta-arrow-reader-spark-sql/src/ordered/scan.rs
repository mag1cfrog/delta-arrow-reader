//! Keep conditional operands visible to the host while allowing partition pruning.

use std::borrow::Cow;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{Constraints, Result, internal_err};
use datafusion::logical_expr::{
    Expr, LogicalPlan, TableProviderFilterPushDown as PushDown, TableSource, TableType,
};

use super::{OrderedOperands, is_computed};

// Exact scans can evaluate one computation if the prefix cannot suppress
// it. In concat('x', p, p + 1), the literal is never NULL, and the addition
// already handles a NULL p. Two computations still need the host evaluator.
pub(super) fn needs_row_selection(args: &[Expr]) -> bool {
    let Some(last) = args.iter().rposition(is_computed) else {
        return false;
    };
    args[..last].iter().any(|prefix| match prefix {
        Expr::Literal(value, _) => value.is_null(),
        Expr::Column(_) => !skips_null_input(&args[last], prefix),
        _ => true,
    })
}

fn skips_null_input(expr: &Expr, column: &Expr) -> bool {
    use datafusion::logical_expr::Operator;
    match expr {
        Expr::ScalarFunction(call) => {
            matches!(call.args.as_slice(), [first, Expr::Literal(..)] if first == column)
                && call.func.inner().short_circuits_on_null_first_arg()
                && !expr.is_volatile_node()
        }
        Expr::BinaryExpr(binary) => {
            matches!(
                binary.op,
                Operator::Plus | Operator::Minus | Operator::Multiply
            ) && binary.left.as_ref() == column
                && matches!(binary.right.as_ref(), Expr::Literal(..))
        }
        _ => false,
    }
}

// By the time physical planning sees an exact predicate, projection pruning
// may already have removed its input columns. Prevent pushdown while the
// optimizer can still retain those columns and arrange limits correctly.
pub(crate) fn protect_scan_filters(plan: LogicalPlan) -> Result<LogicalPlan> {
    // A projected column can become a computed argument during optimization.
    // Guard even simple calls here, then check the actual predicate below.
    let found = plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            Ok(if OrderedOperands::Any.found_in(expr)? {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })
    })?;
    if found != TreeNodeRecursion::Stop {
        return Ok(plan);
    }
    Ok(plan
        .transform_up_with_subqueries(|mut node| {
            if let LogicalPlan::TableScan(scan) = &mut node {
                scan.source = Arc::new(GuardedSource(scan.source.clone()));
                return Ok(Transformed::yes(node));
            }
            Ok(Transformed::no(node))
        })?
        .data)
}

// This adapter lives only in the query's logical optimizer. DataFusion's
// physical planner must receive the original source, even if CONCAT folded.
pub(super) struct GuardedSource(pub(super) Arc<dyn TableSource>);

impl TableSource for GuardedSource {
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> Result<Vec<PushDown>> {
        let mut result = vec![PushDown::Unsupported; filters.len()];
        let mut positions = Vec::new();
        let mut allowed = Vec::new();
        for (index, &filter) in filters.iter().enumerate() {
            if !OrderedOperands::ConditionalComputation.found_in(filter)? {
                positions.push(index);
                allowed.push(filter);
            }
        }
        if !allowed.is_empty() {
            let answers = self.0.supports_filters_pushdown(&allowed)?;
            if answers.len() != allowed.len() {
                return internal_err!(
                    "Table source returned {} pushdown answers for {} filters",
                    answers.len(),
                    allowed.len()
                );
            }
            for (index, answer) in positions.into_iter().zip(answers) {
                // Exact partition filters run once in the provider. An inexact
                // pushdown would evaluate the computed input again above it.
                if answer != PushDown::Inexact
                    || !OrderedOperands::Computed.found_in(filters[index])?
                {
                    result[index] = answer;
                }
            }
        }
        Ok(result)
    }

    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }

    fn constraints(&self) -> Option<&Constraints> {
        self.0.constraints()
    }

    fn table_type(&self) -> TableType {
        self.0.table_type()
    }

    fn supports_skip_pushdown(&self) -> bool {
        self.0.supports_skip_pushdown()
    }

    fn get_logical_plan(&self) -> Option<Cow<'_, LogicalPlan>> {
        self.0.get_logical_plan()
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.0.get_column_default(column)
    }
}
