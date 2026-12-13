// Modified from Sail v0.7.1 for the Delta reader experiment. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md in the host repository.
use std::sync::Arc;

use datafusion_expr::{Expr, Filter, LogicalPlan, Projection};
use sail_common::spec;
use sail_common_datafusion::utils::items::ItemTaker;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::{AggregateState, PlanResolverState};
use crate::resolver::tree::window::WindowRewriter;

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_qualify(
        &self,
        select: spec::QueryPlan,
        condition: spec::Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let grouped = matches!(select.node, spec::QueryNode::Aggregate(_));
        let plan = self
            .resolve_query_plan_with_hidden_fields(select, state)
            .await?;
        let LogicalPlan::Projection(project) = plan else {
            return Err(PlanError::internal("missing QUALIFY projection"));
        };
        let output = project
            .schema
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect();

        // As in ORDER BY, a SELECT alias shadows the same name in the input.
        // After grouping, raw input columns are no longer in scope.
        let mut merged = project.schema.as_ref().clone();
        if !grouped {
            merged.merge(project.input.schema());
        }
        let merged = Arc::new(merged);
        let predicate = {
            let mut scope = state.enter_aggregate_scope(AggregateState::Sort {
                output: Arc::clone(&project.schema),
                merged: Arc::clone(&merged),
            });
            self.resolve_named_expression(condition, &merged, scope.state())
                .await?
        };
        let mut source = project.input.as_ref();
        while let LogicalPlan::Projection(p) = source {
            source = p.input.as_ref();
        }
        let has_window = matches!(source, LogicalPlan::Window(_));

        // Carry through only the extra input fields read by the predicate.
        let mut expressions = project.expr;
        let required = predicate.expr.column_refs();
        for column in project.input.schema().columns() {
            if required.contains(&column) && !project.schema.has_column(&column) {
                expressions.push(Expr::Column(column));
            }
        }
        let input = LogicalPlan::Projection(Projection::try_new(expressions, project.input)?);
        let (input, predicate) =
            self.rewrite_projection::<WindowRewriter>(input, vec![predicate], state)?;
        if !has_window && !matches!(input, LogicalPlan::Window(_)) {
            return Err(PlanError::invalid(
                "[QUALIFY_REQUIRES_WINDOW_FUNCTION] QUALIFY needs a window in SELECT or QUALIFY",
            ));
        }
        let filter = Filter::try_new(predicate.one()?.expr, Arc::new(input))?;
        Ok(LogicalPlan::Projection(Projection::try_new(
            output,
            Arc::new(LogicalPlan::Filter(filter)),
        )?))
    }

    pub(super) async fn resolve_query_filter(
        &self,
        input: spec::QueryPlan,
        condition: spec::Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let input = self
            .resolve_query_plan_with_hidden_fields(input, state)
            .await?;
        let schema = input.schema();
        let predicate = self.resolve_expression(condition, schema, state).await?;
        let filter = Filter::try_new(predicate, Arc::new(input))?;
        Ok(LogicalPlan::Filter(filter))
    }
}
