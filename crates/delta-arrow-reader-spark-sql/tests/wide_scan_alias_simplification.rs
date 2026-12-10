//! Differential coverage for expression simplification of scan renames.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{Column, Result, TableReference, internal_err};
use datafusion::logical_expr::logical_plan::LogicalTableSource;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Projection, lit};
use datafusion::optimizer::optimizer::{OptimizerContext, OptimizerRule};
use datafusion::optimizer::simplify_expressions::SimplifyExpressions;

#[test]
fn wide_scan_aliases_match_ordinary_simplification() -> Result<()> {
    let width = 64;
    let fields = (0..width)
        .map(|index| Field::new(format!("c{index}"), DataType::Int32, index % 2 == 0))
        .collect::<Vec<_>>();
    let table = TableReference::bare("wide_inputs");
    let source = LogicalTableSource::new(Arc::new(Schema::new(fields)));
    let input = Arc::new(LogicalPlanBuilder::scan(table.clone(), Arc::new(source), None)?.build()?);
    let expressions = (0..width)
        .map(|index| {
            Expr::Column(Column::new(Some(table.clone()), format!("c{index}")))
                .alias(format!("out{index}"))
        })
        .collect::<Vec<_>>();
    let rule = SimplifyExpressions::new();
    let context = OptimizerContext::new();

    for expr in &expressions {
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![expr.clone()], Arc::clone(&input))?);
        let simplified = rule.rewrite(plan.clone(), &context)?;
        assert_eq!(simplified.data, plan);
    }

    let plan = LogicalPlan::Projection(Projection::try_new(
        expressions.clone(),
        Arc::clone(&input),
    )?);
    let simplified = rule.rewrite(plan.clone(), &context)?;
    assert_eq!(simplified.data, plan);
    assert!(!simplified.transformed);

    let mut mixed = expressions;
    mixed[0] = (lit(1_i32) + lit(2_i32)).alias("out0");
    let plan = LogicalPlan::Projection(Projection::try_new(mixed, input)?);
    let simplified = rule.rewrite(plan, &context)?;
    let LogicalPlan::Projection(projection) = simplified.data else {
        return internal_err!("expected a simplified projection");
    };
    assert_eq!(projection.expr[0], lit(3_i32).alias("out0"));
    Ok(())
}
