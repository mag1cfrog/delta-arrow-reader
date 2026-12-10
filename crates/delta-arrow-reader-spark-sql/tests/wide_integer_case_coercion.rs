//! Compare wide bound CASE branches with the ordinary CASE type coercion path.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{Column, DFSchemaRef, Result, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::expr::Case;
use datafusion::logical_expr::logical_plan::LogicalTableSource;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Projection, lit};
use datafusion::optimizer::AnalyzerRule;
use datafusion::optimizer::analyzer::type_coercion::TypeCoercion;

fn analyze_case(
    arms: Vec<(Box<Expr>, Box<Expr>)>,
    input: Arc<LogicalPlan>,
) -> Result<(Case, DFSchemaRef)> {
    let case = Expr::Case(Case::new_spark_searched(arms, Some(Box::new(lit(-1_i32)))));
    let plan = LogicalPlan::Projection(Projection::try_new(vec![case.alias("result")], input)?);
    let plan = TypeCoercion::new().analyze(plan, &ConfigOptions::new())?;
    let LogicalPlan::Projection(projection) = plan else {
        return internal_err!("expected a CASE projection");
    };
    let Expr::Alias(alias) = &projection.expr[0] else {
        return internal_err!("expected the result alias");
    };
    let Expr::Case(case) = alias.expr.as_ref() else {
        return internal_err!("expected a searched CASE");
    };
    Ok((case.clone(), projection.schema))
}

#[test]
fn wide_integer_case_matches_ordinary_type_coercion() -> Result<()> {
    let source = LogicalTableSource::new(Arc::new(Schema::new(vec![Field::new(
        "n",
        DataType::Int32,
        true,
    )])));
    let input = Arc::new(LogicalPlanBuilder::scan("inputs", Arc::new(source), None)?.build()?);
    let column = Expr::Column(Column::new(Some("inputs"), "n"));
    let arms = (0..64)
        .map(|index| {
            (
                Box::new(column.clone().eq(lit(index))),
                Box::new(lit(index)),
            )
        })
        .collect::<Vec<_>>();
    let mut mixed = arms.clone();
    mixed[0].0 = Box::new(column.eq(lit(0_i64)));

    for arms in [arms, mixed] {
        let (wide, schema) = analyze_case(arms.clone(), Arc::clone(&input))?;
        assert_eq!(wide.when_then_expr.len(), arms.len());
        for (index, arm) in arms.into_iter().enumerate() {
            let (narrow, expected_schema) = analyze_case(vec![arm], Arc::clone(&input))?;
            assert_eq!(wide.expr, narrow.expr);
            assert_eq!(wide.when_then_expr[index], narrow.when_then_expr[0]);
            assert_eq!(wide.else_expr, narrow.else_expr);
            assert_eq!(schema, expected_schema);
        }
    }
    Ok(())
}
