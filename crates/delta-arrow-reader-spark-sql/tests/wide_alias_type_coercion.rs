//! Differential checks for ordered aliases and general type coercion.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{Column, Result, TableReference, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::logical_plan::LogicalTableSource;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Projection, lit};
use datafusion::optimizer::AnalyzerRule;
use datafusion::optimizer::analyzer::type_coercion::TypeCoercion;

#[test]
fn wide_alias_type_coercion_preserves_schema_and_coerces_other_expressions() -> Result<()> {
    let width = 400;
    let fields = (0..width)
        .map(|index| {
            Field::new(format!("c{index}"), DataType::Int32, index % 2 == 0).with_metadata(
                HashMap::from([("fixture".to_owned(), format!("field-{index}"))]),
            )
        })
        .collect::<Vec<_>>();
    let schema = Schema::new_with_metadata(
        fields,
        HashMap::from([("fixture".to_owned(), "wide-table".to_owned())]),
    );
    let table = TableReference::bare("wide_inputs");
    let source = LogicalTableSource::new(Arc::new(schema));
    let input = Arc::new(LogicalPlanBuilder::scan(table.clone(), Arc::new(source), None)?.build()?);
    let renamed = TableReference::bare("renamed");
    let expressions = (0..width)
        .map(|index| {
            Expr::Column(Column::new(Some(table.clone()), format!("c{index}")))
                .alias_qualified(Some(renamed.clone()), format!("out{index}"))
        })
        .collect::<Vec<_>>();
    let rule = TypeCoercion::new();
    let config = ConfigOptions::new();
    for exprs in [
        expressions.clone(),
        expressions.iter().rev().cloned().collect(),
    ] {
        // Use the child's schema initially so the analyzer must rebuild the projection schema.
        let plan = LogicalPlan::Projection(Projection::try_new_with_schema(
            exprs.clone(),
            Arc::clone(&input),
            Arc::clone(input.schema()),
        )?);
        let LogicalPlan::Projection(actual) = rule.analyze(plan, &config)? else {
            return internal_err!("expected an analyzed projection");
        };
        let expected = Projection::try_new(exprs, Arc::clone(&actual.input))?;
        assert_eq!(actual.expr, expected.expr);
        assert_eq!(actual.schema, expected.schema);
    }

    let LogicalPlan::TableScan(mut filtered) = input.as_ref().clone() else {
        return internal_err!("expected a table scan");
    };
    let predicate =
        (Expr::Column(Column::new(Some(table.clone()), "c0")) + lit(1_i64)).gt(lit(0_i64));
    filtered.filters.push(predicate.clone());
    let filtered = LogicalPlan::TableScan(filtered);
    let expected_scan = rule.analyze(filtered.clone(), &config)?;
    let LogicalPlan::TableScan(expected_filters) = &expected_scan else {
        return internal_err!("expected an analyzed table scan");
    };
    assert_ne!(expected_filters.filters[0], predicate);
    let plan = LogicalPlan::Projection(Projection::try_new(
        expressions.clone(),
        Arc::new(filtered),
    )?);
    let LogicalPlan::Projection(actual) = rule.analyze(plan, &config)? else {
        return internal_err!("expected a projection over the filtered scan");
    };
    assert_eq!(actual.input.as_ref(), &expected_scan);
    let expected = Projection::try_new(expressions.clone(), Arc::new(expected_scan))?;
    assert_eq!(actual.expr, expected.expr);
    assert_eq!(actual.schema, expected.schema);

    let mut mixed = expressions;
    let arithmetic = (Expr::Column(Column::new(Some(table), "c0")) + lit(1_i64)).alias("out0");
    mixed[0] = arithmetic.clone();
    let narrow = LogicalPlan::Projection(Projection::try_new(
        vec![arithmetic.clone()],
        Arc::clone(&input),
    )?);
    let LogicalPlan::Projection(narrow) = rule.analyze(narrow, &config)? else {
        return internal_err!("expected an analyzed narrow projection");
    };
    assert_ne!(narrow.expr[0], arithmetic);
    assert_eq!(narrow.schema.field(0).data_type(), &DataType::Int64);
    let plan = LogicalPlan::Projection(Projection::try_new(mixed, input)?);
    let LogicalPlan::Projection(actual) = rule.analyze(plan, &config)? else {
        return internal_err!("expected an analyzed wide projection");
    };
    assert_eq!(actual.expr[0], narrow.expr[0]);
    let expected = Projection::try_new(actual.expr.clone(), Arc::clone(&actual.input))?;
    assert_eq!(actual.schema, expected.schema);
    Ok(())
}
