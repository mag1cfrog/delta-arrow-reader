//! Distribution requirements pushed through a physical projection.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::Result;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::physical_expr::{
    PhysicalExprRef, expressions::Column, utils::map_columns_before_projection,
};
use datafusion::physical_optimizer::enforce_distribution::{
    PlanWithKeyRequirements, adjust_input_keys_ordering,
};
use datafusion::physical_plan::{ExecutionPlan, empty::EmptyExec, projection::ProjectionExec};

#[test]
fn projection_key_requirements_match_the_original_mapping() -> Result<()> {
    let source = Arc::new(EmptyExec::new(Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int32, true),
    ]))));
    let col = |name, index| Arc::new(Column::new(name, index)) as PhysicalExprRef;
    let aliases = vec![
        (col("b", 1), "y".to_owned()),
        (col("a", 0), "x".into()),
        (col("a", 0), "xx".into()),
    ];
    let plan: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(aliases.clone(), source)?);
    let show =
        |exprs: &[PhysicalExprRef]| exprs.iter().map(ToString::to_string).collect::<Vec<_>>();
    for keys in [
        vec![],
        vec![col("x", 1), col("y", 0)],
        vec![col("xx", 2), col("x", 1)],
        vec![col("missing", 0)],
    ] {
        let mut ctx = PlanWithKeyRequirements::new_default(Arc::clone(&plan));
        let stale = vec![col("b", 1)];
        ctx.data = keys.clone();
        ctx.children[0].data = stale.clone();
        let mapped = map_columns_before_projection(&keys, &aliases);
        let (parent, child) = if mapped.len() == keys.len() {
            (keys, mapped)
        } else {
            (vec![], stale)
        };
        let actual = adjust_input_keys_ordering(ctx)?;
        assert!(actual.transformed);
        assert_eq!(actual.tnr, TreeNodeRecursion::Continue);
        assert!(Arc::ptr_eq(&actual.data.plan, &plan));
        assert_eq!(show(&actual.data.data), show(&parent));
        assert_eq!(show(&actual.data.children[0].data), show(&child));
    }
    Ok(())
}
