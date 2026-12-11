//! Check projection filter descriptions with and without a parent predicate.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter_pushdown::FilterPushdownPhase;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};

#[test]
fn projection_filter_pushdown_preserves_empty_and_nonempty_routes() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Boolean, true),
        Field::new("b", DataType::Boolean, false),
    ]));
    let projection = ProjectionExec::try_new(
        [
            ProjectionExpr {
                expr: Arc::new(Column::new("a", 0)),
                alias: "kept_a".to_owned(),
            },
            ProjectionExpr {
                expr: Arc::new(Column::new("b", 1)),
                alias: "kept_b".to_owned(),
            },
        ],
        Arc::new(EmptyExec::new(schema)),
    )?;
    let config = ConfigOptions::default();
    for phase in [FilterPushdownPhase::Pre, FilterPushdownPhase::Post] {
        let empty = projection.gather_filters_for_pushdown(phase, vec![], &config)?;
        let child = empty.parent_filters();
        assert_eq!(child.len(), 1);
        assert!(child[0].is_empty());
        assert!(empty.self_filters()[0].is_empty());

        let predicate = Arc::new(Column::new("kept_b", 1));
        let mapped = projection.gather_filters_for_pushdown(phase, vec![predicate], &config)?;
        let child = mapped.parent_filters();
        assert_eq!(child.len(), 1);
        assert_eq!(child[0].len(), 1);
        let column = child[0][0].predicate.downcast_ref::<Column>().unwrap();
        assert_eq!(column.name(), "b");
        assert_eq!(column.index(), 1);
        assert!(mapped.self_filters()[0].is_empty());
    }
    Ok(())
}
