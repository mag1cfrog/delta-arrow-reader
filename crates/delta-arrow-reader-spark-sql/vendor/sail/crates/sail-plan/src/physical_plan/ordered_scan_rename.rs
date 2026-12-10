// Added to the Sail v0.7.1 selection for the DAR Spark SQL runtime. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md in the host repository.
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion_common::{DFSchemaRef, Result, internal_err};
use datafusion_expr::{Expr, LogicalPlan, Projection, UserDefinedLogicalNodeCore};
use sail_common_datafusion::utils::items::ItemTaker;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(super) struct OrderedScanRename(pub(super) Projection);

impl OrderedScanRename {
    pub(super) fn plan(&self, input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let expressions = self
            .0
            .input
            .schema()
            .fields()
            .iter()
            .zip(self.0.schema.fields().iter())
            .enumerate()
            .map(|(index, (input, output))| {
                (
                    Arc::new(Column::new(input.name(), index)) as Arc<dyn PhysicalExpr>,
                    output.name().clone(),
                )
            })
            .collect::<Vec<_>>();
        Ok(Arc::new(ProjectionExec::try_new(expressions, input)?))
    }
}

impl UserDefinedLogicalNodeCore for OrderedScanRename {
    fn name(&self) -> &str {
        "OrderedScanRename"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![self.0.input.as_ref()]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.0.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        // The source ordinals are already established by the qualification check.
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "OrderedScanRename")
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        exprs.zero()?;
        let input = inputs.one()?;
        if input.schema() != self.0.input.schema() {
            return internal_err!("ordered scan rename input schema changed");
        }
        Ok(Self(Projection::try_new_with_schema(
            self.0.expr.clone(),
            Arc::new(input),
            Arc::clone(&self.0.schema),
        )?))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::{ArrayRef, Int32Array};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::physical_plan::{collect, displayable};
    use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
    use datafusion::prelude::SessionContext;
    use datafusion_common::Column;

    use super::super::{SparkExtensionPlanner, prepare_result_projection};
    use super::*;

    #[tokio::test]
    async fn ordered_scan_rename_matches_default_physical_projection() -> Result<()> {
        let width = 64;
        let fields = (0..width)
            .map(|index| {
                Field::new(format!("c{index}"), DataType::Int32, index % 2 == 0).with_metadata(
                    HashMap::from([("source".to_owned(), format!("field-{index}"))]),
                )
            })
            .collect::<Vec<_>>();
        let arrays = (0..width)
            .map(|index| {
                Arc::new(Int32Array::from(vec![
                    Some(index),
                    (index % 2 != 0).then_some(-1),
                ])) as ArrayRef
            })
            .collect();
        let schema = Schema::new_with_metadata(
            fields,
            HashMap::from([("source".to_owned(), "wide-table".to_owned())]),
        );
        let session = SessionContext::new();
        session.register_batch(
            "wide_inputs",
            RecordBatch::try_new(Arc::new(schema), arrays)?,
        )?;
        let input = session.table("wide_inputs").await?.into_unoptimized_plan();
        let LogicalPlan::TableScan(scan) = &input else {
            return internal_err!("expected a wide table scan");
        };
        let expressions = (0..width)
            .map(|index| {
                Expr::Column(Column::new(
                    Some(scan.table_name.clone()),
                    format!("c{index}"),
                ))
                .alias(format!("out{index}"))
            })
            .collect::<Vec<_>>();
        let projection = LogicalPlan::Projection(Projection::try_new(
            expressions.clone(),
            Arc::new(input.clone()),
        )?);
        let state = session.state();
        let expected = DefaultPhysicalPlanner::default()
            .create_physical_plan(&projection, &state)
            .await?;
        let planned = prepare_result_projection(projection)?;
        assert!(matches!(&planned, LogicalPlan::Extension(_)));
        let actual =
            DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(SparkExtensionPlanner)])
                .create_physical_plan(&planned, &state)
                .await?;
        assert_eq!(
            displayable(actual.as_ref()).indent(false).to_string(),
            displayable(expected.as_ref()).indent(false).to_string(),
        );
        assert_eq!(actual.schema(), expected.schema());
        assert_eq!(
            collect(actual, session.task_ctx()).await?,
            collect(expected, session.task_ctx()).await?,
        );

        let reversed = LogicalPlan::Projection(Projection::try_new(
            expressions.into_iter().rev().collect(),
            Arc::new(input),
        )?);
        assert!(matches!(
            prepare_result_projection(reversed)?,
            LogicalPlan::Projection(_)
        ));
        Ok(())
    }
}
