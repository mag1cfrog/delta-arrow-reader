// Modified from Sail v0.7.1 for the Delta reader experiment. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md in the host repository.
use std::{borrow::Cow, collections::HashSet, sync::Arc};

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::execution::SessionState;
use datafusion::execution::context::QueryPlanner;
use datafusion::physical_expr::{
    Distribution, LexOrdering, OrderingRequirements, create_physical_expr,
    create_physical_sort_exprs,
};
use datafusion::physical_optimizer::output_requirements::OutputRequirementExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner};
use datafusion_common::datatype::FieldExt;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, DataFusionError, Result, internal_err};
use datafusion_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion_expr::{
    Expr, Extension, LogicalPlan, LogicalPlanBuilder, Projection, Union, UserDefinedLogicalNode,
};
use sail_logical_plan::monotonic_id::MonotonicIdNode;
use sail_logical_plan::repartition::RequiredDistributionNode;
use sail_logical_plan::sort::{RequiredSortNode, SortWithinPartitionsNode};
use sail_logical_plan::spark_partition_id::SparkPartitionIdNode;

use self::input_sort_boundary::InputSortBoundaryExec;
use self::monotonic_id::MonotonicIdExec;
use self::ordered_scan_rename::OrderedScanRename;
use self::signed_range_window::{
    SparkSignedRangeWindowNode, lower_signed_range_windows, plan_signed_range_window,
};
use self::spark_partition_id::SparkPartitionIdExec;
use crate::declaration_inputs::drop_declaration_inputs;
use crate::expression_errors::SparkSqlExpressionSemantics;
use crate::function::common::{is_arrow_extension_metadata_key, set_result_metadata};
use crate::function::scalar::{apply_unpivot_runtime_nullability, lower_runtime_concat};
use crate::projection_row_errors::{ProjectionRowErrorNode, admit_prefix_producers};

mod input_sort_boundary;
mod monotonic_id;
mod ordered_scan_rename;
mod seeded_rand;
mod signed_range_window;
mod spark_partition_id;

/// Plan native DataFusion queries and the supported Spark execution extensions.
#[derive(Debug)]
pub struct SparkQueryPlanner;

#[async_trait]
impl QueryPlanner for SparkQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(session_state) = session_state.as_any().downcast_ref::<SessionState>() else {
            return internal_err!("Spark query planning requires a DataFusion SessionState");
        };
        let mut state = Cow::Borrowed(session_state);
        logical_plan.apply_with_subqueries(|plan| {
            if let LogicalPlan::Extension(extension) = plan
                && let Some(sort) = extension.node.as_any().downcast_ref::<RequiredSortNode>()
                && !sort.preserve_partitioning()
            {
                // ponytail: this plan disables automatic round-robin repartitioning to
                // keep the required global order. Restore parallelism when aggregate
                // ordering keys can be carried through projections that hide them.
                state
                    .to_mut()
                    .config_mut()
                    .options_mut()
                    .optimizer
                    .enable_round_robin_repartition = false;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let spark_semantics = session_state
            .config_options()
            .extensions
            .get::<SparkSqlExpressionSemantics>()
            .is_some();
        let runtime_plan = if spark_semantics {
            Cow::Owned(lower_signed_range_windows(admit_prefix_producers(
                logical_plan
                    .clone()
                    .transform_up_with_subqueries(|node| {
                        let names = datafusion_expr::expr_rewriter::NamePreserver::new(&node);
                        let projected = match &node {
                            LogicalPlan::Projection(outer) => Some(Arc::clone(&outer.input)),
                            _ => None,
                        };
                        node.map_expressions(|expression| {
                            let name = names.save(&expression);
                            expression
                                .transform_up(|expression| {
                                    if let Some(value) =
                                        fold_literal_map_field(&expression, projected.as_deref())?
                                    {
                                        return Ok(Transformed::yes(value));
                                    }
                                    lower_runtime_concat(expression)
                                        .map_err(|error| {
                                            DataFusionError::External(Box::new(error))
                                        })?
                                        .transform_data(apply_unpivot_runtime_nullability)
                                })
                                .map(|expression| {
                                    expression.update_data(|expression| name.restore(expression))
                                })
                        })
                    })?
                    .data,
            )?)?)
        } else {
            Cow::Borrowed(logical_plan)
        };
        let runtime_plan = drop_declaration_inputs(runtime_plan.into_owned(), session_state)?;
        let runtime_plan = if spark_semantics {
            prepare_result_projection(runtime_plan)?
        } else {
            runtime_plan
        };
        let physical =
            DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(SparkExtensionPlanner)])
                .create_physical_plan(&runtime_plan, state.as_ref())
                .await?;
        seeded_rand::bind_seeded_rand_streams(physical)
    }
}

// A lateral SELECT alias may retain a projection even after its map was
// folded. Read only literal keys of an already materialized literal map.
// Dynamic and missing keys must remain nullable.
fn fold_literal_map_field(expr: &Expr, input: Option<&LogicalPlan>) -> Result<Option<Expr>> {
    use datafusion::optimizer::simplify_expressions::ExprSimplifier;
    use datafusion_common::ScalarValue;
    use datafusion_expr::simplify::SimplifyContext;
    use datafusion_functions::core::getfield::GetFieldFunc;
    use sail_function::scalar::get_field_with_parent_nulls::GetFieldWithParentNulls;

    let (Expr::ScalarFunction(call), Some(LogicalPlan::Projection(input))) = (expr, input) else {
        return Ok(None);
    };

    if !call.func.inner().is::<GetFieldFunc>() && !call.func.inner().is::<GetFieldWithParentNulls>()
    {
        return Ok(None);
    }
    let [
        Expr::Column(column),
        key @ Expr::Literal(ScalarValue::Utf8(Some(_)), _),
    ] = call.args.as_slice()
    else {
        return Ok(None);
    };
    let Some(index) = input.schema.maybe_index_of_column(column) else {
        return Ok(None);
    };
    let mut source = &input.expr[index];
    while let Expr::Alias(alias) = source {
        source = &alias.expr;
    }
    if !matches!(source, Expr::Literal(ScalarValue::Map(_), _)) {
        return Ok(None);
    }
    let context = SimplifyContext::builder()
        .with_schema(input.schema.clone())
        .build();
    let lookup = call.func.call(vec![source.clone(), key.clone()]);
    Ok(Some(ExprSimplifier::new(context).simplify(lookup)?))
}

const MIN_ORDERED_SCAN_RENAME_WIDTH: usize = 64;

#[inline(never)]
fn prepare_result_projection(plan: LogicalPlan) -> Result<LogicalPlan> {
    let plan = match plan {
        LogicalPlan::Projection(mut projection)
            if projection.expr.len() >= MIN_ORDERED_SCAN_RENAME_WIDTH =>
        {
            if let Some(schema) = rebuild_ordered_scan_rename_schema(&projection)? {
                projection.schema = schema;
                return Ok(LogicalPlan::Extension(Extension {
                    node: Arc::new(OrderedScanRename(projection)),
                }));
            }
            LogicalPlan::Projection(projection)
        }
        plan => plan,
    };
    align_result_metadata_for_execution(plan)
}

fn align_result_metadata_for_execution(mut plan: LogicalPlan) -> Result<LogicalPlan> {
    if let LogicalPlan::Projection(projection) = &mut plan
        && let Some(schema) = rebuild_ordered_scan_rename_schema(projection)?
    {
        projection.schema = schema;
        return Ok(plan);
    }
    // Annotate after logical optimization so logical field pruning sees the original expressions.
    Ok(plan
        .transform_up_with_subqueries(|node| {
            let node = node
                .map_expressions(|expression| {
                    expression.transform_up(remove_alias_result_metadata)
                })?
                .data;
            let node = if let LogicalPlan::Union(union) = node {
                let union = Union::try_new(union.inputs)?;
                let union_schema = Arc::clone(&union.schema);
                let inputs = union
                    .inputs
                    .into_iter()
                    .map(|input| align_union_input_metadata(input, &union_schema))
                    .collect::<Result<Vec<_>>>()?;
                LogicalPlan::Union(Union::try_new(inputs)?)
            } else {
                node.recompute_schema()?
            };
            Ok(Transformed::yes(node))
        })?
        .data)
}

fn rebuild_ordered_scan_rename_schema(projection: &Projection) -> Result<Option<Arc<DFSchema>>> {
    let width = projection.expr.len();
    let LogicalPlan::TableScan(scan) = projection.input.as_ref() else {
        return Ok(None);
    };
    let input = &scan.projected_schema;
    if width < MIN_ORDERED_SCAN_RENAME_WIDTH
        || width != input.fields().len()
        || !scan.filters.is_empty()
        || !input.functional_dependencies().is_empty()
    {
        return Ok(None);
    }

    // A direct rename with no alias metadata keeps the complete input field other than its name.
    let mut names = HashSet::with_capacity(width);
    let mut fields = Vec::with_capacity(width);
    for ((qualifier, field), expression) in input.iter().zip(&projection.expr) {
        let Expr::Alias(alias) = expression else {
            return Ok(None);
        };
        let Expr::Column(column) = alias.expr.as_ref() else {
            return Ok(None);
        };
        if alias.metadata.is_some()
            || qualifier != Some(&scan.table_name)
            || qualifier != column.relation.as_ref()
            || field.name() != &column.name
            || !names.insert(field.name())
        {
            return Ok(None);
        }
        fields.push((
            alias.relation.clone(),
            Arc::clone(field).renamed(&alias.name),
        ));
    }
    if fields.len() != width {
        return Ok(None);
    }
    let schema = DFSchema::new_with_metadata(fields, input.metadata().clone())?;
    Ok(Some(Arc::new(schema)))
}

fn remove_alias_result_metadata(mut expression: Expr) -> Result<Transformed<Expr>> {
    // Nonliteral physical aliases do not apply their copied result metadata.
    if let Expr::Alias(alias) = &mut expression
        && let Some(metadata) = &mut alias.metadata
    {
        let mut retained = metadata.to_hashmap();
        retained.retain(|key, _| is_arrow_extension_metadata_key(key));
        if retained.len() != metadata.len() {
            *metadata = retained.into();
            return Ok(Transformed::yes(expression));
        }
    }
    Ok(Transformed::no(expression))
}

fn align_union_input_metadata(
    input: Arc<LogicalPlan>,
    union_schema: &DFSchema,
) -> Result<Arc<LogicalPlan>> {
    let mut changed = false;
    let columns = input
        .schema()
        .iter()
        .zip(union_schema.fields())
        .map(|((qualifier, field), target)| {
            let column = Expr::from((qualifier, field));
            let mut metadata = field.metadata().clone();
            metadata.retain(|key, value| {
                is_arrow_extension_metadata_key(key) || target.metadata().get(key) == Some(value)
            });
            if metadata == *field.metadata() {
                column
            } else {
                changed = true;
                set_result_metadata(column, metadata.clone().into_iter().collect())
                    .alias_qualified_with_metadata(
                        qualifier.cloned(),
                        field.name(),
                        Some(metadata.into()),
                    )
            }
        })
        .collect::<Vec<_>>();
    if !changed {
        return Ok(input);
    }
    Ok(Arc::new(
        LogicalPlanBuilder::from(input.as_ref().clone())
            .project(columns)?
            .build()?,
    ))
}

// Keep callers on SparkQueryPlanner so required-order safeguards also apply.
struct SparkExtensionPlanner;

#[async_trait]
impl ExtensionPlanner for SparkExtensionPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session_state: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let plan: Arc<dyn ExecutionPlan> = if let Some(window) =
            node.as_any().downcast_ref::<SparkSignedRangeWindowNode>()
        {
            let [input] = physical_inputs else {
                return internal_err!("SparkSignedRangeWindow requires exactly one physical input");
            };
            plan_signed_range_window(window, Arc::clone(input), session_state, planning_ctx)?
        } else if let Some(provenance) = node.as_any().downcast_ref::<ProjectionRowErrorNode>() {
            let [input] = physical_inputs else {
                return internal_err!(
                    "Projection row-error provenance requires exactly one physical input"
                );
            };
            match provenance {
                ProjectionRowErrorNode::InputSortBoundary(_) => {
                    if let Some(sort) = input.downcast_ref::<SortExec>() {
                        Arc::new(InputSortBoundaryExec::new(sort.clone()))
                    } else {
                        // shortcut: protect retained sorts; restore removed sorts when their live specification is retained.
                        Arc::clone(input)
                    }
                }
                ProjectionRowErrorNode::PrefixProducer(_) => {
                    let Some(projection) = input.downcast_ref::<ProjectionExec>() else {
                        return internal_err!(
                            "A row-error prefix producer must be a computed projection"
                        );
                    };
                    if projection.schema().fields() != node.schema().fields() {
                        return internal_err!(
                            "A row-error prefix producer changed its bound output fields"
                        );
                    }
                    Arc::new(projection.clone().with_row_error_prefix(true))
                }
            }
        } else if let Some(partition_id) = node.as_any().downcast_ref::<SparkPartitionIdNode>() {
            let [input] = physical_inputs else {
                return internal_err!("SparkPartitionIdExec requires exactly one physical input");
            };
            Arc::new(SparkPartitionIdExec::try_new(
                input.clone(),
                partition_id.column_name(),
                node.schema().inner().clone(),
            )?)
        } else if let Some(monotonic_id) = node.as_any().downcast_ref::<MonotonicIdNode>() {
            let [input] = physical_inputs else {
                return internal_err!("MonotonicIdExec requires exactly one physical input");
            };
            Arc::new(MonotonicIdExec::try_new(
                input.clone(),
                monotonic_id.column_name(),
                node.schema().inner().clone(),
            )?)
        } else if let Some(distribution) = node.as_any().downcast_ref::<RequiredDistributionNode>()
        {
            let [input] = physical_inputs else {
                return internal_err!("RequiredDistribution requires exactly one physical input");
            };
            let keys = distribution
                .keys()
                .iter()
                .map(|key| {
                    create_physical_expr(
                        key,
                        node.schema(),
                        session_state.execution_props(),
                        planning_ctx,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            // An explicit SQL distribution must survive without a downstream hash consumer.
            Arc::new(OutputRequirementExec::new(
                input.clone(),
                None,
                Distribution::KeyPartitioned(keys),
                None,
            ))
        } else if let Some(sort) = node.as_any().downcast_ref::<SortWithinPartitionsNode>() {
            let [input] = physical_inputs else {
                return internal_err!("SortExec requires exactly one physical input");
            };
            let expr = create_physical_sort_exprs(
                sort.sort_expr(),
                node.schema(),
                session_state.execution_props(),
                planning_ctx,
            )?;
            let Some(ordering) = LexOrdering::new(expr) else {
                return internal_err!("SortExec requires at least one sort expression");
            };
            Arc::new(
                SortExec::new(ordering, input.clone())
                    .with_fetch(sort.fetch())
                    .with_preserve_partitioning(true),
            )
        } else if let Some(sort) = node.as_any().downcast_ref::<RequiredSortNode>() {
            let [input] = physical_inputs else {
                return internal_err!("RequiredSort requires exactly one physical input");
            };
            let expr = create_physical_sort_exprs(
                sort.sort_expr(),
                node.schema(),
                session_state.execution_props(),
                planning_ctx,
            )?;
            let Some(ordering) = LexOrdering::new(expr) else {
                return internal_err!("RequiredSort requires at least one sort expression");
            };
            let physical = SortExec::new(ordering, input.clone())
                .with_fetch(sort.fetch())
                .with_preserve_partitioning(sort.preserve_partitioning());
            let requirements = OrderingRequirements::from(physical.expr().clone());
            let distribution = physical
                .input_distribution_requirements()
                .into_per_child()
                .swap_remove(0);
            Arc::new(OutputRequirementExec::new(
                Arc::new(physical),
                Some(requirements),
                distribution,
                sort.fetch(),
            ))
        } else if let Some(rename) = node.as_any().downcast_ref::<OrderedScanRename>() {
            let [input] = physical_inputs else {
                return internal_err!("OrderedScanRename requires exactly one physical input");
            };
            rename.plan(Arc::clone(input))?
        } else {
            return Ok(None);
        };
        Ok(Some(plan))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::{FunctionalDependence, FunctionalDependencies, TableReference};
    use datafusion_expr::{EmptyRelation, lit, logical_plan::table_scan};

    use super::*;

    #[test]
    fn ordered_scan_rename_metadata_matches_standard_projection() -> Result<()> {
        let input = Schema::new_with_metadata(
            (0..64)
                .map(|index| {
                    Field::new(
                        format!("c{index}"),
                        if index % 2 == 0 {
                            DataType::Int64
                        } else {
                            DataType::Utf8View
                        },
                        index % 3 == 0,
                    )
                    .with_metadata(HashMap::from([("source_field".into(), index.to_string())]))
                })
                .collect::<Vec<_>>(),
            HashMap::from([("source".into(), "wide".into())]),
        );
        let scan =
            Arc::new(table_scan(Some("wide"), &input, Some((0..64).rev().collect()))?.build()?);
        let aliases = scan
            .schema()
            .columns()
            .into_iter()
            .enumerate()
            .map(|(index, column)| {
                Expr::Column(column).alias_qualified(
                    (index % 2 == 0).then(|| TableReference::bare("output")),
                    format!("renamed{index}"),
                )
            })
            .collect::<Vec<_>>();
        let expected = Projection::try_new(aliases.clone(), Arc::clone(&scan))?;
        let stale = Projection::try_new_with_schema(
            aliases.clone(),
            Arc::clone(&scan),
            Arc::clone(scan.schema()),
        )?;
        assert_eq!(
            rebuild_ordered_scan_rename_schema(&stale)?,
            Some(Arc::clone(&expected.schema))
        );
        let actual = align_result_metadata_for_execution(LogicalPlan::Projection(stale))?;
        assert_eq!(actual.schema(), &expected.schema);
        assert_eq!(actual, LogicalPlan::Projection(expected));

        let LogicalPlan::TableScan(mut dependent) = scan.as_ref().clone() else {
            return internal_err!("Expected a table scan");
        };
        let mut filtered = dependent.clone();
        filtered.filters.push(lit(true));
        dependent.projected_schema = Arc::new(
            dependent
                .projected_schema
                .as_ref()
                .clone()
                .with_functional_dependencies(FunctionalDependencies::new(vec![
                    FunctionalDependence::new(vec![0], vec![1], true),
                ]))?,
        );
        for input in [filtered, dependent] {
            let projection =
                Projection::try_new(aliases.clone(), Arc::new(LogicalPlan::TableScan(input)))?;
            assert!(rebuild_ordered_scan_rename_schema(&projection)?.is_none());
            let expected = LogicalPlan::Projection(projection);
            let actual = align_result_metadata_for_execution(expected.clone())?;
            assert_eq!(actual.schema(), expected.schema());
            assert_eq!(actual, expected);
        }

        let mut with_metadata = aliases;
        let Expr::Alias(first) = &mut with_metadata[0] else {
            return internal_err!("Expected a column rename");
        };
        let extension = HashMap::from([("ARROW:extension:name".into(), "dar.test".into())]);
        let mut extras = extension.clone();
        extras.insert("note".into(), "marked by the alias".into());
        first.metadata = Some(extras.into());
        let fallback = Projection::try_new(with_metadata.clone(), Arc::clone(&scan))?;
        assert!(rebuild_ordered_scan_rename_schema(&fallback)?.is_none());
        let Expr::Alias(first) = &mut with_metadata[0] else {
            return internal_err!("Expected a column rename");
        };
        first.metadata = Some(extension.into());
        let expected = Projection::try_new(with_metadata, scan)?;
        let actual = align_result_metadata_for_execution(LogicalPlan::Projection(fallback))?;
        assert_eq!(actual.schema(), &expected.schema);
        assert_eq!(actual, LogicalPlan::Projection(expected));
        Ok(())
    }

    #[test]
    fn arrow_extension_metadata_keeps_the_input_plan() -> Result<()> {
        let plan_with_metadata = |metadata: HashMap<String, String>| -> Result<Arc<LogicalPlan>> {
            let schema = Schema::new(vec![
                Field::new(
                    "r",
                    DataType::Struct(vec![Field::new("x", DataType::Int32, false)].into()),
                    false,
                )
                .with_metadata(metadata),
            ]);
            Ok(Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(DFSchema::try_from(schema)?),
            })))
        };
        let source = plan_with_metadata(HashMap::from([
            ("ARROW:extension:name".into(), "dar.struct".into()),
            ("ARROW:extension:metadata".into(), "{}".into()),
        ]))?;
        let other = plan_with_metadata(HashMap::from([("owner".into(), "right".into())]))?;
        let union = Union::try_new(vec![source.clone(), other])?;
        // DataFusion merges non-conflicting keys from both inputs.
        let mut expected = source.schema().field(0).metadata().clone();
        expected.insert("owner", "right");
        assert_eq!(union.schema.field(0).metadata(), &expected);
        let aligned = align_union_input_metadata(source.clone(), &union.schema)?;
        assert!(Arc::ptr_eq(&aligned, &source));
        // Keep type metadata even if the target has no extension declaration.
        let plain = plan_with_metadata(HashMap::new())?;
        let aligned = align_union_input_metadata(source.clone(), plain.schema())?;
        assert!(Arc::ptr_eq(&aligned, &source));
        Ok(())
    }
}
