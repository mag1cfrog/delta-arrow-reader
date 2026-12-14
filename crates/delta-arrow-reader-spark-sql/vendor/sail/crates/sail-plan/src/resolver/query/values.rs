use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_expr::create_physical_expr;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::{DFSchema, DFSchemaRef, plan_datafusion_err};
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::{
    Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Projection, Volatility, cast,
};
use sail_common::spec;
use sail_common_datafusion::literal::LiteralEvaluator;

use crate::error::{PlanError, PlanResult};
use crate::expression_errors::{is_locally_evaluable, prune_null_divisor};
use crate::function::common::without_metadata_annotations;
use crate::function::numeric_coercion::common_numeric_type;
use crate::function::result_coercion::coerce_to_temporal;
use crate::function::temporal_coercion::date_timestamp_common_type;
use crate::resolver::PlanResolver;
use crate::resolver::interval_qualifier::{IntervalOperand, IntervalQualifier};
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) async fn resolve_query_values(
        &self,
        values: Vec<Vec<spec::Expr>>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let schema = Arc::new(DFSchema::empty());
        // Spark widens each column's interval qualifier over its rows (#1152).
        let mut column_operands: Vec<Vec<IntervalOperand>> = vec![];
        let values: Vec<Vec<Expr>> = async {
            let mut results: Vec<Vec<Expr>> = Vec::with_capacity(values.len());
            for value in values {
                let mut row = Vec::with_capacity(value.len());
                for (column, cell) in value.into_iter().enumerate() {
                    let named = self.resolve_named_expression(cell, &schema, state).await?;
                    if column_operands.len() <= column {
                        column_operands.push(vec![]);
                    }
                    column_operands[column].push(IntervalOperand::of(
                        &named.expr,
                        named.interval_qualifier,
                        &schema,
                    ));
                    row.push(named.expr);
                }
                results.push(row);
            }
            // Column coercion indexes rows before the native builder validates their widths.
            let columns = results.first().map_or(0, Vec::len);
            for (index, row) in results.iter().enumerate() {
                if row.len() != columns {
                    return Err(plan_datafusion_err!(
                        "Inconsistent data length across values list: got {} values in row {} but expected {}",
                        row.len(), index, columns
                    ).into());
                }
            }
            Self::coerce_values_decimal_columns(&mut results, &schema)?;
            self.coerce_values_date_timestamp_columns(&mut results, &schema)?;
            let _nan_column_indices = Self::resolve_values_nan_types(&mut results, &schema)?;
            let _map_column_indices = Self::resolve_values_map_types(&mut results, &schema)?;
            Ok::<_, PlanError>(results)
        }
        .await?;
        let mut plan = LogicalPlanBuilder::values(values)?.build()?;
        if let LogicalPlan::Values(values) = &mut plan {
            let session = self.ctx.state();
            let simplifier = ExprSimplifier::new(
                SimplifyContext::builder()
                    .with_schema(Arc::clone(&schema))
                    .with_config_options(Arc::clone(session.config_options()))
                    .build(),
            );
            let mut prepared_constants = Vec::new();
            // Prepare all cells before evaluating any so admission errors keep their precedence.
            for expr in values.values.iter().flatten() {
                if !is_locally_evaluable(expr, false)?
                    || expr.exists(|node| {
                        Ok(match node {
                            Expr::ScalarFunction(function) => {
                                function.func.signature().volatility != Volatility::Immutable
                                    || !function.func.inner().supports_constant_folding()
                            }
                            Expr::HigherOrderFunction(function) => {
                                function.func.signature().volatility != Volatility::Immutable
                            }
                            _ => false,
                        })
                    })?
                {
                    continue;
                }
                let coerced = simplifier.coerce(expr.clone(), &schema)?;
                // Validate input types before a NULL divisor can discard a fallible cast.
                let original = create_physical_expr(
                    &coerced,
                    &schema,
                    session.execution_props(),
                    &Default::default(),
                )?;
                let pruned = coerced.transform_down(|expr| prune_null_divisor(expr, &schema))?;
                prepared_constants.push(if pruned.transformed {
                    create_physical_expr(
                        &pruned.data,
                        &schema,
                        session.execution_props(),
                        &Default::default(),
                    )?
                } else {
                    original
                });
            }
            let evaluator = LiteralEvaluator::new();
            // Inline constants fail during analysis even when outer operators discard their rows.
            for expr in prepared_constants {
                evaluator
                    .evaluate_physical(expr.as_ref())
                    .map_err(|error| {
                        error.context("[INVALID_INLINE_TABLE.FAILED_SQL_EXPRESSION_EVALUATION]")
                    })?;
            }
            let fields = values
                .schema
                .fields()
                .iter()
                .enumerate()
                .map(|(column, field)| {
                    let nullable = values.values.iter().try_fold(false, |nullable, row| {
                        Ok::<_, datafusion_common::DataFusionError>(
                            nullable || row[column].nullable(&schema)?,
                        )
                    })?;
                    Ok::<_, datafusion_common::DataFusionError>(
                        field.as_ref().clone().with_nullable(nullable),
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            values.schema = Arc::new(DFSchema::from_unqualified_fields(
                fields.into(),
                values.schema.metadata().clone(),
            )?);
        }
        let expr = plan
            .schema()
            .columns()
            .into_iter()
            .enumerate()
            .map(|(i, col)| {
                let field_id = state.register_field_name(format!("col{}", i + 1));
                let qualifier = column_operands
                    .get(i)
                    .and_then(|operands| IntervalQualifier::widen(operands.iter().copied()));
                state.set_interval_qualifier(&field_id, qualifier);
                Expr::Column(col).alias(field_id)
            })
            .collect::<Vec<_>>();
        Ok(LogicalPlan::Projection(Projection::try_new(
            expr,
            Arc::new(plan),
        )?))
    }

    fn coerce_values_decimal_columns(
        values: &mut [Vec<Expr>],
        schema: &DFSchemaRef,
    ) -> PlanResult<()> {
        let columns = values.first().map_or(0, Vec::len);
        for column in 0..columns {
            let types = values
                .iter()
                .map(|row| row[column].get_type(schema))
                .collect::<Result<Vec<_>, _>>()?;
            if !types.iter().any(|t| matches!(t, DataType::Decimal128(..))) {
                continue;
            }
            let target = common_numeric_type(&types, false).ok_or_else(|| {
                PlanError::invalid(format!(
                    "Incompatible VALUES Decimal input types: {types:?}"
                ))
            })?;
            for (row, source) in values.iter_mut().zip(types) {
                if source != target {
                    row[column] = cast(row[column].clone(), target.clone());
                }
            }
        }
        Ok(())
    }

    /// Combine DATE and timestamp cells at session midnight for LTZ, local midnight for NTZ.
    /// VALUES keeps its plain NTZ casts: a column is nullable only for a NULL cell (#1191).
    fn coerce_values_date_timestamp_columns(
        &self,
        values: &mut [Vec<Expr>],
        schema: &DFSchemaRef,
    ) -> PlanResult<()> {
        let columns = values.first().map_or(0, Vec::len);
        for column in 0..columns {
            let types = values
                .iter()
                .map(|row| row[column].get_type(schema))
                .collect::<Result<Vec<_>, _>>()?;
            let Some(target) = date_timestamp_common_type(&types, &self.config.session_timezone)
            else {
                continue;
            };
            for (row, source) in values.iter_mut().zip(types) {
                if source != target {
                    row[column] = if matches!(&target, DataType::Timestamp(_, None)) {
                        cast(row[column].clone(), target.clone())
                    } else {
                        coerce_to_temporal(row[column].clone(), &source, &target)?
                    };
                }
            }
        }
        Ok(())
    }

    fn resolve_values_nan_types(
        values: &mut Vec<Vec<Expr>>,
        schema: &DFSchemaRef,
    ) -> PlanResult<HashSet<usize>> {
        let mut nan_positions = HashSet::new();
        for value in values.iter() {
            value.iter().enumerate().for_each(|(idx, expr)| {
                if let Expr::Cast(cast) = without_metadata_annotations(expr)
                    && let Expr::Literal(sv, _) = without_metadata_annotations(&cast.expr)
                    && let Some(true) = sv
                        .try_as_str()
                        .flatten()
                        .map(|s| s.to_uppercase() == "NAN" && cast.field.data_type().is_numeric())
                {
                    nan_positions.insert(idx);
                }
            });
        }

        for idx in nan_positions.clone() {
            let override_types = values
                .iter()
                .map(|result| {
                    Ok(match result[idx].get_type(&schema)? {
                        DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8,
                        DataType::Float64 | DataType::Decimal128(..) | DataType::Decimal256(..) => {
                            DataType::Float64
                        }
                        _ => DataType::Float32,
                    })
                })
                .collect::<Result<Vec<_>, PlanError>>()?;

            let target_type = override_types
                .iter()
                .try_fold(false, |has_float64, t| match t {
                    DataType::Utf8 | DataType::LargeUtf8 => Err(PlanError::invalid(format!(
                        "Found incompatible types in column number {idx:?}"
                    ))),
                    DataType::Float64 | DataType::Decimal128(..) | DataType::Decimal256(..) => {
                        Ok(true)
                    }
                    _ => Ok(has_float64),
                })
                .map(|has_float64| {
                    if has_float64 {
                        DataType::Float64
                    } else {
                        DataType::Float32
                    }
                })?;

            for value in &mut *values {
                value[idx] = cast(value[idx].clone(), target_type.clone());
            }
        }

        Ok(nan_positions)
    }

    fn resolve_values_map_types(
        values: &mut Vec<Vec<Expr>>,
        schema: &DFSchemaRef,
    ) -> PlanResult<HashSet<usize>> {
        let mut map_positions = HashSet::new();
        for value in values.iter() {
            value.iter().enumerate().for_each(|(idx, expr)| {
                if matches!(expr.get_type(schema), Ok(DataType::Map(..))) {
                    map_positions.insert(idx);
                }
            });
        }

        for idx in map_positions.clone() {
            let override_types = values
                .iter()
                .map(|result| {
                    let cur_map_type = result[idx].get_type(&schema)?;
                    Ok(
                        if matches!(cur_map_type.clone(), DataType::Map(inner_type, _)
                        if matches!(inner_type.data_type(), DataType::Struct(fields)
                            if matches!(fields.first().map(|f| f.data_type()), Some(DataType::Null))
                        )) {
                            None
                        } else {
                            Some(cur_map_type)
                        },
                    )
                })
                .collect::<Result<Vec<_>, PlanError>>()?;

            if let Some(target_type) = override_types
                .into_iter()
                .flatten()
                .reduce(merge_map_value_nullability)
            {
                for value in &mut *values {
                    value[idx] = cast(value[idx].clone(), target_type.clone());
                }
            }
        }

        Ok(map_positions)
    }
}

fn merge_map_value_nullability(left: DataType, right: DataType) -> DataType {
    let (DataType::Map(left_entries, left_sorted), DataType::Map(right_entries, _)) =
        (&left, &right)
    else {
        return left;
    };
    let (DataType::Struct(left_fields), DataType::Struct(right_fields)) =
        (left_entries.data_type(), right_entries.data_type())
    else {
        return left;
    };
    let (Some(left_value), Some(right_value)) = (left_fields.get(1), right_fields.get(1)) else {
        return left;
    };
    let value_nullable = left_value.is_nullable() || right_value.is_nullable();
    if value_nullable == left_value.is_nullable() {
        return left;
    }
    let Some(left_key) = left_fields.first() else {
        return left;
    };
    let fields = vec![
        left_key.clone(),
        Arc::new(left_value.as_ref().clone().with_nullable(value_nullable)),
    ]
    .into();
    DataType::Map(
        Arc::new(
            left_entries
                .as_ref()
                .clone()
                .with_data_type(DataType::Struct(fields)),
        ),
        *left_sorted,
    )
}
