// Modified from Sail v0.7.1 for the Delta reader experiment. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md in the host repository.
use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::catalog::TableFunctionArgs;
use datafusion::datasource::{TableProvider, provider_as_source, source_as_provider};
use datafusion_common::{Column, DFSchema, ScalarValue, TableReference};
use datafusion_expr::{
    Expr, LogicalPlan, LogicalPlanBuilder, Projection, ScalarUDF, TableSource, cast, col, lit,
};
use rand::{RngExt, rng};
use sail_common::spec;
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_common_datafusion::rename::logical_plan::rename_logical_plan;
use sail_common_datafusion::rename::table_provider::RenameTableProvider;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::math::random::Random;
use sail_function::scalar::spark_known_not_null::SparkKnownNotNull;

use crate::error::{PlanError, PlanResult};
use crate::function::{get_built_in_table_function, is_built_in_generator_function};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

const SAMPLE_ROUNDING_EPSILON: f64 = 1e-6;

impl PlanResolver<'_> {
    /// Resolves a named table or view reference into a logical plan node.
    /// Looks up the name in the catalog and produces the appropriate plan
    /// depending on whether it's a table, view, or temporary view.
    pub(super) async fn resolve_query_read_named_table(
        &self,
        table: spec::ReadNamedTable,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::ReadNamedTable {
            name,
            temporal,
            sample,
            options,
        } = table;

        // ponytail: registered-table SELECT probe; format paths, options, time travel,
        // and sampling need a deliberate adapter before supporting them.
        if temporal.is_some() || sample.is_some() || !options.is_empty() {
            return Err(PlanError::unsupported("table modifiers"));
        }
        sail_sql_analyzer::query::reject_direct_format_path(&name)?;
        let table_reference = self.resolve_table_reference(&name)?;
        if let Some(cte) = state.get_cte(&table_reference) {
            return Ok(cte.clone());
        }
        // Ask the selected schema for the exact spelling first. A host can
        // register distinct providers whose names differ only in case.
        let schema = self
            .ctx
            .state_ref()
            .read()
            .schema_for_ref(table_reference.clone())?;
        let requested = table_reference.table();
        let missing =
            || datafusion_common::DataFusionError::Plan(format!("No table named '{requested}'"));
        let provider = if let Some(provider) = schema.table(requested).await? {
            provider
        } else {
            let mut matches = schema
                .table_names()
                .into_iter()
                .filter(|name| name.eq_ignore_ascii_case(requested));
            let name = matches.next().ok_or_else(missing)?;
            if matches.next().is_some() {
                return Err(PlanError::analysis(format!(
                    "[AMBIGUOUS_REFERENCE] multiple registered tables match {requested:?}"
                )));
            }
            schema.table(&name).await?.ok_or_else(missing)?
        };
        self.resolve_table_provider_with_rename(
            provider,
            table_reference,
            None,
            vec![],
            None,
            state,
        )
    }

    pub(super) async fn resolve_query_read_dynamic_table(
        &self,
        table: spec::ReadDynamicTable,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::ReadDynamicTable {
            name,
            sample,
            options,
        } = table;
        let schema = Arc::new(DFSchema::empty());
        let resolved = self.resolve_expression(name, &schema, state).await?;
        let name_str = self.evaluate_identifier_expr(resolved)?;
        let name = sail_sql_analyzer::expression::from_ast_object_name(
            sail_sql_analyzer::parser::parse_object_name(&name_str)?,
        )?;
        self.resolve_query_read_named_table(
            spec::ReadNamedTable {
                name,
                temporal: None,
                sample,
                options,
            },
            state,
        )
        .await
    }

    /// Apply TABLESAMPLE clause to a LogicalPlan
    pub(super) async fn apply_table_sample(
        &self,
        plan: LogicalPlan,
        table_sample: spec::TableSample,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::TableSample { method, seed } = table_sample;

        // Convert TableSampleMethod to sample bounds
        let (lower_bound, upper_bound) = match method {
            spec::TableSampleMethod::Percent { value } => {
                let percent = self.evaluate_sample_expr_to_f64(value, state).await?;
                let fraction = percent / 100.0;
                if !(-SAMPLE_ROUNDING_EPSILON..=1.0 + SAMPLE_ROUNDING_EPSILON).contains(&fraction) {
                    return Err(PlanError::invalid(format!(
                        "Sampling fraction ({fraction}) must be on interval [0, 1]"
                    )));
                }
                (0.0, fraction)
            }
            spec::TableSampleMethod::Rows { value: _ } => {
                return Err(PlanError::todo("TABLESAMPLE with ROWS"));
            }
            spec::TableSampleMethod::Bucket {
                numerator,
                denominator,
            } => {
                let fraction = numerator as f64 / denominator as f64;
                if !(-SAMPLE_ROUNDING_EPSILON..=1.0 + SAMPLE_ROUNDING_EPSILON).contains(&fraction) {
                    return Err(PlanError::invalid(format!(
                        "Sampling fraction ({fraction}) must be on interval [0, 1]"
                    )));
                }
                (0.0, fraction)
            }
        };

        // Use random seed if not provided
        let seed: i64 = seed.unwrap_or_else(|| {
            let mut r = rng();
            r.random::<i64>()
        });

        // Keep the existing Bernoulli filter used by SQL TABLESAMPLE.
        let name = state.register_field_name("rand_value");
        let columns = plan
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        let random = ScalarUDF::from(Random::new())
            .call(vec![lit(seed)])
            .alias(&name);
        Ok(LogicalPlanBuilder::from(plan)
            .project(columns.iter().cloned().chain([random]).collect::<Vec<_>>())?
            .filter(col(&name).lt(lit(upper_bound)))?
            .filter(col(&name).gt_eq(lit(lower_bound)))?
            .project(columns)?
            .build()?)
    }

    /// Evaluate a sample expression to get a float value.
    /// Resolves the spec expression using an empty schema and uses [LiteralEvaluator]
    /// to support constant expressions beyond just literals.
    async fn evaluate_sample_expr_to_f64(
        &self,
        expr: spec::Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<f64> {
        let schema = Arc::new(DFSchema::empty());
        let resolved = self.resolve_expression(expr, &schema, state).await?;
        let cast_expr = Expr::Cast(datafusion_expr::expr::Cast::new(
            Box::new(resolved),
            DataType::Float64,
        ));
        let evaluator = LiteralEvaluator::new();
        let scalar = evaluator
            .evaluate(&cast_expr)
            .map_err(|e| PlanError::invalid(e.to_string()))?;
        match scalar {
            ScalarValue::Float64(Some(v)) => Ok(v),
            _ => Err(PlanError::invalid(
                "TABLESAMPLE requires a numeric expression",
            )),
        }
    }

    pub(super) async fn resolve_query_read_udtf(
        &self,
        udtf: spec::ReadUdtf,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let mut scope = state.enter_config_scope();
        let state = scope.state();
        state.config_mut().arrow_allow_large_var_types = true;
        let spec::ReadUdtf {
            name,
            arguments,
            named_arguments,
            options,
        } = udtf;
        if !options.is_empty() {
            return Err(PlanError::todo("ReadType::UDTF options"));
        }
        let Ok(function_name) = <Vec<String>>::from(name).one() else {
            return Err(PlanError::unsupported("qualified table function name"));
        };
        let canonical_function_name = function_name.to_ascii_lowercase();
        if is_built_in_generator_function(&canonical_function_name) {
            let expr = spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare(function_name),
                arguments,
                named_arguments,
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            });
            let plan = self.resolve_query_project(None, vec![expr], state).await?;
            if canonical_function_name != "variant_explode" {
                return Ok(plan);
            }

            // Each emitted VARIANT entry has a position and a value. JSON null
            // is a value inside VARIANT. A SQL NULL input emits no entries.
            let fields = plan
                .schema()
                .iter()
                .enumerate()
                .map(|(index, (qualifier, field))| {
                    let column = Expr::from((qualifier, field));
                    if index == 1 || !field.is_nullable() {
                        column
                    } else {
                        let metadata =
                            (!field.metadata().is_empty()).then(|| field.as_ref().into());
                        ScalarUDF::from(SparkKnownNotNull::new())
                            .call(vec![column])
                            .alias_qualified_with_metadata(
                                qualifier.cloned(),
                                field.name(),
                                metadata,
                            )
                    }
                })
                .collect();
            Ok(LogicalPlan::Projection(Projection::try_new(
                fields,
                Arc::new(plan),
            )?))
        } else {
            if !named_arguments.is_empty() {
                return Err(PlanError::unsupported("named table function arguments"));
            }
            let schema = Arc::new(DFSchema::empty());
            let arguments = self.resolve_expressions(arguments, &schema, state).await?;
            let table_function = match get_built_in_table_function(&canonical_function_name) {
                Ok(f) => f,
                _ if !self.allow_host_functions => {
                    return Err(PlanError::unsupported(
                        "host table functions in metadata queries",
                    ));
                }
                _ => match self.ctx.table_function(&canonical_function_name) {
                    Ok(f) => f,
                    _ => {
                        return Err(PlanError::unsupported(format!(
                            "unknown table function: {function_name}"
                        )));
                    }
                },
            };
            let session_state = self.ctx.state();
            let table_provider = table_function.create_table_provider_with_args(
                TableFunctionArgs::new(&arguments, &session_state),
            )?;
            self.resolve_table_provider_with_rename(
                table_provider,
                function_name,
                None,
                vec![],
                None,
                state,
            )
        }
    }

    pub(super) fn resolve_table_provider_with_rename(
        &self,
        table_provider: Arc<dyn TableProvider>,
        table_reference: impl Into<TableReference>,
        projection: Option<Vec<usize>>,
        filters: Vec<datafusion_expr::expr::Expr>,
        fetch: Option<usize>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        self.resolve_table_source_with_rename(
            provider_as_source(table_provider),
            table_reference,
            projection,
            filters,
            fetch,
            state,
        )
    }

    /// Scan a table source with registered field names, its TIMESTAMP columns annotated with
    /// the session time zone.
    pub(super) fn resolve_table_source_with_rename(
        &self,
        table_source: Arc<dyn TableSource>,
        table_reference: impl Into<TableReference>,
        projection: Option<Vec<usize>>,
        filters: Vec<datafusion_expr::expr::Expr>,
        fetch: Option<usize>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let (table_source, metadata) = if let Some(adapter) = &self.file_metadata_adapter {
            match source_as_provider(&table_source)
                .ok()
                .map(|provider| adapter(provider))
                .transpose()?
                .flatten()
            {
                Some(table) => (
                    provider_as_source(table.provider),
                    Some((table.file_path_column, table.file_name_column)),
                ),
                None => (table_source, None),
            }
        } else {
            (table_source, None)
        };
        let schema = table_source.schema();

        let has_duplicates = {
            let mut seen = HashSet::new();
            schema.fields().iter().any(|f| !seen.insert(f.name()))
        };

        let table_source: Arc<dyn TableSource> = if has_duplicates {
            // Preserve existing behavior by wrapping the underlying TableProvider with renaming,
            // but only if this TableSource is DataFusion's DefaultTableSource.
            // TODO: support duplicate column names for other `TableSource` implementations
            let provider = source_as_provider(&table_source).map_err(|e| {
                PlanError::unsupported(format!(
                    "duplicate column names require DefaultTableSource-backed TableProvider: {e}"
                ))
            })?;
            let names = state.register_source_fields(schema.fields(), metadata);
            provider_as_source(Arc::new(RenameTableProvider::try_new(provider, names)?))
        } else {
            table_source
        };

        let table_scan = LogicalPlan::TableScan(
            datafusion_expr::logical_plan::TableScanBuilder::new(table_reference, table_source)
                .with_projection(projection)
                .with_filters(filters)
                .with_fetch(fetch)
                .build()?,
        );

        let plan = if !has_duplicates {
            let names = state.register_source_fields(table_scan.schema().fields(), metadata);
            rename_logical_plan(table_scan, &names)?
        } else {
            table_scan
        };
        self.annotate_with_session_time_zone(plan)
    }

    /// Spark evaluates every TIMESTAMP in the session time zone, but a source can annotate
    /// its columns with another zone, such as UTC for Delta. Relabel them, including nested
    /// fields, with the session zone so zone-dependent functions see it. The stored instants
    /// do not change.
    fn annotate_with_session_time_zone(&self, plan: LogicalPlan) -> PlanResult<LogicalPlan> {
        let timezone = &self.config.session_timezone;
        let mut annotated = false;
        let expr = plan
            .schema()
            .iter()
            .map(|(qualifier, field)| {
                let column = Expr::Column(Column::from((qualifier, field)));
                match session_time_zone_type(field.data_type(), timezone) {
                    Some(data_type) => {
                        annotated = true;
                        cast(column, data_type).alias_qualified(qualifier.cloned(), field.name())
                    }
                    None => column,
                }
            })
            .collect::<Vec<_>>();
        if !annotated {
            return Ok(plan);
        }
        Ok(LogicalPlan::Projection(Projection::try_new(
            expr,
            Arc::new(plan),
        )?))
    }
}

/// The type with each TIMESTAMP that names a zone other than `timezone` annotated with
/// `timezone`, or `None` when no such TIMESTAMP occurs. TIMESTAMP values are found inside
/// lists, maps and structs; other encodings, such as dictionaries, are left unchanged.
fn session_time_zone_type(data_type: &DataType, timezone: &Arc<str>) -> Option<DataType> {
    let field = |field: &FieldRef| {
        session_time_zone_type(field.data_type(), timezone)
            .map(|data_type| Arc::new(field.as_ref().clone().with_data_type(data_type)))
    };
    match data_type {
        DataType::Timestamp(unit, Some(zone)) if zone != timezone => {
            Some(DataType::Timestamp(*unit, Some(Arc::clone(timezone))))
        }
        DataType::List(item) => field(item).map(DataType::List),
        DataType::LargeList(item) => field(item).map(DataType::LargeList),
        DataType::FixedSizeList(item, size) => {
            field(item).map(|item| DataType::FixedSizeList(item, *size))
        }
        DataType::Map(entries, sorted) => {
            field(entries).map(|entries| DataType::Map(entries, *sorted))
        }
        DataType::Struct(fields) => {
            let annotated = fields.iter().map(field).collect::<Vec<_>>();
            annotated.iter().any(Option::is_some).then(|| {
                DataType::Struct(
                    fields
                        .iter()
                        .zip(annotated)
                        .map(|(field, annotated)| annotated.unwrap_or_else(|| Arc::clone(field)))
                        .collect(),
                )
            })
        }
        _ => None,
    }
}
