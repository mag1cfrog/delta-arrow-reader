//! Parquet-to-Arrow schema alignment and recursive batch reshaping.

use std::sync::Arc;

use arrow::{
    array::{Array, ArrayRef, ListArray, MapArray, StructArray, make_array, new_null_array},
    compute::cast,
    datatypes::{DataType, Field, Fields, SchemaRef, TimeUnit},
    record_batch::{RecordBatch, RecordBatchOptions},
};
use parquet::{
    arrow::PARQUET_FIELD_ID_META_KEY,
    basic::{ConvertedType, LogicalType, Repetition},
    schema::types::{SchemaDescriptor, Type, TypePtr},
};

#[derive(Clone)]
pub(super) struct ParquetSchemaAlignment {
    target_schema: SchemaRef,
    projected_roots: Vec<usize>,
    target_column_plans: Vec<TargetColumnPlan>,
    pub(super) needs_batch_reshape: bool,
}

#[derive(Clone)]
enum TargetColumnPlan {
    ProjectedStreamColumn {
        stream_index: usize,
        field_plan: FieldPlan,
    },
    Null,
}

#[derive(Clone)]
enum FieldPlan {
    Identity,
    Cast {
        target_type: DataType,
    },
    Struct {
        child_plans: Vec<StructChildPlan>,
    },
    List {
        element_plan: Box<FieldPlan>,
    },
    Map {
        key_plan: Box<FieldPlan>,
        value_plan: Box<FieldPlan>,
    },
}

impl FieldPlan {
    fn is_identity(&self) -> bool {
        matches!(self, Self::Identity)
    }
}

#[derive(Clone)]
enum StructChildPlan {
    ProjectedChild {
        child_index: usize,
        field_plan: FieldPlan,
    },
    Null,
}

#[derive(Clone)]
struct RootMatch {
    parquet_root_index: usize,
    field_plan: FieldPlan,
}

impl ParquetSchemaAlignment {
    pub(super) fn projected_roots(&self) -> impl Iterator<Item = usize> + '_ {
        self.projected_roots.iter().copied()
    }

    /// Target fields and the file roots selected by the data reader, excluding null fills.
    pub(super) fn matched_root_fields(&self) -> impl Iterator<Item = (&Field, usize)> {
        self.target_schema
            .fields()
            .iter()
            .zip(&self.target_column_plans)
            .filter_map(|(field, plan)| match plan {
                TargetColumnPlan::ProjectedStreamColumn { stream_index, .. } => {
                    Some((field.as_ref(), self.projected_roots[*stream_index]))
                }
                TargetColumnPlan::Null => None,
            })
    }

    pub(super) fn reshape_batch_to_target_schema(
        &self,
        batch: RecordBatch,
    ) -> Result<RecordBatch, delta_kernel::KernelError> {
        let columns = self
            .target_column_plans
            .iter()
            .zip(self.target_schema.fields())
            .map(|(column_plan, field)| match column_plan {
                TargetColumnPlan::ProjectedStreamColumn {
                    stream_index,
                    field_plan,
                } => reshape_array_to_target_field(
                    Arc::clone(batch.column(*stream_index)),
                    field,
                    field_plan,
                ),
                TargetColumnPlan::Null => Ok(new_null_array(field.data_type(), batch.num_rows())),
            })
            .collect::<Result<Vec<ArrayRef>, _>>()?;

        // Empty projections still carry rows, including before deletion-vector masking.
        RecordBatch::try_new_with_options(
            Arc::clone(&self.target_schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )
        .map_err(delta_kernel::KernelError::from)
    }
}

pub(super) fn build_schema_alignment(
    parquet_schema: &SchemaDescriptor,
    parquet_arrow_schema: &SchemaRef,
    target_schema: SchemaRef,
) -> Result<ParquetSchemaAlignment, delta_kernel::KernelError> {
    let root_matches = target_schema
        .fields()
        .iter()
        .map(|target_field| {
            match_target_field_to_parquet_root(
                target_field,
                parquet_schema.root_schema().get_fields(),
                parquet_arrow_schema,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut projected_roots = root_matches
        .iter()
        .filter_map(|root_match| {
            root_match
                .as_ref()
                .map(|root_match| root_match.parquet_root_index)
        })
        .collect::<Vec<_>>();
    projected_roots.sort_unstable();
    projected_roots.dedup();
    let target_column_plans = root_matches
        .iter()
        .zip(target_schema.fields())
        .map(|(root_match, target_field)| match root_match {
            Some(root_match) => projected_roots
                .iter()
                .position(|root| *root == root_match.parquet_root_index)
                .map(|stream_index| TargetColumnPlan::ProjectedStreamColumn {
                    stream_index,
                    field_plan: root_match.field_plan.clone(),
                })
                .ok_or_else(|| {
                    delta_kernel::KernelError::InternalError(
                        "matched Parquet root was not projected".into(),
                    )
                }),
            None if target_field.is_nullable() => Ok(TargetColumnPlan::Null),
            None => Err(delta_kernel::KernelError::MissingColumn(format!(
                "non-nullable target field '{}' is missing from the Parquet file",
                target_field.name()
            ))),
        })
        .collect::<Result<Vec<_>, _>>()?;
    let needs_batch_reshape = target_column_plans
        .iter()
        .zip(target_schema.fields())
        .enumerate()
        .any(
            |(target_index, (column_plan, target_field))| match column_plan {
                TargetColumnPlan::ProjectedStreamColumn {
                    stream_index,
                    field_plan,
                } => {
                    *stream_index != target_index
                        || !field_plan.is_identity()
                        || projected_roots
                            .get(*stream_index)
                            .and_then(|root| parquet_arrow_schema.fields().get(*root))
                            .is_none_or(|file_field| {
                                file_field.name() != target_field.name()
                                    || file_field.is_nullable() != target_field.is_nullable()
                            })
                }
                TargetColumnPlan::Null => true,
            },
        );

    Ok(ParquetSchemaAlignment {
        target_schema,
        projected_roots,
        target_column_plans,
        needs_batch_reshape,
    })
}

fn match_target_field_to_parquet_root(
    target_field: &Field,
    parquet_roots: &[TypePtr],
    parquet_arrow_schema: &SchemaRef,
) -> Result<Option<RootMatch>, delta_kernel::KernelError> {
    if let Some(field_id) = arrow_field_id(target_field)? {
        let matches = parquet_roots
            .iter()
            .enumerate()
            .filter_map(|(index, root)| (parquet_field_id(root) == Some(field_id)).then_some(index))
            .collect::<Vec<_>>();
        match matches.as_slice() {
            [index] => {
                return Ok(Some(RootMatch {
                    parquet_root_index: *index,
                    field_plan: build_matched_field_plan(
                        target_field,
                        parquet_arrow_schema.field(*index),
                        parquet_roots[*index].as_ref(),
                        target_field.name(),
                    )?,
                }));
            }
            [] => {}
            _ => {
                return Err(delta_kernel::KernelError::Schema(format!(
                    "multiple Parquet fields matched target field id {field_id}"
                )));
            }
        }
    }

    let Some((index, file_field)) = parquet_arrow_schema
        .fields()
        .iter()
        // Virtual columns are appended after the physical roots and cannot
        // supply a missing data field, even when their names happen to match.
        .take(parquet_roots.len())
        .enumerate()
        .find(|(_, file_field)| file_field.name() == target_field.name())
    else {
        return Ok(None);
    };

    Ok(Some(RootMatch {
        parquet_root_index: index,
        field_plan: build_matched_field_plan(
            target_field,
            file_field,
            parquet_roots[index].as_ref(),
            target_field.name(),
        )?,
    }))
}

fn build_matched_field_plan(
    target_field: &Field,
    file_field: &Field,
    parquet_field: &parquet::schema::types::Type,
    path: &str,
) -> Result<FieldPlan, delta_kernel::KernelError> {
    match (target_field.data_type(), file_field.data_type()) {
        (DataType::Struct(target_fields), DataType::Struct(file_fields)) => {
            build_matched_struct_field_plan(
                target_field,
                target_fields,
                file_field,
                file_fields,
                parquet_field,
                path,
            )
        }
        (DataType::List(target_element), DataType::List(file_element)) => {
            build_matched_list_field_plan(
                target_field,
                target_element,
                file_field,
                file_element,
                parquet_field,
                path,
            )
        }
        (DataType::Map(target_entries, target_ordered), DataType::Map(file_entries, _)) => {
            build_matched_map_field_plan(
                target_entries,
                *target_ordered,
                file_field,
                file_entries,
                parquet_field,
                path,
            )
        }
        _ => leaf_cast_plan(target_field.data_type(), file_field.data_type())
            .map(|target_type| match target_type {
                Some(target_type) => FieldPlan::Cast { target_type },
                None => FieldPlan::Identity,
            })
            .map_err(|()| {
                incompatible_parquet_type(path, target_field.data_type(), file_field.data_type())
            }),
    }
}

fn build_matched_map_field_plan(
    target_entries: &Arc<Field>,
    target_ordered: bool,
    file_field: &Field,
    file_entries: &Arc<Field>,
    parquet_field: &parquet::schema::types::Type,
    path: &str,
) -> Result<FieldPlan, delta_kernel::KernelError> {
    let (target_key, target_value) = map_entry_fields(target_entries, path)?;
    let (file_key, file_value) = map_entry_fields(file_entries, path)?;
    let key_plan = build_matched_field_plan(
        target_key,
        file_key,
        parquet_map_entry_field(parquet_field, path, 0)?,
        &format!("{path}.key"),
    )?;
    let value_plan = build_matched_field_plan(
        target_value,
        file_value,
        parquet_map_entry_field(parquet_field, path, 1)?,
        &format!("{path}.value"),
    )?;
    let target_type = DataType::Map(Arc::clone(target_entries), target_ordered);
    if file_field.data_type() != &target_type
        || !key_plan.is_identity()
        || !value_plan.is_identity()
    {
        Ok(FieldPlan::Map {
            key_plan: Box::new(key_plan),
            value_plan: Box::new(value_plan),
        })
    } else {
        Ok(FieldPlan::Identity)
    }
}

fn map_entry_fields<'a>(
    entries: &'a Field,
    path: &str,
) -> Result<(&'a Field, &'a Field), delta_kernel::KernelError> {
    let DataType::Struct(fields) = entries.data_type() else {
        return Err(delta_kernel::KernelError::Schema(format!(
            "target field '{path}' expected map entries struct but has type {}",
            entries.data_type()
        )));
    };
    if fields.len() != 2 {
        return Err(delta_kernel::KernelError::Schema(format!(
            "target field '{path}' expected map entries to contain key and value fields but found {}",
            fields.len()
        )));
    }
    Ok((fields[0].as_ref(), fields[1].as_ref()))
}

fn parquet_map_entry_field<'a>(
    parquet_field: &'a parquet::schema::types::Type,
    path: &str,
    entry_index: usize,
) -> Result<&'a parquet::schema::types::Type, delta_kernel::KernelError> {
    let parquet_children = parquet_field.get_fields();
    let Some(repeated_child) = parquet_children.first() else {
        return Err(delta_kernel::KernelError::Schema(format!(
            "target field '{path}' expected Parquet map entry metadata"
        )));
    };
    if parquet_children.len() != 1 {
        return Err(delta_kernel::KernelError::Schema(format!(
            "target field '{path}' expected one Parquet map entry child but found {}",
            parquet_children.len()
        )));
    }
    let entry_children = repeated_child.get_fields();
    if entry_children.len() != 2 {
        return Err(delta_kernel::KernelError::Schema(format!(
            "target field '{path}' expected Parquet map entry to contain two fields but found {}",
            entry_children.len()
        )));
    }
    entry_children
        .get(entry_index)
        .map(AsRef::as_ref)
        .ok_or_else(|| {
            delta_kernel::KernelError::Schema(format!(
                "target field '{path}' expected Parquet map entry key and value fields"
            ))
        })
}

fn build_matched_list_field_plan(
    target_field: &Field,
    target_element: &Arc<Field>,
    file_field: &Field,
    file_element: &Arc<Field>,
    parquet_field: &parquet::schema::types::Type,
    path: &str,
) -> Result<FieldPlan, delta_kernel::KernelError> {
    let element_path = format!("{path}.element");
    let element_plan = build_matched_field_plan(
        target_element,
        file_element,
        parquet_list_element_field(parquet_field, path)?,
        &element_path,
    )?;
    if file_field.data_type() != target_field.data_type() || !element_plan.is_identity() {
        Ok(FieldPlan::List {
            element_plan: Box::new(element_plan),
        })
    } else {
        Ok(FieldPlan::Identity)
    }
}

fn parquet_list_element_field<'a>(
    parquet_field: &'a Type,
    path: &str,
) -> Result<&'a Type, delta_kernel::KernelError> {
    let is_repeated = |field: &Type| {
        let info = field.get_basic_info();
        info.has_repetition() && info.repetition() == Repetition::REPEATED
    };
    // An unwrapped repeated primitive/struct is itself the element of an
    // implicit list. This also occurs inside legacy lists of lists.
    if is_repeated(parquet_field)
        && !matches!(
            parquet_field.get_basic_info().converted_type(),
            ConvertedType::LIST | ConvertedType::MAP | ConvertedType::MAP_KEY_VALUE
        )
    {
        return Ok(parquet_field);
    }
    let Type::GroupType { fields, .. } = parquet_field else {
        return Err(delta_kernel::KernelError::Schema(format!(
            "target field '{path}' expected a Parquet list group or repeated element"
        )));
    };
    if is_repeated(parquet_field)
        && parquet_field.get_basic_info().converted_type() == ConvertedType::LIST
    {
        return Err(delta_kernel::KernelError::Schema(format!(
            "target field '{path}' expected a required or optional Parquet list group"
        )));
    }
    let [repeated_child] = fields.as_slice() else {
        return Err(delta_kernel::KernelError::Schema(format!(
            "target field '{path}' expected one Parquet list child but found {}",
            fields.len()
        )));
    };
    if !is_repeated(repeated_child) {
        return Err(delta_kernel::KernelError::Schema(format!(
            "target field '{path}' expected a repeated Parquet list child"
        )));
    }
    let Type::GroupType { fields, .. } = repeated_child.as_ref() else {
        return Ok(repeated_child);
    };
    if fields.is_empty() {
        return Err(delta_kernel::KernelError::Schema(format!(
            "target field '{path}' expected a non-empty Parquet list element group"
        )));
    }
    let [element] = fields.as_slice() else {
        return Ok(repeated_child);
    };
    // Match parquet-rs's Arrow LIST decoder, including its nested-list
    // exceptions to the legacy one-field struct naming rule. Its generic
    // TypeVisitor does not implement those exceptions.
    let legacy_struct = repeated_child.name() == "array"
        || repeated_child.name().strip_suffix("_tuple") == Some(parquet_field.name());
    let info = repeated_child.get_basic_info();
    let annotated_list = info
        .logical_type_ref()
        .map_or(info.converted_type() == ConvertedType::LIST, |logical| {
            logical == &LogicalType::List
        });
    if legacy_struct && !annotated_list && !is_repeated(element) {
        return Ok(repeated_child);
    }
    Ok(element)
}

fn build_matched_struct_field_plan(
    target_field: &Field,
    target_fields: &Fields,
    file_field: &Field,
    file_fields: &Fields,
    parquet_field: &parquet::schema::types::Type,
    path: &str,
) -> Result<FieldPlan, delta_kernel::KernelError> {
    let parquet_children = parquet_field.get_fields();
    if parquet_children.len() != file_fields.len() {
        return Err(delta_kernel::KernelError::Schema(format!(
            "target field '{path}' expected Parquet struct field metadata to match Arrow child count"
        )));
    }
    let child_plans = target_fields
        .iter()
        .map(|target_child| {
            match_target_struct_child(
                target_child,
                file_fields,
                parquet_children,
                &format!("{path}.{}", target_child.name()),
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let needs_reshape = file_field.data_type() != target_field.data_type()
        || child_plans
            .iter()
            .zip(target_fields.iter())
            .enumerate()
            .any(
                |(target_index, (child_plan, target_child))| match child_plan {
                    StructChildPlan::ProjectedChild {
                        child_index,
                        field_plan,
                    } => {
                        *child_index != target_index
                            || !field_plan.is_identity()
                            || file_fields
                                .get(*child_index)
                                .is_none_or(|file_child| file_child.name() != target_child.name())
                    }
                    StructChildPlan::Null => true,
                },
            );
    if needs_reshape {
        Ok(FieldPlan::Struct { child_plans })
    } else {
        Ok(FieldPlan::Identity)
    }
}

fn match_target_struct_child(
    target_child: &Field,
    file_fields: &Fields,
    parquet_children: &[TypePtr],
    path: &str,
) -> Result<StructChildPlan, delta_kernel::KernelError> {
    if let Some(field_id) = arrow_field_id(target_child)? {
        let matches = parquet_children
            .iter()
            .enumerate()
            .filter_map(|(index, child)| {
                (parquet_field_id(child) == Some(field_id)).then_some(index)
            })
            .collect::<Vec<_>>();
        match matches.as_slice() {
            [index] => {
                let file_child = file_fields.get(*index).ok_or_else(|| {
                    delta_kernel::KernelError::Schema(format!(
                        "target field '{path}' matched Parquet field id {field_id} without Arrow metadata"
                    ))
                })?;
                return Ok(StructChildPlan::ProjectedChild {
                    child_index: *index,
                    field_plan: build_matched_field_plan(
                        target_child,
                        file_child,
                        parquet_children[*index].as_ref(),
                        path,
                    )?,
                });
            }
            [] => {}
            _ => {
                return Err(delta_kernel::KernelError::Schema(format!(
                    "multiple Parquet fields matched target field id {field_id} at '{path}'"
                )));
            }
        }
    }
    let Some((index, file_child)) = file_fields
        .iter()
        .enumerate()
        .find(|(_, file_child)| file_child.name() == target_child.name())
    else {
        return if target_child.is_nullable() {
            Ok(StructChildPlan::Null)
        } else {
            Err(delta_kernel::KernelError::MissingColumn(format!(
                "non-nullable target field '{path}' is missing from the Parquet file"
            )))
        };
    };
    Ok(StructChildPlan::ProjectedChild {
        child_index: index,
        field_plan: build_matched_field_plan(
            target_child,
            file_child,
            parquet_children[index].as_ref(),
            path,
        )?,
    })
}

fn incompatible_parquet_type(
    path: &str,
    target_type: &DataType,
    file_type: &DataType,
) -> delta_kernel::KernelError {
    delta_kernel::KernelError::UnexpectedColumnType(format!(
        "target field '{path}' expected Parquet type {target_type} but found {file_type}"
    ))
}

pub(super) fn leaf_cast_plan(
    target_type: &DataType,
    file_type: &DataType,
) -> Result<Option<DataType>, ()> {
    use DataType::{Date32, Decimal128, Float32, Float64, Int8, Int16, Int32, Int64, Timestamp};

    if file_type.equals_datatype(target_type) {
        return Ok(None);
    }
    match (file_type, target_type) {
        (Timestamp(_, _), Timestamp(_, _)) => Ok(Some(target_type.clone())),
        (Int8, Int16 | Int32 | Int64 | Float64) => Ok(Some(target_type.clone())),
        (Int16, Int32 | Int64 | Float64) => Ok(Some(target_type.clone())),
        (Int32, Int64 | Float64) => Ok(Some(target_type.clone())),
        (Float32, Float64) => Ok(Some(target_type.clone())),
        (source_type, Decimal128(precision, scale))
            if can_upcast_to_decimal(source_type, *precision, *scale) =>
        {
            Ok(Some(target_type.clone()))
        }
        (Date32, Timestamp(_, None)) => Ok(Some(target_type.clone())),
        (Int32, Date32) => Ok(Some(target_type.clone())),
        (Int64, Timestamp(arrow::datatypes::TimeUnit::Microsecond, _)) => {
            Ok(Some(target_type.clone()))
        }
        _ => Err(()),
    }
}

fn can_upcast_to_decimal(source_type: &DataType, target_precision: u8, target_scale: i8) -> bool {
    use DataType::{Decimal128, Int8, Int16, Int32, Int64};

    let (source_precision, source_scale) = match source_type {
        Decimal128(precision, scale) => (*precision, *scale),
        Int8 => (3, 0),
        Int16 => (5, 0),
        Int32 => (10, 0),
        Int64 => (20, 0),
        _ => return false,
    };
    target_precision >= source_precision
        && target_scale >= source_scale
        && target_precision - source_precision >= (target_scale - source_scale) as u8
}

fn arrow_field_id(field: &Field) -> Result<Option<i32>, delta_kernel::KernelError> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .map(|field_id| {
            field_id.parse::<i32>().map_err(|error| {
                delta_kernel::KernelError::Schema(format!(
                    "invalid target field id metadata on '{}': {error}",
                    field.name()
                ))
            })
        })
        .transpose()
}

fn parquet_field_id(parquet_field: &TypePtr) -> Option<i32> {
    let basic_info = parquet_field.get_basic_info();
    basic_info.has_id().then(|| basic_info.id())
}

/// Cast leaf data and footer bounds with identical UTC and overflow-to-NULL semantics.
pub(super) fn cast_leaf_array(
    array: &dyn Array,
    target_type: &DataType,
) -> Result<ArrayRef, arrow::error::ArrowError> {
    if let (DataType::Timestamp(_, None), DataType::Timestamp(unit, Some(timezone))) =
        (array.data_type(), target_type)
        && timezone.as_ref() == "UTC"
    {
        // Delta's UTC timezone adds no offset. Convert units with Arrow's checked
        // cast, then attach UTC metadata without calendar localization, which
        // would turn valid i64 timestamps outside Chrono's date range into NULL.
        let values = cast(array, &DataType::Timestamp(*unit, None))?;
        let data = values
            .to_data()
            .into_builder()
            .data_type(target_type.clone())
            .build()?;
        return Ok(make_array(data));
    }
    if array.data_type() == &DataType::Date32
        && matches!(
            target_type,
            DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, _)
        )
    {
        // Arrow's direct Date32 casts multiply unchecked. Date32 always fits in
        // seconds; the subsequent time-unit cast uses checked multiplication.
        let seconds = cast(array, &DataType::Timestamp(TimeUnit::Second, None))?;
        return cast(seconds.as_ref(), target_type);
    }
    cast(array, target_type)
}

fn reshape_array_to_target_field(
    array: ArrayRef,
    target_field: &Field,
    field_plan: &FieldPlan,
) -> Result<ArrayRef, delta_kernel::KernelError> {
    match field_plan {
        FieldPlan::Identity => Ok(array),
        FieldPlan::Cast { target_type } => {
            cast_leaf_array(array.as_ref(), target_type).map_err(delta_kernel::KernelError::from)
        }
        FieldPlan::Struct { child_plans } => {
            let DataType::Struct(target_fields) = target_field.data_type() else {
                return Err(delta_kernel::KernelError::Schema(format!(
                    "target field '{}' expected struct reshape plan but has type {}",
                    target_field.name(),
                    target_field.data_type()
                )));
            };
            let struct_array = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    delta_kernel::KernelError::Schema(format!(
                        "target field '{}' expected Parquet struct array but found {}",
                        target_field.name(),
                        array.data_type()
                    ))
                })?;
            let columns = child_plans
                .iter()
                .zip(target_fields.iter())
                .map(|(child_plan, target_child)| match child_plan {
                    StructChildPlan::ProjectedChild {
                        child_index,
                        field_plan,
                    } => reshape_array_to_target_field(
                        Arc::clone(struct_array.column(*child_index)),
                        target_child,
                        field_plan,
                    ),
                    StructChildPlan::Null => {
                        Ok(new_null_array(target_child.data_type(), struct_array.len()))
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Arc::new(StructArray::try_new(
                target_fields.clone(),
                columns,
                struct_array.nulls().cloned(),
            )?))
        }
        FieldPlan::List { element_plan } => {
            let DataType::List(target_element) = target_field.data_type() else {
                return Err(delta_kernel::KernelError::Schema(format!(
                    "target field '{}' expected list reshape plan but has type {}",
                    target_field.name(),
                    target_field.data_type()
                )));
            };
            let list_array = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                delta_kernel::KernelError::Schema(format!(
                    "target field '{}' expected Parquet list array but found {}",
                    target_field.name(),
                    array.data_type()
                ))
            })?;
            let values = reshape_array_to_target_field(
                Arc::clone(list_array.values()),
                target_element,
                element_plan,
            )?;
            ListArray::try_new(
                Arc::clone(target_element),
                list_array.offsets().clone(),
                values,
                list_array.nulls().cloned(),
            )
            .map(|array| Arc::new(array) as ArrayRef)
            .map_err(delta_kernel::KernelError::from)
        }
        FieldPlan::Map {
            key_plan,
            value_plan,
        } => {
            let DataType::Map(target_entries, target_ordered) = target_field.data_type() else {
                return Err(delta_kernel::KernelError::Schema(format!(
                    "target field '{}' expected map reshape plan but has type {}",
                    target_field.name(),
                    target_field.data_type()
                )));
            };
            let map_array = array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                delta_kernel::KernelError::Schema(format!(
                    "target field '{}' expected Parquet map array but found {}",
                    target_field.name(),
                    array.data_type()
                ))
            })?;
            let (target_key, target_value) = map_entry_fields(target_entries, target_field.name())?;
            let keys =
                reshape_array_to_target_field(Arc::clone(map_array.keys()), target_key, key_plan)?;
            let values = reshape_array_to_target_field(
                Arc::clone(map_array.values()),
                target_value,
                value_plan,
            )?;
            let entries = StructArray::try_new(
                vec![Arc::new(target_key.clone()), Arc::new(target_value.clone())].into(),
                vec![keys, values],
                map_array.entries().nulls().cloned(),
            )?;
            MapArray::try_new(
                Arc::clone(target_entries),
                map_array.offsets().clone(),
                entries,
                map_array.nulls().cloned(),
                *target_ordered,
            )
            .map(|array| Arc::new(array) as ArrayRef)
            .map_err(delta_kernel::KernelError::from)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, fs, sync::Arc};

    use arrow::{
        array::{
            Array, ArrayRef, Int32Array, Int64Array, ListArray, MapArray, StringArray, StructArray,
            TimestampMicrosecondArray, TimestampNanosecondArray,
        },
        buffer::{NullBuffer, OffsetBuffer, ScalarBuffer},
        datatypes::{DataType, Field, Schema, TimeUnit},
        record_batch::RecordBatch,
    };
    use parquet::arrow::{
        ArrowSchemaConverter, ArrowWriter, PARQUET_FIELD_ID_META_KEY, ProjectionMask,
        arrow_reader::ParquetRecordBatchReaderBuilder,
    };

    use super::super::tests::{TestDir, metrics, parquet_bytes_for, reader, task};
    use crate::DeltaScanExecutionOptions;

    #[tokio::test]
    async fn required_parquet_strings_satisfy_nullable_target_fields()
    -> Result<(), Box<dyn std::error::Error>> {
        for file_nullable in [false, true] {
            let root = TestDir::new("required-string-nullable-target")?;
            let values = Arc::new(StringArray::from(vec!["alpha", "beta", "alpha"]));
            let file_schema = Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Utf8,
                file_nullable,
            )]));
            let bytes = parquet_bytes_for(file_schema, vec![values.clone()])?;
            fs::write(root.path().join("part.parquet"), &bytes)?;
            let target_schema =
                Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]));
            for threshold in [None, Some(usize::MAX)] {
                let reader = reader(
                    &root,
                    DeltaScanExecutionOptions::new()
                        .with_parquet_full_file_read_threshold_bytes(threshold)?,
                    metrics(),
                )?;
                let task = task("part.parquet", Some(u64::try_from(bytes.len())?))?;
                let mut stream = reader
                    .open_physical_parquet_stream(&task, &target_schema, Default::default())
                    .await?;
                let batch = stream.next_batch().await?.ok_or("expected one batch")?;
                assert_eq!(batch.schema(), target_schema);
                assert_eq!(batch.column(0).to_data(), values.to_data());
                assert!(stream.next_batch().await?.is_none());
            }
        }
        Ok(())
    }

    #[test]
    fn nullability_alignment_preserves_values_metadata_and_ignores_virtual_columns()
    -> Result<(), Box<dyn std::error::Error>> {
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Utf8,
            false,
        )]));
        let parquet = ArrowSchemaConverter::new().convert(file_schema.as_ref())?;
        let target = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("value", DataType::Utf8, true).with_metadata(HashMap::from([(
                    "purpose".to_owned(),
                    "target-field".to_owned(),
                )])),
            ],
            HashMap::from([("source".to_owned(), "target-schema".to_owned())]),
        ));
        let alignment = super::build_schema_alignment(&parquet, &file_schema, target.clone())?;
        assert!(alignment.needs_batch_reshape);
        let values: ArrayRef = Arc::new(StringArray::from(vec!["alpha", "beta", "alpha"]));
        let input = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                file_schema.field(0).clone(),
                Field::new("row_index", DataType::Int64, false),
            ])),
            vec![values.clone(), Arc::new(Int64Array::from(vec![0, 1, 2]))],
        )?;
        let output = alignment.reshape_batch_to_target_schema(input)?;
        assert_eq!(output.schema(), target);
        assert_eq!(output.num_rows(), 3);
        assert_eq!(output.num_columns(), 1);
        assert!(Arc::ptr_eq(output.column(0), &values));
        Ok(())
    }

    #[test]
    fn required_target_fields_reject_null_values() -> Result<(), Box<dyn std::error::Error>> {
        let nullable_file = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]));
        let parquet = ArrowSchemaConverter::new().convert(nullable_file.as_ref())?;
        let required = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Utf8,
            false,
        )]));
        let alignment = super::build_schema_alignment(&parquet, &nullable_file, required.clone())?;
        assert!(alignment.needs_batch_reshape);
        let valid = RecordBatch::try_new(
            nullable_file.clone(),
            vec![Arc::new(StringArray::from(vec!["alpha", "beta"]))],
        )?;
        assert_eq!(
            alignment.reshape_batch_to_target_schema(valid)?.schema(),
            required
        );
        let invalid = RecordBatch::try_new(
            nullable_file,
            vec![Arc::new(StringArray::from(vec![Some("alpha"), None]))],
        )?;
        assert!(alignment.reshape_batch_to_target_schema(invalid).is_err());
        Ok(())
    }

    #[test]
    fn list_element_metadata_reports_invalid_shapes_with_field_path()
    -> Result<(), Box<dyn std::error::Error>> {
        use parquet::schema::parser::parse_message_type;
        for (field, message) in [
            ("REQUIRED INT32 v;", "list group or repeated element"),
            (
                "OPTIONAL GROUP v (LIST) {}",
                "one Parquet list child but found 0",
            ),
            (
                "OPTIONAL GROUP v (LIST) { REPEATED INT32 a; REPEATED INT32 b; }",
                "one Parquet list child but found 2",
            ),
            (
                "OPTIONAL GROUP v (LIST) { REQUIRED INT32 a; }",
                "repeated Parquet list child",
            ),
            (
                "OPTIONAL GROUP v (LIST) { OPTIONAL GROUP list { REQUIRED INT32 a; } }",
                "repeated Parquet list child",
            ),
            (
                "OPTIONAL GROUP v (LIST) { REPEATED GROUP list {} }",
                "non-empty Parquet list element group",
            ),
            (
                "REPEATED GROUP v (LIST) { REPEATED INT32 a; }",
                "required or optional Parquet list group",
            ),
        ] {
            let schema = parse_message_type(&format!("message m {{ {field} }}"))?;
            let error = super::parquet_list_element_field(&schema.get_fields()[0], "outer.items")
                .err()
                .ok_or("invalid list layout was accepted")?;
            assert_eq!(crate::error_source_kind(&error), "schema");
            let message_text = error.to_string();
            assert!(
                message_text.contains("outer.items") && message_text.contains(message),
                "{field}: {message_text}"
            );
        }
        Ok(())
    }

    #[test]
    fn invalid_and_duplicate_field_ids_keep_schema_categories()
    -> Result<(), Box<dyn std::error::Error>> {
        let invalid = Field::new("secret_target", DataType::Int32, false).with_metadata(
            HashMap::from([(PARQUET_FIELD_ID_META_KEY.into(), "secret-invalid-id".into())]),
        );
        let error = super::arrow_field_id(&invalid)
            .err()
            .ok_or("invalid field id was accepted")?;
        assert_eq!(crate::error_source_kind(&error), "schema");
        assert!(error.to_string().contains("secret_target"));

        for nested in [false, true] {
            let mut file_fields = vec![
                field_with_id("secret_first", DataType::Int32, true, 1),
                field_with_id("secret_second", DataType::Int32, true, 1),
            ];
            let mut target_fields = vec![field_with_id("secret_target", DataType::Int32, false, 1)];
            if nested {
                file_fields = vec![struct_field("secret_parent", file_fields, true)];
                target_fields = vec![struct_field("secret_parent", target_fields, true)];
            }
            let file_schema = Arc::new(Schema::new(file_fields));
            let parquet = ArrowSchemaConverter::new().convert(&file_schema)?;
            let target = Arc::new(Schema::new(target_fields));
            let source = super::build_schema_alignment(&parquet, &file_schema, target)
                .err()
                .ok_or("duplicate field ids were accepted")?;
            let error = crate::DeltaReaderError::DataFileRead {
                reason: "parquet_schema_match_failed",
                source: Box::new(source),
            };
            assert_eq!(error.source_kind(), Some("schema"));
            assert!(!format!("{error} {error:?}").contains("secret"));
        }
        Ok(())
    }

    #[test]
    fn legacy_list_struct_alignment_uses_field_ids_before_conflicting_names()
    -> Result<(), Box<dyn std::error::Error>> {
        use parquet::{
            arrow::parquet_to_arrow_schema,
            schema::{parser::parse_message_type, types::SchemaDescriptor},
        };
        for wrapper in ["array", "v_tuple"] {
            let parquet = SchemaDescriptor::new(Arc::new(parse_message_type(&format!(
                "message m {{ OPTIONAL GROUP v (LIST) {{ REPEATED GROUP {wrapper} {{ REQUIRED INT32 b = 3; REQUIRED INT32 a = 4; }} }} }}"
            ))?));
            let file_schema = Arc::new(parquet_to_arrow_schema(&parquet, None)?);
            let DataType::List(file_element) = file_schema.field(0).data_type() else {
                return Err("expected file list".into());
            };
            let DataType::Struct(file_fields) = file_element.data_type() else {
                return Err("expected file struct element".into());
            };
            let values: Vec<ArrayRef> = vec![
                Arc::new(Int32Array::from(vec![10, 20])),
                Arc::new(Int32Array::from(vec![30, 40])),
            ];
            let source = list_array(
                file_element.as_ref().clone(),
                vec![0, 2],
                Arc::new(StructArray::try_new(
                    file_fields.clone(),
                    values.clone(),
                    None,
                )?),
                None,
            )?;
            let target_fields = vec![
                field_with_id("a", DataType::Int32, false, 3),
                field_with_id("b", DataType::Int32, false, 4),
            ];
            let target_element = Field::new(
                "element",
                DataType::Struct(target_fields.clone().into()),
                false,
            );
            let target_schema = Arc::new(Schema::new(vec![Field::new(
                "v",
                DataType::List(Arc::new(target_element.clone())),
                true,
            )]));
            let alignment =
                super::build_schema_alignment(&parquet, &file_schema, Arc::clone(&target_schema))?;
            let batch = RecordBatch::try_new(file_schema, vec![source])?;
            let result = alignment.reshape_batch_to_target_schema(batch)?;
            let expected = list_array(
                target_element,
                vec![0, 2],
                Arc::new(StructArray::try_new(target_fields.into(), values, None)?),
                None,
            )?;
            assert_eq!(result.schema(), target_schema);
            assert_eq!(result.column(0).to_data(), expected.to_data());
        }
        Ok(())
    }

    fn field_with_id(name: &str, data_type: DataType, nullable: bool, id: i32) -> Field {
        Field::new(name, data_type, nullable).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_owned(),
            id.to_string(),
        )]))
    }

    fn field_id_metadata(field_id: i32) -> HashMap<String, String> {
        HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_owned(), field_id.to_string())])
    }

    fn struct_field(name: &str, fields: Vec<Field>, nullable: bool) -> Field {
        Field::new(name, DataType::Struct(fields.into()), nullable)
    }

    fn timestamp_us_utc_field(name: &str, nullable: bool) -> Field {
        Field::new(
            name,
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            nullable,
        )
    }

    fn struct_array(fields: Vec<Field>, columns: Vec<ArrayRef>) -> ArrayRef {
        struct_array_with_nulls(fields, columns, None)
    }

    fn struct_array_with_nulls(
        fields: Vec<Field>,
        columns: Vec<ArrayRef>,
        nulls: Option<NullBuffer>,
    ) -> ArrayRef {
        Arc::new(StructArray::new(
            fields.into_iter().map(Arc::new).collect::<Vec<_>>().into(),
            columns,
            nulls,
        ))
    }

    fn list_array(
        element: Field,
        offsets: Vec<i32>,
        values: ArrayRef,
        nulls: Option<NullBuffer>,
    ) -> Result<ArrayRef, Box<dyn std::error::Error>> {
        Ok(Arc::new(ListArray::try_new(
            Arc::new(element),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            values,
            nulls,
        )?))
    }

    fn map_field(name: &str, key: Field, value: Field, nullable: bool) -> Field {
        Field::new(
            name,
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(vec![key, value].into()),
                    false,
                )),
                false,
            ),
            nullable,
        )
    }

    fn map_array(
        key: Field,
        value: Field,
        offsets: Vec<i32>,
        keys: ArrayRef,
        values: ArrayRef,
        nulls: Option<NullBuffer>,
    ) -> Result<ArrayRef, Box<dyn std::error::Error>> {
        let entries = vec![key.clone(), value.clone()].into();
        Ok(Arc::new(MapArray::try_new(
            Arc::new(Field::new("entries", DataType::Struct(entries), false)),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            StructArray::new(
                vec![Arc::new(key), Arc::new(value)].into(),
                vec![keys, values],
                None,
            ),
            nulls,
            false,
        )?))
    }

    fn project_parquet_batch_to_target_schema(
        name: &str,
        file_schema: Arc<Schema>,
        columns: Vec<ArrayRef>,
        target_schema: Arc<Schema>,
    ) -> Result<RecordBatch, Box<dyn std::error::Error>> {
        let root = TestDir::new(name)?;
        let file_path = root.path().join("part.parquet");
        let batch = RecordBatch::try_new(Arc::clone(&file_schema), columns)?;
        let mut writer = ArrowWriter::try_new(fs::File::create(&file_path)?, file_schema, None)?;
        writer.write(&batch)?;
        writer.close()?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(fs::File::open(file_path)?)?;
        let schema_alignment = super::build_schema_alignment(
            builder.parquet_schema(),
            builder.schema(),
            target_schema,
        )?;
        let projection =
            ProjectionMask::roots(builder.parquet_schema(), schema_alignment.projected_roots());
        let projected = builder
            .with_projection(projection)
            .build()?
            .next()
            .transpose()?
            .ok_or("expected one projected Parquet batch")?;
        Ok(schema_alignment.reshape_batch_to_target_schema(projected)?)
    }

    #[test]
    fn empty_projection_reshape_preserves_rows_and_target_metadata()
    -> Result<(), Box<dyn std::error::Error>> {
        let target = Arc::new(Schema::empty().with_metadata(HashMap::from([(
            "schema-key".to_owned(),
            "target-value".to_owned(),
        )])));
        let batch = project_parquet_batch_to_target_schema(
            "reshape-empty-projection",
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            Arc::clone(&target),
        )?;
        assert_eq!(batch.schema(), target);
        assert_eq!(batch.num_columns(), 0);
        assert_eq!(batch.num_rows(), 3);
        Ok(())
    }

    #[test]
    fn date32_timestamp_casts_check_range_in_all_units() -> Result<(), Box<dyn std::error::Error>> {
        use arrow::{array::Date32Array, compute::cast};

        for (unit, units_per_day) in [
            (TimeUnit::Second, 86_400_i64),
            (TimeUnit::Millisecond, 86_400_000),
            (TimeUnit::Microsecond, 86_400_000_000),
            (TimeUnit::Nanosecond, 86_400_000_000_000),
        ] {
            let limit = i64::MAX / units_per_day;
            let mut days = vec![
                None,
                Some(i32::MIN),
                Some(i32::MAX),
                Some(-1),
                Some(0),
                Some(1),
                Some(120_000_000),
            ];
            for sign in [-1, 1] {
                for offset in [-1, 0, 1] {
                    if let Ok(day) = i32::try_from(sign * limit + offset) {
                        days.push(Some(day));
                    }
                }
            }
            // i128 arithmetic is independent of the Arrow conversion under test.
            let expected = Int64Array::from_iter(days.iter().map(|day| {
                day.and_then(|day| i64::try_from(i128::from(day) * i128::from(units_per_day)).ok())
            }));
            let source = Arc::new(Date32Array::from(days)) as ArrayRef;
            let target = DataType::Timestamp(unit, None);
            let batch = project_parquet_batch_to_target_schema(
                "date32-checked-cast",
                Arc::new(Schema::new(vec![Field::new("v", DataType::Date32, true)])),
                vec![source],
                Arc::new(Schema::new(vec![Field::new("v", target.clone(), true)])),
            )?;
            assert_eq!(batch.column(0).data_type(), &target);
            let actual = cast(batch.column(0).as_ref(), &DataType::Int64)?;
            assert_eq!(actual.as_ref(), &expected as &dyn Array, "{unit:?}");
        }
        Ok(())
    }

    #[test]
    fn utc_timestamp_casts_preserve_integers_and_check_unit_overflow()
    -> Result<(), Box<dyn std::error::Error>> {
        use arrow::compute::cast;

        let units = [
            (TimeUnit::Second, 1_i128),
            (TimeUnit::Millisecond, 1_000),
            (TimeUnit::Microsecond, 1_000_000),
            (TimeUnit::Nanosecond, 1_000_000_000),
        ];
        let calendar_min = chrono::DateTime::<chrono::Utc>::MIN_UTC.timestamp_micros();
        let calendar_max = chrono::DateTime::<chrono::Utc>::MAX_UTC.timestamp_micros();
        for (source_unit, source_scale) in units {
            for (target_unit, target_scale) in units {
                let mut integers = vec![
                    None,
                    Some(i64::MIN),
                    Some(i64::MIN + 1),
                    Some(calendar_min - 1),
                    Some(calendar_min),
                    Some(-1_001),
                    Some(-999),
                    Some(-1),
                    Some(0),
                    Some(1),
                    Some(999),
                    Some(1_001),
                    Some(calendar_max),
                    Some(calendar_max + 1),
                    Some(i64::MAX - 1),
                    Some(i64::MAX),
                    None,
                ];
                if target_scale > source_scale {
                    let multiplier = target_scale / source_scale;
                    for limit in [i64::MIN, i64::MAX] {
                        let boundary = (i128::from(limit) / multiplier) as i64;
                        integers.extend([-1, 0, 1].map(|offset| Some(boundary + offset)));
                    }
                }
                // Independent integer arithmetic: rescaling truncates toward zero
                // and only a result outside i64 may introduce a NULL.
                let expected = Int64Array::from_iter(integers.iter().map(|value| {
                    value.and_then(|value| {
                        i64::try_from(i128::from(value) * target_scale / source_scale).ok()
                    })
                }));
                let integers = Int64Array::from(integers);
                for source_timezone in [None, Some("UTC"), Some("+08:00")] {
                    let source_type =
                        DataType::Timestamp(source_unit, source_timezone.map(Into::into));
                    let source = cast(&integers, &source_type)?;
                    for target_timezone in [None, Some("UTC")] {
                        let target =
                            DataType::Timestamp(target_unit, target_timezone.map(Into::into));
                        for (offset, len) in [
                            (0, source.len()),
                            (1, source.len() - 2),
                            (0, 1), // All NULL.
                            (1, 0), // Empty slice.
                        ] {
                            let source = source.slice(offset, len);
                            let actual = super::cast_leaf_array(source.as_ref(), &target)?;
                            assert_eq!(actual.data_type(), &target);
                            let actual = cast(actual.as_ref(), &DataType::Int64)?;
                            assert_eq!(
                                actual.as_ref(),
                                &expected.slice(offset, len) as &dyn Array,
                                "{source_type:?} -> {target:?}, offset={offset}, len={len}"
                            );
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn utc_timestamp_fix_preserves_non_utc_localization() -> Result<(), Box<dyn std::error::Error>>
    {
        use arrow::compute::cast;

        let gap = "2024-03-10T02:30:00"
            .parse::<chrono::NaiveDateTime>()?
            .and_utc()
            .timestamp_micros();
        let fold = "2024-11-03T01:30:00"
            .parse::<chrono::NaiveDateTime>()?
            .and_utc()
            .timestamp_micros();
        let source = TimestampMicrosecondArray::from(vec![
            Some(0),
            Some(gap),
            Some(fold),
            Some(i64::MIN),
            Some(i64::MAX),
            None,
        ]);
        for timezone in ["+08:00", "America/New_York"] {
            let target = DataType::Timestamp(TimeUnit::Microsecond, Some(timezone.into()));
            let expected = cast(&source, &target)?;
            let actual = super::cast_leaf_array(&source, &target)?;
            assert_eq!(actual.as_ref(), expected.as_ref());
            let values = actual
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or("expected timestamps")?;
            assert_eq!(
                values.value(0),
                if timezone == "+08:00" {
                    -28_800_000_000
                } else {
                    18_000_000_000
                }
            );
            if timezone == "America/New_York" {
                // Arrow shifts a gap forward and picks the later instant in a fold.
                assert_eq!(values.value(1), gap + 5 * 3_600_000_000);
                assert_eq!(values.value(2), fold + 5 * 3_600_000_000);
            }
        }
        assert!(
            super::cast_leaf_array(
                &source,
                &DataType::Timestamp(TimeUnit::Microsecond, Some("invalid/timezone".into())),
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn leaf_cast_plan_matches_timestamp_compatibility() -> Result<(), Box<dyn std::error::Error>> {
        let target = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));

        assert_eq!(
            super::leaf_cast_plan(&target, &DataType::Timestamp(TimeUnit::Nanosecond, None)),
            Ok(Some(target.clone()))
        );
        assert_eq!(
            super::leaf_cast_plan(
                &target,
                &DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
            ),
            Ok(Some(target))
        );

        Ok(())
    }

    #[test]
    fn leaf_cast_plan_rejects_incompatible_primitive_types()
    -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(
            super::leaf_cast_plan(&DataType::Int32, &DataType::Utf8),
            Err(())
        );

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_casts_top_level_timestamp_leaf()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_schema = Arc::new(Schema::new(vec![timestamp_us_utc_field("event_ts", true)]));
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "event_ts",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        )]));
        let batch = project_parquet_batch_to_target_schema(
            "top-level-timestamp-leaf-cast",
            file_schema,
            vec![Arc::new(TimestampNanosecondArray::from(vec![
                Some(1_704_067_200_000_000_000),
                None,
            ])) as ArrayRef],
            target_schema,
        )?;
        let timestamps = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or("expected TimestampMicrosecondArray")?;

        assert_eq!(timestamps.timezone(), Some("UTC"));
        assert_eq!(timestamps.value(0), 1_704_067_200_000_000);
        assert!(timestamps.is_null(1));

        Ok(())
    }

    #[test]
    fn direct_parquet_reshape_casts_top_level_timestamp_leaf()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_field = timestamp_us_utc_field("event_ts", true);
        let array = Arc::new(TimestampNanosecondArray::from(vec![
            Some(1_704_067_200_000_000_000),
            None,
        ])) as ArrayRef;

        let reshaped = super::reshape_array_to_target_field(
            array,
            &target_field,
            &super::FieldPlan::Cast {
                target_type: target_field.data_type().clone(),
            },
        )?;
        let timestamps = reshaped
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or("expected TimestampMicrosecondArray")?;

        assert_eq!(timestamps.timezone(), Some("UTC"));
        assert_eq!(timestamps.value(0), 1_704_067_200_000_000);
        assert!(timestamps.is_null(1));

        Ok(())
    }

    #[test]
    fn direct_parquet_reshape_casts_nested_struct_timestamp_leaf()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_child = timestamp_us_utc_field("event_ts", true);
        let target_field = struct_field("payload", vec![target_child.clone()], true);
        let file_child = Field::new(
            "event_ts",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        );
        let array = struct_array(
            vec![file_child],
            vec![Arc::new(TimestampNanosecondArray::from(vec![
                Some(1_704_153_600_000_000_000),
                None,
            ])) as ArrayRef],
        );

        let reshaped = super::reshape_array_to_target_field(
            array,
            &target_field,
            &super::FieldPlan::Struct {
                child_plans: vec![super::StructChildPlan::ProjectedChild {
                    child_index: 0,
                    field_plan: super::FieldPlan::Cast {
                        target_type: target_child.data_type().clone(),
                    },
                }],
            },
        )?;
        let payload = reshaped
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected StructArray")?;
        let timestamps = payload
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or("expected TimestampMicrosecondArray")?;

        assert_eq!(payload.fields()[0].name(), "event_ts");
        assert_eq!(timestamps.timezone(), Some("UTC"));
        assert_eq!(timestamps.value(0), 1_704_153_600_000_000);
        assert!(timestamps.is_null(1));

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_casts_list_struct_leaf()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_element = Field::new(
            "element",
            DataType::Struct(
                vec![
                    Field::new("city", DataType::Utf8, true),
                    Field::new("zip", DataType::Int64, true),
                ]
                .into(),
            ),
            true,
        );
        let target_schema = Arc::new(Schema::new(vec![Field::new(
            "addresses",
            DataType::List(Arc::new(target_element)),
            true,
        )]));
        let file_address_fields = vec![
            Field::new("city", DataType::Utf8, true),
            Field::new("zip", DataType::Int32, true),
        ];
        let file_element = Field::new(
            "element",
            DataType::Struct(file_address_fields.clone().into()),
            true,
        );
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "addresses",
            DataType::List(Arc::new(file_element.clone())),
            true,
        )]));
        let values = struct_array(
            file_address_fields,
            vec![
                Arc::new(StringArray::from(vec![
                    Some("san francisco"),
                    Some("new york"),
                    Some("chicago"),
                ])) as ArrayRef,
                Arc::new(Int32Array::from(vec![
                    Some(94110),
                    Some(10001),
                    Some(60601),
                ])) as ArrayRef,
            ],
        );
        let addresses = list_array(
            file_element,
            vec![0, 2, 2, 3],
            values,
            Some(NullBuffer::from(vec![true, false, true])),
        )?;

        let batch = project_parquet_batch_to_target_schema(
            "list-struct-leaf-cast-schema-match",
            file_schema,
            vec![addresses],
            target_schema,
        )?;
        let addresses = batch
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or("expected addresses ListArray")?;
        let values = addresses
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected StructArray list values")?;
        let cities = values
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected city StringArray")?;
        let zips = values
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected Int64Array zip values")?;

        assert_eq!(addresses.value_offsets(), &[0, 2, 2, 3]);
        assert!(addresses.is_valid(0));
        assert!(addresses.is_null(1));
        assert!(addresses.is_valid(2));
        assert_eq!(values.fields()[0].name(), "city");
        assert_eq!(values.fields()[1].name(), "zip");
        assert_eq!(cities.value(0), "san francisco");
        assert_eq!(cities.value(2), "chicago");
        assert_eq!(zips.values(), &[94110, 10001, 60601]);

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_casts_only_supported_list_primitive_leaves()
    -> Result<(), Box<dyn std::error::Error>> {
        for target_type in [DataType::Int64, DataType::Utf8] {
            let target_schema = Arc::new(Schema::new(vec![
                Field::new(
                    "tags",
                    DataType::List(Arc::new(Field::new("element", target_type.clone(), true))),
                    true,
                ),
                Field::new("id", DataType::Int32, false),
            ]));
            let file_element = Field::new("element", DataType::Int32, true);
            let file_schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("customer_name", DataType::Utf8, true),
                Field::new("tags", DataType::List(Arc::new(file_element.clone())), true),
            ]));
            let tags = list_array(
                file_element,
                vec![0, 2, 2, 3, 3],
                Arc::new(Int32Array::from(vec![Some(7), Some(11), None])) as ArrayRef,
                Some(NullBuffer::from(vec![true, false, true, true])),
            )?;
            let result = project_parquet_batch_to_target_schema(
                "list-primitive-leaf-cast-schema-match",
                file_schema,
                vec![
                    Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as ArrayRef,
                    Arc::new(StringArray::from(vec![
                        Some("alice"),
                        Some("bob"),
                        None,
                        None,
                    ])) as ArrayRef,
                    tags,
                ],
                Arc::clone(&target_schema),
            );
            if target_type == DataType::Utf8 {
                let error = match result {
                    Ok(_) => return Err("unsupported list element cast must fail".into()),
                    Err(error) => error.to_string(),
                };
                assert!(error.contains("tags.element"), "{error}");
                assert!(error.contains("expected Parquet type Utf8"), "{error}");
                assert!(error.contains("found Int32"), "{error}");
                continue;
            }
            let batch = result?;
            assert_eq!(batch.schema(), target_schema);
            let tags = batch
                .column(0)
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or("expected ListArray")?;
            assert_eq!(tags.value_offsets(), &[0, 2, 2, 3, 3]);
            assert_eq!(
                tags.nulls()
                    .ok_or("expected list validity")?
                    .iter()
                    .collect::<Vec<_>>(),
                [true, false, true, true]
            );
            assert_eq!(
                tags.values().as_ref(),
                &Int64Array::from(vec![Some(7), Some(11), None]) as &dyn Array
            );
            assert_eq!(
                batch.column(1).as_ref(),
                &Int32Array::from(vec![1, 2, 3, 4]) as &dyn Array
            );
        }
        Ok(())
    }

    #[test]
    fn list_timestamp_casts_enforce_required_element_nullability()
    -> Result<(), Box<dyn std::error::Error>> {
        use arrow::array::TimestampMillisecondArray;

        for value in [0, i64::MAX] {
            let element = Field::new(
                "element",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                false,
            );
            let schema = Arc::new(Schema::new(vec![Field::new(
                "items",
                DataType::List(Arc::new(element.clone())),
                false,
            )]));
            let items = list_array(
                element,
                vec![0, 1],
                Arc::new(TimestampMillisecondArray::from(vec![value])),
                None,
            )?;
            let target_type = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
            let target = Arc::new(Schema::new(vec![Field::new(
                "items",
                DataType::List(Arc::new(Field::new("element", target_type, false))),
                false,
            )]));
            let result = project_parquet_batch_to_target_schema(
                "required-list-timestamp",
                schema,
                vec![items],
                target,
            );
            if value == i64::MAX {
                // Unit overflow creates a NULL, which a required element must reject.
                assert!(result.is_err());
            } else {
                let batch = result?;
                let items = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or("expected ListArray")?;
                assert_eq!(
                    items.values().as_ref(),
                    &TimestampMicrosecondArray::from(vec![0]).with_timezone("UTC") as &dyn Array
                );
            }
        }
        Ok(())
    }

    #[test]
    fn nested_nullability_rejects_nulls_created_by_casts() -> Result<(), Box<dyn std::error::Error>>
    {
        use arrow::array::TimestampMillisecondArray;

        for layout in ["struct", "map_key", "map_value"] {
            for overflow in [false, true] {
                let values = Arc::new(TimestampMillisecondArray::from(vec![
                    0,
                    if overflow { i64::MAX } else { 1 },
                ])) as ArrayRef;
                let file_type = values.data_type().clone();
                let target_type = DataType::Timestamp(TimeUnit::Microsecond, None);
                let ids = Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef;
                let (array, target) = match layout {
                    "struct" => (
                        struct_array(vec![Field::new("value", file_type, false)], vec![values]),
                        Field::new(
                            "v",
                            DataType::Struct(vec![Field::new("value", target_type, false)].into()),
                            true,
                        ),
                    ),
                    "map_key" => (
                        map_array(
                            Field::new("key", file_type, false),
                            Field::new("value", DataType::Int32, false),
                            vec![0, 2],
                            values,
                            ids,
                            None,
                        )?,
                        map_field(
                            "v",
                            Field::new("key", target_type, false),
                            Field::new("value", DataType::Int32, false),
                            true,
                        ),
                    ),
                    "map_value" => (
                        map_array(
                            Field::new("key", DataType::Int32, false),
                            Field::new("value", file_type, false),
                            vec![0, 2],
                            ids,
                            values,
                            None,
                        )?,
                        map_field(
                            "v",
                            Field::new("key", DataType::Int32, false),
                            Field::new("value", target_type, false),
                            true,
                        ),
                    ),
                    _ => return Err("unknown nested layout".into()),
                };
                let result = project_parquet_batch_to_target_schema(
                    "nested-nullability-cast",
                    Arc::new(Schema::new(vec![Field::new(
                        "v",
                        array.data_type().clone(),
                        true,
                    )])),
                    vec![array],
                    Arc::new(Schema::new(vec![target])),
                );
                if overflow {
                    let error = result.err().ok_or("required cast NULL was accepted")?;
                    assert!(
                        error.to_string().contains("unmasked nulls"),
                        "{layout}: {error}"
                    );
                } else {
                    let batch = result?;
                    assert_eq!(batch.num_rows(), if layout == "struct" { 2 } else { 1 });
                    let values = if layout == "struct" {
                        batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<StructArray>()
                            .ok_or("expected struct")?
                            .column(0)
                    } else {
                        let map = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<MapArray>()
                            .ok_or("expected map")?;
                        if layout == "map_key" {
                            map.keys()
                        } else {
                            map.values()
                        }
                    };
                    assert_eq!(
                        values.as_ref(),
                        &TimestampMicrosecondArray::from(vec![0, 1000]) as &dyn Array
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn nested_nullability_preserves_sliced_parent_masks() -> Result<(), Box<dyn std::error::Error>>
    {
        let source = struct_array_with_nulls(
            vec![Field::new("zip", DataType::Int32, true)],
            vec![Arc::new(Int32Array::from(vec![
                Some(5),
                None,
                Some(10),
                None,
            ]))],
            Some(NullBuffer::from(vec![true, false, true, true])),
        );
        let target = Field::new(
            "v",
            DataType::Struct(vec![Field::new("zip", DataType::Int32, false)].into()),
            true,
        );
        let plan = super::FieldPlan::Struct {
            child_plans: vec![super::StructChildPlan::ProjectedChild {
                child_index: 0,
                field_plan: super::FieldPlan::Identity,
            }],
        };
        for (offset, len, invalid) in [(1, 2, false), (1, 3, true), (2, 0, false)] {
            let array = source.slice(offset, len);
            let result = super::reshape_array_to_target_field(Arc::clone(&array), &target, &plan);
            if invalid {
                let error = result.err().ok_or("unmasked child NULL was accepted")?;
                assert!(error.to_string().contains("unmasked nulls"), "{error}");
            } else {
                let result = result?;
                assert_eq!(result.len(), len);
                // Arrow can omit an empty or all-valid bitmap.
                assert_eq!(result.null_count(), array.null_count());
                for row in 0..len {
                    assert_eq!(result.is_valid(row), array.is_valid(row));
                }
                assert_eq!(result.data_type(), target.data_type());
                let actual = result
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or("expected struct")?;
                let original = array
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or("expected struct")?;
                assert_eq!(actual.column(0).to_data(), original.column(0).to_data());
            }
        }
        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_casts_map_key_leaf() -> Result<(), Box<dyn std::error::Error>>
    {
        let target_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new("key", DataType::Int64, false),
            Field::new("value", DataType::Utf8, true),
            true,
        )]));
        let file_key = Field::new("key", DataType::Int32, false);
        let file_value = Field::new("value", DataType::Utf8, true);
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "attributes",
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(vec![file_key.clone(), file_value.clone()].into()),
                    false,
                )),
                false,
            ),
            true,
        )]));
        let attributes = map_array(
            file_key,
            file_value,
            vec![0, 2, 2, 3],
            Arc::new(Int32Array::from(vec![10, 20, 30])) as ArrayRef,
            Arc::new(StringArray::from(vec![
                Some("home"),
                Some("work"),
                Some("mailing"),
            ])) as ArrayRef,
            Some(NullBuffer::from(vec![true, false, true])),
        )?;

        let batch = project_parquet_batch_to_target_schema(
            "map-key-leaf-cast-schema-match",
            file_schema,
            vec![attributes],
            target_schema,
        )?;
        let attributes = batch
            .column(0)
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or("expected attributes MapArray")?;
        let keys = attributes
            .keys()
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("expected Int64Array map keys")?;
        let values = attributes
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected StringArray map values")?;

        assert_eq!(attributes.value_offsets(), &[0, 2, 2, 3]);
        assert!(attributes.is_valid(0));
        assert!(attributes.is_null(1));
        assert!(attributes.is_valid(2));
        assert_eq!(keys.values(), &[10, 20, 30]);
        assert_eq!(values.value(0), "home");
        assert_eq!(values.value(2), "mailing");

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_recurses_by_nested_field_id_before_names()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_profile_fields = vec![
            Field::new("first_name", DataType::Utf8, true).with_metadata(field_id_metadata(11)),
            Field::new("age", DataType::Int32, true).with_metadata(field_id_metadata(10)),
        ];
        let target_schema = Arc::new(Schema::new(vec![struct_field(
            "profile",
            target_profile_fields,
            true,
        )]));
        let file_profile_fields = vec![
            Field::new("stale_age", DataType::Int32, true).with_metadata(field_id_metadata(10)),
            Field::new("stale_name", DataType::Utf8, true).with_metadata(field_id_metadata(11)),
        ];
        let file_schema = Arc::new(Schema::new(vec![struct_field(
            "profile",
            file_profile_fields.clone(),
            true,
        )]));
        let profile = struct_array_with_nulls(
            file_profile_fields,
            vec![
                Arc::new(Int32Array::from(vec![34, 41])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("alice"), Some("bob")])) as ArrayRef,
            ],
            Some(NullBuffer::from(vec![true, false])),
        );

        let batch = project_parquet_batch_to_target_schema(
            "nested-field-id-schema-match",
            file_schema,
            vec![profile],
            target_schema,
        )?;
        let profile = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected profile StructArray")?;
        let names = profile
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected first_name StringArray")?;
        let ages = profile
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected age Int32Array")?;

        assert_eq!(profile.fields()[0].name(), "first_name");
        assert_eq!(profile.fields()[1].name(), "age");
        assert!(profile.is_valid(0));
        assert!(profile.is_null(1));
        assert_eq!(names.value(0), "alice");
        assert_eq!(ages.value(0), 34);

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_reshapes_list_struct_elements_by_field_id()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_address_fields = vec![
            Field::new("city", DataType::Utf8, true).with_metadata(field_id_metadata(11)),
            Field::new("zip", DataType::Int32, true).with_metadata(field_id_metadata(10)),
        ];
        let target_element =
            Field::new("item", DataType::Struct(target_address_fields.into()), true);
        let target_schema = Arc::new(Schema::new(vec![Field::new(
            "addresses",
            DataType::List(Arc::new(target_element)),
            true,
        )]));
        let file_address_fields = vec![
            Field::new("stale_zip", DataType::Int32, true).with_metadata(field_id_metadata(10)),
            Field::new("stale_city", DataType::Utf8, true).with_metadata(field_id_metadata(11)),
        ];
        let file_element = Field::new(
            "item",
            DataType::Struct(file_address_fields.clone().into()),
            true,
        );
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "addresses",
            DataType::List(Arc::new(file_element.clone())),
            true,
        )]));
        let values = struct_array(
            file_address_fields,
            vec![
                Arc::new(Int32Array::from(vec![94110, 10001, 60601])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("san francisco"),
                    Some("new york"),
                    Some("chicago"),
                ])) as ArrayRef,
            ],
        );
        let addresses = list_array(
            file_element,
            vec![0, 2, 2, 3],
            values,
            Some(NullBuffer::from(vec![true, false, true])),
        )?;

        let batch = project_parquet_batch_to_target_schema(
            "list-struct-field-id-schema-match",
            file_schema,
            vec![addresses],
            target_schema,
        )?;
        let addresses = batch
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or("expected addresses ListArray")?;
        let values = addresses
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected address element StructArray")?;
        let cities = values
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected city StringArray")?;
        let zips = values
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected zip Int32Array")?;

        assert_eq!(addresses.value_offsets(), &[0, 2, 2, 3]);
        assert!(addresses.is_valid(0));
        assert!(addresses.is_null(1));
        assert!(addresses.is_valid(2));
        assert_eq!(values.fields()[0].name(), "city");
        assert_eq!(values.fields()[1].name(), "zip");
        assert_eq!(cities.value(0), "san francisco");
        assert_eq!(cities.value(2), "chicago");
        assert_eq!(zips.value(0), 94110);
        assert_eq!(zips.value(2), 60601);

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_recurses_by_local_nested_name_fallback()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_profile_fields = vec![
            Field::new("age", DataType::Int32, true),
            Field::new("first_name", DataType::Utf8, true),
        ];
        let target_schema = Arc::new(Schema::new(vec![struct_field(
            "profile",
            target_profile_fields,
            true,
        )]));
        let file_profile_fields = vec![
            Field::new("first_name", DataType::Utf8, true),
            Field::new("age", DataType::Int32, true),
        ];
        let file_schema = Arc::new(Schema::new(vec![struct_field(
            "profile",
            file_profile_fields.clone(),
            true,
        )]));
        let profile = struct_array(
            file_profile_fields,
            vec![
                Arc::new(StringArray::from(vec![Some("alice"), Some("bob")])) as ArrayRef,
                Arc::new(Int32Array::from(vec![34, 41])) as ArrayRef,
            ],
        );

        let batch = project_parquet_batch_to_target_schema(
            "nested-name-fallback-schema-match",
            file_schema,
            vec![profile],
            target_schema,
        )?;
        let profile = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected profile StructArray")?;
        let ages = profile
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected age Int32Array")?;
        let names = profile
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected first_name StringArray")?;

        assert_eq!(profile.fields()[0].name(), "age");
        assert_eq!(profile.fields()[1].name(), "first_name");
        assert_eq!(ages.values(), &[34, 41]);
        assert_eq!(names.value(0), "alice");
        assert_eq!(names.value(1), "bob");

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_null_fills_missing_nullable_nested_child()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_profile_fields = vec![
            Field::new("age", DataType::Int32, true),
            Field::new("loyalty_tier", DataType::Utf8, true),
        ];
        let target_schema = Arc::new(Schema::new(vec![struct_field(
            "profile",
            target_profile_fields,
            true,
        )]));
        let file_profile_fields = vec![Field::new("age", DataType::Int32, true)];
        let file_schema = Arc::new(Schema::new(vec![struct_field(
            "profile",
            file_profile_fields.clone(),
            true,
        )]));
        let profile = struct_array(
            file_profile_fields,
            vec![Arc::new(Int32Array::from(vec![34, 41])) as ArrayRef],
        );

        let batch = project_parquet_batch_to_target_schema(
            "nested-missing-nullable-schema-match",
            file_schema,
            vec![profile],
            target_schema,
        )?;
        let profile = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected profile StructArray")?;
        let loyalty_tiers = profile
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected loyalty_tier StringArray")?;

        assert_eq!(profile.fields()[1].name(), "loyalty_tier");
        assert_eq!(loyalty_tiers.len(), 2);
        assert_eq!(loyalty_tiers.null_count(), 2);

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_null_fills_missing_nullable_list_struct_child()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_address_fields = vec![
            Field::new("zip", DataType::Int32, true),
            Field::new("country", DataType::Utf8, true),
        ];
        let target_element =
            Field::new("item", DataType::Struct(target_address_fields.into()), true);
        let target_schema = Arc::new(Schema::new(vec![Field::new(
            "addresses",
            DataType::List(Arc::new(target_element)),
            true,
        )]));
        let file_address_fields = vec![Field::new("zip", DataType::Int32, true)];
        let file_element = Field::new(
            "item",
            DataType::Struct(file_address_fields.clone().into()),
            true,
        );
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "addresses",
            DataType::List(Arc::new(file_element.clone())),
            true,
        )]));
        let values = struct_array(
            file_address_fields,
            vec![Arc::new(Int32Array::from(vec![94110, 10001, 60601, 85001, 73301])) as ArrayRef],
        );
        let addresses = list_array(
            file_element,
            vec![0, 2, 2, 5],
            values,
            Some(NullBuffer::from(vec![true, false, true])),
        )?;

        let batch = project_parquet_batch_to_target_schema(
            "list-struct-missing-nullable-schema-match",
            file_schema,
            vec![addresses],
            target_schema,
        )?;
        let addresses = batch
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or("expected addresses ListArray")?;
        let values = addresses
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected address element StructArray")?;
        let countries = values
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected country StringArray")?;

        assert_eq!(addresses.value_offsets(), &[0, 2, 2, 5]);
        assert!(addresses.is_null(1));
        assert_eq!(values.fields()[1].name(), "country");
        assert_eq!(countries.len(), 5);
        assert_eq!(countries.null_count(), 5);

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_rejects_missing_non_nullable_list_struct_child()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_address_fields = vec![
            Field::new("zip", DataType::Int32, true),
            Field::new("required_country", DataType::Utf8, false),
        ];
        let target_element =
            Field::new("item", DataType::Struct(target_address_fields.into()), true);
        let target_schema = Arc::new(Schema::new(vec![Field::new(
            "addresses",
            DataType::List(Arc::new(target_element)),
            true,
        )]));
        let file_address_fields = vec![Field::new("zip", DataType::Int32, true)];
        let file_element = Field::new(
            "item",
            DataType::Struct(file_address_fields.clone().into()),
            true,
        );
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "addresses",
            DataType::List(Arc::new(file_element.clone())),
            true,
        )]));
        let values = struct_array(
            file_address_fields,
            vec![Arc::new(Int32Array::from(vec![94110, 10001])) as ArrayRef],
        );
        let addresses = list_array(file_element, vec![0, 2], values, None)?;
        let error = match project_parquet_batch_to_target_schema(
            "list-struct-missing-required-schema-match",
            file_schema,
            vec![addresses],
            target_schema,
        ) {
            Ok(_) => return Err("missing non-nullable list struct child must fail".into()),
            Err(error) => {
                assert_eq!(crate::error_source_kind(error.as_ref()), "missing_column");
                error.to_string()
            }
        };

        assert!(error.contains("non-nullable target field"), "{error}");
        assert!(
            error.contains("addresses.element.required_country"),
            "{error}"
        );
        assert!(
            error.contains("is missing from the Parquet file"),
            "{error}"
        );

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_reshapes_map_key_struct_by_field_id()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_key_fields = vec![
            Field::new("city", DataType::Utf8, true).with_metadata(field_id_metadata(11)),
            Field::new("zip", DataType::Int32, true).with_metadata(field_id_metadata(10)),
        ];
        let target_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new("keys", DataType::Struct(target_key_fields.into()), false),
            Field::new("values", DataType::Utf8, true),
            true,
        )]));
        let file_key_fields = vec![
            Field::new("stale_zip", DataType::Int32, true).with_metadata(field_id_metadata(10)),
            Field::new("stale_city", DataType::Utf8, true).with_metadata(field_id_metadata(11)),
        ];
        let file_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new(
                "keys",
                DataType::Struct(file_key_fields.clone().into()),
                false,
            ),
            Field::new("values", DataType::Utf8, true),
            true,
        )]));
        let keys = struct_array(
            file_key_fields,
            vec![
                Arc::new(Int32Array::from(vec![94110, 10001, 60601])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("san francisco"),
                    Some("new york"),
                    Some("chicago"),
                ])) as ArrayRef,
            ],
        );
        let values = Arc::new(StringArray::from(vec![
            Some("home"),
            Some("work"),
            Some("other"),
        ])) as ArrayRef;
        let attributes = map_array(
            Field::new(
                "keys",
                DataType::Struct(
                    vec![
                        Field::new("stale_zip", DataType::Int32, true)
                            .with_metadata(field_id_metadata(10)),
                        Field::new("stale_city", DataType::Utf8, true)
                            .with_metadata(field_id_metadata(11)),
                    ]
                    .into(),
                ),
                false,
            ),
            Field::new("values", DataType::Utf8, true),
            vec![0, 2, 2, 3],
            keys,
            values,
            Some(NullBuffer::from(vec![true, false, true])),
        )?;

        let batch = project_parquet_batch_to_target_schema(
            "map-key-struct-field-id-schema-match",
            file_schema,
            vec![attributes],
            target_schema,
        )?;
        let attributes = batch
            .column(0)
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or("expected attributes MapArray")?;
        let keys = attributes
            .keys()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected map key StructArray")?;
        let values = attributes
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected map value StringArray")?;
        let cities = keys
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected city StringArray")?;
        let zips = keys
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected zip Int32Array")?;

        assert_eq!(attributes.value_offsets(), &[0, 2, 2, 3]);
        assert!(attributes.is_valid(0));
        assert!(attributes.is_null(1));
        assert!(attributes.is_valid(2));
        assert_eq!(keys.fields()[0].name(), "city");
        assert_eq!(keys.fields()[1].name(), "zip");
        assert_eq!(cities.value(0), "san francisco");
        assert_eq!(cities.value(2), "chicago");
        assert_eq!(zips.value(0), 94110);
        assert_eq!(zips.value(2), 60601);
        assert_eq!(values.value(0), "home");
        assert_eq!(values.value(2), "other");

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_null_fills_missing_nullable_map_key_struct_child()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_key_fields = vec![
            Field::new("zip", DataType::Int32, true),
            Field::new("country", DataType::Utf8, true),
        ];
        let target_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new("keys", DataType::Struct(target_key_fields.into()), false),
            Field::new("values", DataType::Utf8, true),
            true,
        )]));
        let file_key_fields = vec![Field::new("zip", DataType::Int32, true)];
        let file_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new(
                "keys",
                DataType::Struct(file_key_fields.clone().into()),
                false,
            ),
            Field::new("values", DataType::Utf8, true),
            true,
        )]));
        let keys = struct_array(
            file_key_fields,
            vec![Arc::new(Int32Array::from(vec![94110, 10001, 60601, 85001, 73301])) as ArrayRef],
        );
        let attributes = map_array(
            Field::new(
                "keys",
                DataType::Struct(vec![Field::new("zip", DataType::Int32, true)].into()),
                false,
            ),
            Field::new("values", DataType::Utf8, true),
            vec![0, 2, 2, 5],
            keys,
            Arc::new(StringArray::from(vec![
                Some("home"),
                Some("work"),
                Some("other"),
                Some("billing"),
                Some("shipping"),
            ])) as ArrayRef,
            Some(NullBuffer::from(vec![true, false, true])),
        )?;

        let batch = project_parquet_batch_to_target_schema(
            "map-key-struct-missing-nullable-schema-match",
            file_schema,
            vec![attributes],
            target_schema,
        )?;
        let attributes = batch
            .column(0)
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or("expected attributes MapArray")?;
        let keys = attributes
            .keys()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected map key StructArray")?;
        let countries = keys
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected country StringArray")?;

        assert_eq!(attributes.value_offsets(), &[0, 2, 2, 5]);
        assert!(attributes.is_null(1));
        assert_eq!(keys.fields()[1].name(), "country");
        assert_eq!(countries.len(), 5);
        assert_eq!(countries.null_count(), 5);

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_rejects_missing_non_nullable_map_key_struct_child()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_key_fields = vec![
            Field::new("zip", DataType::Int32, true),
            Field::new("required_country", DataType::Utf8, false),
        ];
        let target_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new("keys", DataType::Struct(target_key_fields.into()), false),
            Field::new("values", DataType::Utf8, true),
            true,
        )]));
        let file_key_fields = vec![Field::new("zip", DataType::Int32, true)];
        let file_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new(
                "keys",
                DataType::Struct(file_key_fields.clone().into()),
                false,
            ),
            Field::new("values", DataType::Utf8, true),
            true,
        )]));
        let keys = struct_array(
            file_key_fields,
            vec![Arc::new(Int32Array::from(vec![94110, 10001])) as ArrayRef],
        );
        let attributes = map_array(
            Field::new(
                "keys",
                DataType::Struct(vec![Field::new("zip", DataType::Int32, true)].into()),
                false,
            ),
            Field::new("values", DataType::Utf8, true),
            vec![0, 2],
            keys,
            Arc::new(StringArray::from(vec![Some("home"), Some("work")])) as ArrayRef,
            None,
        )?;
        let error = match project_parquet_batch_to_target_schema(
            "map-key-struct-missing-required-schema-match",
            file_schema,
            vec![attributes],
            target_schema,
        ) {
            Ok(_) => return Err("missing non-nullable map key struct child must fail".into()),
            Err(error) => {
                assert_eq!(crate::error_source_kind(error.as_ref()), "missing_column");
                error.to_string()
            }
        };

        assert!(error.contains("non-nullable target field"), "{error}");
        assert!(error.contains("attributes.key.required_country"), "{error}");
        assert!(
            error.contains("is missing from the Parquet file"),
            "{error}"
        );

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_reshapes_map_list_key_struct_by_field_id()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_element_fields = vec![
            Field::new("city", DataType::Utf8, true).with_metadata(field_id_metadata(11)),
            Field::new("zip", DataType::Int32, true).with_metadata(field_id_metadata(10)),
        ];
        let target_element =
            Field::new("item", DataType::Struct(target_element_fields.into()), true);
        let target_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new("keys", DataType::List(Arc::new(target_element)), false),
            Field::new("values", DataType::Utf8, true),
            true,
        )]));
        let file_element_fields = vec![
            Field::new("stale_zip", DataType::Int32, true).with_metadata(field_id_metadata(10)),
            Field::new("stale_city", DataType::Utf8, true).with_metadata(field_id_metadata(11)),
        ];
        let file_element = Field::new(
            "item",
            DataType::Struct(file_element_fields.clone().into()),
            true,
        );
        let file_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new(
                "keys",
                DataType::List(Arc::new(file_element.clone())),
                false,
            ),
            Field::new("values", DataType::Utf8, true),
            true,
        )]));
        let key_elements = struct_array(
            file_element_fields,
            vec![
                Arc::new(Int32Array::from(vec![94110, 10001, 60601])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("san francisco"),
                    Some("new york"),
                    Some("chicago"),
                ])) as ArrayRef,
            ],
        );
        let keys = list_array(file_element, vec![0, 2, 2, 3], key_elements, None)?;
        let attributes = map_array(
            Field::new(
                "keys",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Struct(
                        vec![
                            Field::new("stale_zip", DataType::Int32, true)
                                .with_metadata(field_id_metadata(10)),
                            Field::new("stale_city", DataType::Utf8, true)
                                .with_metadata(field_id_metadata(11)),
                        ]
                        .into(),
                    ),
                    true,
                ))),
                false,
            ),
            Field::new("values", DataType::Utf8, true),
            vec![0, 2, 2, 3],
            keys,
            Arc::new(StringArray::from(vec![
                Some("home"),
                Some("work"),
                Some("other"),
            ])) as ArrayRef,
            Some(NullBuffer::from(vec![true, false, true])),
        )?;

        let batch = project_parquet_batch_to_target_schema(
            "map-list-key-struct-field-id-schema-match",
            file_schema,
            vec![attributes],
            target_schema,
        )?;
        let attributes = batch
            .column(0)
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or("expected attributes MapArray")?;
        let keys = attributes
            .keys()
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or("expected map key ListArray")?;
        let key_elements = keys
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected key element StructArray")?;
        let values = attributes
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected map value StringArray")?;
        let cities = key_elements
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected city StringArray")?;
        let zips = key_elements
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected zip Int32Array")?;

        assert_eq!(attributes.value_offsets(), &[0, 2, 2, 3]);
        assert!(attributes.is_valid(0));
        assert!(attributes.is_null(1));
        assert!(attributes.is_valid(2));
        assert_eq!(keys.value_offsets(), &[0, 2, 2, 3]);
        assert_eq!(key_elements.fields()[0].name(), "city");
        assert_eq!(key_elements.fields()[1].name(), "zip");
        assert_eq!(cities.value(0), "san francisco");
        assert_eq!(cities.value(2), "chicago");
        assert_eq!(zips.value(0), 94110);
        assert_eq!(zips.value(2), 60601);
        assert_eq!(values.value(0), "home");
        assert_eq!(values.value(2), "other");

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_reshapes_nested_map_key_struct_by_field_id()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_inner_key_fields = vec![
            Field::new("city", DataType::Utf8, true).with_metadata(field_id_metadata(11)),
            Field::new("zip", DataType::Int32, true).with_metadata(field_id_metadata(10)),
        ];
        let target_inner_key = Field::new(
            "keys",
            DataType::Struct(target_inner_key_fields.into()),
            false,
        );
        let target_outer_key = map_field(
            "keys",
            target_inner_key,
            Field::new("values", DataType::Int32, true),
            false,
        );
        let target_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            target_outer_key,
            Field::new("values", DataType::Utf8, true),
            true,
        )]));
        let file_inner_key_fields = vec![
            Field::new("stale_zip", DataType::Int32, true).with_metadata(field_id_metadata(10)),
            Field::new("stale_city", DataType::Utf8, true).with_metadata(field_id_metadata(11)),
        ];
        let file_inner_key = Field::new(
            "keys",
            DataType::Struct(file_inner_key_fields.clone().into()),
            false,
        );
        let file_outer_key = map_field(
            "keys",
            file_inner_key.clone(),
            Field::new("values", DataType::Int32, true),
            false,
        );
        let file_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            file_outer_key.clone(),
            Field::new("values", DataType::Utf8, true),
            true,
        )]));
        let inner_keys = struct_array(
            file_inner_key_fields,
            vec![
                Arc::new(Int32Array::from(vec![94110, 10001, 60601])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("san francisco"),
                    Some("new york"),
                    Some("chicago"),
                ])) as ArrayRef,
            ],
        );
        let outer_keys = map_array(
            file_inner_key,
            Field::new("values", DataType::Int32, true),
            vec![0, 2, 2, 3],
            inner_keys,
            Arc::new(Int32Array::from(vec![7, 8, 9])) as ArrayRef,
            None,
        )?;
        let attributes = map_array(
            file_outer_key,
            Field::new("values", DataType::Utf8, true),
            vec![0, 2, 2, 3],
            outer_keys,
            Arc::new(StringArray::from(vec![
                Some("home"),
                Some("work"),
                Some("other"),
            ])) as ArrayRef,
            Some(NullBuffer::from(vec![true, false, true])),
        )?;

        let batch = project_parquet_batch_to_target_schema(
            "nested-map-key-struct-field-id-schema-match",
            file_schema,
            vec![attributes],
            target_schema,
        )?;
        let attributes = batch
            .column(0)
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or("expected attributes MapArray")?;
        let outer_keys = attributes
            .keys()
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or("expected outer key MapArray")?;
        let inner_keys = outer_keys
            .keys()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected inner key StructArray")?;
        let outer_values = attributes
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected outer value StringArray")?;
        let inner_values = outer_keys
            .values()
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected inner value Int32Array")?;
        let cities = inner_keys
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected city StringArray")?;
        let zips = inner_keys
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected zip Int32Array")?;

        assert_eq!(attributes.value_offsets(), &[0, 2, 2, 3]);
        assert_eq!(outer_keys.value_offsets(), &[0, 2, 2, 3]);
        assert!(attributes.is_null(1));
        assert_eq!(inner_keys.fields()[0].name(), "city");
        assert_eq!(inner_keys.fields()[1].name(), "zip");
        assert_eq!(cities.value(0), "san francisco");
        assert_eq!(cities.value(2), "chicago");
        assert_eq!(zips.value(0), 94110);
        assert_eq!(zips.value(2), 60601);
        assert_eq!(inner_values.value(0), 7);
        assert_eq!(inner_values.value(2), 9);
        assert_eq!(outer_values.value(0), "home");
        assert_eq!(outer_values.value(2), "other");

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_reshapes_map_key_and_value_structs_by_field_id()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_key_fields = vec![
            Field::new("city", DataType::Utf8, true).with_metadata(field_id_metadata(11)),
            Field::new("zip", DataType::Int32, true).with_metadata(field_id_metadata(10)),
        ];
        let target_value_fields = vec![
            Field::new("label", DataType::Utf8, true).with_metadata(field_id_metadata(21)),
            Field::new("score", DataType::Int32, true).with_metadata(field_id_metadata(20)),
        ];
        let target_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new("keys", DataType::Struct(target_key_fields.into()), false),
            Field::new("values", DataType::Struct(target_value_fields.into()), true),
            true,
        )]));
        let file_key_fields = vec![
            Field::new("stale_zip", DataType::Int32, true).with_metadata(field_id_metadata(10)),
            Field::new("stale_city", DataType::Utf8, true).with_metadata(field_id_metadata(11)),
        ];
        let file_value_fields = vec![
            Field::new("stale_score", DataType::Int32, true).with_metadata(field_id_metadata(20)),
            Field::new("stale_label", DataType::Utf8, true).with_metadata(field_id_metadata(21)),
        ];
        let file_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new(
                "keys",
                DataType::Struct(file_key_fields.clone().into()),
                false,
            ),
            Field::new(
                "values",
                DataType::Struct(file_value_fields.clone().into()),
                true,
            ),
            true,
        )]));
        let keys = struct_array(
            file_key_fields,
            vec![
                Arc::new(Int32Array::from(vec![94110, 10001, 60601])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("san francisco"),
                    Some("new york"),
                    Some("chicago"),
                ])) as ArrayRef,
            ],
        );
        let values = struct_array(
            file_value_fields,
            vec![
                Arc::new(Int32Array::from(vec![7, 8, 9])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("home"),
                    Some("work"),
                    Some("other"),
                ])) as ArrayRef,
            ],
        );
        let attributes = map_array(
            Field::new(
                "keys",
                DataType::Struct(
                    vec![
                        Field::new("stale_zip", DataType::Int32, true)
                            .with_metadata(field_id_metadata(10)),
                        Field::new("stale_city", DataType::Utf8, true)
                            .with_metadata(field_id_metadata(11)),
                    ]
                    .into(),
                ),
                false,
            ),
            Field::new(
                "values",
                DataType::Struct(
                    vec![
                        Field::new("stale_score", DataType::Int32, true)
                            .with_metadata(field_id_metadata(20)),
                        Field::new("stale_label", DataType::Utf8, true)
                            .with_metadata(field_id_metadata(21)),
                    ]
                    .into(),
                ),
                true,
            ),
            vec![0, 2, 2, 3],
            keys,
            values,
            Some(NullBuffer::from(vec![true, false, true])),
        )?;

        let batch = project_parquet_batch_to_target_schema(
            "map-key-and-value-struct-field-id-schema-match",
            file_schema,
            vec![attributes],
            target_schema,
        )?;
        let attributes = batch
            .column(0)
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or("expected attributes MapArray")?;
        let keys = attributes
            .keys()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected map key StructArray")?;
        let values = attributes
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected map value StructArray")?;
        let cities = keys
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected city StringArray")?;
        let zips = keys
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected zip Int32Array")?;
        let labels = values
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected label StringArray")?;
        let scores = values
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected score Int32Array")?;

        assert_eq!(attributes.value_offsets(), &[0, 2, 2, 3]);
        assert!(attributes.is_null(1));
        assert_eq!(keys.fields()[0].name(), "city");
        assert_eq!(keys.fields()[1].name(), "zip");
        assert_eq!(values.fields()[0].name(), "label");
        assert_eq!(values.fields()[1].name(), "score");
        assert_eq!(cities.value(0), "san francisco");
        assert_eq!(zips.value(0), 94110);
        assert_eq!(labels.value(0), "home");
        assert_eq!(scores.value(0), 7);
        assert_eq!(cities.value(2), "chicago");
        assert_eq!(zips.value(2), 60601);
        assert_eq!(labels.value(2), "other");
        assert_eq!(scores.value(2), 9);

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_reshapes_map_value_struct_by_field_id()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_value_fields = vec![
            Field::new("city", DataType::Utf8, true).with_metadata(field_id_metadata(11)),
            Field::new("zip", DataType::Int32, true).with_metadata(field_id_metadata(10)),
        ];
        let target_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new("keys", DataType::Utf8, false),
            Field::new("values", DataType::Struct(target_value_fields.into()), true),
            true,
        )]));
        let file_value_fields = vec![
            Field::new("stale_zip", DataType::Int32, true).with_metadata(field_id_metadata(10)),
            Field::new("stale_city", DataType::Utf8, true).with_metadata(field_id_metadata(11)),
        ];
        let file_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new("keys", DataType::Utf8, false),
            Field::new(
                "values",
                DataType::Struct(file_value_fields.clone().into()),
                true,
            ),
            true,
        )]));
        let values = struct_array(
            file_value_fields,
            vec![
                Arc::new(Int32Array::from(vec![94110, 10001, 60601])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("san francisco"),
                    Some("new york"),
                    Some("chicago"),
                ])) as ArrayRef,
            ],
        );
        let attributes = map_array(
            Field::new("keys", DataType::Utf8, false),
            Field::new(
                "values",
                DataType::Struct(
                    vec![
                        Field::new("stale_zip", DataType::Int32, true)
                            .with_metadata(field_id_metadata(10)),
                        Field::new("stale_city", DataType::Utf8, true)
                            .with_metadata(field_id_metadata(11)),
                    ]
                    .into(),
                ),
                true,
            ),
            vec![0, 2, 2, 3],
            Arc::new(StringArray::from(vec![
                Some("home"),
                Some("work"),
                Some("other"),
            ])) as ArrayRef,
            values,
            Some(NullBuffer::from(vec![true, false, true])),
        )?;

        let batch = project_parquet_batch_to_target_schema(
            "map-value-struct-field-id-schema-match",
            file_schema,
            vec![attributes],
            target_schema,
        )?;
        let attributes = batch
            .column(0)
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or("expected attributes MapArray")?;
        let keys = attributes
            .keys()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected map key StringArray")?;
        let values = attributes
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected map value StructArray")?;
        let cities = values
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected city StringArray")?;
        let zips = values
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected zip Int32Array")?;

        assert_eq!(attributes.value_offsets(), &[0, 2, 2, 3]);
        assert!(attributes.is_valid(0));
        assert!(attributes.is_null(1));
        assert!(attributes.is_valid(2));
        assert_eq!(keys.value(0), "home");
        assert_eq!(keys.value(2), "other");
        assert_eq!(values.fields()[0].name(), "city");
        assert_eq!(values.fields()[1].name(), "zip");
        assert_eq!(cities.value(0), "san francisco");
        assert_eq!(cities.value(2), "chicago");
        assert_eq!(zips.value(0), 94110);
        assert_eq!(zips.value(2), 60601);

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_null_fills_missing_nullable_map_value_struct_child()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_value_fields = vec![
            Field::new("zip", DataType::Int32, true),
            Field::new("country", DataType::Utf8, true),
        ];
        let target_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new("keys", DataType::Utf8, false),
            Field::new("values", DataType::Struct(target_value_fields.into()), true),
            true,
        )]));
        let file_value_fields = vec![Field::new("zip", DataType::Int32, true)];
        let file_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new("keys", DataType::Utf8, false),
            Field::new(
                "values",
                DataType::Struct(file_value_fields.clone().into()),
                true,
            ),
            true,
        )]));
        let values = struct_array(
            file_value_fields,
            vec![Arc::new(Int32Array::from(vec![94110, 10001, 60601, 85001, 73301])) as ArrayRef],
        );
        let attributes = map_array(
            Field::new("keys", DataType::Utf8, false),
            Field::new(
                "values",
                DataType::Struct(vec![Field::new("zip", DataType::Int32, true)].into()),
                true,
            ),
            vec![0, 2, 2, 5],
            Arc::new(StringArray::from(vec![
                Some("home"),
                Some("work"),
                Some("other"),
                Some("billing"),
                Some("shipping"),
            ])) as ArrayRef,
            values,
            Some(NullBuffer::from(vec![true, false, true])),
        )?;

        let batch = project_parquet_batch_to_target_schema(
            "map-value-struct-missing-nullable-schema-match",
            file_schema,
            vec![attributes],
            target_schema,
        )?;
        let attributes = batch
            .column(0)
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or("expected attributes MapArray")?;
        let values = attributes
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("expected map value StructArray")?;
        let countries = values
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("expected country StringArray")?;

        assert_eq!(attributes.value_offsets(), &[0, 2, 2, 5]);
        assert!(attributes.is_null(1));
        assert_eq!(values.fields()[1].name(), "country");
        assert_eq!(countries.len(), 5);
        assert_eq!(countries.null_count(), 5);

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_rejects_missing_non_nullable_map_value_struct_child()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_value_fields = vec![
            Field::new("zip", DataType::Int32, true),
            Field::new("required_country", DataType::Utf8, false),
        ];
        let target_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new("keys", DataType::Utf8, false),
            Field::new("values", DataType::Struct(target_value_fields.into()), true),
            true,
        )]));
        let file_value_fields = vec![Field::new("zip", DataType::Int32, true)];
        let file_schema = Arc::new(Schema::new(vec![map_field(
            "attributes",
            Field::new("keys", DataType::Utf8, false),
            Field::new(
                "values",
                DataType::Struct(file_value_fields.clone().into()),
                true,
            ),
            true,
        )]));
        let values = struct_array(
            file_value_fields,
            vec![Arc::new(Int32Array::from(vec![94110, 10001])) as ArrayRef],
        );
        let attributes = map_array(
            Field::new("keys", DataType::Utf8, false),
            Field::new(
                "values",
                DataType::Struct(vec![Field::new("zip", DataType::Int32, true)].into()),
                true,
            ),
            vec![0, 2],
            Arc::new(StringArray::from(vec![Some("home"), Some("work")])) as ArrayRef,
            values,
            None,
        )?;
        let error = match project_parquet_batch_to_target_schema(
            "map-value-struct-missing-required-schema-match",
            file_schema,
            vec![attributes],
            target_schema,
        ) {
            Ok(_) => return Err("missing non-nullable map value struct child must fail".into()),
            Err(error) => {
                assert_eq!(crate::error_source_kind(error.as_ref()), "missing_column");
                error.to_string()
            }
        };

        assert!(error.contains("non-nullable target field"), "{error}");
        assert!(
            error.contains("attributes.value.required_country"),
            "{error}"
        );
        assert!(
            error.contains("is missing from the Parquet file"),
            "{error}"
        );

        Ok(())
    }

    #[test]
    fn direct_parquet_schema_alignment_rejects_missing_non_nullable_nested_child()
    -> Result<(), Box<dyn std::error::Error>> {
        let target_profile_fields = vec![
            Field::new("age", DataType::Int32, true),
            Field::new("required_code", DataType::Utf8, false),
        ];
        let target_schema = Arc::new(Schema::new(vec![struct_field(
            "profile",
            target_profile_fields,
            true,
        )]));
        let file_profile_fields = vec![Field::new("age", DataType::Int32, true)];
        let file_schema = Arc::new(Schema::new(vec![struct_field(
            "profile",
            file_profile_fields.clone(),
            true,
        )]));
        let profile = struct_array(
            file_profile_fields,
            vec![Arc::new(Int32Array::from(vec![34, 41])) as ArrayRef],
        );
        let error = match project_parquet_batch_to_target_schema(
            "nested-missing-required-schema-match",
            file_schema,
            vec![profile],
            target_schema,
        ) {
            Ok(_) => return Err("missing nested required child must fail".into()),
            Err(error) => error,
        };
        assert_eq!(crate::error_source_kind(error.as_ref()), "missing_column");
        let display = error.to_string();

        assert!(display.contains("non-nullable target field"), "{display}");
        assert!(display.contains("profile.required_code"), "{display}");
        assert!(
            display.contains("is missing from the Parquet file"),
            "{display}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn matches_top_level_fields_by_id_reorders_casts_and_null_fills()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = TestDir::new("direct-top-level-schema-match")?;
        let file_schema = Arc::new(Schema::new(vec![
            field_with_id("stale_name", DataType::Utf8, true, 2),
            field_with_id("stale_id", DataType::Int32, false, 1),
        ]));
        let bytes = parquet_bytes_for(
            file_schema,
            vec![
                Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
                Arc::new(Int32Array::from(vec![1, 2, 3])),
            ],
        )?;
        fs::write(root.path().join("part.parquet"), &bytes)?;
        let target_schema = Arc::new(Schema::new(vec![
            field_with_id("id", DataType::Int64, false, 1),
            field_with_id("name", DataType::Utf8, true, 2),
            Field::new("added", DataType::Utf8, true),
        ]));
        let reader = reader(&root, DeltaScanExecutionOptions::new(), metrics())?;
        let task = task("part.parquet", Some(u64::try_from(bytes.len())?))?;
        let mut stream = reader
            .open_physical_parquet_stream(&task, &target_schema, Default::default())
            .await?;
        let batch = stream.next_batch().await?.ok_or("expected one batch")?;

        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            vec!["id", "name", "added"]
        );
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("expected cast Int64Array")?
                .values(),
            &[1, 2, 3]
        );
        assert_eq!(batch.column(2).null_count(), 3);
        assert!(stream.next_batch().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn casts_top_level_timestamp_and_rejects_incompatible_or_missing_required_fields()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = TestDir::new("direct-top-level-casts")?;
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "event_ts",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        )]));
        let bytes = parquet_bytes_for(
            file_schema,
            vec![Arc::new(TimestampNanosecondArray::from(vec![
                Some(1_704_067_200_000_000_000),
                None,
            ]))],
        )?;
        fs::write(root.path().join("part.parquet"), &bytes)?;
        let reader = reader(&root, DeltaScanExecutionOptions::new(), metrics())?;
        let task = task("part.parquet", Some(u64::try_from(bytes.len())?))?;
        let timestamp_schema = Arc::new(Schema::new(vec![Field::new(
            "event_ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        )]));
        let mut stream = reader
            .open_physical_parquet_stream(&task, &timestamp_schema, Default::default())
            .await?;
        let batch = stream.next_batch().await?.ok_or("expected one batch")?;
        let timestamps = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or("expected TimestampMicrosecondArray")?;
        assert_eq!(timestamps.timezone(), Some("UTC"));
        assert_eq!(timestamps.value(0), 1_704_067_200_000_000);
        assert!(timestamps.is_null(1));

        for target_schema in [
            Arc::new(Schema::new(vec![Field::new(
                "event_ts",
                DataType::Utf8,
                true,
            )])),
            Arc::new(Schema::new(vec![Field::new(
                "required",
                DataType::Int32,
                false,
            )])),
        ] {
            let error = match reader
                .open_physical_parquet_stream(&task, &target_schema, Default::default())
                .await
            {
                Ok(_) => return Err("unsupported schema must fail".into()),
                Err(error) => error,
            };
            assert_eq!(error.code(), "data_file_read");
            assert_eq!(
                error.source_kind(),
                Some(if target_schema.field(0).name() == "required" {
                    "missing_column"
                } else {
                    "unexpected_column_type"
                })
            );
            assert_eq!(
                error.to_string(),
                "delta reader error: phase=data_file_read code=data_file_read reason=parquet_schema_match_failed"
            );
        }
        Ok(())
    }
}
