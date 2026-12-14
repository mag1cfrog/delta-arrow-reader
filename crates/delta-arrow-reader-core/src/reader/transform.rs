//! Private physical-to-logical transform service.

use std::sync::Arc;

use arrow::{
    compute::cast,
    datatypes::{DataType, FieldRef, Schema, SchemaRef},
    record_batch::{RecordBatch, RecordBatchOptions},
};
use snafu::ResultExt;

use super::planning::{DeltaScanFileTask, DeltaScanPlan};
use crate::{
    DeltaReaderError,
    error::{DataFileReadSnafu, PhysicalToLogicalTransformSnafu},
};

pub(crate) fn align_batch_to_logical_schema(
    batch: RecordBatch,
    logical_schema: &SchemaRef,
    mismatch_message: &'static str,
) -> Result<RecordBatch, DeltaReaderError> {
    if batch.schema().as_ref() == logical_schema.as_ref() {
        return Ok(batch);
    }
    let mismatch_reason = if batch.num_columns() != logical_schema.fields().len() {
        Some("backend_field_count_mismatch")
    } else {
        batch
            .schema()
            .fields()
            .iter()
            .zip(logical_schema.fields())
            .find_map(|(actual, expected)| {
                if actual.name() != expected.name() {
                    Some("backend_field_name_mismatch")
                } else if actual.is_nullable() != expected.is_nullable() {
                    Some("backend_nullability_mismatch")
                } else {
                    view_type_mismatch_reason(actual.data_type(), expected.data_type())
                }
            })
    };
    if let Some(reason) = mismatch_reason {
        return Err(delta_kernel::KernelError::generic(mismatch_message))
            .boxed()
            .context(DataFileReadSnafu { reason });
    }
    let columns = batch
        .columns()
        .iter()
        .zip(logical_schema.fields())
        .map(|(column, field)| {
            if column.data_type() == field.data_type() {
                Ok(Arc::clone(column))
            } else {
                cast(column.as_ref(), field.data_type())
            }
        })
        .collect::<Result<Vec<_>, _>>()
        .boxed()
        .context(DataFileReadSnafu {
            reason: "backend_logical_schema_mismatch",
        })?;
    RecordBatch::try_new_with_options(
        Arc::clone(logical_schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .boxed()
    .context(DataFileReadSnafu {
        reason: "backend_logical_schema_mismatch",
    })
}

pub(crate) fn schema_with_view_types(schema: &Schema) -> SchemaRef {
    Arc::new(Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(field_with_view_types)
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    ))
}

pub(crate) fn schema_uses_view_types(schema: &Schema) -> bool {
    schema
        .fields()
        .iter()
        .any(|field| data_type_uses_view_types(field.data_type()))
}

fn field_with_view_types(field: &FieldRef) -> FieldRef {
    let data_type = match field.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
        DataType::Binary | DataType::LargeBinary => DataType::BinaryView,
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(field_with_view_types).collect())
        }
        DataType::List(inner) => DataType::List(field_with_view_types(inner)),
        DataType::LargeList(inner) => DataType::LargeList(field_with_view_types(inner)),
        DataType::ListView(inner) => DataType::ListView(field_with_view_types(inner)),
        DataType::LargeListView(inner) => DataType::LargeListView(field_with_view_types(inner)),
        DataType::Map(inner, ordered) => DataType::Map(field_with_view_types(inner), *ordered),
        _ => return Arc::clone(field),
    };
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}

fn data_type_uses_view_types(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8View | DataType::BinaryView => true,
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| data_type_uses_view_types(field.data_type())),
        DataType::List(inner)
        | DataType::LargeList(inner)
        | DataType::ListView(inner)
        | DataType::LargeListView(inner)
        | DataType::Map(inner, _) => data_type_uses_view_types(inner.data_type()),
        _ => false,
    }
}

fn view_type_mismatch_reason(actual: &DataType, expected: &DataType) -> Option<&'static str> {
    if actual.equals_datatype(expected) {
        return None;
    }
    match (actual, expected) {
        (DataType::Utf8 | DataType::LargeUtf8, DataType::Utf8View)
        | (DataType::Binary | DataType::LargeBinary, DataType::BinaryView) => None,
        (actual, DataType::Dictionary(_, expected)) => {
            (!actual.equals_datatype(expected)).then_some("backend_field_type_mismatch")
        }
        (DataType::Struct(actual), DataType::Struct(expected)) => {
            if actual.len() != expected.len() {
                Some("backend_field_count_mismatch")
            } else {
                actual.iter().zip(expected).find_map(|(actual, expected)| {
                    if actual.is_nullable() != expected.is_nullable() {
                        Some("backend_nullability_mismatch")
                    } else {
                        view_type_mismatch_reason(actual.data_type(), expected.data_type())
                    }
                })
            }
        }
        (DataType::List(actual), DataType::List(expected))
        | (DataType::LargeList(actual), DataType::LargeList(expected))
        | (DataType::ListView(actual), DataType::ListView(expected))
        | (DataType::LargeListView(actual), DataType::LargeListView(expected)) => {
            if actual.is_nullable() != expected.is_nullable() {
                Some("backend_nullability_mismatch")
            } else {
                view_type_mismatch_reason(actual.data_type(), expected.data_type())
            }
        }
        (DataType::Map(actual, actual_ordered), DataType::Map(expected, expected_ordered)) => {
            if actual_ordered != expected_ordered {
                Some("backend_field_type_mismatch")
            } else if actual.is_nullable() != expected.is_nullable() {
                Some("backend_nullability_mismatch")
            } else {
                view_type_mismatch_reason(actual.data_type(), expected.data_type())
            }
        }
        _ => Some("backend_field_type_mismatch"),
    }
}

#[allow(dead_code)]
impl DeltaScanPlan {
    pub(crate) fn apply_transform(
        &self,
        task: &DeltaScanFileTask,
        batch: RecordBatch,
    ) -> Result<RecordBatch, DeltaReaderError> {
        let physical_rows = batch.num_rows();
        let batch = task
            .transform
            .apply(&self.engine_context, &self.kernel_schemas, batch)
            .boxed()
            .context(PhysicalToLogicalTransformSnafu {
                reason: "kernel_transform_failed",
            })?;

        if batch.num_rows() != physical_rows
            || batch.schema().as_ref() != self.logical_schema.as_ref()
        {
            return Err(delta_kernel::KernelError::generic(
                "transform_output_mismatch",
            ))
            .boxed()
            .context(PhysicalToLogicalTransformSnafu {
                reason: "transform_output_mismatch",
            });
        }

        Ok(batch)
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use arrow::{
        array::{Array, DictionaryArray, StringArray, StringViewArray},
        datatypes::{DataType, Field, Schema, UInt16Type},
        record_batch::{RecordBatch, RecordBatchOptions},
    };

    use super::{align_batch_to_logical_schema, schema_uses_view_types, schema_with_view_types};

    #[test]
    fn empty_projection_alignment_preserves_rows_and_target_metadata()
    -> Result<(), Box<dyn std::error::Error>> {
        let source_schema = Arc::new(Schema::empty());
        let target_schema = Arc::new(Schema::empty().with_metadata(HashMap::from([(
            "schema-key".to_owned(),
            "target-value".to_owned(),
        )])));
        for rows in [0, 1, 17] {
            let source = RecordBatch::try_new_with_options(
                Arc::clone(&source_schema),
                vec![],
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )?;
            for schema in [&source_schema, &target_schema] {
                let aligned =
                    align_batch_to_logical_schema(source.clone(), schema, "schema mismatch")?;
                assert_eq!(aligned.schema(), *schema);
                assert_eq!(aligned.num_columns(), 0);
                assert_eq!(aligned.num_rows(), rows);
            }
        }
        Ok(())
    }

    #[test]
    fn view_schema_recurses_and_preserves_schema_contract() {
        let field_metadata = HashMap::from([("field-key".to_owned(), "field-value".to_owned())]);
        let schema_metadata = HashMap::from([("schema-key".to_owned(), "schema-value".to_owned())]);
        let map_entries = Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", DataType::Binary, true),
                ]
                .into(),
            ),
            false,
        );
        let schema = Schema::new_with_metadata(
            vec![
                Field::new("text", DataType::Utf8, true).with_metadata(field_metadata.clone()),
                Field::new(
                    "nested",
                    DataType::Struct(vec![Field::new("label", DataType::LargeUtf8, true)].into()),
                    true,
                ),
                Field::new(
                    "items",
                    DataType::List(Arc::new(Field::new("item", DataType::Binary, true))),
                    true,
                ),
                Field::new(
                    "properties",
                    DataType::Map(Arc::new(map_entries), false),
                    true,
                ),
            ],
            schema_metadata.clone(),
        );

        let mapped = schema_with_view_types(&schema);
        let expected_map_entries = Field::new(
            "entries",
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Utf8View, false),
                    Field::new("value", DataType::BinaryView, true),
                ]
                .into(),
            ),
            false,
        );
        assert_eq!(
            mapped.as_ref(),
            &Schema::new_with_metadata(
                vec![
                    Field::new("text", DataType::Utf8View, true).with_metadata(field_metadata),
                    Field::new(
                        "nested",
                        DataType::Struct(
                            vec![Field::new("label", DataType::Utf8View, true)].into(),
                        ),
                        true,
                    ),
                    Field::new(
                        "items",
                        DataType::List(Arc::new(Field::new("item", DataType::BinaryView, true,))),
                        true,
                    ),
                    Field::new(
                        "properties",
                        DataType::Map(Arc::new(expected_map_entries), false),
                        true,
                    ),
                ],
                schema_metadata,
            )
        );
        assert!(schema_uses_view_types(mapped.as_ref()));
        assert!(!schema_uses_view_types(&schema));
        assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
    }

    #[test]
    fn alignment_accepts_only_explicit_representations_and_fails_closed() {
        let source_schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, true)]));
        let source = RecordBatch::try_new(
            Arc::clone(&source_schema),
            vec![Arc::new(StringArray::from(vec![Some("safe"), None]))],
        )
        .expect("source batch");
        let view_schema = Arc::new(Schema::new(vec![Field::new(
            "text",
            DataType::Utf8View,
            true,
        )]));
        let aligned =
            align_batch_to_logical_schema(source.clone(), &view_schema, "hostile schema mismatch")
                .expect("Utf8 should align to Utf8View");
        let values = aligned
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("StringView output");
        assert_eq!(values.iter().collect::<Vec<_>>(), [Some("safe"), None]);

        for (hostile_schema, reason) in [
            (Schema::empty(), "backend_field_count_mismatch"),
            (
                Schema::new(vec![Field::new("secret_name", DataType::Utf8View, true)]),
                "backend_field_name_mismatch",
            ),
            (
                Schema::new(vec![Field::new("text", DataType::Utf8View, false)]),
                "backend_nullability_mismatch",
            ),
            (
                Schema::new(vec![Field::new("text", DataType::Int32, true)]),
                "backend_field_type_mismatch",
            ),
        ] {
            let error = align_batch_to_logical_schema(
                source.clone(),
                &Arc::new(hostile_schema),
                "secret schema mismatch",
            )
            .expect_err("incompatible schema must fail");
            assert_eq!(error.code(), "data_file_read");
            assert_eq!(error.reason(), reason);
            assert!(!format!("{error} {error:?}").contains("secret"));
        }

        let partition_source = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "region",
                DataType::Utf8,
                false,
            )])),
            vec![Arc::new(StringArray::from(vec!["west", "west"]))],
        )
        .expect("partition batch");
        let partition_schema = Arc::new(Schema::new(vec![Field::new(
            "region",
            DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
            false,
        )]));
        let partition = align_batch_to_logical_schema(
            partition_source,
            &partition_schema,
            "hostile schema mismatch",
        )
        .expect("partition should dictionary encode");
        let partition = partition
            .column(0)
            .as_any()
            .downcast_ref::<DictionaryArray<UInt16Type>>()
            .expect("UInt16 dictionary");
        assert_eq!(partition.keys().values(), &[0, 0]);
        let partition_values = partition
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("Utf8 dictionary values");
        assert_eq!(partition_values.iter().collect::<Vec<_>>(), [Some("west")]);

        let too_many_values = (0..=usize::from(u8::MAX) + 1)
            .map(|value| value.to_string())
            .collect::<Vec<_>>();
        let overflow = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "region",
                DataType::Utf8,
                false,
            )])),
            vec![Arc::new(StringArray::from(too_many_values))],
        )
        .expect("overflow source");
        let undersized_dictionary = Arc::new(Schema::new(vec![Field::new(
            "region",
            DataType::Dictionary(Box::new(DataType::UInt8), Box::new(DataType::Utf8)),
            false,
        )]));
        assert!(
            align_batch_to_logical_schema(
                overflow,
                &undersized_dictionary,
                "hostile schema mismatch",
            )
            .is_err()
        );
    }

    #[test]
    fn nested_schema_failures_keep_the_known_mismatch_category() {
        let required = Arc::new(Field::new("secret_child", DataType::Utf8, false));
        let optional = Arc::new(Field::new("secret_child", DataType::Utf8View, true));
        for (actual, expected, reason) in [
            (
                DataType::Struct(vec![required.clone()].into()),
                DataType::Struct(vec![optional.clone()].into()),
                "backend_nullability_mismatch",
            ),
            (
                DataType::Struct(vec![required.clone()].into()),
                DataType::Struct(Vec::<Field>::new().into()),
                "backend_field_count_mismatch",
            ),
            (
                DataType::List(required.clone()),
                DataType::List(optional),
                "backend_nullability_mismatch",
            ),
            (
                DataType::List(required),
                DataType::List(Arc::new(Field::new("secret_child", DataType::Int64, false))),
                "backend_field_type_mismatch",
            ),
        ] {
            let source = RecordBatch::new_empty(Arc::new(Schema::new(vec![Field::new(
                "secret_parent",
                actual,
                true,
            )])));
            let target = Arc::new(Schema::new(vec![Field::new(
                "secret_parent",
                expected,
                true,
            )]));
            let error = align_batch_to_logical_schema(source, &target, "secret mismatch")
                .expect_err("incompatible nested schema must fail");
            assert_eq!(error.reason(), reason);
            assert!(!format!("{error} {error:?}").contains("secret"));
        }
    }
}
