use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, FixedSizeListArray, GenericListArray, OffsetSizeTrait, StructArray, make_array,
};
use datafusion::arrow::buffer::{BooleanBuffer, NullBuffer};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::cast::{as_large_list_array, as_list_array};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_datafusion_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum ListProjection {
    General,
    Inline,
    InlineOuter,
    InlineExpression,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ArrayStructField {
    signature: Signature,
    list_projection: ListProjection,
}

impl Default for ArrayStructField {
    fn default() -> Self {
        Self::new()
    }
}

impl ArrayStructField {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
            list_projection: ListProjection::General,
        }
    }

    pub fn for_inline_expression() -> Self {
        Self {
            list_projection: ListProjection::InlineExpression,
            ..Self::new()
        }
    }

    pub fn for_inline_column() -> Self {
        Self {
            list_projection: ListProjection::Inline,
            ..Self::new()
        }
    }

    pub fn for_inline_outer_column() -> Self {
        Self {
            list_projection: ListProjection::InlineOuter,
            ..Self::new()
        }
    }

    fn field_name<'a>(&self, value: Option<&'a ScalarValue>) -> Result<&'a str> {
        value
            .and_then(|x| x.try_as_str().flatten())
            .filter(|x| !x.is_empty())
            .ok_or_else(|| {
                plan_datafusion_err!("{} requires a non-empty literal field name", self.name())
            })
    }

    fn list_field(data_type: &DataType) -> Result<&FieldRef> {
        match data_type {
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _) => Ok(field),
            _ => exec_err!("array_struct_field requires a list, got {data_type}"),
        }
    }

    fn list_item_field(field: &FieldRef, nullable: bool) -> FieldRef {
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_name(Field::LIST_FIELD_DEFAULT_NAME)
                .with_nullable(nullable),
        )
    }

    fn return_type_for_list(&self, data_type: &DataType, field_name: &str) -> Result<DataType> {
        let list_field = Self::list_field(data_type)?;
        let DataType::Struct(fields) = list_field.data_type() else {
            return exec_err!(
                "array_struct_field requires a list of structs, got {}",
                list_field.data_type()
            );
        };
        let (_, child) = fields
            .find(field_name)
            .ok_or_else(|| exec_datafusion_err!("missing field: {field_name}"))?;
        let nullable = list_field.is_nullable() || child.is_nullable();
        let field = Self::list_item_field(child, nullable);
        let field = if self.list_projection != ListProjection::General
            && list_field.is_nullable()
            && child.data_type().is_nested()
        {
            nullable_inline_field(&field, true)
        } else {
            field
        };
        match data_type {
            DataType::List(_) => Ok(DataType::List(field)),
            DataType::LargeList(_) => Ok(DataType::LargeList(field)),
            DataType::FixedSizeList(_, size) => Ok(DataType::FixedSizeList(field, *size)),
            _ => unreachable!("list_field accepted only list data types"),
        }
    }

    fn struct_values(
        values: &ArrayRef,
        field_name: &str,
        reuse_int64_child: bool,
    ) -> Result<(ArrayRef, FieldRef)> {
        let Some(struct_array) = values.as_any().downcast_ref::<StructArray>() else {
            return exec_err!(
                "array_struct_field requires list values to be structs, got {}",
                values.data_type()
            );
        };
        let (index, field) = struct_array
            .fields()
            .find(field_name)
            .ok_or_else(|| exec_datafusion_err!("missing field: {field_name}"))?;
        let values = struct_array.column(index);
        if reuse_int64_child
            && values.data_type() == &DataType::Int64
            && struct_array.nulls().is_none_or(|struct_nulls| {
                struct_nulls.null_count() == 0
                    || values
                        .nulls()
                        .is_some_and(|child_nulls| child_nulls.contains(struct_nulls))
            })
        {
            return Ok((Arc::clone(values), Arc::clone(field)));
        }
        let nulls = NullBuffer::union(struct_array.nulls(), values.nulls());
        let data = values.to_data().into_builder().nulls(nulls).build()?;
        Ok((make_array(data), Arc::clone(field)))
    }

    fn has_empty_list<O: OffsetSizeTrait>(offsets: &[O]) -> bool {
        let (left, left_tail) = offsets[..offsets.len() - 1].as_chunks::<32>();
        let (right, right_tail) = offsets[1..].as_chunks::<32>();
        left.iter().zip(right).any(|(left, right)| {
            left.iter()
                .zip(right)
                .fold(false, |empty, (a, b)| empty | (a == b))
        }) || left_tail.iter().zip(right_tail).any(|(a, b)| a == b)
    }

    fn project_list<O>(
        array: &GenericListArray<O>,
        field_name: &str,
        projection: ListProjection,
    ) -> Result<ArrayRef>
    where
        O: OffsetSizeTrait,
    {
        let list_field = Self::list_field(array.data_type())?;
        let (values, child) = Self::struct_values(
            array.values(),
            field_name,
            projection == ListProjection::Inline,
        )?;
        let offsets = array.value_offsets();
        let nulls = if projection == ListProjection::InlineOuter && Self::has_empty_list(offsets) {
            // Outer expansion preserves NULL lists as one row.
            let nonempty = NullBuffer::from(BooleanBuffer::collect_bool(array.len(), |row| {
                offsets[row] != offsets[row + 1]
            }));
            NullBuffer::union(array.nulls(), Some(&nonempty))
        } else {
            array.nulls().cloned()
        };
        Ok(Arc::new(GenericListArray::<O>::try_new(
            Self::list_item_field(&child, list_field.is_nullable() || child.is_nullable()),
            array.offsets().clone(),
            values,
            nulls,
        )?))
    }

    fn project_fixed_size_list(
        array: &FixedSizeListArray,
        size: i32,
        field_name: &str,
    ) -> Result<ArrayRef> {
        let list_field = Self::list_field(array.data_type())?;
        let (values, child) = Self::struct_values(array.values(), field_name, false)?;
        Ok(Arc::new(FixedSizeListArray::try_new(
            Self::list_item_field(&child, list_field.is_nullable() || child.is_nullable()),
            size,
            values,
            array.nulls().cloned(),
        )?))
    }
}

/// Spark widens nested fields when INLINE can encounter a NULL struct.
fn nullable_inline_field(field: &FieldRef, nullable: bool) -> FieldRef {
    let data_type = if field.extension_type_name().is_some() {
        // The fields of an Arrow extension describe its physical storage.
        field.data_type().clone()
    } else {
        match field.data_type() {
            DataType::Struct(fields) => DataType::Struct(
                fields
                    .iter()
                    .map(|f| nullable_inline_field(f, true))
                    .collect(),
            ),
            DataType::List(item) => DataType::List(nullable_inline_field(item, true)),
            DataType::LargeList(item) => DataType::LargeList(nullable_inline_field(item, true)),
            DataType::ListView(item) => DataType::ListView(nullable_inline_field(item, true)),
            DataType::LargeListView(item) => {
                DataType::LargeListView(nullable_inline_field(item, true))
            }
            DataType::FixedSizeList(item, n) => {
                DataType::FixedSizeList(nullable_inline_field(item, true), *n)
            }
            DataType::Map(entries, sorted) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return Arc::clone(field);
                };
                let [key, value] = fields.as_ref() else {
                    return Arc::clone(field);
                };
                let pairs = DataType::Struct(
                    vec![
                        nullable_inline_field(key, false),
                        nullable_inline_field(value, true),
                    ]
                    .into(),
                );
                DataType::Map(
                    Arc::new(entries.as_ref().clone().with_data_type(pairs)),
                    *sorted,
                )
            }
            scalar => scalar.clone(),
        }
    };
    Arc::new(
        field
            .as_ref()
            .clone()
            .with_nullable(nullable)
            .with_data_type(data_type),
    )
}

impl ScalarUDFImpl for ArrayStructField {
    fn name(&self) -> &str {
        "array_struct_field"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [array_field, _] = args.arg_fields else {
            return exec_err!(
                "{} requires 2 arguments, got {}",
                self.name(),
                args.arg_fields.len()
            );
        };
        let field_name = self.field_name(args.scalar_arguments.get(1).copied().flatten())?;
        let data_type = self.return_type_for_list(array_field.data_type(), field_name)?;
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            arg_fields,
            return_field,
            ..
        } = args;
        let field_name = arg_fields
            .get(1)
            .and_then(|_| args.get(1))
            .and_then(|arg| match arg {
                ColumnarValue::Scalar(value) => value.try_as_str().flatten(),
                ColumnarValue::Array(_) => None,
            })
            .filter(|x| !x.is_empty())
            .ok_or_else(|| {
                plan_datafusion_err!("{} requires a non-empty literal field name", self.name())
            })?;
        let arrays = ColumnarValue::values_to_arrays(&args[..1])?;
        let [array] = arrays.as_slice() else {
            return exec_err!("{} requires an array argument", self.name());
        };
        let projection = match (self.list_projection, &args[0]) {
            (ListProjection::Inline, ColumnarValue::Scalar(_)) => ListProjection::General,
            (projection, _) => projection,
        };
        let out = match array.data_type() {
            DataType::List(_) => Self::project_list(as_list_array(array)?, field_name, projection)?,
            DataType::LargeList(_) => {
                Self::project_list(as_large_list_array(array)?, field_name, projection)?
            }
            DataType::FixedSizeList(_, size) => {
                let Some(array) = array.as_any().downcast_ref::<FixedSizeListArray>() else {
                    return exec_err!(
                        "array_struct_field expected FixedSizeListArray, got {}",
                        array.data_type()
                    );
                };
                Self::project_fixed_size_list(array, *size, field_name)?
            }
            _ => {
                return exec_err!(
                    "array_struct_field requires a list, got {}",
                    array.data_type()
                );
            }
        };
        let out = if self.list_projection != ListProjection::General
            && Self::list_field(out.data_type())?.data_type().is_nested()
            && out.data_type() != return_field.data_type()
        {
            cast(out.as_ref(), return_field.data_type())?
        } else {
            out
        };
        Ok(ColumnarValue::Array(out))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int64Array, ListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    use datafusion_common::config::ConfigOptions;

    use super::*;

    #[test]
    fn outer_empty_offset_blocks_match_adjacent_pairs() {
        for length in [0, 1, 31, 32, 33, 63, 64, 65, 97] {
            let original: Vec<i32> = (19..=19 + length).map(|i| 2 * i).collect();
            for position in 0..=length as usize {
                let mut offsets = original.clone();
                if position < length as usize {
                    offsets[position + 1] = offsets[position];
                }
                let expected = offsets.windows(2).any(|pair| pair[0] == pair[1]);
                let wide: Vec<i64> = offsets.iter().copied().map(i64::from).collect();
                assert_eq!(ArrayStructField::has_empty_list(&offsets), expected);
                assert_eq!(ArrayStructField::has_empty_list(&wide), expected);
            }
        }
    }

    #[test]
    fn inline_outer_projection_matches_case_selection() -> Result<()> {
        let structs = StructArray::try_new(
            vec![Arc::new(
                Field::new("x", DataType::Int64, true)
                    .with_metadata([("origin".into(), "outer_field".into())].into()),
            )]
            .into(),
            vec![Arc::new(Int64Array::from(vec![
                Some(91),
                None,
                Some(3),
                Some(4),
                Some(5),
            ]))],
            Some(NullBuffer::from(vec![true, true, true, false, true])),
        )?;
        let item = Arc::new(Field::new_list_field(structs.data_type().clone(), true));
        let records = ListArray::try_new(
            item.clone(),
            OffsetBuffer::from_lengths([1, 0, 1, 1, 2]),
            Arc::new(structs),
            Some(NullBuffer::from(vec![true, true, false, true, true])),
        )?;
        fn compare<O: OffsetSizeTrait>(records: &GenericListArray<O>) -> Result<()> {
            let offsets = records.value_offsets();
            let mask = datafusion::arrow::array::BooleanArray::from_iter(
                (0..records.len())
                    .map(|row| records.is_null(row) || offsets[row] == offsets[row + 1]),
            );
            let selected = datafusion::arrow::compute::nullif(records, &mask)?;
            let selected = selected
                .as_any()
                .downcast_ref::<GenericListArray<O>>()
                .expect("nullif preserves the input list type");
            let expected = ArrayStructField::project_list(selected, "x", ListProjection::General)?;
            let actual = ArrayStructField::project_list(records, "x", ListProjection::InlineOuter)?;
            actual.to_data().validate_full()?;
            assert_eq!(actual.data_type(), expected.data_type());
            assert_eq!(actual.as_ref(), expected.as_ref());
            Ok(())
        }
        let wide = datafusion::arrow::compute::cast(&records, &DataType::LargeList(item))?;
        let wide = as_large_list_array(&wide)?;
        for (start, len) in [(0, 5), (1, 3), (3, 2), (1, 0)] {
            compare(&records.slice(start, len))?;
            compare(&wide.slice(start, len))?;
        }
        Ok(())
    }

    #[test]
    fn inline_bigint_projection_matches_the_original_list_projection() -> Result<()> {
        let field = Field::new("x", DataType::Int64, true)
            .with_metadata([("origin".into(), "inline_projection".into())].into());
        let original = ArrayStructField::new();
        let inline = ArrayStructField::for_inline_column();
        for (struct_nulls, child_value) in [
            (None, Some(4)),
            (
                Some(NullBuffer::from(vec![true, true, true, true, false, true])),
                None,
            ),
            (
                Some(NullBuffer::from(vec![true, true, true, true, false, true])),
                Some(4),
            ),
        ] {
            let structs = StructArray::try_new(
                vec![Arc::new(field.clone())].into(),
                vec![Arc::new(Int64Array::from(vec![
                    Some(99),
                    Some(0),
                    None,
                    Some(2),
                    child_value,
                    None,
                ]))],
                struct_nulls,
            )?
            .slice(1, 5);
            let item = Arc::new(Field::new_list_field(structs.data_type().clone(), true));
            let records = ListArray::try_new(
                item.clone(),
                OffsetBuffer::from_lengths([1, 0, 2, 1, 1]),
                Arc::new(structs),
                Some(NullBuffer::from(vec![true, true, false, true, true])),
            )?;
            for storage in [DataType::List(item.clone()), DataType::LargeList(item)] {
                let records = datafusion::arrow::compute::cast(&records, &storage)?;
                let result_type = original.return_type_for_list(&storage, "x")?;
                for input in [records.clone(), records.slice(1, 4), records.slice(0, 0)] {
                    let rows = input.len();
                    let args = ScalarFunctionArgs {
                        args: vec![
                            ColumnarValue::Array(input),
                            ColumnarValue::Scalar(ScalarValue::Utf8(Some("x".into()))),
                        ],
                        arg_fields: vec![
                            Arc::new(Field::new("records", storage.clone(), true)),
                            Arc::new(Field::new("name", DataType::Utf8, false)),
                        ],
                        number_rows: rows,
                        return_field: Arc::new(Field::new("projected", result_type.clone(), true)),
                        config_options: Arc::new(ConfigOptions::default()),
                    };
                    let actual = inline.invoke_with_args(args.clone())?.into_array(rows)?;
                    let expected = original.invoke_with_args(args)?.into_array(rows)?;
                    actual.to_data().validate_full()?;
                    assert_eq!(actual.data_type(), expected.data_type());
                    assert_eq!(actual.as_ref(), expected.as_ref());
                }
            }
        }
        Ok(())
    }
}
