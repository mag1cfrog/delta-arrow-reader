// SPDX-License-Identifier: Apache-2.0
// Adapted from Sail v0.8.0 for the Delta reader. See UPSTREAM.md.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, ListArray, MapArray, StructArray, new_empty_array,
};
use datafusion::arrow::compute::{cast, take_arrays};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion_common::utils::{
    adjust_offsets_for_slice, list_values, list_values_row_number, remove_list_null_values,
};
use datafusion_common::{Result, exec_err, plan_err};
use datafusion_expr::{
    ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
    HigherOrderUDFImpl, LambdaParametersProgress, ValueOrLambda, Volatility,
};

use super::utils::map_deduplicate_keys;
use crate::scalar::array::lambda_utils::value_lambda_pair;
use crate::scalar::array::spark_array_filter::filter_list_values;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MapOperation {
    Filter,
    TransformKeys { last_value_wins: bool },
    TransformValues,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MapLambda {
    operation: MapOperation,
    signature: HigherOrderSignature,
}

impl MapLambda {
    pub fn new(operation: MapOperation) -> Self {
        Self {
            operation,
            signature: HigherOrderSignature::exact(
                vec![ValueOrLambda::Value(()), ValueOrLambda::Lambda(())],
                Volatility::Immutable,
            ),
        }
    }
}

pub(crate) fn map_fields(ty: &DataType) -> Result<(&FieldRef, &Fields, bool)> {
    if let DataType::Map(entries, sorted) = ty
        && let DataType::Struct(fields) = entries.data_type()
        && fields.len() == 2
    {
        Ok((entries, fields, *sorted))
    } else {
        plan_err!("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Expected a map, got {ty}")
    }
}

impl HigherOrderUDFImpl for MapLambda {
    fn name(&self) -> &str {
        match self.operation {
            MapOperation::Filter => "map_filter",
            MapOperation::TransformKeys { .. } => "transform_keys",
            MapOperation::TransformValues => "transform_values",
        }
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn supports_constant_folding(&self) -> bool {
        false
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        let (map, _) = value_lambda_pair(self.name(), fields)?;
        let (_, fields, _) = map_fields(map.data_type())?;
        Ok(LambdaParametersProgress::Complete(vec![fields.to_vec()]))
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let (map, lambda) = value_lambda_pair(self.name(), args.arg_fields)?;
        let (entries, fields, sorted) = map_fields(map.data_type())?;
        let ty = match self.operation {
            MapOperation::Filter => {
                if !matches!(lambda.data_type(), DataType::Boolean | DataType::Null) {
                    return plan_err!(
                        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] map_filter requires a boolean predicate"
                    );
                }
                map.data_type().clone()
            }
            op => {
                let keys = matches!(op, MapOperation::TransformKeys { .. });
                let mut children = fields.to_vec();
                let i = usize::from(!keys);
                children[i] = Arc::new(
                    lambda
                        .as_ref()
                        .clone()
                        .with_name(fields[i].name())
                        .with_nullable(!keys && lambda.is_nullable()),
                );
                let field = entries
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Struct(children.into()));
                DataType::Map(Arc::new(field), !keys && sorted)
            }
        };
        Ok(Arc::new(Field::new("", ty, map.is_nullable())))
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        let (map, lambda) = value_lambda_pair(self.name(), &args.args)?;
        let input = map.to_array(args.number_rows)?;
        let map = input.as_map();
        let (entries, _, _) = map_fields(input.data_type())?;
        let (out, fields, sorted) = map_fields(args.return_type())?;

        // A sliced map can retain entries before the first row and beneath
        // NULL rows. Only visible pairs may run the lambda or read captures.
        let list: ArrayRef = Arc::new(ListArray::try_new(
            Arc::clone(entries),
            map.offsets().clone(),
            Arc::new(map.entries().clone()),
            map.nulls().cloned(),
        )?);
        let list = if list.null_count() == 0 {
            list
        } else {
            remove_list_null_values(&list)?
        };
        let offsets = adjust_offsets_for_slice(list.as_list::<i32>());
        let pairs = list_values(&list)?;
        let (entries, offsets) = if pairs.is_empty() {
            (new_empty_array(out.data_type()), offsets)
        } else {
            let source = pairs.as_struct();
            let key = || Ok(Arc::clone(source.column(0)));
            let value = || Ok(Arc::clone(source.column(1)));
            let result = lambda
                .evaluate(&[&key, &value], |arrays| {
                    let row_numbers = list_values_row_number(&list)?;
                    Ok(take_arrays(arrays, &row_numbers, None)?)
                })?
                .into_array(pairs.len())?;
            match self.operation {
                MapOperation::Filter => {
                    let predicate = cast(&result, &DataType::Boolean)?;
                    filter_list_values(&pairs, predicate.as_boolean(), &offsets)?
                }
                MapOperation::TransformValues => {
                    let entries = StructArray::try_new(fields.clone(), vec![key()?, result], None)?;
                    (Arc::new(entries) as ArrayRef, offsets)
                }
                MapOperation::TransformKeys { last_value_wins } => {
                    if result.logical_null_count() > 0 {
                        return exec_err!("[NULL_MAP_KEY] Cannot use null as map key.");
                    }
                    let (keys, values, offsets) = map_deduplicate_keys(
                        &result,
                        source.column(1),
                        &offsets,
                        &offsets,
                        map.nulls(),
                        map.nulls(),
                        last_value_wins,
                    )?;
                    let entries = StructArray::try_new(fields.clone(), vec![keys, values], None)?;
                    (Arc::new(entries) as ArrayRef, offsets)
                }
            }
        };
        Ok(ColumnarValue::Array(Arc::new(MapArray::try_new(
            Arc::clone(out),
            offsets,
            entries.as_struct().clone(),
            map.nulls().cloned(),
            sorted,
        )?)))
    }

    fn coerce_value_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [DataType::Map(_, _)] => Ok(types.to_vec()),
            _ => plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] {} expects one map",
                self.name()
            ),
        }
    }
}
