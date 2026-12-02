// Modified from Sail v0.7.1. See UPSTREAM.md for the map entry field names.
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, ListArray, StructArray};
use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion_common::cast::as_map_array;
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, exec_err, internal_err};
use datafusion_expr::{
    ArrayFunctionSignature, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl,
    Signature, TypeSignature, Volatility,
};
use datafusion_functions::utils::make_scalar_function;
use sail_common::spec::{SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkMapEntries {
    signature: Signature,
}

impl Default for SparkMapEntries {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkMapEntries {
    pub fn new() -> Self {
        Self {
            signature: Signature::new(
                TypeSignature::ArraySignature(ArrayFunctionSignature::MapArray),
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for SparkMapEntries {
    fn name(&self) -> &str {
        "map_entries"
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
        let [map_field] = args.arg_fields else {
            return exec_err!("map_entries: expected one argument");
        };

        let DataType::Map(entries_field, _) = map_field.data_type() else {
            return exec_err!(
                "map_entries: expected map argument, got {:?}",
                map_field.data_type()
            );
        };

        let DataType::Struct(fields) = entries_field.data_type() else {
            return internal_err!("map_entries: expected struct entries");
        };
        let [key, value] = fields.as_ref() else {
            return internal_err!("map_entries: expected a key and a value");
        };
        let entries_type =
            if key.name() == SAIL_MAP_KEY_FIELD_NAME && value.name() == SAIL_MAP_VALUE_FIELD_NAME {
                entries_field.data_type().clone()
            } else {
                DataType::Struct(Fields::from(vec![
                    key.as_ref().clone().with_name(SAIL_MAP_KEY_FIELD_NAME),
                    value.as_ref().clone().with_name(SAIL_MAP_VALUE_FIELD_NAME),
                ]))
            };

        Ok(Arc::new(Field::new(
            self.name(),
            DataType::List(Arc::new(Field::new_list_field(
                entries_type,
                entries_field.is_nullable(),
            ))),
            map_field.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let DataType::List(entry_field) = args.return_field.data_type() else {
            return internal_err!("map_entries: expected a list result");
        };
        make_scalar_function(|args| map_entries_inner(args, entry_field), vec![])(&args.args)
    }
}

fn map_entries_inner(args: &[ArrayRef], entry_field: &FieldRef) -> Result<ArrayRef> {
    let [map_arg] = take_function_args("map_entries", args)?;

    let map_array = match map_arg.data_type() {
        DataType::Map(_, _) => as_map_array(&map_arg)?,
        _ => return exec_err!("map_entries: expected map argument"),
    };

    let source = map_array.entries();
    let entries = if source.data_type() == entry_field.data_type() {
        source.clone()
    } else {
        let DataType::Struct(fields) = entry_field.data_type() else {
            return internal_err!("map_entries: expected struct entries");
        };
        StructArray::try_new(
            fields.clone(),
            source.columns().to_vec(),
            source.nulls().cloned(),
        )?
    };
    Ok(Arc::new(ListArray::try_new(
        entry_field.clone(),
        map_array.offsets().clone(),
        Arc::new(entries),
        map_array.nulls().cloned(),
    )?))
}
