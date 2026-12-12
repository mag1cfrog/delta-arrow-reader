// SPDX-License-Identifier: Apache-2.0
// Adapted from Sail v0.8.0 for the Delta reader. See UPSTREAM.md.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, ListArray, MapArray, StructArray, UInt64Array, new_empty_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::{cast, interleave, take, take_arrays};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, plan_datafusion_err, plan_err};
use datafusion_expr::type_coercion::binary::type_union_resolution;
use datafusion_expr::{
    ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
    HigherOrderUDFImpl, LambdaParametersProgress, ValueOrLambda, Volatility,
};
use sail_common::spec::{SAIL_MAP_FIELD_NAME, SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME};

use crate::scalar::map::map_lambda::map_fields;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ZipMode {
    Array,
    Map,
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ZipWith {
    mode: ZipMode,
    signature: HigherOrderSignature,
}

fn arguments<V, L>(args: &[ValueOrLambda<V, L>]) -> Result<(&V, &V, &L)> {
    match args {
        [
            ValueOrLambda::Value(a),
            ValueOrLambda::Value(b),
            ValueOrLambda::Lambda(f),
        ] => Ok((a, b, f)),
        _ => plan_err!("Expected two values and a lambda"),
    }
}

fn element(ty: &DataType) -> Result<FieldRef> {
    match ty {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => Ok(Arc::clone(f)),
        _ => plan_err!("[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] zip_with expects arrays"),
    }
}

fn common_key(left: &DataType, right: &DataType) -> Result<DataType> {
    let (_, a, _) = map_fields(left)?;
    let (_, b, _) = map_fields(right)?;
    type_union_resolution(&[a[0].data_type().clone(), b[0].data_type().clone()]).ok_or_else(|| {
        plan_datafusion_err!("[DATATYPE_MISMATCH.MAP_ZIP_WITH_DIFF_TYPES] Incompatible map keys")
    })
}

impl ZipWith {
    pub fn new(mode: ZipMode) -> Self {
        Self {
            mode,
            signature: HigherOrderSignature::exact(
                vec![
                    ValueOrLambda::Value(()),
                    ValueOrLambda::Value(()),
                    ValueOrLambda::Lambda(()),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

// Each pair gives the two input positions for one lambda call. A missing
// position becomes a NULL value, including when the input has no elements.
#[derive(Default)]
struct Positions {
    left: Vec<Option<u64>>,
    right: Vec<Option<u64>>,
    parents: Vec<u64>,
    offsets: Vec<i32>,
}

impl Positions {
    fn align(
        left: &dyn Array,
        right: &dyn Array,
        mut append: impl FnMut(&mut Self, usize) -> Result<()>,
    ) -> Result<Self> {
        let mut p = Self {
            offsets: vec![0],
            ..Self::default()
        };
        for row in 0..left.len() {
            if left.is_valid(row) && right.is_valid(row) {
                append(&mut p, row)?;
            }
            let end = i32::try_from(p.left.len())
                .map_err(|_| exec_datafusion_err!("Zip result exceeds Arrow offset range"))?;
            p.parents.resize(p.left.len(), row as u64);
            p.offsets.push(end);
        }
        Ok(p)
    }

    fn arrays(left: &ListArray, right: &ListArray) -> Result<Self> {
        Self::align(left, right, |p, row| {
            let a = left.value_offsets();
            let b = right.value_offsets();
            let len = left.value_length(row).max(right.value_length(row));
            for i in 0..len {
                p.left
                    .push((i < left.value_length(row)).then(|| (a[row] + i) as u64));
                p.right
                    .push((i < right.value_length(row)).then(|| (b[row] + i) as u64));
            }
            Ok(())
        })
    }

    fn maps(left: &MapArray, right: &MapArray, ty: &DataType) -> Result<(Self, ArrayRef)> {
        let keys = [cast(left.keys(), ty)?, cast(right.keys(), ty)?];
        let mut sources = Vec::new();
        let mut seen = HashMap::new();
        let positions = Self::align(left, right, |p, row| {
            // Visit left entries first, then append right-only entries.
            // Spark takes only the first value of a repeated key on each side.
            seen.clear();
            for (side, map) in [left, right].into_iter().enumerate() {
                let offsets = map.value_offsets();
                for i in offsets[row] as usize..offsets[row + 1] as usize {
                    let key = ScalarValue::try_from_array(&keys[side], i)?.compacted();
                    let slot = *seen.entry(key).or_insert_with(|| {
                        sources.push((side, i));
                        p.left.push(None);
                        p.right.push(None);
                        sources.len() - 1
                    });
                    let indices = if side == 0 { &mut p.left } else { &mut p.right };
                    indices[slot].get_or_insert(i as u64);
                }
            }
            Ok(())
        })?;
        let keys = interleave(&[keys[0].as_ref(), keys[1].as_ref()], &sources)?;
        Ok((positions, keys))
    }
}

impl HigherOrderUDFImpl for ZipWith {
    fn name(&self) -> &str {
        match self.mode {
            ZipMode::Array => "zip_with",
            ZipMode::Map => "map_zip_with",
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
        let (a, b, _) = arguments(fields)?;
        let nullable = |f: &FieldRef| Arc::new(f.as_ref().clone().with_nullable(true));
        let params = match self.mode {
            ZipMode::Array => vec![
                nullable(&element(a.data_type())?),
                nullable(&element(b.data_type())?),
            ],
            ZipMode::Map => {
                let key = common_key(a.data_type(), b.data_type())?;
                let (_, left, _) = map_fields(a.data_type())?;
                let (_, right, _) = map_fields(b.data_type())?;
                vec![
                    Arc::new(Field::new(SAIL_MAP_KEY_FIELD_NAME, key, false)),
                    nullable(&left[1]),
                    nullable(&right[1]),
                ]
            }
        };
        Ok(LambdaParametersProgress::Complete(vec![params]))
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let (a, b, f) = arguments(args.arg_fields)?;
        let field = |name| Field::new(name, f.data_type().clone(), f.is_nullable());
        let ty = match self.mode {
            ZipMode::Array => DataType::List(Arc::new(field(Field::LIST_FIELD_DEFAULT_NAME))),
            ZipMode::Map => {
                let key = common_key(a.data_type(), b.data_type())?;
                let pair = DataType::Struct(
                    vec![
                        Field::new(SAIL_MAP_KEY_FIELD_NAME, key, false),
                        field(SAIL_MAP_VALUE_FIELD_NAME),
                    ]
                    .into(),
                );
                DataType::Map(
                    Arc::new(Field::new(SAIL_MAP_FIELD_NAME, pair, false)),
                    false,
                )
            }
        };
        Ok(Arc::new(Field::new(
            "",
            ty,
            a.is_nullable() || b.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        let (a, b, f) = arguments(&args.args)?;
        let a = a.to_array(args.number_rows)?;
        let b = b.to_array(args.number_rows)?;
        let nulls = NullBuffer::union(a.nulls(), b.nulls());
        let ty = args.return_type();
        let (p, keys, left, right, out) = match self.mode {
            ZipMode::Array => {
                let (a, b) = (a.as_list::<i32>(), b.as_list::<i32>());
                (
                    Positions::arrays(a, b)?,
                    None,
                    a.values(),
                    b.values(),
                    element(ty)?,
                )
            }
            ZipMode::Map => {
                let (a, b) = (a.as_map(), b.as_map());
                let (_, fields, _) = map_fields(ty)?;
                let (p, keys) = Positions::maps(a, b, fields[0].data_type())?;
                (
                    p,
                    Some(keys),
                    a.values(),
                    b.values(),
                    Arc::clone(&fields[1]),
                )
            }
        };
        let offsets = OffsetBuffer::new(p.offsets.into());
        let result = if p.parents.is_empty() {
            new_empty_array(out.data_type())
        } else {
            let parents = UInt64Array::from(p.parents);
            let l = UInt64Array::from(p.left);
            let r = UInt64Array::from(p.right);
            let x = || Ok(take(left, &l, None)?);
            let y = || Ok(take(right, &r, None)?);
            let captures = |arrays: &[ArrayRef]| Ok(take_arrays(arrays, &parents, None)?);
            let values = match &keys {
                Some(k) => f.evaluate(&[&|| Ok(Arc::clone(k)), &x, &y], captures)?,
                None => f.evaluate(&[&x, &y], captures)?,
            };
            values.into_array(parents.len())?
        };
        let array: ArrayRef = match keys {
            Some(keys) => {
                let (field, fields, sorted) = map_fields(ty)?;
                let pairs = StructArray::try_new(fields.clone(), vec![keys, result], None)?;
                Arc::new(MapArray::try_new(
                    Arc::clone(field),
                    offsets,
                    pairs,
                    nulls,
                    sorted,
                )?)
            }
            None => Arc::new(ListArray::try_new(out, offsets, result, nulls)?),
        };
        Ok(ColumnarValue::Array(array))
    }

    fn coerce_value_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [left, right] = types else {
            return plan_err!("Expected two inputs to {}", self.name());
        };
        match self.mode {
            ZipMode::Array => Ok(vec![
                DataType::List(element(left)?),
                DataType::List(element(right)?),
            ]),
            ZipMode::Map => {
                common_key(left, right)?;
                Ok(types.to_vec())
            }
        }
    }
}
