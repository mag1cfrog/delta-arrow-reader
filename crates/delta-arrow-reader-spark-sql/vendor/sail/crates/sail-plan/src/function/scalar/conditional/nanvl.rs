//! Reuses the existing NANVL result when the left DOUBLE buffer already holds it.

use arrow::array::{Array, AsArray, Float64Array};
use arrow::compute::kernels::numeric::add;
use arrow::datatypes::{DataType, Float64Type};
use datafusion::functions::math::nanvl::NanvlFunc;
use datafusion::physical_expr_common::datum::apply;
use datafusion_common::{Result, ScalarValue, internal_err};
use datafusion_expr::expr::{BinaryExpr, Cast};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion_expr::{
    ColumnarValue, Documentation, Expr, Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature,
};

#[derive(Debug, Default, PartialEq, Eq, Hash)]
pub(super) struct SparkNanvl {
    native: NanvlFunc,
    deferred_add: bool,
}

impl ScalarUDFImpl for SparkNanvl {
    fn name(&self) -> &str {
        if self.deferred_add {
            "spark_nanvl_add_literal"
        } else {
            self.native.name()
        }
    }

    fn signature(&self) -> &Signature {
        self.native.signature()
    }

    fn return_type(&self, argument_types: &[DataType]) -> Result<DataType> {
        self.native.return_type(argument_types)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.native.documentation()
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        if let [
            column @ Expr::Column(_),
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::Plus,
                right,
            }),
        ] = args.as_slice()
            && matches!(info.get_data_type(column), Ok(DataType::Float64))
            && (left.as_ref() == column
                || matches!(
                    left.as_ref(),
                    Expr::Cast(Cast { expr, field })
                        if expr.as_ref() == column && field.data_type() == &DataType::Float64
                ))
            && (matches!(
                right.as_ref(),
                Expr::Literal(ScalarValue::Float64(Some(_)), _)
            ) || matches!(
                right.as_ref(),
                Expr::Cast(Cast { expr, field })
                    if field.data_type() == &DataType::Float64
                        && matches!(expr.as_ref(), Expr::Literal(ScalarValue::Decimal128(Some(_), _, _), _))
            ))
        {
            // Adding a DOUBLE literal to this same column cannot fail.
            let func = ScalarUDF::from(Self {
                deferred_add: true,
                ..Self::default()
            });
            return Ok(ExprSimplifyResult::Simplified(
                func.call(vec![column.clone(), right.as_ref().clone()]),
            ));
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if let [ColumnarValue::Array(left), right] = args.args.as_slice()
            && let Some(values) = left.as_primitive_opt::<Float64Type>()
            && right.data_type() == DataType::Float64
            && !matches!(right, ColumnarValue::Array(array) if array.len() != left.len())
            && left_buffer_has_result(values)
        {
            return Ok(ColumnarValue::Array(left.clone()));
        }
        if self.deferred_add {
            let [left, literal] = args.args.as_mut_slice() else {
                return internal_err!("deferred NANVL addition requires two DOUBLE arguments");
            };
            // BinaryExpr uses this same borrowed addition for DOUBLE plus a scalar.
            *literal = apply(left, literal, add)?;
        }
        self.native.invoke_with_args(args)
    }
}

fn left_buffer_has_result(left: &Float64Array) -> bool {
    let values = left.values();
    // Reduce NaN checks in blocks without testing validity for every value.
    if values.chunks(64).any(|chunk| {
        chunk
            .iter()
            .fold(false, |has_nan, value| has_nan | value.is_nan())
    }) {
        return false;
    }
    // The original output builder writes positive zero under NULL.
    left.nulls().is_none_or(|nulls| {
        nulls.null_count() == 0
            || (!nulls.inner())
                .set_indices()
                .all(|index| values[index].to_bits() == 0)
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::buffer::NullBuffer;
    use arrow::datatypes::Field;
    use datafusion_common::config::ConfigOptions;

    use super::*;

    #[test]
    fn deferred_double_add_matches_eager_nanvl() -> Result<()> {
        let general = SparkNanvl::default();
        let deferred = SparkNanvl {
            deferred_add: true,
            ..SparkNanvl::default()
        };
        let nan = f64::from_bits(0x7ff8_0000_0000_4321);
        let input = Float64Array::new(
            vec![nan, -0.0, 0.0, f64::INFINITY, f64::NEG_INFINITY, 47.0].into(),
            Some(NullBuffer::from(vec![true, true, true, true, true, false])),
        );
        for left in [
            ColumnarValue::Array(Arc::new(input.clone())),
            ColumnarValue::Array(Arc::new(input.slice(1, 4))),
            ColumnarValue::Array(Arc::new(input.slice(0, 0))),
            ColumnarValue::Scalar(ScalarValue::Float64(Some(nan))),
            ColumnarValue::Scalar(ScalarValue::Float64(None)),
        ] {
            let number_rows = match &left {
                ColumnarValue::Array(array) => array.len(),
                ColumnarValue::Scalar(_) => 1,
            };
            for value in [-0.0, 3.0, f64::MAX, f64::INFINITY] {
                let literal = ColumnarValue::Scalar(ScalarValue::Float64(Some(value)));
                let right = apply(&left, &literal, add)?;
                let mut args = ScalarFunctionArgs {
                    args: vec![left.clone(), literal],
                    arg_fields: vec![
                        Arc::new(Field::new("left", DataType::Float64, true)),
                        Arc::new(Field::new("right", DataType::Float64, true)),
                    ],
                    number_rows,
                    return_field: Arc::new(Field::new("nanvl", DataType::Float64, true)),
                    config_options: Arc::new(ConfigOptions::default()),
                };
                let actual = deferred
                    .invoke_with_args(args.clone())?
                    .into_array(number_rows)?;
                args.args[1] = right;
                let expected = general.invoke_with_args(args)?.into_array(number_rows)?;
                assert_eq!(actual.data_type(), expected.data_type());
                let actual = actual.as_primitive::<Float64Type>();
                let expected = expected.as_primitive::<Float64Type>();
                assert_eq!(actual.nulls(), expected.nulls());
                assert!(
                    actual
                        .values()
                        .iter()
                        .zip(expected.values())
                        .all(|(a, b)| a.to_bits() == b.to_bits())
                );
            }
        }
        Ok(())
    }

    #[test]
    fn buffer_check_matches_row_checks_across_bitmap_boundaries() {
        let validity = (0..131).map(|row| row % 3 != 1).collect::<Vec<_>>();
        let clean = validity
            .iter()
            .enumerate()
            .map(|(row, valid)| if *valid { row as f64 } else { 0.0 })
            .collect::<Vec<_>>();
        let make_array = |values: Vec<f64>| {
            Float64Array::new(values.into(), Some(NullBuffer::from(validity.clone())))
        };
        let check = |array: Float64Array| {
            for (offset, len) in [(0, 131), (1, 129), (2, 64), (65, 66), (2, 0)] {
                let left = array.slice(offset, len);
                let expected = left.values().iter().enumerate().all(|(row, value)| {
                    if left.is_valid(row) {
                        !value.is_nan()
                    } else {
                        value.to_bits() == 0
                    }
                });
                assert_eq!(left_buffer_has_result(&left), expected);
            }
        };
        check(make_array(clean.clone()));
        for index in [0, 1, 63, 64, 65, 129, 130] {
            for value in [f64::NAN, -0.0, f64::INFINITY] {
                let mut values = clean.clone();
                values[index] = value;
                check(make_array(values));
            }
        }
    }

    #[test]
    fn nanvl_preserves_values_bits_and_errors() -> Result<()> {
        let plain = Float64Array::from(vec![
            Some(3.0),
            None,
            Some(-0.0),
            Some(0.0),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
        ]);
        let payload_nan = f64::from_bits(0x7ff8_0000_0000_4321);
        let left_inputs = [
            plain.clone(),
            plain.slice(1, 4),
            plain.slice(0, 0),
            Float64Array::from(vec![Some(payload_nan), None, Some(-0.0)]),
            Float64Array::new(
                vec![9.0, -0.0].into(),
                Some(NullBuffer::from(vec![false, true])),
            ),
        ];
        let native = NanvlFunc::new();
        let candidate = SparkNanvl::default();
        for left in left_inputs {
            let rows = left.len();
            let right = Float64Array::from_iter(
                (0..rows).map(|row| if row % 2 == 0 { Some(-0.0) } else { None }),
            );
            for right in [
                ColumnarValue::Array(Arc::new(right)),
                ColumnarValue::Scalar(ScalarValue::Float64(None)),
                ColumnarValue::Scalar(ScalarValue::Float64(Some(payload_nan))),
                ColumnarValue::Array(Arc::new(Float64Array::from(vec![1.0; rows + 1]))),
            ] {
                let args = ScalarFunctionArgs {
                    args: vec![ColumnarValue::Array(Arc::new(left.clone())), right],
                    arg_fields: vec![
                        Arc::new(Field::new("left", DataType::Float64, true)),
                        Arc::new(Field::new("right", DataType::Float64, true)),
                    ],
                    number_rows: rows,
                    return_field: Arc::new(Field::new("nanvl", DataType::Float64, true)),
                    config_options: Arc::new(ConfigOptions::default()),
                };
                let actual = candidate.invoke_with_args(args.clone());
                let expected = native.invoke_with_args(args);
                match (actual, expected) {
                    (Ok(actual), Ok(expected)) => {
                        let actual = actual.into_array(rows)?;
                        let expected = expected.into_array(rows)?;
                        assert_eq!(actual.data_type(), expected.data_type());
                        let actual = actual.as_primitive::<Float64Type>();
                        let expected = expected.as_primitive::<Float64Type>();
                        assert_eq!(actual.len(), expected.len());
                        assert_eq!(actual.null_count(), expected.null_count());
                        for row in 0..rows {
                            assert_eq!(actual.is_null(row), expected.is_null(row));
                            assert_eq!(actual.value(row).to_bits(), expected.value(row).to_bits());
                        }
                    }
                    (Err(actual), Err(expected)) => {
                        assert_eq!(actual.to_string(), expected.to_string());
                    }
                    (actual, expected) => panic!("actual {actual:?}, expected {expected:?}"),
                }
            }
        }
        Ok(())
    }
}
