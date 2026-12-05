use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, ArrowNativeTypeOp, ArrowPrimitiveType, AsArray, PrimitiveArray,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::kernels::numeric::{add, mul, sub};
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Int8Type, Int16Type, Int32Type, Int64Type,
};
use datafusion::arrow::error::ArrowError;
use datafusion::functions::utils::make_scalar_function;
use datafusion::physical_expr_common::datum::apply;
use datafusion_common::utils::take_function_args;
use datafusion_common::{DataFusionError, Result, exec_err, internal_err};
use datafusion_expr::binary::BinaryTypeCoercer;
use datafusion_expr::{
    ColumnarValue, Expr, Operator, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};

use num::traits::ops::overflowing::{OverflowingAdd, OverflowingMul, OverflowingSub};

use super::utils::try_op::try_binary_op_primitive;

/// Checked integer arithmetic. ANSI operators raise on overflow and TRY functions return NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkCheckedArithmetic {
    op: Operator,
    signature: Signature,
    null_on_overflow: bool,
    right_is_infallible: bool,
}

impl SparkCheckedArithmetic {
    pub fn new(op: Operator) -> Self {
        assert!(matches!(
            op,
            Operator::Plus | Operator::Minus | Operator::Multiply
        ));
        Self {
            op,
            signature: Signature::user_defined(Volatility::Immutable),
            null_on_overflow: false,
            right_is_infallible: false,
        }
    }

    pub fn new_try(op: Operator) -> Self {
        Self {
            null_on_overflow: true,
            ..Self::new(op)
        }
    }

    pub fn with_infallible_right(&self) -> Self {
        Self {
            op: self.op,
            signature: self.signature.clone(),
            null_on_overflow: self.null_on_overflow,
            right_is_infallible: true,
        }
    }
}

impl ScalarUDFImpl for SparkCheckedArithmetic {
    fn name(&self) -> &str {
        match (self.op, self.null_on_overflow) {
            (Operator::Plus, false) => "spark_checked_add",
            (Operator::Minus, false) => "spark_checked_subtract",
            (Operator::Multiply, false) => "spark_checked_multiply",
            (Operator::Plus, true) => "spark_try_add",
            (Operator::Minus, true) => "spark_try_subtract",
            (Operator::Multiply, true) => "spark_try_multiply",
            _ => unreachable!("constructor validates the operator"),
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn short_circuits(&self) -> bool {
        true
    }

    fn short_circuits_on_null_first_arg(&self) -> bool {
        !self.right_is_infallible
    }

    fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        args.split_first()
            .map(|(first, rest)| (vec![first], rest.iter().collect()))
    }

    fn simplify(
        &self,
        args: Vec<Expr>,
        info: &datafusion_expr::simplify::SimplifyContext,
    ) -> Result<datafusion_expr::simplify::ExprSimplifyResult> {
        use datafusion_expr::{lit, simplify::ExprSimplifyResult};
        // Match native NULL propagation. Spark's earlier evaluation of local
        // VALUES is preserved by the existing planning-time error precheck.
        if args
            .iter()
            .any(|arg| matches!(arg, Expr::Literal(value, _) if value.is_null()))
        {
            let types = args
                .iter()
                .map(|arg| info.get_data_type(arg))
                .collect::<Result<Vec<_>>>()?;
            return Ok(ExprSimplifyResult::Simplified(lit(
                datafusion_common::ScalarValue::try_new_null(&self.return_type(&types)?)?,
            )));
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [left, right] = types else {
            return internal_err!("{} requires two arguments", self.name());
        };
        let (left, right) = BinaryTypeCoercer::new(left, &self.op, right).get_input_types()?;
        if left != right || !left.is_signed_integer() {
            return internal_err!("{} requires signed integers", self.name());
        }
        Ok(vec![left, right])
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(self.coerce_types(types)?.remove(0))
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let types = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>();
        Ok(Arc::new(Field::new(
            self.name(),
            self.return_type(&types)?,
            self.null_on_overflow || args.arg_fields.iter().any(|f| f.is_nullable()),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if let [ColumnarValue::Array(left), ColumnarValue::Array(right)] = args.args.as_slice()
            && !left.is_empty()
            && left.len() == right.len()
            && left.data_type() == right.data_type()
        {
            let result = match left.data_type() {
                DataType::Int8 => batch_arithmetic::<Int8Type>(left, right, self.op),
                DataType::Int16 => batch_arithmetic::<Int16Type>(left, right, self.op),
                DataType::Int32 => batch_arithmetic::<Int32Type>(left, right, self.op),
                DataType::Int64 => batch_arithmetic::<Int64Type>(left, right, self.op),
                _ => None,
            };
            if let Some(result) = result {
                return Ok(ColumnarValue::Array(result));
            }
        }

        let kernel = match self.op {
            Operator::Plus => add,
            Operator::Minus => sub,
            Operator::Multiply => mul,
            _ => unreachable!("constructor validates the operator"),
        };
        if self.null_on_overflow {
            if let [left, right] = args.args.as_slice()
                && left.data_type().is_signed_integer()
                && left.data_type() == right.data_type()
                && let Ok(result) = apply(left, right, kernel)
            {
                return Ok(result);
            }
            // Only the row-wise kernel can retain other results when one row overflows.
            let op = self.op;
            let name = self.name();
            return make_scalar_function(
                |arrays| {
                    let [left, right] = take_function_args(name, arrays)?;
                    Ok(match left.data_type() {
                        DataType::Int8 => try_integer_arithmetic::<Int8Type>(left, right, op),
                        DataType::Int16 => try_integer_arithmetic::<Int16Type>(left, right, op),
                        DataType::Int32 => try_integer_arithmetic::<Int32Type>(left, right, op),
                        DataType::Int64 => try_integer_arithmetic::<Int64Type>(left, right, op),
                        _ => return internal_err!("{name} requires signed integers"),
                    })
                },
                vec![],
            )(&args.args);
        }
        let [left, right] = args.args.as_slice() else {
            return internal_err!("{} requires two arguments", self.name());
        };
        match apply(left, right, kernel) {
            Err(DataFusionError::ArrowError(error, _))
                if matches!(error.as_ref(), ArrowError::ArithmeticOverflow(_)) =>
            {
                let condition = if matches!(left.data_type(), DataType::Int8 | DataType::Int16) {
                    "BINARY_ARITHMETIC_OVERFLOW"
                } else {
                    "ARITHMETIC_OVERFLOW"
                };
                exec_err!("[{condition}] {}: {error}", self.name())
            }
            result => result,
        }
    }
}

fn batch_arithmetic<T: ArrowPrimitiveType>(
    left: &ArrayRef,
    right: &ArrayRef,
    op: Operator,
) -> Option<ArrayRef>
where
    T::Native: OverflowingAdd + OverflowingSub + OverflowingMul,
{
    let left = left.as_primitive::<T>();
    let right = right.as_primitive::<T>();
    let mut values = match op {
        Operator::Plus => collect_wrapping(
            left.values(),
            right.values(),
            OverflowingAdd::overflowing_add,
        ),
        Operator::Minus => collect_wrapping(
            left.values(),
            right.values(),
            OverflowingSub::overflowing_sub,
        ),
        Operator::Multiply => collect_wrapping(
            left.values(),
            right.values(),
            OverflowingMul::overflowing_mul,
        ),
        _ => unreachable!("constructor validates the operator"),
    }?;
    let nulls = if left.null_count() == 0 && right.null_count() == 0 {
        None
    } else {
        match (left.nulls(), right.nulls()) {
            (Some(a), Some(b))
                if T::DATA_TYPE == DataType::Int64
                    && a.offset() == 0
                    && b.offset() == 0
                    && a.len().is_multiple_of(64)
                    && a.inner().values().len() == a.len() / 8
                    && b.inner().values().len() == a.len() / 8
                    && a.null_count() == b.null_count()
                    && a.inner().values() == b.inner().values() =>
            {
                Some(a.clone())
            }
            (a, b) => NullBuffer::union(a, b),
        }
    };
    if let Some(nulls) = &nulls {
        // The checked Arrow kernel stores zero in invalid slots.
        for (start, end) in (!nulls.inner()).set_slices() {
            values[start..end].fill(T::Native::default());
        }
    }
    Some(Arc::new(PrimitiveArray::<T>::new(values.into(), nulls)))
}

fn collect_wrapping<T>(
    left: &[T],
    right: &[T],
    operation: impl Fn(&T, &T) -> (T, bool),
) -> Option<Vec<T>> {
    let mut overflowed = false;
    let values = left
        .iter()
        .zip(right)
        .map(|(a, b)| {
            let (value, overflow) = operation(a, b);
            overflowed |= overflow;
            value
        })
        .collect();
    // The original checked and TRY paths handle an overflowing batch, including
    // overflow in the physical value behind a NULL.
    if overflowed { None } else { Some(values) }
}

fn try_integer_arithmetic<T: ArrowPrimitiveType>(
    left: &ArrayRef,
    right: &ArrayRef,
    op: Operator,
) -> ArrayRef {
    let apply = match op {
        Operator::Plus => T::Native::add_checked,
        Operator::Minus => T::Native::sub_checked,
        Operator::Multiply => T::Native::mul_checked,
        _ => unreachable!("constructor validates the operator"),
    };
    Arc::new(try_binary_op_primitive(
        left.as_primitive::<T>(),
        right.as_primitive::<T>(),
        |left, right| apply(left, right).ok(),
    ))
}

#[cfg(test)]
mod validity_tests {
    use super::*;

    #[test]
    fn bigint_mask_reuse_matches_arrow_union() -> Result<()> {
        for (offset, len) in [(0, 64), (0, 128), (0, 129), (3, 128)] {
            for (left_stride, right_stride, right_shift) in
                [(16, 16, 0), (16, 16, 3), (4, 16, 0), (1, 1, 0)]
            {
                let make = |stride: usize, shift: usize| -> ArrayRef {
                    let end = offset + len;
                    let bits = (0..end)
                        .map(|i| !(i + shift).is_multiple_of(stride))
                        .collect::<Vec<_>>();
                    Arc::new(
                        PrimitiveArray::<Int64Type>::new(
                            vec![7; end].into(),
                            Some(NullBuffer::from(bits)),
                        )
                        .slice(offset, len),
                    )
                };
                let left = make(left_stride, 0);
                let right = make(right_stride, right_shift);
                let output = batch_arithmetic::<Int64Type>(&left, &right, Operator::Plus)
                    .ok_or_else(|| {
                        DataFusionError::Internal("bounded BIGINT sum overflowed".into())
                    })?;
                let result = output.as_primitive::<Int64Type>();
                let old = add(&left, &right)?;
                let expected = old.as_primitive::<Int64Type>();
                assert_eq!(result.values(), expected.values());
                let actual = result
                    .nulls()
                    .ok_or_else(|| DataFusionError::Internal("missing result bitmap".into()))?;
                let union = NullBuffer::union(left.nulls(), right.nulls())
                    .ok_or_else(|| DataFusionError::Internal("missing union bitmap".into()))?;
                assert_eq!(actual, &union);
                assert_eq!(actual.offset(), union.offset());
                assert_eq!(actual.inner().values(), union.inner().values());
                if offset == 0
                    && len.is_multiple_of(64)
                    && left_stride == right_stride
                    && right_shift == 0
                {
                    assert!(left.nulls().is_some_and(|n| std::ptr::eq(
                        actual.inner().values().as_ptr(),
                        n.inner().values().as_ptr()
                    )));
                }
            }
        }
        Ok(())
    }
}
