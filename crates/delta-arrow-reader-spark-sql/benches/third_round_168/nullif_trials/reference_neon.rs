//! Packed FLOAT64 comparison for the Apple Silicon NULLIF reference.

use std::arch::aarch64::{
    float64x2_t, vaddv_u8, vand_u8, vceqq_f64, vcombine_u16, vcombine_u32, vcreate_u8, vdupq_n_f64,
    vdupq_n_u64, veorq_u64, vld1q_f64, vmovn_u16, vmovn_u32, vorrq_u64, vshrn_n_u64,
};

use arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};

use super::*;

fn equal(left: f64, right: f64) -> bool {
    left == right || (left.is_nan() && right.is_nan())
}

// The adapter only compiles and runs this reference on arm64 macOS.
#[inline]
unsafe fn not_equal_mask<const NAN: bool>(left: [float64x2_t; 4], right: [float64x2_t; 4]) -> u8 {
    // SAFETY: Advanced SIMD is available on the arm64 Mac. These operations
    // only access their vector inputs and produce one mask bit per lane.
    unsafe {
        let lanes = std::array::from_fn::<_, 4, _>(|i| {
            let a = left[i];
            let b = right[i];
            let same = vceqq_f64(a, b);
            let equal = if NAN {
                let either_ordered = vorrq_u64(vceqq_f64(a, a), vceqq_f64(b, b));
                vorrq_u64(same, veorq_u64(either_ordered, vdupq_n_u64(u64::MAX)))
            } else {
                same
            };
            vshrn_n_u64::<32>(equal)
        });
        let first = vmovn_u32(vcombine_u32(lanes[0], lanes[1]));
        let second = vmovn_u32(vcombine_u32(lanes[2], lanes[3]));
        let bytes = vmovn_u16(vcombine_u16(first, second));
        let bit_weights = vcreate_u8(u64::from_le_bytes([1, 2, 4, 8, 16, 32, 64, 128]));
        !vaddv_u8(vand_u8(bytes, bit_weights))
    }
}

#[inline]
unsafe fn load(chunk: &[f64; 8]) -> [float64x2_t; 4] {
    // SAFETY: Four two-value loads cover exactly the eight inputs, and the
    // arm64 Mac supports the required Advanced SIMD instructions.
    unsafe { std::array::from_fn(|i| vld1q_f64(chunk.as_ptr().add(i * 2))) }
}

fn array_masks(a: &[f64], b: &[f64]) -> BooleanBuffer {
    assert_eq!(a.len(), b.len());
    let (left, a_tail) = a.as_chunks::<8>();
    let (right, b_tail) = b.as_chunks::<8>();
    let mut bytes = Vec::with_capacity(a.len().div_ceil(8));
    bytes.extend(left.iter().zip(right).map(|(a, b)| {
        // SAFETY: Both loads are bounded by the eight-value chunks.
        unsafe { not_equal_mask::<true>(load(a), load(b)) }
    }));
    if !a_tail.is_empty() {
        bytes.push(
            a_tail
                .iter()
                .zip(b_tail)
                .enumerate()
                .fold(0, |mask, (i, (&a, &b))| {
                    mask | (u8::from(!equal(a, b)) << i)
                }),
        );
    }
    BooleanBuffer::new(Buffer::from(bytes), 0, a.len())
}

fn scalar_masks<const NAN: bool>(values: &[f64], literal: f64) -> BooleanBuffer {
    let (chunks, tail) = values.as_chunks::<8>();
    let mut bytes = Vec::with_capacity(values.len().div_ceil(8));
    // SAFETY: Advanced SIMD is available on the arm64 Mac.
    let scalar = unsafe { [vdupq_n_f64(literal); 4] };
    bytes.extend(chunks.iter().map(|chunk| {
        // SAFETY: The load is bounded by the eight-value chunk.
        unsafe { not_equal_mask::<NAN>(load(chunk), scalar) }
    }));
    if !tail.is_empty() {
        bytes.push(tail.iter().enumerate().fold(0, |mask, (i, &value)| {
            mask | (u8::from(!equal(value, literal)) << i)
        }));
    }
    BooleanBuffer::new(Buffer::from(bytes), 0, values.len())
}

fn array_scalar_masks(values: &[f64], literal: f64) -> BooleanBuffer {
    if literal.is_nan() {
        scalar_masks::<true>(values, literal)
    } else {
        scalar_masks::<false>(values, literal)
    }
}

fn keep_nulls(
    mut unequal: BooleanBuffer,
    left: Option<&NullBuffer>,
    right: Option<&NullBuffer>,
) -> Option<NullBuffer> {
    // NULL on the right retains the left. NULL on the left always stays NULL.
    if let Some(right) = right {
        unequal = BooleanBuffer::from_bitwise_binary_op(
            unequal.inner(),
            unequal.offset(),
            right.inner().inner(),
            right.offset(),
            unequal.len(),
            |unequal, right_valid| unequal | !right_valid,
        );
    }
    if let Some(left) = left {
        unequal &= left.inner();
    }
    let nulls = NullBuffer::new(unequal);
    (nulls.null_count() != 0).then_some(nulls)
}

pub(super) fn nullif(left: ColumnarValue, right: ColumnarValue) -> Result<ColumnarValue> {
    let value = match (left, right) {
        (
            ColumnarValue::Scalar(ScalarValue::Float64(left)),
            ColumnarValue::Scalar(ScalarValue::Float64(right)),
        ) => {
            let value = left.filter(|&left| right.is_none_or(|right| !equal(left, right)));
            return Ok(ColumnarValue::Scalar(ScalarValue::Float64(value)));
        }
        (ColumnarValue::Array(left), ColumnarValue::Scalar(ScalarValue::Float64(right))) => {
            let a = left.as_primitive::<Float64Type>();
            let Some(right) = right else {
                return Ok(ColumnarValue::Array(left));
            };
            let unequal = array_scalar_masks(a.values(), right);
            Float64Array::new(a.values().clone(), keep_nulls(unequal, a.nulls(), None))
        }
        (ColumnarValue::Array(left), ColumnarValue::Array(right)) => {
            let a = left.as_primitive::<Float64Type>();
            let b = right.as_primitive::<Float64Type>();
            let unequal = array_masks(a.values(), b.values());
            Float64Array::new(
                a.values().clone(),
                keep_nulls(unequal, a.nulls(), b.nulls()),
            )
        }
        (ColumnarValue::Scalar(ScalarValue::Float64(Some(left))), ColumnarValue::Array(right)) => {
            let b = right.as_primitive::<Float64Type>();
            let unequal = array_scalar_masks(b.values(), left);
            let values = vec![left; b.len()].into();
            Float64Array::new(values, keep_nulls(unequal, None, b.nulls()))
        }
        (ColumnarValue::Scalar(ScalarValue::Float64(None)), ColumnarValue::Array(right)) => {
            Float64Array::new_null(right.len())
        }
        _ => {
            return Err(DataFusionError::Internal(
                "expected DOUBLE reference operands".into(),
            ));
        }
    };
    Ok(ColumnarValue::Array(Arc::new(value)))
}
