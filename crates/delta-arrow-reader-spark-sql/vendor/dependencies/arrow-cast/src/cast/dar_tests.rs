// Modified for the DAR Spark SQL runtime. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md.
// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use super::*;
use arrow_buffer::NullBuffer;

#[test]
fn test_cast_bool_to_numeric_slices() {
    use arrow_buffer::{BooleanBuffer, NullBuffer};

    fn check<T: ArrowPrimitiveType>() {
        for n in [0usize, 1, 2, 7, 8, 9, 63, 64, 65, 8192] {
            for offset in [0, 1, 7, 8, 63, 64, 65] {
                for pattern in 0..4 {
                    let values: Vec<bool> = (0..n + offset)
                        .map(|i| match pattern {
                            0 => false,
                            1 => true,
                            2 => i % 2 == 0,
                            _ => i.wrapping_mul(1664525).wrapping_add(1013904223) % 17 < 8,
                        })
                        .collect();
                    for validity in 0..6 {
                        let valid: Vec<bool> = (0..values.len())
                            .map(|i| match validity {
                                0 | 1 => true,
                                2 => i % 127 != 0,
                                3 => i % 2 != 0,
                                4 => i % 127 == 0,
                                _ => false,
                            })
                            .collect();
                        let source = BooleanArray::new(
                            BooleanBuffer::from(values.clone()),
                            (validity != 0).then(|| NullBuffer::from(valid.clone())),
                        )
                        .slice(offset, n);
                        let expected: Vec<Option<T::Native>> = (offset..offset + n)
                            .map(|i| valid[i].then(|| T::Native::usize_as(values[i] as usize)))
                            .collect();
                        for safe in [false, true] {
                            let options = CastOptions {
                                safe,
                                ..Default::default()
                            };
                            let result =
                                cast_with_options(&source, &T::DATA_TYPE, &options).unwrap();
                            let result = result.as_primitive::<T>();
                            assert_eq!(result.data_type(), &T::DATA_TYPE);
                            assert_eq!(result.nulls(), source.nulls());
                            if let Some(nulls) = result.nulls() {
                                assert_eq!(
                                    nulls.buffer().as_ptr(),
                                    source.nulls().unwrap().buffer().as_ptr()
                                );
                            }
                            assert_eq!(result.iter().collect::<Vec<_>>(), expected);
                        }
                    }
                }
            }
        }
    }

    check::<UInt8Type>();
    check::<UInt16Type>();
    check::<UInt32Type>();
    check::<UInt64Type>();
    check::<Int8Type>();
    check::<Int16Type>();
    check::<Int32Type>();
    check::<Int64Type>();
    check::<Float16Type>();
    check::<Float32Type>();
    check::<Float64Type>();
}

#[test]
fn test_integer_cast_matrix() {
    fn check<T: ArrowPrimitiveType>(from: &dyn Array, values: &[Option<i128>], min: i128, max: i128)
    where
        T::Native: Into<i128>,
    {
        let fits = |v: &i128| (min..=max).contains(v);
        let expected: Vec<_> = values.iter().map(|v| v.filter(fits)).collect();
        for safe in [false, true] {
            let options = CastOptions {
                safe,
                ..Default::default()
            };
            let result = cast_with_options(from, &T::DATA_TYPE, &options);
            if let Some(value) = values.iter().flatten().find(|v| !fits(v)).filter(|_| !safe) {
                assert_eq!(
                    result.unwrap_err().to_string(),
                    ArrowError::CastError(format!(
                        "Can't cast value {value} to type {}",
                        T::DATA_TYPE
                    ))
                    .to_string()
                );
            } else {
                let result = result.unwrap();
                assert_eq!(result.data_type(), &T::DATA_TYPE);
                assert_eq!(
                    result
                        .as_primitive::<T>()
                        .iter()
                        .map(|v| v.map(Into::into))
                        .collect::<Vec<_>>(),
                    expected,
                    "{} -> {}, safe={safe}",
                    from.data_type(),
                    T::DATA_TYPE
                );
            }
        }
    }

    // Independent i128 range checks cover widening and the excluded narrowing
    // and sign-changing cases. Include every integer boundary and its neighbors.
    let mut edges = vec![-1_i128, 0, 1];
    for bits in [8, 16, 32, 64] {
        for bound in [
            -(1_i128 << (bits - 1)),
            (1_i128 << (bits - 1)) - 1,
            (1_i128 << bits) - 1,
        ] {
            edges.extend([bound - 1, bound, bound + 1]);
        }
    }
    macro_rules! source {
        ($ty:ty, $native:ty) => {{
            let data: Vec<$native> = edges
                .iter()
                .filter_map(|v| <$native>::try_from(*v).ok())
                .cycle()
                .take(8211)
                .collect();
            for null_mode in 0..4 {
                let nulls = match null_mode {
                    0 => None,
                    1 => Some(NullBuffer::from(
                        (0..data.len()).map(|i| i % 5 != 0).collect::<Vec<_>>(),
                    )),
                    2 => Some(NullBuffer::from(
                        (0..data.len())
                            .map(|i| (i * 37) % 101 >= 51)
                            .collect::<Vec<_>>(),
                    )),
                    _ => Some(NullBuffer::new_null(data.len())),
                };
                let array = PrimitiveArray::<$ty>::new(data.clone().into(), nulls);
                for (offset, len) in [
                    (0, data.len()),
                    (1, data.len() - 2),
                    (17, 8192),
                    (1, 0),
                    (1, 128),
                    (17, 129),
                ] {
                    let array = array.slice(offset, len);
                    let values: Vec<_> = array.iter().map(|v| v.map(|v| v as i128)).collect();
                    check::<Int8Type>(&array, &values, i8::MIN as i128, i8::MAX as i128);
                    check::<Int16Type>(&array, &values, i16::MIN as i128, i16::MAX as i128);
                    check::<Int32Type>(&array, &values, i32::MIN as i128, i32::MAX as i128);
                    check::<Int64Type>(&array, &values, i64::MIN as i128, i64::MAX as i128);
                    check::<UInt8Type>(&array, &values, 0, u8::MAX as i128);
                    check::<UInt16Type>(&array, &values, 0, u16::MAX as i128);
                    check::<UInt32Type>(&array, &values, 0, u32::MAX as i128);
                    check::<UInt64Type>(&array, &values, 0, u64::MAX as i128);
                }
            }
        }};
    }
    source!(Int8Type, i8);
    source!(Int16Type, i16);
    source!(Int32Type, i32);
    source!(Int64Type, i64);
    source!(UInt8Type, u8);
    source!(UInt16Type, u16);
    source!(UInt32Type, u32);
    source!(UInt64Type, u64);
}

#[test]
fn test_integer_decimal_infallible_boundaries() {
    fn check<T, D>(values: Vec<T::Native>, digits: u8)
    where
        T: ArrowPrimitiveType,
        T::Native: Into<i128>,
        D: DecimalType,
        D::Native: DecimalCast,
    {
        // Leave a nonzero offset in both the values and validity buffers.
        let input = std::iter::once(None)
            .chain(values.into_iter().map(Some))
            .chain([None])
            .collect::<PrimitiveArray<T>>();
        let input = input.slice(1, input.len() - 1);
        if digits > D::MAX_PRECISION {
            return;
        }
        for scale in 0..=(D::MAX_PRECISION - digits) as i8 {
            for precision in [digits + scale as u8, D::MAX_PRECISION] {
                let factor = i256::from_i128(10).checked_pow(scale as u32).unwrap();
                let expected = input
                    .iter()
                    .map(|v| v.map(|v| i256::from_i128(v.into()).checked_mul(factor).unwrap()))
                    .collect::<Vec<_>>();
                for safe in [true, false] {
                    let target = PrimitiveArray::<D>::new_null(0)
                        .with_precision_and_scale(precision, scale)
                        .unwrap();
                    let actual = cast_with_options(
                        &input,
                        target.data_type(),
                        &CastOptions {
                            safe,
                            ..Default::default()
                        },
                    )
                    .unwrap();
                    let actual = actual.as_primitive::<D>();
                    assert_eq!(actual.data_type(), target.data_type());
                    assert_eq!(
                        actual
                            .iter()
                            .map(|v| v.map(|v| v.to_i256().unwrap()))
                            .collect::<Vec<_>>(),
                        expected,
                        "{:?} -> {:?}, safe={safe}",
                        T::DATA_TYPE,
                        target.data_type()
                    );
                    for empty in [input.slice(0, 0), PrimitiveArray::<T>::new_null(3)] {
                        let out = cast_with_options(
                            &empty,
                            target.data_type(),
                            &CastOptions {
                                safe,
                                ..Default::default()
                            },
                        )
                        .unwrap();
                        assert_eq!(out.len(), empty.len());
                        assert_eq!(out.null_count(), empty.len());
                    }
                }
            }
        }
    }
    macro_rules! check_integer {
        ($arrow:ty, $native:ty, $digits:expr) => {
            let values = vec![<$native>::MIN, <$native>::MAX, 0, 1];
            check::<$arrow, Decimal32Type>(values.clone(), $digits);
            check::<$arrow, Decimal64Type>(values.clone(), $digits);
            check::<$arrow, Decimal128Type>(values.clone(), $digits);
            check::<$arrow, Decimal256Type>(values, $digits);
        };
    }
    check_integer!(Int8Type, i8, 3);
    check_integer!(UInt8Type, u8, 3);
    check_integer!(Int16Type, i16, 5);
    check_integer!(UInt16Type, u16, 5);
    check_integer!(Int32Type, i32, 10);
    check_integer!(UInt32Type, u32, 10);
    check_integer!(Int64Type, i64, 19);
    check_integer!(UInt64Type, u64, 20);

    // One fewer integer digit must keep overflow handling, for both modes.
    let input = Int64Array::from(vec![Some(i64::MIN), None, Some(i64::MAX)]);
    let target = DataType::Decimal128(24, 6);
    assert_eq!(cast(&input, &target).unwrap().null_count(), 3);
    assert!(
        cast_with_options(
            &input,
            &target,
            &CastOptions {
                safe: false,
                ..Default::default()
            }
        )
        .is_err()
    );
}

#[test]
fn test_decimal128_to_float64_rounding() {
    let mut seed = 818_818_191_u128;
    for scale in i8::MIN..=38 {
        let mut values = vec![
            None,
            Some(0),
            Some(1),
            Some(-1),
            Some(i128::MIN),
            Some(i128::MAX),
        ];
        if (23..=31).contains(&scale) {
            // Even/odd halfway significands and their immediate neighbors
            // exercise tie-to-even rounding and the remainder's sticky bit.
            for significand in [(1_i128 << 53) + 1, (1_i128 << 53) + 3] {
                let v = significand * 5_i128.pow(scale as u32);
                for n in [v - 1, v, v + 1] {
                    values.extend([Some(n), Some(-n)]);
                }
            }
        }
        for v in [
            1_i128 << 53,
            1_i128 << 63,
            9_007_199_254_740_993_000_000_000_000_000_000,
            10_i128.pow(38) - 2,
        ] {
            for n in [v - 1, v, v + 1] {
                values.extend([Some(n), Some(-n)]);
            }
        }
        // Exercise every normalization shift and both sides of the
        // exact-coefficient guard, including values wider than i64.
        for shift in 1..=74 {
            for significand in [1_i128 << 52, (1_i128 << 52) + 1, (1_i128 << 53) - 1] {
                let v = significand << shift;
                for n in [v - 1, v, v + 1] {
                    values.extend([Some(n), Some(-n)]);
                }
            }
        }
        for _ in 0..128 {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 43;
            values.extend([
                Some((seed as i128) % 10_i128.pow(38)),
                Some(seed as i64 as i128),
                Some(seed as i32 as i128),
            ]);
        }
        let source = Decimal128Array::from(values.clone())
            .with_precision_and_scale(38, scale)
            .unwrap();
        for options in [
            CastOptions::default(),
            CastOptions {
                safe: false,
                ..Default::default()
            },
        ] {
            // Nonzero offsets, NULLs and empty arrays use the public CAST path.
            for (offset, len) in [(0, source.len()), (1, source.len() - 2), (2, 0)] {
                let input = source.slice(offset, len);
                let result = cast_with_options(&input, &DataType::Float64, &options).unwrap();
                let actual = result.as_primitive::<Float64Type>();
                assert_eq!(actual.nulls(), input.nulls());
                for (value, actual) in values[offset..offset + len].iter().zip(actual.iter()) {
                    let expected =
                        value.map(|v| format!("{v}e{}", -(scale as i16)).parse::<f64>().unwrap());
                    assert_eq!(
                        actual.map(f64::to_bits),
                        expected.map(f64::to_bits),
                        "value={value:?}, scale={scale}"
                    );
                }
            }
        }
    }
    // NULL storage and out-of-precision coefficients must not panic or truncate.
    let source = Decimal128Array::new(
        vec![i128::MIN, i128::MAX, i128::MIN, i128::MAX].into(),
        Some(vec![false, false, true, true].into()),
    )
    .with_precision_and_scale(1, 1)
    .unwrap();
    let result = cast(&source, &DataType::Float64).unwrap();
    let actual = result.as_primitive::<Float64Type>();
    assert_eq!(actual.null_count(), 2);
    for (index, value) in [(2, i128::MIN), (3, i128::MAX)] {
        assert_eq!(
            actual.value(index).to_bits(),
            format!("{value}e-1").parse::<f64>().unwrap().to_bits()
        );
    }
}
