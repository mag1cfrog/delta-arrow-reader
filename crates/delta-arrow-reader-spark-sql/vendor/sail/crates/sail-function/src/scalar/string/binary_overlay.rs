// Added for Spark's BINARY OVERLAY in the Sail 0.7.1 extraction. See UPSTREAM.md.
use std::io::Write;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, GenericBinaryBuilder, OffsetSizeTrait};
use datafusion::arrow::datatypes::{DataType, Int32Type};
use datafusion_common::{Result, exec_datafusion_err};
use datafusion_expr::{ScalarUDF, Volatility, create_udf};
use datafusion_functions::utils::make_scalar_function;

pub fn binary_overlay(large: bool) -> ScalarUDF {
    let kind = if large {
        DataType::LargeBinary
    } else {
        DataType::Binary
    };
    create_udf(
        "spark_binary_overlay",
        vec![kind.clone(), kind.clone(), DataType::Int32, DataType::Int32],
        kind,
        Volatility::Immutable,
        Arc::new(make_scalar_function(
            if large {
                overlay::<i64>
            } else {
                overlay::<i32>
            },
            vec![],
        )),
    )
}

fn overlay<O: OffsetSizeTrait>(args: &[ArrayRef]) -> Result<ArrayRef> {
    let source = args[0].as_binary::<O>();
    let replacement = args[1].as_binary::<O>();
    let positions = args[2].as_primitive::<Int32Type>();
    let lengths = args[3].as_primitive::<Int32Type>();
    let mut output = GenericBinaryBuilder::<O>::with_capacity(positions.len(), 0);
    for (((s, r), p), n) in source.iter().zip(replacement).zip(positions).zip(lengths) {
        let (Some(s), Some(r), Some(p), Some(n)) = (s, r, p, n) else {
            output.append_null();
            continue;
        };
        let size = i32::try_from(s.len())
            .map_err(|_| exec_datafusion_err!("OVERLAY binary source exceeds INT length"))?;
        let len = if n < 0 {
            i32::try_from(r.len())
                .map_err(|_| exec_datafusion_err!("OVERLAY replacement exceeds INT length"))?
        } else {
            n
        };
        // Spark joins SUBSTRING(source, 1, position - 1), replacement and
        // SUBSTRING(source, position + length). Its INT arguments wrap before slicing.
        let prefix_end = p.wrapping_sub(1).clamp(0, size) as usize;
        let suffix_pos = p.wrapping_add(len);
        let suffix_start = match suffix_pos {
            1.. => (suffix_pos - 1).min(size),
            0 => 0,
            _ => (size + suffix_pos).max(0),
        } as usize;
        let suffix = &s[suffix_start..];
        let next = output.values_slice().len() + prefix_end + r.len() + suffix.len();
        O::from_usize(next).ok_or_else(|| {
            exec_datafusion_err!("OVERLAY output exceeds binary array offset range")
        })?;
        output.write_all(&s[..prefix_end])?;
        output.write_all(r)?;
        output.write_all(suffix)?;
        output.append_value([]);
    }
    Ok(Arc::new(output.finish()))
}
