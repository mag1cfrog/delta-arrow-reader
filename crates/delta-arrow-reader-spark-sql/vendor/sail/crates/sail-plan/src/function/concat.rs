//! Supply Sail-specific behavior to the engine-owned CONCAT implementation.
use super::scalar::{SparkArraySlice, is_bigint_array_lookup};
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::logical_expr::{Expr, ScalarUDF};
use sail_function::scalar::spark_to_string::value_to_string;
use sail_function::scalar::string::spark_substring::SparkSubstring;
use spark_expressions::{Concat, ConcatSupport};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SailSupport;

/// The same concrete UDF type is registered here and recognized by the host planner.
pub type SparkConcat = Concat<SailSupport>;

impl ConcatSupport for SailSupport {
    fn is_opaque_extension(udf: &ScalarUDF) -> bool {
        // These two built-ins defer their own evaluation to preserve row errors.
        // Keep their siblings visible without enabling folding on either UDF.
        !udf.inner().supports_constant_folding()
            && !udf.inner().is::<SparkArraySlice>()
            && !is_bigint_array_lookup(udf)
    }

    fn format_timestamp(array: &dyn Array, target: &DataType) -> Result<ArrayRef> {
        match target {
            DataType::LargeUtf8 => value_to_string::<i64>(array),
            _ => value_to_string::<i32>(array),
        }
    }

    fn closed_substring_bodies(expr: &Expr) -> Result<Option<[&Expr; 3]>> {
        SparkSubstring::closed_argument_bodies(expr)
    }

    fn is_logical_substring(expr: &Expr) -> bool {
        matches!(expr, Expr::ScalarFunction(function)
            if function.func.inner().downcast_ref::<SparkSubstring>()
              .is_some_and(SparkSubstring::has_logical_arguments))
    }
}
