//! Supply Sail-specific behavior to the engine-owned CONCAT implementation.
use std::sync::Arc;

use super::common::{ScalarFunction, ScalarFunctionBuilder, drop_inherited_column_metadata};
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::logical_expr::{Expr, ScalarUDF};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_expr::registry::FunctionRegistry;
use sail_function::scalar::misc::raise_error::RaiseError;
use sail_function::scalar::spark_to_string::value_to_string;
use sail_function::scalar::string::spark_substring::SparkSubstring;
use spark_expressions::{Concat, ConcatSupport};

#[derive(Default, Debug, Clone, PartialEq, Eq, Hash)]
pub enum SailSupport {
    // Direct UDF calls have no resolver. Respect a native caller's folding opt-out.
    #[default]
    Native,
    // SQL resolution identifies host extensions before optimizer rewrites.
    Resolved(Vec<Arc<ScalarUDF>>),
}

/// The same concrete UDF type is registered here and recognized by the host planner.
pub type SparkConcat = Concat<SailSupport>;

pub(super) fn concat_function() -> ScalarFunction {
    let ordinary = SparkConcat::resolver(
        SailSupport::Resolved(vec![]),
        drop_inherited_column_metadata,
    );
    ScalarFunctionBuilder::custom(move |input| {
        let context = input.function_context;
        // A built-in can disable folding for its own reasons. Only a call
        // resolved to the registered implementation opts the whole CONCAT
        // out of constant evaluation, including when resolved by alias.
        let mut opaque = vec![];
        for arg in &input.arguments {
            arg.apply(|expr| {
                if let Expr::ScalarFunction(call) = expr
                    && !call.func.inner().supports_constant_folding()
                    && let Ok(registered) = context.session_context.udf(call.func.name())
                    && Arc::ptr_eq(registered.inner(), call.func.inner())
                {
                    opaque.push(registered);
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        if opaque.is_empty() {
            return Ok(ordinary(input.arguments, context.schema));
        }
        let resolve = SparkConcat::resolver(
            SailSupport::Resolved(opaque),
            drop_inherited_column_metadata,
        );
        Ok(resolve(input.arguments, context.schema))
    })
}

impl ConcatSupport for SailSupport {
    fn is_opaque_extension(&self, udf: &ScalarUDF) -> bool {
        match self {
            Self::Native => !udf.inner().supports_constant_folding(),
            Self::Resolved(registered) => registered
                .iter()
                .any(|f| Arc::ptr_eq(f.inner(), udf.inner())),
        }
    }

    fn requires_live_row(udf: &ScalarUDF) -> bool {
        udf.inner()
            .downcast_ref::<RaiseError>()
            .is_some_and(RaiseError::is_user_error)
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
