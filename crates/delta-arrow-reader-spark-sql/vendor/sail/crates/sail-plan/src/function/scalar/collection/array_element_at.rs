//! Spark's one-based array lookup. See the host's 2076 CONCAT decision record.
use std::sync::LazyLock;

use datafusion::arrow::array::{Array, AsArray, ListLikeArray, UInt64Builder};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::DataType;
use datafusion_common::cast::as_int32_array;
use datafusion_common::utils::take_function_args;
use datafusion_common::{DataFusionError, Result, ScalarValue, internal_err, plan_err};
use datafusion_expr::simplify::{ExprSimplifyResult, SimplifyContext, SparkArrayIndexError};
use datafusion_expr::{
    ColumnarValue, EvaluatedRowPrefix, Expr, RowEvaluationFailure, ScalarFunctionArgs,
    ScalarUDFImpl, Signature, Volatility,
};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ArrayElementAt {
    pub(super) name: &'static str,
    pub(super) strict: bool,
    // Resolution can allow folding. Local evaluation can revoke it for
    // conditional operands. Removing a column must never enable it.
    pub(crate) foldable: bool,
}

impl ArrayElementAt {
    fn error(&self, message: String) -> DataFusionError {
        if self.foldable {
            DataFusionError::External(Box::new(SparkArrayIndexError::new(message)))
        } else {
            DataFusionError::Execution(message)
        }
    }

    fn position(&self, index: i32, len: usize) -> Result<Option<usize>> {
        if index == 0 {
            let name = self.name;
            return Err(self.error(format!(
                "{name}: the index 0 is invalid. An index shall be either < 0 or > 0 (the first element has index 1)"
            )));
        }
        let distance = index.unsigned_abs() as usize;
        if distance > len {
            if self.strict {
                return Err(self.error("element_at: the index is out of bounds".to_owned()));
            }
            return Ok(None);
        }
        Ok(Some(if index > 0 {
            distance - 1
        } else {
            len - distance
        }))
    }
}

impl ScalarUDFImpl for ArrayElementAt {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: LazyLock<Signature> =
            LazyLock::new(|| Signature::any(2, Volatility::Immutable));
        &SIGNATURE
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types {
            [
                DataType::List(field)
                | DataType::LargeList(field)
                | DataType::FixedSizeList(field, _)
                | DataType::ListView(field)
                | DataType::LargeListView(field),
                DataType::Int32,
            ] => Ok(field.data_type().clone()),
            _ => plan_err!("{} requires an array and an integer index", self.name()),
        }
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        // After local VALUES checks, Spark can discard the array expression
        // for a known NULL index. A nullable column still needs row evaluation.
        if let [array, Expr::Literal(ScalarValue::Int32(None), _)] = args.as_slice()
            && !array.contains_scalar_subquery()
        {
            let ty = self.return_type(&[info.get_data_type(array)?, DataType::Int32])?;
            let value = ScalarValue::try_new_null(&ty)?;
            return Ok(ExprSimplifyResult::Simplified(Expr::Literal(value, None)));
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn supports_constant_folding(&self) -> bool {
        self.foldable
    }

    fn short_circuits_on_any_null_argument(&self) -> bool {
        true
    }

    fn requires_row_ordered_errors(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.invoke_rows_until_error(args)?.into_result()
    }

    fn invoke_rows_until_error(&self, args: ScalarFunctionArgs) -> Result<EvaluatedRowPrefix> {
        let [array, index] = take_function_args(self.name(), args.args)?;
        let scalar_array = matches!(array, ColumnarValue::Scalar(_));
        let all_scalar = scalar_array && matches!(index, ColumnarValue::Scalar(_));
        let rows = if all_scalar {
            args.number_rows.min(1)
        } else {
            args.number_rows
        };
        // A constant array shares its child buffer across all index rows.
        let array = array.into_array(if scalar_array { 1 } else { rows })?;
        let lists: &dyn ListLikeArray = match array.data_type() {
            DataType::List(_) => array.as_list::<i32>(),
            DataType::LargeList(_) => array.as_list::<i64>(),
            DataType::ListView(_) => array.as_list_view::<i32>(),
            DataType::LargeListView(_) => array.as_list_view::<i64>(),
            DataType::FixedSizeList(..) => array.as_fixed_size_list(),
            other => return internal_err!("Unexpected array lookup input {other}"),
        };
        let index = index.into_array(rows)?;
        let indexes = as_int32_array(index.as_ref())?;
        let mut offsets = UInt64Builder::with_capacity(rows);
        let mut failure = None;
        for (row, index) in indexes.iter().enumerate() {
            let list = if scalar_array { 0 } else { row };
            let Some(index) = index.filter(|_| lists.is_valid(list)) else {
                offsets.append_null();
                continue;
            };
            let range = lists.element_range(list);
            match self.position(index, range.len()) {
                Ok(Some(position)) => offsets.append_value((range.start + position) as u64),
                Ok(None) => offsets.append_null(),
                Err(error) => {
                    failure = Some(RowEvaluationFailure {
                        row_index: row,
                        error,
                    });
                    break;
                }
            }
        }
        let values = take(lists.values().as_ref(), &offsets.finish(), None)?;
        let values = if all_scalar && values.len() == 1 {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&values, 0)?)
        } else {
            ColumnarValue::Array(values)
        };
        Ok(EvaluatedRowPrefix { values, failure })
    }
}
