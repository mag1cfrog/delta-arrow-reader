// Local Spark BIT_XOR window support. See crates/delta-arrow-reader-spark-sql/UPSTREAM.md.
//! Removing the final value from a frame makes its XOR zero. Spark distinguishes
//! that frame from a nonempty frame whose values XOR to zero.

use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, FieldRef};
use datafusion::functions_aggregate::bit_and_or_xor::bit_xor_udaf;
use datafusion_common::{Result, ScalarValue, exec_err};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::{Accumulator, AggregateUDF, AggregateUDFImpl, ReversedUDAF, Signature};

pub(super) fn window_udaf() -> Arc<AggregateUDF> {
    Arc::new(AggregateUDF::from(WindowXor(bit_xor_udaf())))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct WindowXor(Arc<AggregateUDF>);

impl AggregateUDFImpl for WindowXor {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn signature(&self) -> &Signature {
        self.0.signature()
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        self.0.return_type(args)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.0.state_fields(args)
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        self.0.accumulator(args)
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Identical
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if args.is_distinct || !args.return_type().is_integer() {
            return self.0.create_sliding_accumulator(args);
        }
        Ok(Box::new(SlidingXor {
            non_null: 0,
            data_type: args.return_type().clone(),
            inner: self.0.create_sliding_accumulator(args)?,
        }))
    }
}

#[derive(Debug)]
struct SlidingXor {
    inner: Box<dyn Accumulator>,
    non_null: usize,
    data_type: DataType,
}

impl Accumulator for SlidingXor {
    fn update_batch(&mut self, arrays: &[ArrayRef]) -> Result<()> {
        self.inner.update_batch(arrays)?;
        self.non_null += arrays[0].len() - arrays[0].null_count();
        Ok(())
    }

    fn retract_batch(&mut self, arrays: &[ArrayRef]) -> Result<()> {
        let removed = arrays[0].len() - arrays[0].null_count();
        let Some(remaining) = self.non_null.checked_sub(removed) else {
            return exec_err!("BIT_XOR window removed more values than it received");
        };
        self.inner.retract_batch(arrays)?;
        self.non_null = remaining;
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.non_null == 0 {
            ScalarValue::try_new_null(&self.data_type)
        } else {
            self.inner.evaluate()
        }
    }

    fn size(&self) -> usize {
        size_of_val(self) + self.inner.size()
    }
}
