// Delta reader Spark SQL extension. See UPSTREAM.md in the Spark workspace.
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array};
use datafusion::arrow::datatypes::{DataType, FieldRef, Int64Type};
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, Expr, GroupsAccumulator, Signature,
    Volatility, lit,
};
use datafusion_common::{Result, ScalarValue};

/// This expression is used only as a private positive-count predicate on grouping sets.
pub(super) fn input_presence() -> Expr {
    AggregateUDF::from(InputPresence {
        signature: Signature::exact(vec![DataType::Int32], Volatility::Immutable),
    })
    .call(vec![lit(1_i32)])
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct InputPresence {
    signature: Signature,
}

impl AggregateUDFImpl for InputPresence {
    fn name(&self) -> &str {
        "spark_grouping_input_presence"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn is_nullable(&self) -> bool {
        false
    }

    fn default_value(&self, _: &DataType) -> Result<ScalarValue> {
        Ok(ScalarValue::Int64(Some(0)))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        count_udaf().state_fields(args)
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        count_udaf().accumulator(args)
    }

    fn groups_accumulator_supported(&self, _: AccumulatorArgs) -> bool {
        true
    }

    fn create_groups_accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::<PresenceGroups>::default())
    }
}

#[derive(Default)]
struct PresenceGroups {
    flags: Vec<i64>,
    missing: usize,
}

impl PresenceGroups {
    fn mark(&mut self, groups: &[usize], total: usize, present: impl Fn(usize) -> bool) {
        self.missing += total - self.flags.len();
        self.flags.resize(total, 0);
        if self.missing == 0 {
            return;
        }
        for (row, &group) in groups.iter().enumerate() {
            if self.flags[group] == 0 && present(row) {
                self.flags[group] = 1;
                self.missing -= 1;
                if self.missing == 0 {
                    break;
                }
            }
        }
    }
}

impl GroupsAccumulator for PresenceGroups {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        groups: &[usize],
        filter: Option<&BooleanArray>,
        total: usize,
    ) -> Result<()> {
        self.mark(groups, total, |i| {
            values[0].is_valid(i) && filter.is_none_or(|f| f.is_valid(i) && f.value(i))
        });
        Ok(())
    }

    fn merge_batch(&mut self, values: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        let partial = values[0].as_primitive::<Int64Type>();
        self.mark(groups, total, |i| {
            partial.is_valid(i) && partial.value(i) > 0
        });
        Ok(())
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let values = &values[0];
        let flags = Int64Array::from_iter_values((0..values.len()).map(|i| {
            i64::from(values.is_valid(i) && filter.is_none_or(|f| f.is_valid(i) && f.value(i)))
        }));
        Ok(vec![Arc::new(flags)])
    }

    fn evaluate(&mut self, emit: EmitTo) -> Result<ArrayRef> {
        let flags = emit.take_needed(&mut self.flags);
        if self.missing != 0 {
            self.missing -= flags.iter().filter(|&&flag| flag == 0).count();
        }
        Ok(Arc::new(Int64Array::from(flags)))
    }

    fn state(&mut self, emit: EmitTo) -> Result<Vec<ArrayRef>> {
        Ok(vec![self.evaluate(emit)?])
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.flags.capacity() * size_of::<i64>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int32Array;

    #[test]
    fn grouped_presence_matches_positive_counts_across_filters_merges_and_emission() -> Result<()> {
        let mut groups = PresenceGroups::default();
        let mut counts = [0_i64; 4];
        for (indices, values, filter) in [
            (
                vec![0, 1, 2, 2],
                vec![None, None, None, None],
                Some(vec![false; 4]),
            ),
            (
                vec![3, 0, 1, 1],
                vec![Some(1), None, Some(1), Some(1)],
                Some(vec![true, true, false, true]),
            ),
            (vec![3, 3, 3, 3], vec![Some(1); 4], None),
            (vec![0, 1, 2, 3], vec![Some(1); 4], None),
        ] {
            for (i, &id) in indices.iter().enumerate() {
                if values[i].is_some() && filter.as_ref().is_none_or(|f| f[i]) {
                    counts[id] += 1;
                }
            }
            let filter = filter.map(BooleanArray::from);
            groups.update_batch(
                &[Arc::new(Int32Array::from(values))],
                &indices,
                filter.as_ref(),
                counts.len(),
            )?;
            assert_eq!(
                groups.flags,
                counts.iter().map(|&c| i64::from(c > 0)).collect::<Vec<_>>()
            );
        }
        let first = groups.state(EmitTo::First(2))?;
        let mut merged = PresenceGroups::default();
        merged.merge_batch(&first, &[1, 2], 3)?;
        let second = groups.state(EmitTo::All)?;
        merged.merge_batch(&second, &[2, 3], 4)?;
        merged.merge_batch(&[Arc::new(Int64Array::from(vec![0, 0]))], &[0, 2], 4)?;
        let absent = merged.evaluate(EmitTo::First(1))?;
        assert_eq!(absent.as_primitive::<Int64Type>().values().as_ref(), &[0]);
        let remaining = merged.evaluate(EmitTo::All)?;
        assert_eq!(
            remaining.as_primitive::<Int64Type>().values().as_ref(),
            &[1, 1, 1]
        );
        assert_eq!(merged.missing, 0);
        let partial: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(0),
            None,
            Some(7),
            Some(3),
            Some(9),
        ]));
        let filter =
            BooleanArray::from(vec![Some(true), Some(true), None, Some(false), Some(true)]);
        // Partial zero is absent. A raw zero is present unless the filter removes it.
        merged.merge_batch(&[Arc::clone(&partial)], &[0, 0, 1, 2, 3], 4)?;
        let flags = merged.evaluate(EmitTo::All)?;
        assert_eq!(
            flags.as_primitive::<Int64Type>().values().as_ref(),
            &[0, 1, 1, 1]
        );
        let skipped = merged.convert_to_state(&[partial], Some(&filter))?;
        merged.merge_batch(&skipped, &[0, 0, 1, 2, 3], 4)?;
        let flags = merged.evaluate(EmitTo::All)?;
        assert_eq!(
            flags.as_primitive::<Int64Type>().values().as_ref(),
            &[1, 0, 0, 1]
        );
        Ok(())
    }
}
