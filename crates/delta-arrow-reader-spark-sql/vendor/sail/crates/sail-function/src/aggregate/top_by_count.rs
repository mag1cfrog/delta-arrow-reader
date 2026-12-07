// Local extension to Sail v0.7.1. See the Spark SQL crate's UPSTREAM.md.
use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::compute::SortOptions;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::ScalarValue;
use datafusion::common::cast::{as_binary_array, as_list_array};
use datafusion::error::Result;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, Signature, Volatility};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TopByCount {
    is_max: bool,
    count: usize,
    signature: Signature,
}

impl TopByCount {
    pub fn new(is_max: bool, count: usize) -> Self {
        Self {
            is_max,
            count,
            signature: Signature::any(3, Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for TopByCount {
    fn name(&self) -> &str {
        if self.is_max { "max_by" } else { "min_by" }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(DataType::new_list(types[0].clone(), true))
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let key_type = args.exprs[1].data_type(args.schema)?;
        let options = SortOptions {
            descending: !self.is_max,
            nulls_first: self.is_max,
        };
        Ok(Box::new(TopByAccumulator {
            values_type: args.exprs[0].data_type(args.schema)?,
            keys: RowConverter::new(vec![SortField::new_with_options(key_type, options)])?,
            count: self.count,
            distinct: args.is_distinct,
            heap: Vec::new(),
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Field::new(
                format_state_name(args.name, "values"),
                args.return_field.data_type().clone(),
                true,
            )
            .into(),
            Field::new(
                format_state_name(args.name, "keys"),
                DataType::new_list(DataType::Binary, false),
                true,
            )
            .into(),
        ])
    }
}

#[derive(Debug)]
struct Entry {
    key: Vec<u8>,
    value: ScalarValue,
    // Spark replaces the losing value in its original slot and sorts slots stably at output.
    slot: usize,
}

#[derive(Debug)]
struct TopByAccumulator {
    values_type: DataType,
    keys: RowConverter,
    count: usize,
    distinct: bool,
    // The smallest encoded key is the worst retained row for either direction.
    heap: Vec<Entry>,
}

impl TopByAccumulator {
    fn insert(&mut self, key: &[u8], values: &ArrayRef, row: usize) -> Result<()> {
        if self.heap.len() == self.count && key <= self.heap[0].key.as_slice() {
            return Ok(());
        }
        let value = ScalarValue::try_from_array(values, row)?;
        // A discarded pair can never beat a later cutoff. Only retained pairs need deduplication.
        if self.distinct
            && self
                .heap
                .iter()
                .any(|entry| entry.key == key && entry.value == value)
        {
            return Ok(());
        }
        if self.heap.len() < self.count {
            let mut pos = self.heap.len();
            self.heap.push(Entry {
                key: key.to_vec(),
                value,
                slot: pos,
            });
            while pos > 0 {
                let parent = (pos - 1) / 2;
                if self.heap[parent].key <= self.heap[pos].key {
                    break;
                }
                self.heap.swap(parent, pos);
                pos = parent;
            }
        } else {
            self.heap[0].key.clear();
            self.heap[0].key.extend_from_slice(key);
            self.heap[0].value = value;
            let mut pos = 0;
            while 2 * pos + 1 < self.heap.len() {
                let left = 2 * pos + 1;
                let right = left + 1;
                let child = if right < self.heap.len() && self.heap[right].key < self.heap[left].key
                {
                    right
                } else {
                    left
                };
                if self.heap[pos].key <= self.heap[child].key {
                    break;
                }
                self.heap.swap(pos, child);
                pos = child;
            }
        }
        Ok(())
    }
}

impl Accumulator for TopByAccumulator {
    fn update_batch(&mut self, arrays: &[ArrayRef]) -> Result<()> {
        let keys = self.keys.convert_columns(&arrays[1..2])?;
        for (row, key) in keys.iter().enumerate() {
            if arrays[1].is_valid(row) {
                self.insert(key.as_ref(), &arrays[0], row)?;
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.heap.is_empty() {
            return Ok(ScalarValue::new_null_list(
                self.values_type.clone(),
                true,
                1,
            ));
        }
        let mut rows: Vec<_> = self.heap.iter().collect();
        rows.sort_unstable_by(|a, b| b.key.cmp(&a.key).then_with(|| a.slot.cmp(&b.slot)));
        Ok(ScalarValue::List(ScalarValue::new_list_from_iter(
            rows.iter().map(|entry| entry.value.clone()),
            &self.values_type,
            true,
        )))
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        // Spark visits the partial heap in heap order when merging partitions.
        Ok(vec![
            ScalarValue::List(ScalarValue::new_list_from_iter(
                self.heap.iter().map(|entry| entry.value.clone()),
                &self.values_type,
                true,
            )),
            ScalarValue::List(ScalarValue::new_list_from_iter(
                self.heap
                    .iter()
                    .map(|entry| ScalarValue::Binary(Some(entry.key.clone()))),
                &DataType::Binary,
                false,
            )),
        ])
    }

    fn merge_batch(&mut self, arrays: &[ArrayRef]) -> Result<()> {
        let values = as_list_array(arrays[0].as_ref())?;
        let keys = as_list_array(arrays[1].as_ref())?;
        for i in 0..keys.len() {
            let row_values = values.value(i);
            let row_keys = keys.value(i);
            let row_keys = as_binary_array(row_keys.as_ref())?;
            for j in 0..row_keys.len() {
                self.insert(row_keys.value(j), &row_values, j)?;
            }
        }
        Ok(())
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.keys.size()
            + self.heap.capacity() * std::mem::size_of::<Entry>()
            + self
                .heap
                .iter()
                .map(|entry| {
                    entry.key.capacity() + entry.value.size() - std::mem::size_of::<ScalarValue>()
                })
                .sum::<usize>()
    }
}
