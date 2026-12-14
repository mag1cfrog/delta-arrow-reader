//! Normalize partition metadata before Kernel prunes files or builds partition literals.
//! This engine only sees log replay, never the table's data files.

use std::sync::Arc;

use arrow::{
    array::{
        Array, ArrayRef, AsArray, BinaryArray, BooleanArray, MapArray, StringArray, StructArray,
    },
    compute::nullif,
    error::ArrowError,
    record_batch::RecordBatch,
};
use delta_kernel::{
    Engine, EngineData, EvaluationHandler, FileDataReadResultIterator, FileMeta, FileSize,
    FilteredEngineData, JsonHandler, KernelResult, KernelResultIterator, ParquetFooter,
    ParquetHandler, StorageHandler,
    engine::arrow_data::ArrowEngineData,
    expressions::{Predicate, PredicateRef},
    schema::SchemaRef,
};
use url::Url;

// Workaround for https://github.com/delta-io/delta-kernel-rs/issues/2793.
// Kernel 0.25 trusts typed checkpoint values. From 0.26 it also treats
// empty STRING and BINARY partition values in the raw map as non-null.
// After upgrading to a release with https://github.com/delta-io/delta-kernel-rs/pull/3260
// or an equivalent fix, remove this adapter and its wiring only if both
// partition_predicates_preserve_typed_partition_values and
// checkpoint_empty_partitions_obey_null_predicates pass without it.
#[derive(Clone)]
pub(super) struct PartitionLog(pub(super) Arc<dyn Engine + Send + Sync>);

impl Engine for PartitionLog {
    fn evaluation_handler(&self) -> Arc<dyn EvaluationHandler> {
        self.0.evaluation_handler()
    }

    fn storage_handler(&self) -> Arc<dyn StorageHandler> {
        self.0.storage_handler()
    }

    fn json_handler(&self) -> Arc<dyn JsonHandler> {
        Arc::new(self.clone())
    }

    fn parquet_handler(&self) -> Arc<dyn ParquetHandler> {
        Arc::new(self.clone())
    }
}

impl JsonHandler for PartitionLog {
    fn parse_json(
        &self,
        json: Box<dyn EngineData>,
        schema: SchemaRef,
    ) -> KernelResult<Box<dyn EngineData>> {
        self.0.json_handler().parse_json(json, schema)
    }

    fn read_json_files(
        &self,
        files: &[FileMeta],
        schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        let batches = self
            .0
            .json_handler()
            .read_json_files(files, schema, predicate)?;
        Ok(normalize_batches(batches))
    }

    fn write_json_file(
        &self,
        path: &Url,
        data: Box<dyn KernelResultIterator<FilteredEngineData> + '_>,
        overwrite: bool,
    ) -> KernelResult<FileSize> {
        self.0.json_handler().write_json_file(path, data, overwrite)
    }
}

impl ParquetHandler for PartitionLog {
    fn read_parquet_files(
        &self,
        files: &[FileMeta],
        schema: SchemaRef,
        predicate: Option<PredicateRef>,
    ) -> KernelResult<FileDataReadResultIterator> {
        // Checkpoint footer null counts cannot account for empty partition values.
        let predicate = predicate.filter(|p| !tests_partition_nulls(p));
        let batches = self
            .0
            .parquet_handler()
            .read_parquet_files(files, schema, predicate)?;
        Ok(normalize_batches(batches))
    }

    fn read_parquet_footer(&self, file: &FileMeta) -> KernelResult<ParquetFooter> {
        self.0.parquet_handler().read_parquet_footer(file)
    }

    fn write_parquet_file(
        &self,
        location: Url,
        data: Box<dyn KernelResultIterator<Box<dyn EngineData>>>,
    ) -> KernelResult<FileSize> {
        self.0.parquet_handler().write_parquet_file(location, data)
    }
}

// Only the checkpoint row-group optimization needs this guard. Kernel still
// evaluates the full predicate on the normalized Add actions before data I/O.
fn tests_partition_nulls(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::Not(p) => tests_partition_nulls(p),
        Predicate::Junction(j) => j.preds.iter().any(tests_partition_nulls),
        Predicate::Unary(p) => p.expr.references().iter().any(|column| {
            matches!(column.path(), [add, parsed, ..] if add == "add" && parsed == "partitionValues_parsed")
        }),
        _ => false,
    }
}

fn normalize_batches(batches: FileDataReadResultIterator) -> FileDataReadResultIterator {
    Box::new(batches.map(|data| {
        let mut input = ArrowEngineData::try_from_engine_data(data?)?;
        if let Some(batch) = normalize(input.record_batch())? {
            *input = ArrowEngineData::new(batch);
        }
        Ok(input as Box<dyn EngineData>)
    }))
}

fn normalize(batch: &RecordBatch) -> Result<Option<RecordBatch>, ArrowError> {
    let Some((index, _)) = batch.schema_ref().fields().find("add") else {
        return Ok(None);
    };
    let add = batch
        .column(index)
        .as_struct_opt()
        .ok_or_else(|| ArrowError::SchemaError("expected an add struct".into()))?;
    let mut columns = None;
    if let Some((i, _)) = add.fields().find("partitionValues")
        && let Some(map) = add.column(i).as_map_opt()
        && let Some(values) = null_empty(map.values())?
    {
        let (field, offsets, entries, validity, sorted) = map.clone().into_parts();
        let (fields, mut arrays, nulls) = entries.into_parts();
        arrays[1] = values;
        let entries = StructArray::try_new(fields, arrays, nulls)?;
        columns.get_or_insert_with(|| add.columns().to_vec())[i] = Arc::new(MapArray::try_new(
            field, offsets, entries, validity, sorted,
        )?);
    }
    if let Some((i, _)) = add.fields().find("partitionValues_parsed")
        && let Some(parsed) = add.column(i).as_struct_opt()
    {
        let mut fields = None;
        for (j, values) in parsed.columns().iter().enumerate() {
            if let Some(values) = null_empty(values)? {
                fields.get_or_insert_with(|| parsed.columns().to_vec())[j] = values;
            }
        }
        if let Some(fields) = fields {
            columns.get_or_insert_with(|| add.columns().to_vec())[i] = Arc::new(
                StructArray::try_new(parsed.fields().clone(), fields, parsed.nulls().cloned())?,
            );
        }
    }
    let Some(columns) = columns else {
        return Ok(None);
    };
    let add = StructArray::try_new(add.fields().clone(), columns, add.nulls().cloned())?;
    let mut arrays = batch.columns().to_vec();
    arrays[index] = Arc::new(add);
    RecordBatch::try_new(batch.schema(), arrays).map(Some)
}

// Kernel's Arrow log schema uses Utf8 and Binary. For the usual case with
// no empty values, inspect only offsets and leave the batch untouched.
fn null_empty(values: &ArrayRef) -> Result<Option<ArrayRef>, ArrowError> {
    let offsets = if let Some(text) = values.as_any().downcast_ref::<StringArray>() {
        text.value_offsets()
    } else if let Some(bytes) = values.as_any().downcast_ref::<BinaryArray>() {
        bytes.value_offsets()
    } else {
        return Ok(None);
    };
    let empty = |i: usize| offsets[i] == offsets[i + 1] && values.is_valid(i);
    if !(0..values.len()).any(empty) {
        return Ok(None);
    }
    let mask = BooleanArray::from_iter((0..values.len()).map(empty));
    nullif(values.as_ref(), &mask).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{MapBuilder, StringBuilder};
    use delta_kernel::expressions::Expression;

    #[test]
    fn normalize_only_empty_partition_map_values() -> Result<(), ArrowError> {
        let mut builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
        for region in [Some(""), None, Some("west")] {
            builder.keys().append_value("region");
            builder.values().append_option(region);
            builder.keys().append_value("day");
            builder.values().append_value("1");
            builder.append(true)?;
        }
        let partition_values: ArrayRef = Arc::new(builder.finish());
        let unrelated: ArrayRef = Arc::new(StringArray::from(vec!["", "", ""]));
        let add = StructArray::from(RecordBatch::try_from_iter([
            ("partitionValues", Arc::clone(&partition_values)),
            ("path", Arc::clone(&unrelated)),
        ])?);
        let batch = RecordBatch::try_from_iter([("add", Arc::new(add) as ArrayRef)])?;
        let fixed =
            normalize(&batch)?.ok_or_else(|| ArrowError::ComputeError("no correction".into()))?;
        let add = fixed.column(0).as_struct();
        let map = add.column(0).as_map();
        assert_eq!(map.keys(), partition_values.as_map().keys());
        assert_eq!(
            map.values().as_string::<i32>(),
            &StringArray::from(vec![
                None,
                Some("1"),
                None,
                Some("1"),
                Some("west"),
                Some("1")
            ])
        );
        assert!(Arc::ptr_eq(add.column(1), &unrelated));
        assert!(normalize(&fixed)?.is_none());
        Ok(())
    }

    #[test]
    fn checkpoint_null_guard_keeps_data_stats_and_partition_comparisons() {
        let part = Expression::column(["add", "partitionValues_parsed", "part"]);
        let stats = Expression::column(["add", "stats_parsed", "nullCount", "part"]);
        let comparison = Predicate::eq(part.clone(), Expression::literal("west"));
        let safe = Predicate::and(Predicate::is_null(stats), comparison);
        assert!(!tests_partition_nulls(&safe));
        assert!(tests_partition_nulls(&Predicate::or(
            safe,
            Predicate::is_not_null(part)
        )));
    }
}
