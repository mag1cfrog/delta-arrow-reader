//! Private boundary for stability-sensitive `delta_kernel` APIs.

mod deletion_vector;
mod partition_values;
mod s3;
mod versioned_engine;

pub(crate) use deletion_vector::KernelDeletionVectorHandle;

use std::{collections::BTreeMap, sync::Arc};

use arrow::{
    array::{Array as _, BooleanArray, Int64Array, StringArray},
    datatypes::SchemaRef,
    error::ArrowError,
    record_batch::RecordBatch,
};
use delta_kernel::{
    Engine, EngineData, Snapshot, SnapshotRef,
    engine::{
        arrow_conversion::TryIntoArrow,
        arrow_data::{ArrowEngineData, EngineDataArrowExt},
    },
    expressions::{ColumnName, Expression, ExpressionRef, Predicate, PredicateRef, Scalar},
    scan::ScanMetadata,
    scan::state::{ScanFile, transform_to_logical},
    scan::{Scan as DeltaKernelScan, StatsOptions},
    schema::SchemaRef as KernelSchemaRef,
    table_features::{TABLE_FEATURES_MIN_READER_VERSION, TableFeature},
    try_parse_uri,
};
#[cfg(test)]
pub(crate) use delta_kernel_default_engine::storage::insert_url_handler;
use delta_kernel_default_engine::{DefaultEngineBuilder, storage::store_from_url_opts};
use object_store::{
    ObjectStore, aws::AmazonS3Builder, azure::MicrosoftAzureBuilder, gcp::GoogleCloudStorageBuilder,
};
use tokio::runtime::Handle;
use url::Url;

use super::location::{file_resolution_url, object_store_path, with_object_store_path};
use crate::{
    DeltaCatalogSnapshot, DeltaComparison, DeltaPredicate, DeltaScalar,
    DeltaStorageCredentialProvider, DeltaStorageOptions,
};
use versioned_engine::VersionedEngine;

#[allow(dead_code)]
pub(crate) const TABLE_FEATURES_READER_VERSION: i32 = TABLE_FEATURES_MIN_READER_VERSION;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KernelProtocolMetadata {
    pub(crate) min_reader_version: i32,
    pub(crate) min_writer_version: i32,
    pub(crate) reader_features: Vec<String>,
    pub(crate) writer_features: Vec<String>,
}

pub(crate) fn parse_table_location(table_location: &str) -> delta_kernel::KernelResult<Url> {
    #[cfg(windows)]
    {
        use std::path::{Component, Path, Prefix};

        let path = Path::new(table_location);
        if let Some(Component::Prefix(prefix)) = path.components().next()
            && matches!(prefix.kind(), Prefix::VerbatimDisk(_))
        {
            // Kernel appends '/', which Windows verbatim paths cannot contain.
            let canonical_url =
                Url::from_directory_path(std::fs::canonicalize(path)?).map_err(|()| {
                    delta_kernel::KernelError::invalid_table_location("invalid local directory")
                })?;
            let resolved_url = try_parse_uri(canonical_url.as_str())?;
            if resolved_url != canonical_url {
                return Err(delta_kernel::KernelError::invalid_table_location(
                    "file URL resolves to a different local directory",
                ));
            }
            return Ok(resolved_url);
        }
    }
    try_parse_uri(table_location)
}

/// Shared table location, ordinary-read object store, and Kernel engine.
pub(crate) struct DeltaKernelEngineContext {
    /// Original table URL returned by the public API.
    public_table_url: Url,
    /// Base for resolving file URLs and checking their store identity. Includes
    /// the container when an Azure account URL takes it from storage options.
    file_resolution_url: Url,
    object_store: Arc<dyn ObjectStore>,
    partial_read_builder: Option<AmazonS3Builder>,
    engine: Option<Arc<dyn Engine + Send + Sync>>,
}

impl Drop for DeltaKernelEngineContext {
    fn drop(&mut self) {
        if let Some(engine) = self.engine.take() {
            if let Ok(runtime) = Handle::try_current() {
                // Kernel joins its background runtime on drop. Offload that join so
                // the caller's shutdown policy also covers unfinished Kernel I/O.
                runtime.spawn_blocking(move || drop(engine));
            } else {
                drop(engine);
            }
        }
    }
}

#[allow(dead_code)]
pub(crate) struct KernelScanFileMetadata {
    pub(crate) path: String,
    pub(crate) size: i64,
    pub(crate) modification_time_ms: Option<i64>,
    pub(crate) estimated_rows: Option<u64>,
    pub(crate) partition_values: BTreeMap<String, String>,
    pub(crate) deletion_vector: Option<KernelDeletionVectorHandle>,
    pub(crate) transform: KernelPhysicalToLogicalTransform,
}

#[allow(dead_code)]
#[derive(Clone, Default)]
pub(crate) struct KernelPhysicalToLogicalTransform(Option<ExpressionRef>);

#[allow(dead_code)]
pub(crate) struct KernelScan {
    scan: DeltaKernelScan,
    normalize_partitions: bool,
    schemas: KernelScanSchemas,
    logical_schema: SchemaRef,
    physical_schema: SchemaRef,
}

#[allow(dead_code)]
#[derive(Clone)]
pub(crate) struct KernelScanSchemas {
    logical: KernelSchemaRef,
    physical: KernelSchemaRef,
}

impl KernelScanSchemas {
    #[cfg(test)]
    pub(crate) fn from_test_schema(schema: SchemaRef) -> delta_kernel::KernelResult<Self> {
        use delta_kernel::{engine::arrow_conversion::TryFromArrow, schema::StructType};
        let physical = Arc::new(StructType::try_from_arrow(schema)?);
        Ok(Self {
            logical: Arc::clone(&physical),
            physical,
        })
    }

    pub(crate) fn physical(&self) -> KernelSchemaRef {
        Arc::clone(&self.physical)
    }
}

#[allow(dead_code)]
pub(crate) struct KernelScanFileCollection {
    pub(crate) files: Vec<KernelScanFileMetadata>,
    pub(crate) add_actions_excluded_during_planning: Option<u64>,
}

#[allow(dead_code)]
impl KernelPhysicalToLogicalTransform {
    pub(crate) fn is_required(&self) -> bool {
        self.0.is_some()
    }

    pub(crate) fn into_expression(self) -> Option<ExpressionRef> {
        self.0
    }

    pub(crate) fn apply(
        &self,
        engine_context: &DeltaKernelEngineContext,
        schemas: &KernelScanSchemas,
        batch: RecordBatch,
    ) -> delta_kernel::KernelResult<RecordBatch> {
        let Some(transform) = self.0.clone() else {
            return Ok(batch);
        };
        // Kernel emits an empty struct transform for mapped zero-column scans.
        // Its evaluator cannot infer a row count without child arrays.
        if schemas.logical.num_fields() == 0 && batch.num_columns() == 0 {
            return Ok(batch);
        }
        let physical_rows = batch.num_rows();
        let data: Box<dyn delta_kernel::EngineData> = Box::new(ArrowEngineData::new(batch));
        let batch = transform_to_logical(
            engine_context.engine().as_ref(),
            data,
            &schemas.physical,
            schemas.logical.as_ref(),
            Some(transform),
        )?
        .try_into_record_batch()?;
        if batch.num_rows() != physical_rows {
            return Err(delta_kernel::KernelError::generic(
                "physical-to-logical transform changed the row count",
            ));
        }
        Ok(batch)
    }

    #[cfg(test)]
    pub(crate) fn from_test_expression(expression: Expression) -> Self {
        Self(Some(Arc::new(expression)))
    }
}

#[allow(dead_code)]
impl KernelScan {
    pub(crate) fn logical_schema(&self) -> SchemaRef {
        Arc::clone(&self.logical_schema)
    }

    pub(crate) fn physical_schema(&self) -> SchemaRef {
        Arc::clone(&self.physical_schema)
    }

    pub(crate) fn schemas(&self) -> KernelScanSchemas {
        self.schemas.clone()
    }

    pub(crate) fn physical_predicate(&self) -> Option<DeltaKernelPredicate> {
        self.scan.physical_predicate().map(DeltaKernelPredicate)
    }

    fn log_engine(&self, context: &DeltaKernelEngineContext) -> Arc<dyn Engine + Send + Sync> {
        let inner = Arc::clone(context.engine());
        if self.normalize_partitions {
            Arc::new(partition_values::PartitionLog(inner))
        } else {
            inner
        }
    }

    pub(crate) fn collect_file_metadata(
        &self,
        engine_context: &DeltaKernelEngineContext,
        snapshot_version: u64,
        eager_scan_metadata: Option<&[RecordBatch]>,
    ) -> delta_kernel::KernelResult<KernelScanFileCollection> {
        let engine = self.log_engine(engine_context);
        match eager_scan_metadata {
            Some(batches) => {
                let data = batches
                    .iter()
                    .cloned()
                    .map(|batch| Box::new(ArrowEngineData::new(batch)) as Box<dyn EngineData>)
                    .collect::<Vec<_>>();
                collect_scan_files(
                    self.scan
                        .scan_metadata_from(engine.as_ref(), snapshot_version, data, None)
                        .map_err(kernel_source)?
                        .map(|v| v.map_err(kernel_source)),
                )
            }
            None => collect_scan_files(
                self.scan
                    .scan_metadata(engine.as_ref())
                    .map_err(kernel_source)?
                    .map(|v| v.map_err(kernel_source)),
            ),
        }
    }

    pub(crate) fn materialize_scan_metadata(
        &self,
        engine_context: &DeltaKernelEngineContext,
    ) -> delta_kernel::KernelResult<Arc<[RecordBatch]>> {
        let engine = self.log_engine(engine_context);
        materialize_scan_metadata(
            self.scan
                .scan_metadata(engine.as_ref())
                .map_err(kernel_source)?
                .map(|v| v.map_err(kernel_source)),
        )
    }

    pub(crate) fn materialize_scan_metadata_from(
        &self,
        engine_context: &DeltaKernelEngineContext,
        existing_version: u64,
        existing_metadata: &[RecordBatch],
    ) -> delta_kernel::KernelResult<Arc<[RecordBatch]>> {
        let engine = self.log_engine(engine_context);
        let existing_data = existing_metadata
            .iter()
            .cloned()
            .map(|batch| Box::new(ArrowEngineData::new(batch)) as Box<dyn EngineData>)
            .collect::<Vec<_>>();
        materialize_scan_metadata(
            self.scan
                .scan_metadata_from(engine.as_ref(), existing_version, existing_data, None)
                .map_err(kernel_source)?
                .map(|v| v.map_err(kernel_source)),
        )
    }
}

fn kernel_source(error: delta_kernel::Error) -> delta_kernel::KernelError {
    match error {
        delta_kernel::Error::Kernel(source) => source,
        other => delta_kernel::KernelError::generic_err(other),
    }
}

fn materialize_scan_metadata(
    metadata: impl Iterator<Item = delta_kernel::KernelResult<ScanMetadata>>,
) -> delta_kernel::KernelResult<Arc<[RecordBatch]>> {
    let mut batches = Vec::new();
    for metadata in metadata {
        let metadata = metadata?;
        let data = metadata.scan_files.apply_selection_vector()?;
        let mut batch: RecordBatch = ArrowEngineData::try_from_engine_data(data)?.into();
        // Cached replay rebuilds typed stats from JSON `stats`, so retaining
        // `stats_parsed` would only duplicate the same statistics in memory.
        if let Ok(index) = batch.schema().index_of("stats_parsed") {
            batch.remove_column(index);
        }
        if batch.num_rows() > 0 {
            batches.push(batch);
        }
    }
    Ok(batches.into())
}

/// Samples paths and sizes from reconciled metadata without parsing file statistics or DVs.
pub(crate) fn sample_data_files(
    batches: &[RecordBatch],
    min_size: u64,
    limit: usize,
) -> Vec<(String, u64)> {
    let mut files = Vec::new();
    for batch in batches {
        let paths = batch
            .column_by_name("path")
            .and_then(|column| column.as_any().downcast_ref::<StringArray>());
        let sizes = batch
            .column_by_name("size")
            .and_then(|column| column.as_any().downcast_ref::<Int64Array>());
        let (Some(paths), Some(sizes)) = (paths, sizes) else {
            continue;
        };
        for (path, size) in paths.iter().zip(sizes.iter()) {
            if files.len() == limit {
                return files;
            }
            if let (Some(path), Some(size)) = (path, size.and_then(|n| u64::try_from(n).ok()))
                && size >= min_size
                && !files.iter().any(|(existing, _)| existing == path)
            {
                files.push((path.to_owned(), size));
            }
        }
    }
    files
}

fn collect_scan_files(
    metadata: impl Iterator<Item = delta_kernel::KernelResult<ScanMetadata>>,
) -> delta_kernel::KernelResult<KernelScanFileCollection> {
    let mut files = Vec::new();
    let mut excluded_add_actions = Some(0_u64);
    let mut saw_batch = false;
    for metadata in metadata {
        let metadata = metadata?;
        saw_batch = true;
        excluded_add_actions = excluded_add_actions.and_then(|total| {
            excluded_add_action_count(&metadata).and_then(|count| total.checked_add(count))
        });
        let scan_files = metadata.visit_scan_files(Vec::new(), |files, file| files.push(file))?;
        let mut descriptors = if scan_files.iter().any(|file| file.dv_info.has_vector()) {
            let descriptors = deletion_vector::scan_deletion_vectors(&metadata)?;
            if descriptors.len() != scan_files.len() {
                return Err(delta_kernel::KernelError::internal_error(
                    "deletion-vector descriptors do not match visited scan files",
                ));
            }
            Some(descriptors.into_iter())
        } else {
            None
        };
        for file in scan_files {
            let descriptor = descriptors.as_mut().and_then(Iterator::next).flatten();
            if file.dv_info.has_vector() != descriptor.is_some() {
                return Err(delta_kernel::KernelError::internal_error(
                    "deletion-vector presence does not match the visited scan file",
                ));
            }
            files.push(KernelScanFileMetadata::from_scan_file(file, descriptor));
        }
    }
    Ok(KernelScanFileCollection {
        files,
        add_actions_excluded_during_planning: saw_batch.then_some(excluded_add_actions).flatten(),
    })
}

fn excluded_add_action_count(metadata: &ScanMetadata) -> Option<u64> {
    let data = metadata
        .scan_files
        .data()
        .any_ref()
        .downcast_ref::<ArrowEngineData>()?;
    let paths = data.record_batch().column_by_name("path")?;
    let selection = metadata.scan_files.selection_vector();
    let count = (0..paths.len())
        .filter(|&index| !paths.is_null(index) && !selection.get(index).copied().unwrap_or(true))
        .count();
    u64::try_from(count).ok()
}

#[allow(dead_code)]
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct DeltaKernelPredicate(PredicateRef);

#[allow(dead_code)]
impl DeltaKernelPredicate {
    pub(crate) fn as_ref(&self) -> &PredicateRef {
        &self.0
    }

    pub(crate) fn into_predicate(self) -> PredicateRef {
        self.0
    }

    #[cfg(test)]
    pub(crate) fn from_test_predicate(predicate: Predicate) -> Self {
        Self(Arc::new(predicate))
    }
}

#[allow(dead_code)]
impl KernelScanFileMetadata {
    pub(crate) fn from_scan_file(
        file: ScanFile,
        deletion_vector: Option<KernelDeletionVectorHandle>,
    ) -> Self {
        let ScanFile {
            path,
            size,
            modification_time,
            stats,
            dv_info: _,
            transform,
            partition_values,
        } = file;

        Self {
            path,
            size,
            modification_time_ms: Some(modification_time),
            estimated_rows: stats.map(|stats| stats.num_records),
            partition_values: partition_values.into_iter().collect(),
            deletion_vector,
            transform: KernelPhysicalToLogicalTransform(transform),
        }
    }
}

#[allow(dead_code)]
pub(crate) fn kernel_pruning_predicate(predicate: &DeltaPredicate) -> Option<DeltaKernelPredicate> {
    convert_predicate(predicate, &[])
        .map(|converted| DeltaKernelPredicate(Arc::new(converted.predicate)))
}

/// Converts the data-only portion usable before partition values are materialized.
/// The complete logical predicate must still be evaluated on the resulting rows.
pub(crate) fn kernel_row_predicate(
    predicate: &DeltaPredicate,
    partition_columns: &[String],
) -> Option<DeltaKernelPredicate> {
    convert_predicate(predicate, partition_columns)
        // Constants need no data columns; file pruning and the logical filter handle them.
        .filter(|converted| !converted.predicate.references().is_empty())
        .map(|converted| DeltaKernelPredicate(Arc::new(converted.predicate)))
}

struct ConvertedPredicate {
    predicate: Predicate,
    // Dropping an AND term makes this false; OR and NOT require complete children.
    exact: bool,
}

fn convert_predicate(
    predicate: &DeltaPredicate,
    excluded_columns: &[String],
) -> Option<ConvertedPredicate> {
    let exact = |predicate| {
        Some(ConvertedPredicate {
            predicate,
            exact: true,
        })
    };

    match predicate {
        DeltaPredicate::Compare { column, .. }
        | DeltaPredicate::IsNull { column }
        | DeltaPredicate::IsNotNull { column }
            if excluded_columns.contains(column) =>
        {
            None
        }
        DeltaPredicate::Constant(value) => exact(Predicate::literal(*value)),
        DeltaPredicate::Compare { column, op, value } => {
            let column = Expression::Column(ColumnName::new([column.as_str()]));
            let value = Expression::Literal(convert_scalar(value)?);
            exact(match op {
                DeltaComparison::Eq => Predicate::eq(column, value),
                DeltaComparison::NotEq => Predicate::ne(column, value),
                DeltaComparison::Lt => Predicate::lt(column, value),
                DeltaComparison::LtEq => Predicate::le(column, value),
                DeltaComparison::Gt => Predicate::gt(column, value),
                DeltaComparison::GtEq => Predicate::ge(column, value),
            })
        }
        DeltaPredicate::IsNull { column } => {
            exact(Predicate::is_null(Expression::Column(ColumnName::new([
                column.as_str(),
            ]))))
        }
        DeltaPredicate::IsNotNull { column } => exact(Predicate::is_not_null(Expression::Column(
            ColumnName::new([column.as_str()]),
        ))),
        DeltaPredicate::And(children) => convert_and(children, excluded_columns),
        DeltaPredicate::Or(children) => {
            let converted = children
                .iter()
                .map(|child| convert_predicate(child, excluded_columns))
                .collect::<Option<Vec<_>>>()?;
            converted
                .iter()
                .all(|predicate| predicate.exact)
                .then(|| ConvertedPredicate {
                    predicate: Predicate::or_from(
                        converted.into_iter().map(|predicate| predicate.predicate),
                    ),
                    exact: true,
                })
        }
        DeltaPredicate::Not(child) => {
            let child = convert_predicate(child, excluded_columns)?;
            child.exact.then(|| ConvertedPredicate {
                predicate: Predicate::not(child.predicate),
                exact: true,
            })
        }
    }
}

fn convert_and(
    children: &[DeltaPredicate],
    excluded_columns: &[String],
) -> Option<ConvertedPredicate> {
    if children.is_empty() {
        return Some(ConvertedPredicate {
            predicate: Predicate::literal(true),
            exact: true,
        });
    }

    let mut exact = true;
    let converted = children
        .iter()
        .filter_map(|child| match convert_predicate(child, excluded_columns) {
            Some(converted) => {
                exact &= converted.exact;
                Some(converted.predicate)
            }
            None => {
                exact = false;
                None
            }
        })
        .collect::<Vec<_>>();

    (!converted.is_empty()).then(|| ConvertedPredicate {
        predicate: Predicate::and_from(converted),
        exact,
    })
}

fn convert_scalar(scalar: &DeltaScalar) -> Option<Scalar> {
    match scalar {
        DeltaScalar::Boolean(value) => Some(Scalar::Boolean(*value)),
        DeltaScalar::Int8(value) => Some(Scalar::Byte(*value)),
        DeltaScalar::Int16(value) => Some(Scalar::Short(*value)),
        DeltaScalar::Int32(value) => Some(Scalar::Integer(*value)),
        DeltaScalar::Int64(value) => Some(Scalar::Long(*value)),
        // Arrow comparisons distinguish signed zero, while Kernel metadata scalars do not.
        DeltaScalar::Float32(value) if value.is_finite() && *value != 0.0 => {
            Some(Scalar::Float(*value))
        }
        DeltaScalar::Float64(value) if value.is_finite() && *value != 0.0 => {
            Some(Scalar::Double(*value))
        }
        DeltaScalar::Float32(_) | DeltaScalar::Float64(_) => None,
        DeltaScalar::Date32(value) => Some(Scalar::Date(*value)),
        DeltaScalar::Decimal128 {
            value,
            precision,
            scale,
        } => Scalar::decimal(*value, *precision, u8::try_from(*scale).ok()?).ok(),
        DeltaScalar::Utf8(value) | DeltaScalar::LargeUtf8(value) => {
            Some(Scalar::String(value.clone()))
        }
        DeltaScalar::Binary(value)
        | DeltaScalar::LargeBinary(value)
        | DeltaScalar::FixedSizeBinary { value, .. } => Some(Scalar::Binary(value.clone())),
        DeltaScalar::TimestampMicrosecond {
            value,
            timezone: Some(_),
        } => Some(Scalar::Timestamp(*value)),
        DeltaScalar::TimestampMicrosecond {
            value,
            timezone: None,
        } => Some(Scalar::TimestampNtz(*value)),
    }
}

impl DeltaKernelEngineContext {
    pub(crate) fn try_new(
        public_table_url: Url,
        storage_options: &DeltaStorageOptions,
        credential_provider: Option<&DeltaStorageCredentialProvider>,
    ) -> delta_kernel::KernelResult<Self> {
        let (object_store, partial_read_builder): (Arc<dyn ObjectStore>, _) =
            match credential_provider {
                Some(DeltaStorageCredentialProvider::Aws(provider)) => {
                    let (store, partial) =
                        s3::build(&public_table_url, storage_options, Some(provider))?;
                    (Arc::new(store), partial)
                }
                Some(DeltaStorageCredentialProvider::Azure(provider)) => {
                    let mut builder = MicrosoftAzureBuilder::new()
                        .with_url(public_table_url.as_str())
                        .with_credentials(Arc::clone(provider));
                    for (key, value) in storage_options {
                        if let Ok(key) = key.to_ascii_lowercase().parse() {
                            builder = builder.with_config(key, value);
                        }
                    }
                    (Arc::new(builder.build()?), None)
                }
                Some(DeltaStorageCredentialProvider::Gcp(provider)) => {
                    let mut builder =
                        GoogleCloudStorageBuilder::new().with_url(public_table_url.as_str());
                    for (key, value) in storage_options {
                        if let Ok(key) = key.to_ascii_lowercase().parse() {
                            builder = builder.with_config(key, value);
                        }
                    }
                    // A bearer token option installs a static provider. The caller's
                    // renewable provider must take precedence even when renewal fails.
                    let store = builder.with_credentials(Arc::clone(provider)).build()?;
                    (Arc::new(store), None)
                }
                None if matches!(public_table_url.scheme(), "s3" | "s3a") => {
                    let (store, partial) = s3::build(&public_table_url, storage_options, None)?;
                    (Arc::new(store), partial)
                }
                None => (
                    store_from_url_opts(
                        &public_table_url,
                        storage_options
                            .iter()
                            .map(|(key, value)| (key.as_str(), value.as_str())),
                    )?,
                    None,
                ),
            };
        let engine = Arc::new(DefaultEngineBuilder::new(Arc::clone(&object_store)).build());
        let file_resolution_url = file_resolution_url(public_table_url.clone(), storage_options)?;

        Ok(Self {
            public_table_url,
            file_resolution_url,
            object_store,
            partial_read_builder,
            engine: Some(engine),
        })
    }

    pub(crate) fn table_url(&self) -> &Url {
        &self.public_table_url
    }

    pub(crate) fn file_resolution_url(&self) -> &Url {
        &self.file_resolution_url
    }

    #[expect(clippy::expect_used, reason = "the engine is only taken during Drop")]
    pub(crate) fn engine(&self) -> &Arc<dyn Engine + Send + Sync> {
        self.engine
            .as_ref()
            .expect("engine is only taken during drop")
    }

    #[allow(dead_code)]
    pub(crate) fn object_store(&self) -> Arc<dyn ObjectStore> {
        Arc::clone(&self.object_store)
    }

    /// Whether this store's configuration supports the partial-read transport.
    pub(crate) fn supports_partial_reads(&self) -> bool {
        self.partial_read_builder.is_some()
    }

    /// Only SDK-owned S3 clients with supported network settings use partial reads.
    pub(crate) fn partial_read_store(&self) -> object_store::Result<Option<Arc<dyn ObjectStore>>> {
        let Some(builder) = self.partial_read_builder.as_ref() else {
            tracing::debug!(target: "delta_arrow_reader::diagnostics::network_warmup",
                "Partial-read transport unavailable; keeping ordinary reads");
            return Ok(None);
        };
        builder
            .clone()
            .build()
            .map(|store| Some(Arc::new(store) as Arc<dyn ObjectStore>))
    }

    pub(crate) fn evaluate_predicate(
        &self,
        input_schema: &KernelSchemaRef,
        predicate: &DeltaKernelPredicate,
        batch: RecordBatch,
    ) -> delta_kernel::KernelResult<BooleanArray> {
        let evaluator = self
            .engine()
            .evaluation_handler()
            .new_predicate_evaluator(Arc::clone(input_schema), Arc::clone(predicate.as_ref()))?;
        let selection = evaluator
            .evaluate(&ArrowEngineData::new(batch))?
            .try_into_record_batch()?;
        selection
            .columns()
            .first()
            .and_then(|column| column.as_any().downcast_ref::<BooleanArray>())
            .cloned()
            .ok_or_else(|| {
                delta_kernel::KernelError::generic(
                    "physical predicate evaluator did not return a BooleanArray",
                )
            })
    }

    pub(crate) fn load_snapshot(
        &self,
        version: Option<u64>,
        catalog_snapshot: Option<&DeltaCatalogSnapshot>,
    ) -> delta_kernel::KernelResult<KernelSnapshot> {
        // Kernel accepts u64 versions but replays the log with signed 64-bit
        // versions. Check before discovery so the error is independent of retention.
        if let Some(version) = version {
            KernelSnapshot::check_version(version)?;
        }
        // Kernel's URL path must be relative to the already configured store.
        let store_relative_table_url = with_object_store_path(
            self.file_resolution_url.clone(),
            &object_store_path(&self.file_resolution_url)?,
        )?;
        let mut builder = Snapshot::builder_for(store_relative_table_url.clone());
        if let Some(catalog) = catalog_snapshot {
            builder = builder
                .with_log_tail(catalog.kernel_log_tail(&store_relative_table_url)?)
                .with_max_catalog_version(catalog.max_version);
            if let Some(version) = version {
                builder = builder.at_version(version);
            }
            let snapshot = builder
                .build(self.engine().as_ref())
                .map_err(kernel_source)?;
            // The catalog can confirm history from before catalog management
            // was enabled. Its current version must still be a managed table.
            if snapshot.version() == catalog.max_version
                && !snapshot.table_configuration().is_catalog_managed()
            {
                return Err(delta_kernel::KernelError::unsupported(
                    "catalog snapshot supplied for an unmanaged table",
                ));
            }
            return KernelSnapshot::new(snapshot);
        }
        let snapshot = match version {
            None => builder
                .build(self.engine().as_ref())
                .map_err(kernel_source)?,
            Some(version) => {
                // Load the latest snapshot within a bounded listing. Kernel's
                // at_version searches backward across numeric gaps in the log.
                let engine = VersionedEngine::new(Arc::clone(self.engine()), version);
                let snapshot = builder.build(&engine).map_err(kernel_source)?;
                if snapshot.version() != version {
                    return Err(delta_kernel::KernelError::MissingVersion(version));
                }
                snapshot
            }
        };
        KernelSnapshot::new(snapshot)
    }

    pub(crate) fn refresh_snapshot(
        &self,
        existing_snapshot: &KernelSnapshot,
    ) -> delta_kernel::KernelResult<KernelSnapshot> {
        Snapshot::builder_from(Arc::clone(&existing_snapshot.0))
            .build(self.engine().as_ref())
            .map_err(kernel_source)
            .and_then(KernelSnapshot::new)
    }

    #[allow(dead_code)]
    pub(crate) fn load_deletion_vector_rows(
        &self,
        deletion_vector: &KernelDeletionVectorHandle,
    ) -> delta_kernel::KernelResult<roaring::RoaringTreemap> {
        let descriptor = deletion_vector.descriptor_for_store(&self.file_resolution_url)?;
        descriptor
            .read(self.engine().storage_handler(), &self.file_resolution_url)
            .map_err(kernel_source)
    }
}

#[derive(Clone)]
pub(crate) struct KernelSnapshot(SnapshotRef);

impl KernelSnapshot {
    fn check_version(version: u64) -> delta_kernel::KernelResult<()> {
        if version > i64::MAX as u64 {
            return Err(delta_kernel::KernelError::unsupported(
                "snapshot version exceeds the supported Kernel range",
            ));
        }
        Ok(())
    }

    fn new(snapshot: SnapshotRef) -> delta_kernel::KernelResult<Self> {
        // A checkpoint can bypass signed log replay on both discovery and refresh.
        Self::check_version(snapshot.version())?;
        Ok(Self(snapshot))
    }

    pub(crate) fn version(&self) -> u64 {
        self.0.version()
    }

    pub(crate) fn partition_columns(&self) -> &[String] {
        self.0.table_configuration().metadata().partition_columns()
    }

    pub(crate) fn build_scan(
        &self,
        projection: Option<&[String]>,
        predicate: Option<DeltaKernelPredicate>,
        include_stats: bool,
    ) -> delta_kernel::KernelResult<KernelScan> {
        let logical_schema = match projection {
            Some(names) => self.0.schema().project(names)?,
            None => self.0.schema(),
        };
        let mut builder = Arc::clone(&self.0)
            .scan_builder()
            .with_schema(logical_schema)
            .with_predicate(predicate.map(DeltaKernelPredicate::into_predicate));
        if include_stats {
            builder = builder.with_stats(StatsOptions::all());
        }
        let scan = builder.build().map_err(kernel_source)?;
        let schemas = KernelScanSchemas {
            logical: Arc::clone(scan.logical_schema()),
            physical: Arc::clone(scan.physical_schema()),
        };
        let logical_schema = Arc::new(schemas.logical.as_ref().try_into_arrow()?);
        let physical_schema = Arc::new(schemas.physical.as_ref().try_into_arrow()?);

        Ok(KernelScan {
            scan,
            normalize_partitions: self.partition_columns().iter().any(|name| {
                self.0.schema().field(name).is_some_and(|f| {
                    let ty = f.data_type();
                    ty == &delta_kernel::schema::DataType::STRING
                        || ty == &delta_kernel::schema::DataType::BINARY
                })
            }),
            schemas,
            logical_schema,
            physical_schema,
        })
    }
}

pub(crate) fn snapshot_protocol_metadata(snapshot: &KernelSnapshot) -> KernelProtocolMetadata {
    let protocol = snapshot.0.table_configuration().protocol();

    KernelProtocolMetadata {
        min_reader_version: protocol.min_reader_version(),
        min_writer_version: protocol.min_writer_version(),
        reader_features: feature_names(protocol.reader_features()),
        writer_features: feature_names(protocol.writer_features()),
    }
}

pub(crate) fn snapshot_arrow_schema(snapshot: &KernelSnapshot) -> Result<SchemaRef, ArrowError> {
    snapshot.0.schema().as_ref().try_into_arrow().map(Arc::new)
}

fn feature_names(features: Option<&[TableFeature]>) -> Vec<String> {
    features
        .unwrap_or_default()
        .iter()
        .map(feature_name)
        .collect()
}

fn feature_name(feature: &TableFeature) -> String {
    match feature {
        TableFeature::Unknown(name) => name.clone(),
        _ => feature.as_ref().to_owned(),
    }
}

#[cfg(test)]
pub(crate) fn is_kernel_error(error: &(dyn std::error::Error + 'static)) -> bool {
    error.downcast_ref::<delta_kernel::KernelError>().is_some()
}

#[cfg(test)]
mod tests {
    use arrow::{
        array::{BooleanArray, Float64Array, Int32Array, RecordBatch},
        compute::filter_record_batch,
    };
    use delta_kernel::{
        EvaluationHandler,
        engine::{
            arrow_conversion::TryFromArrow, arrow_data::ArrowEngineData,
            arrow_expression::ArrowEvaluationHandler,
        },
        schema::StructType,
    };

    use super::*;
    use crate::reader::predicate::evaluate_predicate;

    #[test]
    fn partial_read_transport_keeps_its_initialization_error()
    -> Result<(), Box<dyn std::error::Error>> {
        use object_store::{
            aws::AmazonS3Builder,
            client::{ClientOptions, HttpClient, HttpConnector},
        };
        #[derive(Debug)]
        struct FailingConnector;
        impl HttpConnector for FailingConnector {
            fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
                Err(object_store::Error::Generic {
                    store: "test",
                    source: std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "secret-transport-source",
                    )
                    .into(),
                })
            }
        }
        let url =
            Url::from_directory_path(std::env::temp_dir()).map_err(|_| "invalid temp path")?;
        let mut context =
            DeltaKernelEngineContext::try_new(url, &DeltaStorageOptions::new(), None)?;
        assert!(context.partial_read_store()?.is_none());
        context.partial_read_builder = Some(
            AmazonS3Builder::new()
                .with_bucket_name("test")
                .with_region("us-east-1")
                .with_skip_signature(true)
                .with_http_connector(FailingConnector),
        );
        let error = context
            .partial_read_store()
            .err()
            .ok_or("transport setup must retain its error")?;
        assert_eq!(crate::error::source_kind(&error), "permission_denied");
        Ok(())
    }

    #[test]
    fn network_samples_use_only_usable_unique_paths_within_the_limit()
    -> Result<(), Box<dyn std::error::Error>> {
        use arrow::array::ArrayRef;
        let batch = RecordBatch::try_from_iter([
            (
                "path",
                Arc::new(StringArray::from(vec![
                    None,
                    Some("negative"),
                    Some("small"),
                    Some("large"),
                    Some("large"),
                    Some("second"),
                ])) as ArrayRef,
            ),
            (
                "size",
                Arc::new(Int64Array::from(vec![
                    Some(100),
                    Some(-1),
                    Some(1),
                    Some(100),
                    Some(100),
                    Some(100),
                ])) as ArrayRef,
            ),
        ])?;
        let batches = [batch.slice(0, 4), batch.slice(4, 2)];
        assert_eq!(
            sample_data_files(&batches, 10, 2),
            vec![("large".into(), 100), ("second".into(), 100)]
        );
        assert_eq!(
            sample_data_files(&batches, 10, 1),
            vec![("large".into(), 100)]
        );
        assert!(sample_data_files(&batches, 10, 0).is_empty());
        assert!(sample_data_files(&batches, 101, 2).is_empty());
        Ok(())
    }

    fn column(name: &str) -> Expression {
        Expression::Column(ColumnName::new([name]))
    }

    fn compare(column: &str, op: DeltaComparison, value: DeltaScalar) -> DeltaPredicate {
        DeltaPredicate::Compare {
            column: column.to_owned(),
            op,
            value,
        }
    }

    fn converted(predicate: &DeltaPredicate) -> Option<Predicate> {
        kernel_pruning_predicate(predicate)
            .map(|predicate| predicate.into_predicate().as_ref().clone())
    }

    fn apply_kernel_pruning(
        batch: &RecordBatch,
        predicate: &DeltaKernelPredicate,
    ) -> Result<RecordBatch, Box<dyn std::error::Error>> {
        let schema = StructType::try_from_arrow(batch.schema())?;
        let evaluator = ArrowEvaluationHandler
            .new_predicate_evaluator(schema.into(), Arc::clone(predicate.as_ref()))?;
        let selection = ArrowEngineData::try_from_engine_data(
            evaluator.evaluate(&ArrowEngineData::new(batch.clone()))?,
        )?;
        let selection = selection
            .record_batch()
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("Kernel predicate evaluator must return Boolean");

        Ok(filter_record_batch(batch, selection)?)
    }

    #[test]
    fn selection_vectors_keep_implicit_trailing_rows() -> Result<(), Box<dyn std::error::Error>> {
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int32Array::from(vec![1, 2, 3])) as Arc<dyn arrow::array::Array>,
        )])?;

        let data: Box<dyn EngineData> = Box::new(ArrowEngineData::new(batch));
        let selected = delta_kernel::FilteredEngineData::try_new(data, vec![false])?
            .apply_selection_vector()?;
        let selected: RecordBatch = ArrowEngineData::try_from_engine_data(selected)?.into();
        let ids = selected
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("expected Int32 ids")?;

        assert_eq!(ids.values(), &[2, 3]);
        Ok(())
    }

    #[test]
    fn converts_exact_predicate_shapes() {
        let id = column("id");
        let seven = Expression::Literal(Scalar::Integer(7));
        let comparisons = [
            (
                DeltaComparison::Eq,
                Predicate::eq(id.clone(), seven.clone()),
            ),
            (
                DeltaComparison::NotEq,
                Predicate::ne(id.clone(), seven.clone()),
            ),
            (
                DeltaComparison::Lt,
                Predicate::lt(id.clone(), seven.clone()),
            ),
            (
                DeltaComparison::LtEq,
                Predicate::le(id.clone(), seven.clone()),
            ),
            (
                DeltaComparison::Gt,
                Predicate::gt(id.clone(), seven.clone()),
            ),
            (
                DeltaComparison::GtEq,
                Predicate::ge(id.clone(), seven.clone()),
            ),
        ];

        for (op, expected) in comparisons {
            assert_eq!(
                converted(&compare("id", op, DeltaScalar::Int32(7))),
                Some(expected)
            );
        }

        assert_eq!(
            converted(&DeltaPredicate::IsNull {
                column: "id".to_owned(),
            }),
            Some(Predicate::is_null(id.clone()))
        );
        assert_eq!(
            converted(&DeltaPredicate::IsNotNull {
                column: "id".to_owned(),
            }),
            Some(Predicate::is_not_null(id.clone()))
        );
        assert_eq!(
            converted(&DeltaPredicate::Not(Box::new(DeltaPredicate::Constant(
                true
            )))),
            Some(Predicate::not(Predicate::literal(true)))
        );
        assert_eq!(
            converted(&DeltaPredicate::Or(vec![
                DeltaPredicate::Constant(false),
                DeltaPredicate::IsNull {
                    column: "id".to_owned(),
                },
            ])),
            Some(Predicate::or(
                Predicate::literal(false),
                Predicate::is_null(id)
            ))
        );
        assert_eq!(
            converted(&DeltaPredicate::And(vec![])),
            Some(Predicate::literal(true))
        );
        assert_eq!(
            converted(&DeltaPredicate::Or(vec![])),
            Some(Predicate::literal(false))
        );
    }

    #[test]
    fn converts_only_kernel_safe_scalars() {
        let scalars = [
            (DeltaScalar::Boolean(true), Scalar::Boolean(true)),
            (DeltaScalar::Int8(1), Scalar::Byte(1)),
            (DeltaScalar::Int16(2), Scalar::Short(2)),
            (DeltaScalar::Int32(3), Scalar::Integer(3)),
            (DeltaScalar::Int64(4), Scalar::Long(4)),
            (DeltaScalar::Float32(1.5), Scalar::Float(1.5)),
            (DeltaScalar::Float64(-2.5), Scalar::Double(-2.5)),
            (DeltaScalar::Date32(20_454), Scalar::Date(20_454)),
            (
                DeltaScalar::Decimal128 {
                    value: 12_345,
                    precision: 10,
                    scale: 2,
                },
                Scalar::decimal(12_345, 10, 2).expect("valid decimal"),
            ),
            (
                DeltaScalar::Utf8("value".to_owned()),
                Scalar::String("value".to_owned()),
            ),
            (
                DeltaScalar::LargeUtf8(String::new()),
                Scalar::String(String::new()),
            ),
            (DeltaScalar::Binary(vec![1, 2]), Scalar::Binary(vec![1, 2])),
            (DeltaScalar::LargeBinary(vec![]), Scalar::Binary(vec![])),
            (
                DeltaScalar::FixedSizeBinary {
                    size: 2,
                    value: vec![3, 4],
                },
                Scalar::Binary(vec![3, 4]),
            ),
            (
                DeltaScalar::TimestampMicrosecond {
                    value: 123,
                    timezone: Some("UTC".to_owned()),
                },
                Scalar::Timestamp(123),
            ),
            (
                DeltaScalar::TimestampMicrosecond {
                    value: 456,
                    timezone: None,
                },
                Scalar::TimestampNtz(456),
            ),
        ];

        for (logical, kernel) in scalars {
            assert_eq!(convert_scalar(&logical), Some(kernel));
        }

        assert_eq!(convert_scalar(&DeltaScalar::Float32(0.0)), None);
        assert_eq!(convert_scalar(&DeltaScalar::Float64(-0.0)), None);
        assert_eq!(convert_scalar(&DeltaScalar::Float64(f64::NAN)), None);
        assert_eq!(
            convert_scalar(&DeltaScalar::Decimal128 {
                value: 1,
                precision: 3,
                scale: -1,
            }),
            None
        );
    }

    #[test]
    fn partial_conversion_is_limited_to_safe_and_conjuncts() {
        let safe = compare("id", DeltaComparison::Gt, DeltaScalar::Int32(1));
        let unsupported = compare("score", DeltaComparison::NotEq, DeltaScalar::Float64(0.0));
        let expected = Predicate::gt(column("id"), Expression::Literal(Scalar::Integer(1)));

        assert_eq!(
            converted(&DeltaPredicate::And(vec![
                safe.clone(),
                unsupported.clone()
            ])),
            Some(expected)
        );
        assert_eq!(
            converted(&DeltaPredicate::Or(vec![safe.clone(), unsupported.clone()])),
            None
        );
        assert_eq!(
            converted(&DeltaPredicate::Not(Box::new(DeltaPredicate::And(vec![
                safe,
                unsupported.clone()
            ])))),
            None
        );
        assert_eq!(converted(&unsupported), None);
    }

    #[test]
    fn kernel_pruning_never_replaces_the_logical_residual() -> Result<(), Box<dyn std::error::Error>>
    {
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from(vec![0, 2, 3, 4])) as _),
            (
                "score",
                Arc::new(Float64Array::from(vec![
                    Some(1.0),
                    Some(-0.0),
                    Some(0.0),
                    None,
                ])) as _,
            ),
        ])?;
        let safe = compare("id", DeltaComparison::Gt, DeltaScalar::Int32(1));
        let unsupported = compare("score", DeltaComparison::NotEq, DeltaScalar::Float64(0.0));
        let predicates = [
            safe.clone(),
            DeltaPredicate::And(vec![safe, unsupported.clone()]),
            unsupported,
        ];

        for predicate in predicates {
            let without_pruning = evaluate_predicate(&batch, &predicate)?;
            let candidates = match kernel_pruning_predicate(&predicate) {
                Some(kernel) => apply_kernel_pruning(&batch, &kernel)?,
                None => batch.clone(),
            };
            let with_pruning = evaluate_predicate(&candidates, &predicate)?;

            assert_eq!(with_pruning, without_pruning);
        }

        Ok(())
    }

    #[test]
    fn row_filtering_excludes_partition_columns_and_keeps_safe_conjuncts() {
        let safe = compare("id", DeltaComparison::Gt, DeltaScalar::Int32(1));
        let unsupported = compare("score", DeltaComparison::NotEq, DeltaScalar::Float64(0.0));
        let partition = compare("part", DeltaComparison::Eq, DeltaScalar::Int32(1));
        let excluded = ["part".to_owned()];
        let expected = kernel_pruning_predicate(&safe);
        assert_eq!(kernel_row_predicate(&safe, &excluded), expected);
        assert!(kernel_row_predicate(&partition, &excluded).is_none());
        let mixed = DeltaPredicate::And(vec![safe.clone(), partition, unsupported]);
        assert_eq!(kernel_row_predicate(&mixed, &excluded), expected);
        for predicate in [
            DeltaPredicate::Or(vec![mixed.clone(), safe]),
            DeltaPredicate::Not(Box::new(mixed)),
            DeltaPredicate::IsNull {
                column: "part".into(),
            },
            DeltaPredicate::IsNotNull {
                column: "part".into(),
            },
        ] {
            assert!(kernel_row_predicate(&predicate, &excluded).is_none());
        }
    }

    #[test]
    fn data_row_predicates_never_remove_logical_matches() -> Result<(), Box<dyn std::error::Error>>
    {
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from_iter_values(0..9)) as _),
            (
                "part",
                Arc::new(Int32Array::from(vec![
                    None,
                    None,
                    None,
                    Some(1),
                    Some(1),
                    Some(1),
                    Some(2),
                    Some(2),
                    Some(2),
                ])) as _,
            ),
            (
                "score",
                Arc::new(Float64Array::from(vec![
                    None,
                    Some(-0.0),
                    Some(0.0),
                    None,
                    Some(-0.0),
                    Some(0.0),
                    None,
                    Some(-0.0),
                    Some(0.0),
                ])) as _,
            ),
        ])?;
        let excluded = ["part".to_owned()];
        let atoms = [
            DeltaPredicate::Constant(false),
            DeltaPredicate::Constant(true),
            compare("part", DeltaComparison::Eq, DeltaScalar::Int32(1)),
            DeltaPredicate::IsNull {
                column: "part".into(),
            },
            compare("id", DeltaComparison::Gt, DeltaScalar::Int32(4)),
            compare("score", DeltaComparison::NotEq, DeltaScalar::Float64(0.0)),
        ];
        let mut predicates = atoms.to_vec();
        for left in &atoms {
            for right in &atoms {
                let and = DeltaPredicate::And(vec![left.clone(), right.clone()]);
                let or = DeltaPredicate::Or(vec![left.clone(), right.clone()]);
                predicates.extend([
                    and.clone(),
                    or.clone(),
                    DeltaPredicate::Not(Box::new(and.clone())),
                    DeltaPredicate::Not(Box::new(or.clone())),
                    DeltaPredicate::Or(vec![and, atoms[4].clone()]),
                    DeltaPredicate::And(vec![or, atoms[4].clone()]),
                ]);
            }
        }
        for predicate in predicates {
            let expected = evaluate_predicate(&batch, &predicate)?;
            let candidates = match kernel_row_predicate(&predicate, &excluded) {
                Some(row_predicate) => {
                    assert!(
                        !row_predicate
                            .as_ref()
                            .references()
                            .contains(&ColumnName::new(["part"]))
                    );
                    apply_kernel_pruning(&batch, &row_predicate)?
                }
                None => batch.clone(),
            };
            assert_eq!(
                evaluate_predicate(&candidates, &predicate)?,
                expected,
                "{predicate:?}"
            );
        }
        Ok(())
    }
}
