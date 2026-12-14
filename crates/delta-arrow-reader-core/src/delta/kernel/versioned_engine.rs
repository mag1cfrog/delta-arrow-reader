//! Bound snapshot discovery by existing log entries, not numeric version gaps.

use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use delta_kernel::{
    Engine, EvaluationHandler, FileMeta, FileSlice, JsonHandler, KernelError, KernelResult,
    ParquetHandler, StorageHandler,
    path::{LogPathFileType, ParsedLogPath},
};
use url::Url;

/// A temporary view of the engine used only to load an explicit snapshot version.
#[derive(Clone)]
pub(super) struct VersionedEngine {
    engine: Arc<dyn Engine + Send + Sync>,
    version: u64,
}

impl VersionedEngine {
    pub(super) fn new(engine: Arc<dyn Engine + Send + Sync>, version: u64) -> Self {
        Self { engine, version }
    }
}

impl Engine for VersionedEngine {
    fn evaluation_handler(&self) -> Arc<dyn EvaluationHandler> {
        self.engine.evaluation_handler()
    }

    fn storage_handler(&self) -> Arc<dyn StorageHandler> {
        Arc::new(self.clone())
    }

    fn json_handler(&self) -> Arc<dyn JsonHandler> {
        self.engine.json_handler()
    }

    fn parquet_handler(&self) -> Arc<dyn ParquetHandler> {
        self.engine.parquet_handler()
    }
}

// A sorted listing can interleave multipart checkpoints with different part counts
// at one version. Only contiguous parts starting at 1 establish retained history.
#[derive(Default)]
struct CheckpointParts {
    version: u64,
    last_part_by_total: BTreeMap<u32, u32>,
}

impl CheckpointParts {
    fn completes_checkpoint(&mut self, path: &ParsedLogPath) -> bool {
        if path.location.size == 0 {
            return false;
        }
        let LogPathFileType::MultiPartCheckpoint {
            part_num,
            num_parts,
        } = path.file_type
        else {
            return path.is_checkpoint();
        };
        if self.version != path.version {
            self.version = path.version;
            self.last_part_by_total.clear();
        }
        let last = self.last_part_by_total.entry(num_parts).or_default();
        if part_num == *last + 1 {
            *last = part_num;
        }
        *last == num_parts
    }
}

impl StorageHandler for VersionedEngine {
    fn list_from(
        &self,
        path: &Url,
        end: Option<&Url>,
    ) -> KernelResult<Box<dyn delta_kernel::KernelResultIterator<FileMeta>>> {
        let log_file_depth = path.path_segments().map(|segments| segments.count());
        let version = self.version;
        let files = self.engine.storage_handler().list_from(path, end)?;
        let mut saw_history = false;
        let mut parts = CheckpointParts::default();
        let files = files
            // In a sorted listing, entries after '9' cannot be versioned log files.
            // Stop before filtering so auxiliary directories are never paged through.
            .take_while(move |file| {
                file.as_ref().map_or(true, |file| {
                    file.location
                        .path_segments()
                        .and_then(|mut segments| segments.nth(log_file_depth? - 1))
                        .and_then(|name| name.as_bytes().first())
                        .is_none_or(|byte| *byte <= b'9')
                })
            })
            // The listing is recursive; only direct log entries belong to this snapshot.
            // Comparing depth also avoids differing percent encoding in listed URLs.
            .filter(move |file| {
                file.as_ref().map_or(true, |file| {
                    file.location.path_segments().map(|segments| segments.count()) == log_file_depth
                })
            })
            .filter_map(move |file| {
                let path = match file {
                    Ok(file) => ParsedLogPath::new(file)?,
                    Err(error) => return Some(Err(error)),
                };
                // Without a commit or checkpoint in range, Kernel would report an
                // empty table. Look past checksums and incomplete checkpoints.
                if !saw_history {
                    saw_history = path.is_commit() || parts.completes_checkpoint(&path);
                    if path.version > version {
                        return saw_history.then_some(Err(KernelError::MissingVersion(version)));
                    }
                }
                Some(Ok(path))
            })
            .take_while(move |path| path.as_ref().map_or(true, |path| path.version <= version))
            .filter(move |path| {
                path.as_ref().map_or(true, |path| {
                    !matches!(path.file_type, LogPathFileType::CompactedCommit { hi } if hi > version)
                })
            })
            .map(|path| path.map(|path| path.location));
        Ok(Box::new(files))
    }

    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> KernelResult<Box<dyn delta_kernel::KernelResultIterator<Bytes>>> {
        if matches!(files.as_slice(), [(path, None)] if path.path().ends_with("/_last_checkpoint"))
        {
            // ponytail: one forward listing of retained log entries for time travel.
            // Ignore the latest-only hint; Kernel discovers complete checkpoints and
            // reads their schemas from the footers. Remove when Kernel bounds at_version.
            return Ok(Box::new(std::iter::once(Err(
                delta_kernel::KernelError::file_not_found("_last_checkpoint"),
            ))));
        }
        self.engine.storage_handler().read_files(files)
    }

    fn copy_atomic(&self, src: &Url, dest: &Url) -> KernelResult<()> {
        self.engine.storage_handler().copy_atomic(src, dest)
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> KernelResult<()> {
        self.engine.storage_handler().put(path, data, overwrite)
    }

    fn delete(&self, _path: &Url) -> KernelResult<()> {
        Err(KernelError::unsupported("read-only storage"))
    }
    fn head(&self, path: &Url) -> KernelResult<FileMeta> {
        self.engine.storage_handler().head(path)
    }
}
