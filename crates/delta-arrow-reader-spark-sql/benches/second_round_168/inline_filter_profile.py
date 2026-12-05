"""Measure the filtering call executed by the streaming native INLINE reference."""

from inline_encode_profile import build, overlay as generator_overlay


def overlay(workspace, targets):
    paths = generator_overlay(workspace, targets)
    path = workspace / "vendor/dependencies/datafusion-physical-plan/src/filter.rs"
    start = "let status = self.predicate.as_ref()"
    source = paths[path]
    pos = source.index(start, source.index("impl Stream for FilterExecStream"))
    # End the outer clock before polling the next batch.
    source = source[:pos] + "let _filter = probe::scope(Phase::NativeFilter, batch.num_rows());\n                    " + source[pos:]
    statement = "let batch = filter_record_batch(&batch, filter_array)?;"
    paths[path] = build.replace(source, statement,
        "let batch = probe::time(Phase::NativeFilterRows, batch.num_rows(), || filter_record_batch(&batch, filter_array))?;")
    return paths
