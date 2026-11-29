# Checked arithmetic first-NULL selection on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [first probe](arithmetic-1412-macos-attribution.md) measured
the kernels. This session measures the first-NULL selection
that surrounds them. The release with clocks matches the
paired replay's decoded rows, executed types and physical plans
for all six integer statements and both ANSI modes.

## Apple Silicon, native macOS

Times are ns per input row above projection, with A/A floors in
parentheses. The selection clock includes filtering, right argument
evaluation, the checked UDF and scatter. The other columns are
subphases. Native and ANSI-off wrapping operators execute none
of these selection stages.

| Statement | ANSI | Selection (inclusive) | Input filter | Selected right | Checked kernel | Scatter |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| TRY_MULTIPLY | Off | 3.845 (0.158) | 2.667 (0.107) | 0.186 (0.016) | 0.419 (0.016) | 0.532 (0.022) |
| TRY_MULTIPLY | On | 3.850 (0.389) | 2.665 (0.266) | 0.186 (0.033) | 0.419 (0.041) | 0.534 (0.050) |
| Multiply | On | 3.848 (0.247) | 2.666 (0.206) | 0.187 (0.007) | 0.420 (0.005) | 0.531 (0.014) |
| Add | On | 3.755 (0.084) | 2.664 (0.053) | 0.185 (0.018) | 0.340 (0.009) | 0.526 (0.016) |
| TRY_SUBTRACT | Off | 3.758 (0.150) | 2.661 (0.103) | 0.186 (0.014) | 0.340 (0.008) | 0.528 (0.024) |
| TRY_SUBTRACT | On | 3.764 (0.071) | 2.665 (0.042) | 0.185 (0.008) | 0.340 (0.006) | 0.529 (0.016) |
| TRY_ADD | Off | 3.769 (0.050) | 2.665 (0.014) | 0.185 (0.015) | 0.341 (0.003) | 0.530 (0.020) |
| TRY_ADD | On | 3.763 (0.016) | 2.665 (0.011) | 0.186 (0.003) | 0.341 (0.002) | 0.529 (0.007) |
| Subtract | On | 3.763 (0.140) | 2.664 (0.091) | 0.186 (0.022) | 0.340 (0.011) | 0.529 (0.019) |

Every checked or TRY query makes 123 selection calls. The input
filter and scatter process 1,000,000 rows. The right argument and
kernel receive 937,500 rows. These counts hold for every retained
sample. No row-wise TRY overflow fallback runs on the timed data.

Spark's paired gaps in this session range from 3.197 to 3.238 ns.
The filter and scatter cost about 3.19 to 3.20 ns together. The
filter accounts for about 82% to 83% of the gap and scatter for
about 16% to 17%. These phases are measured inside the execution
with clocks, so they support attribution of the work.

The selection protects evaluation of a potentially fallible right
operand when the left is NULL. A bounded candidate can avoid
compaction when the planner proves a stored column and its casts
cannot fail. It keeps the original selection for other operands.
The checked Arrow call is a separate, smaller cost. The maintainer's
batch-overflow experiment can replace it on admitted arrays and
retain the original error and TRY handling when any row overflows.

The [protocol](../macos_rounds/1412-arithmetic-null-selection.md)
was committed at `8e84518885d992d1ba66121ac23cbbe1db942a3b` before measurement.
All 324 processes and 2,916 retained query/projection pairs
completed. The product and test inputs are those checked for
#1625. The probe is a scratch overlay.

- [Preflight and release receipt](arithmetic-1412-macos-null-selection-preflight.json)
- [Exact phase medians and A/A floors](arithmetic-1412-macos-null-selection-phases.json)
- [Compressed raw samples and phase snapshots](arithmetic-1412-macos-null-selection-samples.jsonl.gz)
