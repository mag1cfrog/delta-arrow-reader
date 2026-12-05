# Compare repeated date on SF1

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

## Apple Silicon, native macOS

Compare release `08da30e0d7b46961803a7d3847afa8a94687d575` with `47cb1f1425fdbcd838e6a13632eb37410c743bde` on the same frozen SF1 snapshot. The two targets are the Spark ANSI modes of date_fallback. Run its native reference and the padded cast_date and mixed cast_strings statements in all three modes. Their complete output contains 6,001,215 rows per configuration. Compare decoded rows, Arrow types, executed SQL schema, source files and bytes against the committed receipts before timing. The mixed control must also reproduce the original IPC digest before admission. Exclude a statement with a different result and record the discrepancy.

Use mains, High Power mode, an open lid and sleep prevention. Run one binary at a time. The main thread and workers verify user-interactive QoS. macOS selects cores. Omit Linux affinity, address-space and RSS controls. Record starting and ending power and monitor transitions. If power changes, preserve the samples separately and restart at block one.

The [schedule](1389-repeated-date.json) fixes nine blocks, nine retained queries after the original warmup, and four arms per cell. The A/A arms use the before release. Reverse cells and arms in even blocks. Time to completion includes planning and drain. Each process has five minutes. The whole session has four and a half hours.

For each cell take the median across blocks of the after-minus-before differences of process medians. The floor is the largest of the absolute difference between the two A/A arm medians and half the range of each arm. Strictly below minus that floor is faster, strictly above it is slower, and equality belongs within the floor. Merge only if at least one target is faster and neither target nor any control is slower. For a slower control outside the intended change, compare the normalized instructions and state layouts on its executed path. Identical code and layout count as a build-layout shift. Report the paired Spark-minus-native gap before and after against the native A/A floor.
