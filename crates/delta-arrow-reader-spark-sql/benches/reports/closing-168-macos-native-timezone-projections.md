# Native projection controls in the closing timezone comparison

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Apple Silicon, native macOS.** The three native configurations below use `SELECT id,ts FROM bench` as both the query and its subtracted projection. The function manifest gives each case a Spark expression and a native projection control. The two builds produced the same single-partition DataSourceExec plan, with 123 batches and one million rows. [Physical plans](closing-168-macos-physical-plans.json.gz), [paired samples](closing-168-macos-recovery-02-statements.jsonl.gz).

| Case, native projection | Paired change (ns/input row) | Floor (ns/input row) |
| --- | ---: | ---: |
| CONVERT_TIMEZONE, Los Angeles | +0.000293 | 0.0002715 |
| CONVERT_TIMEZONE, fixed offset | +0.000376 | 0.0003545 |
| FROM_UTC_TIMESTAMP, Los Angeles | +0.000250 | 0.000187 |

The normalized instructions match in task context creation, the in-memory source's execution and opening routines, record-batch projection, stream polling and split metrics. The source, memory stream and batch splitting stream have identical rebased method tables in both builds. Their size and alignment pairs are (32, 8), (96, 8) and (88, 8). The source's indirect open call uses slot 176. Both linked memory open wrappers at that slot have matching method records and (112, 8) state. [Whole routine comparisons and state records](closing-168-macos-projection-native-details.json.gz).

Three routines had different operands outside the measured successful path. For each of the two compiled copies of the drain future, the 121 instructions on paths from entry or clock start to the elapsed clock match. All seven differences in each copy occur on error, unwind or post-clock paths. In execute_stream the known partition count of one goes directly to plan execution. Its 49 reachable instructions up to return match. The two other operands are in the assertion for coalescing several partitions. The 25 instructions reaching a successful return from BatchSplitStream construction match. Its remaining difference is in an unwind call. [Instruction indices, hashes and open-method tables](closing-168-macos-projection-success-path.json.gz).

All three controls are build-layout shifts under rule 6. Their original timing flags stay in the raw decision table. This judgment covers only these three native SQL projections.
