# Execution cost of the generator field corrections

Apple Silicon, native macOS. MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3.

Compare each merged correction with its first parent on staging. The three cause manifests bind the exact source commits, release driver, projections, configurations and time limits. Use separate sessions for the required generator fields, the nested INLINE fields and the VARIANT table fields.

## Statements and correctness

The frozen functions manifest supplies the ordinary EXPLODE, POSEXPLODE, INLINE, STACK, JSON_TUPLE and VARIANT_EXPLODE statements and their existing controls. The supplemental statements cover the reported map calls, nullable records with a required nested field, and valid plain and outer VARIANT table calls with constant or row-dependent input. The source inventory lists the statement IDs for each comparison.

Export the seven required columns from the function driver's million-row Arrow input. Rebuild the visible lists in the records column before writing Parquet. Check every list against its original value, including NULL. Keep the Arrow field flags when registering the table with Spark. Capture the executed schema in Spark 4.2.0 and hash all output rows in both ANSI modes with the original Rust row encoder. Use the matching release proof binary to check complete row counts, sorted row hashes and SQL types in each build. Verify each input projection and native control separately. The family fixtures document the field flags that this correction intentionally changes.

Exclude a statement that Spark rejects or whose successful rows or SQL types disagree. Record unsuccessful build executions and incomplete input guards. If a native equivalent disagrees, exclude that native comparison. Identical projection controls count once per session. The separate valid VARIANT table statements exercise the supported invocation even when Spark rejects a SELECT-list spelling.

The row-dependent VARIANT_EXPLODE_OUTER query yields 1,937,500 rows in Spark and 1,875,000 on its pre-correction staging build in both ANSI modes. Removing the 62,500 NULL extension rows from Spark gives the same complete row hash as staging. See the [comparison](variant-outer-gap.json) and [issue record](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7511072483).

## Schedule and decision

Build both releases natively with the frozen functions driver. In each of nine interleaved blocks, run the predecessor, the corrected release and two independent A/A arms of the corrected release. Reverse cell and arm order on even blocks. Each process takes nine samples on one million input rows. Use the median projection-subtracted execution time in ns per input row. A process has 300 seconds. A session has 12 hours.

For each cell take the median of its nine within-block differences, corrected minus predecessor. The floor is the maximum of the absolute difference between the two A/A arm medians and half the range of each A/A arm. Differences below minus the floor are faster. Differences above the floor are slower. Both endpoints count as within the floor. Preserve every sample from incomplete blocks and identify any cell without a complete pair. Inspect the normalized machine instructions and state layouts of unintended slower controls. Equal instructions and layouts qualify as a build-layout shift. Record any remaining ordinary slowdown on its function's performance issue.

Start with the Mac on AC power in High Power mode with the lid open, sleep prevented and no other benchmark or build running. The release driver requests and checks user-interactive QoS on its main and worker threads. macOS chooses the cores. Record the initial and final power states, monitor every two seconds and check the power history. Archive a session with any transition separately and restart at block one under the committed schedule.
