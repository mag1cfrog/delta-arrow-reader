# Group B string attribution for #1388

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Apple Silicon, native macOS.** This session covers the two SF1 CONCAT rows, the SF1 UPPER row and both ANSI modes of the one-million-row SUBSTR and SUBSTRING statements. UPPER in ANSI-on mode and the native statement of each shape are controls. The JSON protocol pins the ordinary source, inputs and benchmark drivers. A second local release adds batch clocks without changing the expressions.

## Admission

Compare every row, executed type and failure for the two scalar cases against the final full-input reference of the first round, in native and both Spark configurations. For each SF1 query and configuration, verify the old Arrow export's digest against its committed reference and compare the fresh ordinary and instrumented exports with it. Require matching rows, SQL and Arrow types, partitions and source reads. Exclude every shape with a disagreement and record it on #168. These checks use the SF1 input whose contents were verified in #1560.

## Schedule and conditions

Use native Apple Silicon release builds, mains power, an open lid and High Power mode. Prevent sleep. Verify user-interactive QoS on the main thread and all Tokio workers to prefer performance cores. macOS chooses the cores. The Linux CPU affinity, address-space and peak-RSS controls are omitted. Check host conditions before each process and record power and lid transitions plus both endpoints. A power transition invalidates the session. Preserve partial samples separately and restart at block one when conditions hold. No build or other benchmark may overlap the timing.

Run nine blocks in one session. Reverse case, configuration and arm order on even blocks. Each of the twelve case/configuration pairs has two ordinary staging arms and two instrumented staging arms per block. Use the frozen nine retained samples per process, with one warmup, at most 432 processes, 300 seconds per process and four hours for timing. Record all samples. A timed-out process terminates the session with its completed records retained.

## Decision

Use the median of per-block differences of process medians. For any two A/A arm series, the floor is the maximum of their absolute median difference and half the range of each series. A difference is resolved above the floor, including its sign. Equality and smaller absolute differences are within the floor. Use the larger of the relevant pairs' floors for contrasts between modes. Publish each ordinary Spark-minus-native difference and the instrumentation's effect on whole-query time. An unfilled comparison has no timing decision.

For CONCAT, measure the Spark null mask, view capacity check, result restoration and delegated native builder. For UPPER, contrast the wrapper and native uppercase kernel. For SUBSTR and SUBSTRING, measure the Sail adapter, the Spark batch kernel and its ASCII check, the native substring kernel and physical casts. The collector records calls and rows. Attribute only executed phases. Report nested clocks as inclusive, subtract child time only within its measured parent, and keep worker time on parallel SF1 queries separate from elapsed completion time. Leave the unaccounted time visible. Treat a residual within its own paired floor as unresolved. A phase common to both paths is a shared cost unless its paired excess resolves.

This is an attribution session. A product candidate requires a separately committed protocol covering both ANSI modes, native controls and every affected statement, followed by the merge rule of #1560. [Order and scope](https://github.com/mag1cfrog/delta-arrow-reader/issues/1695)
