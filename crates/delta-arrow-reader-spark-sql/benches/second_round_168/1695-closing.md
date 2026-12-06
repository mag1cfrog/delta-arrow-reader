# Second-round closing comparison for #1695

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Compare the product of 67936c03 with staging 8c9e33f1. The latter
includes product through 5edfc7e1. The 342-row inventory comprises 255
group A rows, 75 group B rows and 12 group C rows. Keep the twelve
Spark-only rows labeled as cost above projection.

## Inputs and correctness

Build the two release sets on this Mac with Rust 1.96.0 and the frozen
closing recipe. Verify binary, adapter, schedule and fixture hashes.
Build each stock CLI from its unmodified source only for the untimed
adapter check. Both releases check the SF1 snapshot and twelve adapters.
Use separate function binaries for complete row exports. Compare both
releases across the 633 original cases and the extra statement-manifest
cases. Check full outputs, failures, types and projections against the
committed closing proof as well. Keep the native registry and source
counts. The statement preflight checks SF1, NULLIF, planning and the
additional function cases. A difference in values or executed types
excludes the case. Preserve known corrections and their references.
Record new discrepancies under rule 14.

## Apple Silicon, native macOS

Use three separate paired sessions from the earlier closing run. In
each of nine blocks, visit baseline, staging, staging A and staging B.
Reverse builds and cells in even blocks. Use the original sweep with
three retained samples, then the frozen nine-sample repeat. Include all
44 main-manifest functions from the 342 rows in that repeat, alongside
the original repeat selection. The statement session covers the
remaining inventory, including 12 time zone rows, and the rest of the
closing statement harnesses with their frozen sample counts. Retain the
stock warmups, metrics, bounds, projection subtraction, sharding and
rotations. The original sweep keeps its 120-second per-case bound. The
standalone million-row window result from step 6 stays in its own report.

Check mains, high power, open lid and absence of competing builds or
benchmarks before timing. Verify user-interactive QoS, keep the machine
awake and record power at both ends of each session, with monitoring
throughout. macOS chooses the core. Linux pinning, memory limits and
RSS metrics are omitted. Preserve interrupted samples separately, then
commit a recovery plan before restarting the affected session at block
one. Each function session is bounded to 96 hours and the statement
session to 36 hours. The function and statement preflights are bounded
to 36 and 12 hours respectively.

## Decision and closing table

For each cell compare the median of the nine within-block differences
of process medians against the maximum of the absolute difference of
the staging A/A medians and the two A/A half-ranges. Strictly below
minus the floor is faster, strictly above the floor is slower, and the
endpoints are within the floor. Compare the final Spark arm with its
paired final native arm using the native A/A floor. Group C uses its
plain projection as reference. Keep value/type exclusions and incomplete
cells visible with their reasons. No result from another machine enters
a decision.

Four group B rows, window MAX_BY and MIN_BY in both ANSI modes, have
historical FIRST_VALUE and LAST_VALUE controls. Those controls agree on
the frozen input but differ on tied or NULL ordering inputs. Label them
as workload controls. Keep the native-equivalence field open. For these
four rows and the twelve group C rows also report the current Spark
increment above its own projection. The increment already subtracts the
projection. For its floor use the larger of the A/A floor of those
increments and the A/A floor of the corresponding projection. Keep a
separate count for rows with an equivalent native statement.

For the merged-change count, map the actual inventory row to its
candidate trial. Identify direct targets and separately mark controls
that demonstrably executed a shared change. An owner match alone
supplies no evidence about the row. Derive the two logical planning
medians within each block and arm from their 25 constituent statements.

Preserve sweep, repeat and statement results and their compressed raw
samples. Join the 342 rows by suite, case, configuration and metric.
Report baseline, staging, paired change, floor, decision and state
against native or projection. For every above-floor slowdown inspect
the routines actually executed and their state layouts. Identical
normalized instructions and layouts can explain an untargeted control
as a build-layout shift. Trace changed executed code to its introducing
change. A fix or a revert requires a separate committed protocol,
local gates and a paired remeasurement. Record the final product
commits, exact x86 cells and all held branch tips in the x86 handoff.
