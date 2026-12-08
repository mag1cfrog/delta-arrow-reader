# Ordinary execution cost of the #1804 corrections

Apple Silicon, native macOS. MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3.

Compare each corrected release with its first-parent staging release in a
separate session. Merge and verify the corrections and replay the 1,432
ordinary statements before starting the clock. Each session has a committed
JSON file naming the two source commits, the statement IDs, configurations,
input hashes and time bounds. The reports distinguish a correctness change
from a measured change in execution cost.

## Statements and eligibility

The [inventory](source-cases.json) maps every statement to the frozen
manifest that supplied it and to the correction whose code it visits.
The [measurement manifest](statements.json) preserves each Spark query,
native query and input projection. It includes calls inside other functions.
For example, the PARSE_JSON comparison includes the existing VARIANT readers,
and the unary plus comparison includes the binary addition controls. When
the same Spark statement has two native controls, time both controls and
reuse the Spark observation if its query and projection are identical.

Build both release executables on this Mac with the frozen function driver
and verified QoS overlay. Use the row-export build of each source to record
the executed types, total rows, consumed input rows and hash of all sorted
result rows. Export the twelve required columns from the driver's own
million-row generator. Run each Spark statement on those rows in Spark
4.2.0 in both ANSI modes, in UTC, and encode the results with the same row
encoder used by the staging proof. Compare SQL types, including signed
integer widths and array element types.

The corrected Spark results must match the Spark capture in both modes.
The earlier release must also match, except for an earlier executed type
explicitly corrected in #1804. For that exception the old release must
return the documented old type and the same full row hash as Spark.
Record every such exception with both types. Exclude an unrelated value
or type difference, a failed statement or an unverified result, with its
reason. Check the native result separately when a native SQL reference
exists. A different native result cannot serve as an equivalent Spark
reference. Report the valid Spark pair against its input projection, and
identify any excluded native reference. Statements without native SQL use
the frozen projection. Keep native control judgments separate from a
before/after change in the Spark path.

## Schedule and decision

Both release binaries run in turn. In each of nine blocks, visit each
eligible cell with the predecessor, corrected release and two independent
A/A arms of the corrected release. Reverse cell order and arm order on
even blocks. Each process retains nine samples on the million input rows.
The per-process value is the median projection-subtracted execution time
in ns per input row. No planning time enters the clock.

For each cell, take the median of its nine within-block differences
(corrected minus predecessor). Its floor is the maximum of the absolute
difference of the two A/A arm medians and half the range of each A/A arm.
Below minus the floor is faster. Above the floor is slower. Both endpoints
and the interval between them are within the floor. Record the measured
floor for each decision. A difference inside its floor is not resolvable
on Apple Silicon. For an unintended slower control, compare the
normalized instructions and state layouts of its executed routines in the
two timed executables. Equal code and layout give a build-layout shift.
A changed routine leaves the slower judgment in force. An unresolved
ordinary slowdown remains open on the owning issue.

Allow at most 300 seconds for a process and the time bound recorded for the
session. A missing block has no paired verdict. Retain all raw records and
explain the missing cell. No observation from another machine or another
session enters the calculation.

## Machine conditions

Use AC power, High Power mode and an open lid. Prevent sleep. The driver
sets and verifies user-interactive QoS on its main thread and workers.
macOS schedules those threads without hard core binding. Omit Linux
CPU pinning, the address-space limit and the Linux peak RSS reading.
Check for another build or benchmark before starting. Record the power,
lid and mode at both ends, monitor during the session and check power
history for intervening transitions. A transition invalidates that entire
session. Preserve its samples separately and restart at block one after
conditions recover. Commit the compressed samples from every run with its
report. Label timing tables "Apple Silicon, native macOS".

## Reproduction

Run `inventory.py` to regenerate the two manifest files.
`export_fixture.py TARGET WORK` uses the pinned function driver to write the
projected Arrow input, its Parquet copy for Spark and the Rust row encoder.
The [fixture receipt](fixture.json) identifies the source and both data files.
Run `capture_reference.py WORK` with Spark 4.2.0 and then
`hash_reference.py WORK WORK/row_encoder OUTPUT` with PyArrow. The
[committed Spark observations](spark-4.2.0.json.gz) give row counts, SQL
types and full row hashes for the 96 successful queries. Six observations
record Spark analysis errors. They include the two generator calls used as
scalar expressions and the unregistered VARIANT_TO_JSON spelling.

For each source, `prove.py` checks the proof binary's receipt and exports
all rows from the ordinary SQL and its input projection. `prepare_pair.py`
checks the outputs and writes the source binding and eligibility decisions.
Commit the binding before running `run_pair.py`. The frozen measure command
checks the build and protocol hashes again before its first block.
