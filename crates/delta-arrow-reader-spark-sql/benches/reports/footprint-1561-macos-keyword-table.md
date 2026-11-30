# Spark SQL keyword table version trial (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release, staging product `2f8e6fd4`, candidate `9948ab93`.

## Apple Silicon, native macOS

The candidate stays on its branch. Two Spark filter-planning cells crossed
their slowdown floors. Startup and all 40 SF1 and scalar cells fell within
their floors. The four completed sessions retained 50,868 observations
from 6,084 processes. The two interrupted sessions are archived separately.

The linked CLI shrank from 161,352,688 to 161,286,640 stripped bytes,
a saving of 66,048. The ordinary binaries returned the same version
and typed BIGINT result. Both passed the linked Spark planning check.
The Spark and linked dependency graphs lost the separate phf and
phf_shared 0.13.1 versions. [Size receipt](footprint-1561-macos-keyword-table-size.json).

Both SQL lexers agreed on 2,195 keyword spellings and reservation
checks. They also produced identical tokens, spans and errors in
9,048 comparisons, covering 1,131 distinct statements from 30
committed manifests under eight lexer option sets.
[Complete lexer comparison](footprint-1561-macos-keyword-table-differential.json).

The two releases passed all 120 planning result and type checks and
agreed on 678 trace records. All 31 SF1 cells matched across builds.
FROM_CSV, FROM_JSON, GET_JSON_OBJECT and FLOOR matched on one million
rows in all nine scheduled function cells.
[Planning checks](footprint-1561-macos-keyword-table-plan-preflight.json),
[SF1 checks](footprint-1561-macos-keyword-table-execution-preflight.json),
[function checks](footprint-1561-macos-keyword-table-functions-preflight.json),
[timing protocol](footprint-1561-macos-keyword-table-hot-protocol.md).

Formatting, strict Clippy and the full Spark workspace passed on this Mac.
The run covered 252 test binaries, with 3,352 passing tests and three ignored.

## Startup on Apple Silicon, native macOS

The two linked executables ran in alternating order in each of nine blocks.
The floor is the larger of the two builds' A/A floors.

| Command | Staging ms | Candidate ms | Paired change ms | Floor ms | Result |
| --- | ---: | ---: | ---: | ---: | --- |
| dar --version | 209.459 | 209.085 | -0.492 | 3.188 | within floor |
| Trivial BIGINT query | 214.377 | 214.775 | +0.558 | 4.217 | within floor |

All 324 fresh processes exited successfully.
[Startup results](footprint-1561-macos-keyword-table-startup-decisions.json), [preflight](footprint-1561-macos-keyword-table-startup-preflight.json),
[raw samples](footprint-1561-macos-keyword-table-startup-samples.jsonl.gz).

## SQL planning on Apple Silicon, native macOS

The session retained 38,880 observations in 4,320 processes. Across 120 cells, 1 improved beyond the A/A floor, 4 slowed beyond it and 115 fell within it.
The cell table gives staging, candidate, paired change and floor in total planning ns.

[Cell table](footprint-1561-macos-keyword-table-plan-cells.csv), [all decisions](footprint-1561-macos-keyword-table-plan-comparisons.json),
[raw samples](footprint-1561-macos-keyword-table-plan-samples.jsonl.gz).

Two Spark filter statements failed the precommitted gate. With ANSI off,
filter planning rose from 262.250 to 451.458 us (paired +193.667 us,
floor 125.855 us). With ANSI on, the null filter rose from 276.541 to
412.043 us (paired +133.959 us, floor 126.062 us). Both statements use
the changed SQL keyword map. The candidate stays on its held branch.

Native DISTINCT crossed the floor in both configurations: +75.374 us
against 53.249 configured and +61.208 us against 49.980 plain. Native
plain planning of eight CTEs improved by 386.416 us against a floor
of 226.750 us.

## Interrupted SF1 session on Apple Silicon, native macOS

The fixture disappeared from the temporary snapshot directory during
the run. The first 68 successful processes produced 612 observations.
Another 124 processes failed. The execution driver reported snapshot
load failures. All six Parquet paths and the Delta transaction log
were missing from that directory on inspection. The completed SQL
preflight had checked these same paths against the committed fixture.
None of the 31 cells completed nine blocks. The raw observations are
retained separately from the scheduled full replay.

[Interrupted observations](footprint-1561-macos-keyword-table-execution-interrupted-samples.jsonl.gz),
[cell status](footprint-1561-macos-keyword-table-execution-interrupted-cells.csv),
[process failures](footprint-1561-macos-keyword-table-execution-interrupted-comparisons.json),
[replay protocol](footprint-1561-macos-keyword-table-sf1-replay-protocol.md).

## Interrupted scalar session on Apple Silicon, native macOS

The scalar session stopped in block 5 after 146 successful processes
and 1,314 observations. A Cargo dependency query ran at the time the
host check stopped the session. Four blocks were complete and the fifth
contained two invocations. No cell has the nine blocks needed for a
decision. Retain these observations separately from the full replay.

[Interrupted scalar observations](footprint-1561-macos-keyword-table-functions-interrupted-samples.jsonl.gz),
[scalar replay protocol](footprint-1561-macos-keyword-table-scalar-replay-protocol.md).

## Scalar execution on Apple Silicon, native macOS

The session retained 2,916 observations in 324 processes. Across 9 cells, 0 improved beyond the A/A floor, 0 slowed beyond it and 9 fell within it.
The cell table gives staging, candidate, paired change and floor in ns per input row above projection.

[Cell table](footprint-1561-macos-keyword-table-functions-cells.csv), [all decisions](footprint-1561-macos-keyword-table-functions-comparisons.json),
[raw samples](footprint-1561-macos-keyword-table-functions-samples.jsonl.gz).

[Full scalar replay preflight](footprint-1561-macos-keyword-table-functions-replay-preflight.json).

## SF1 fixture recovery on Apple Silicon, native macOS

The frozen generator reproduced both Delta logs byte for byte. All six
surviving Parquet files match the original #1560 checksums. The restored
snapshot has 6,001,215 rows and 81 columns. The regenerated macOS
generator binary and its lockfile also match the original hashes. The
generation manifest has a different hash, recorded in the new receipt.
The replay reads the six original files and the verified log from
persistent storage.

[Regenerated fixture receipt](footprint-1561-macos-keyword-table-execution-regenerated-fixture.json),
[original fixture receipt](macos-baseline-1560-fixture.json).

## SF1 execution on Apple Silicon, native macOS

The session retained 8,748 observations in 1,116 processes. Across 31 cells, 0 improved beyond the A/A floor, 0 slowed beyond it and 31 fell within it.
The cell table gives staging, candidate, paired change and floor in query completion ns.

[Cell table](footprint-1561-macos-keyword-table-execution-cells.csv), [all decisions](footprint-1561-macos-keyword-table-execution-comparisons.json),
[raw samples](footprint-1561-macos-keyword-table-execution-samples.jsonl.gz).

The replay used the original six Parquet files. The regenerated base and derived
Delta logs matched the original SHA-256 values. All eight hashes matched again
after the ninth block. The frozen #1560 fixture receipt supplied the expected
hashes. The restoration receipt records the new generator and manifest hashes.

[Restoration receipt](footprint-1561-macos-keyword-table-execution-restoration.json),
[replay preflight](footprint-1561-macos-keyword-table-execution-replay-preflight.json).

## Native DISTINCT planning on Apple Silicon, native macOS

Both releases planned an aggregate over a data source. The configured
and plain native cells slowed by 75.374 and 61.208 us against floors of
53.249 and 49.980 us. The two executables have the same checked state
sizes and alignments: 176/8 bytes for AggregateExec and 32/8 bytes for
DataSourceExec. The six aggregate and seven data-source method tables
on each side could not be matched through every checked slot.

The 18 directly paired routine bodies had 11,094 instructions on each
side, with equal instruction counts and entry stack adjustments in
every pair. Calls and references to linked data kept all 18 pairs from
matching completely after normalization. Both emitted aggregate
constructor variants had the same opcode sequences in their unique
length pairings (1,415 and 1,439 instructions). The pairs retained
72 and 76 unequal operands.

Following direct calls from the driver, SQL statement lowering and
physical planning compared 299 routine pairs. Of those, 48 matched
after normalization and 12 differed in instruction count. The emitted
SQLparser Query cleanup had 3,305 versus 3,070 instructions and
SetExpr cleanup had 2,059 versus 1,899. These routines are reachable
from the planner. The comparison does not establish which emitted
cleanup variants the two timed DISTINCT statements executed. Both
native control differences remain open. The two Spark filter cells
independently decide the merge.

[Direct routine and state comparison](footprint-1561-macos-keyword-table-plan-layout.json.gz),
[constructor variants](footprint-1561-macos-keyword-table-plan-aggregate-variants.json.gz),
[called routines](footprint-1561-macos-keyword-table-plan-callees.json.gz),
[DISTINCT selectors for the previous comparison tool](../macos_footprint/keyword-table-distinct.patch).
