# Before and After on Linux x86

AMD Ryzen 7 8845HS, GMKtec NucBox K8 Plus on mains power. Before is
`e2e4afda` and After is `ced1c29d`. Both releases used rustc 1.98.1
on Linux 7.2.14-100.fc43.x86_64. The runs used CPUs 2 through 5 with the
powersave governor and a 12 GiB address-space limit per child.
[Protocol and pass rule](../x86_confirmation/before_after/protocol.json)

## Coverage

The coverage tables record eligibility under the fixed Linux x86 protocol.
They include all 1,722 case, configuration and metric combinations from the
original closing inventory. With native controls, the separate six-case
time-zone sweep and two derived interval costs, the Linux tables have
1,917 function/configuration rows and 639 statement metrics.
[Function coverage](../x86_confirmation/before_after/function-coverage.csv.gz),
[statement coverage](../x86_confirmation/before_after/statement-coverage.csv.gz),
[original closing inventory](closing-168-macos-before-after.csv)

Each function session retains compressed raw samples. The status files give
the acquisition order and the digest of the decompressed records.
Performance decisions require nine matched blocks from one session.

## Function eligibility

The full-output check admitted 500 of 639 entries to paired timing. It
covered all 633 entries in the function inventory and six additional
time-zone cases. For 361 admitted entries, native SQL and both Spark ANSI
modes returned the same row-value digest, row count and executed types on
each build. The other 139 entries have only an input projection on the
native path. Each function sample measures query execution time minus
projection execution time, divided by the input row count. For those 139
native controls, both executions run the same projection.
[Compressed preflight records](../x86_confirmation/before_after/function-preflight.jsonl.gz)

| Linux x86 preflight outcome | Entries |
| --- | ---: |
| Admitted | 500 |
| Excluded in the input manifest | 98 |
| Spark frontend and native reference differed on values or executed types at After | 35 |
| Preflight failed at After | 5 |
| Unseeded SHUFFLE changed output order on repetition | 1 |

Of the 98 entries excluded by the inventory, 69 are registry placeholders
and 16 have no data-column form. Six random functions and two schema-inference
functions require a constant where the sweep would supply a column.
Three entries lack a deterministic
reference on the in-memory table, and two deliberately raise an error for
the fixture input. Every entry had the same exclusion reason on both builds.

Two entries had different observations across releases. For unseeded
`SHUFFLE`, repeating the same build also changed the order. For
`MAP_ENTRIES`, Before exited 101 without a terminal result record. After
returned a million rows on all three paths with the same row-value digest.
Native named the entry fields `key` and `value`, as Spark 4.2.0 does.
The Spark frontend kept the default Arrow input field names `keys` and
`values` in both ANSI modes. PR #1566 fixed the native panic. Its Spark
test registers a map with singular input field names.
[Linux finding and SQL](https://github.com/mag1cfrog/delta-arrow-reader/issues/1687#issuecomment-7326947954),
[PR #1566](https://github.com/mag1cfrog/delta-arrow-reader/pull/1566)

All 35 Spark/native mismatches at After had matching row counts.
For 31 entries, the row-value digest differed in both ANSI modes and the
executed types matched. For `cardinality` and `size`, only the ANSI-off
value digest differed. For `arrays_zip` and `map_entries`, the row-value
digests matched and the executed types differed in both modes.

For 33 of the 35 Spark/native differences, the current Spark frontend
output types in both ANSI modes matched the executed types previously
checked against the independent Spark 4.2.0 reference slice. This check
covers types only. The slice provides no successful Spark result for
`array_contains_all`. The separate four-row Spark capture supplies the
type reference for `MAP_ENTRIES`.
[Spark reference slices](functions-1406-comparisons.jsonl.gz),
[MAP_ENTRIES capture](../../tests/fixtures/map-entries-native/spark-reference.json)

The window forms of `grouping` and `theta_intersection_agg` failed
preflight. The independent Spark slice also returned errors for those
statements in both ANSI modes.

### Window bitmap allocation failures

`bitmap_and_agg`, `bitmap_construct_agg` and `bitmap_or_agg` exited 134
at Before and After. Six untimed runs isolated the role of the address-space
limit on After. At 12 GiB all three aborted after writing the ANSI-off plan,
with the allocator message `memory allocation of 16406 bytes failed`.
With the limit removed each query consumed and returned 1,000,000 rows
of `(Int64, Binary)` in each ANSI mode. Peak resident memory on those runs
was 21.7 to 22.0 GiB. The cgroup OOM counters stayed unchanged in all six runs.

These are full-result proof processes. The verifier encodes and retains every
row for sorting. The failure message identifies the failed allocation, but
there is no stack trace to attribute that allocation to the verifier or the
SQL engine. The three cases remain outside the 12 GiB timing schedule.
[Six Linux x86 diagnostic records](../x86_confirmation/before_after/bitmap-window-diagnostics.jsonl.gz)

## Statement eligibility

All 274 selections and their controls passed the untimed preflight on the
two fixed x86 builds. The frozen schedule expands to 394 distinct
statement/configuration pairs. All 394 have Before and After outcome
records and passed the checks for their suite. The schedule includes
216 NULLIF pairs and all 25 statements in the planning median.
[Statement preflight records](../x86_confirmation/before_after/statement-preflight.json.gz)

## Interrupted function timing sessions

A concurrent Cargo build triggered the session guard during block 5.
The archive retains 1,640 process records and 230,967 samples, including
the interrupted process. All four complete blocks and the partial fifth
block are excluded from performance decisions. The repeat starts at block 1.
[Session receipt](../x86_confirmation/before_after/function-timing-01/status.json)

The repeat used the same executable and input receipts. It stopped during
block 1 after recording 319 successful processes and one interrupted
process. Its 46,035 retained samples are archived separately. Neither
session supplies a Before/After performance decision.
[Second session receipt](../x86_confirmation/before_after/function-timing-02/status.json),
[second raw sample stream](../x86_confirmation/before_after/function-timing-02/samples.jsonl.gz)

The third session ended during block 6 before the runner wrote the gzip
trailer or comparison table. The cause was not captured. The archive
contains all 2,219 complete process records and 312,840 samples that
reached the stream. Five blocks are complete. Block 6 contains 299 of
384 scheduled process records. The fourth session starts at block 1
with the same builds, inputs and schedule.
[Third session receipt](../x86_confirmation/before_after/function-raw-03/status.json),
[third raw sample archive](../x86_confirmation/before_after/function-raw-03/)

## Completed function timing

Session 04 completed all nine blocks. Each has 384 successful process
records and 54,000 retained samples. Reading the nine gzip members in
the order listed in the receipt reproduces the original decompressed
stream byte for byte. Independent calculation of all 1,500 timed cells
from integer nanosecond samples gave the same floor comparisons.

| Linux x86 function configuration | Timed | Below floor | Within floor | Above floor | Untimed |
| --- | ---: | ---: | ---: | ---: | ---: |
| Native | 500 | 23 | 465 | 12 | 139 |
| Spark ANSI off | 500 | 57 | 413 | 30 | 139 |
| Spark ANSI on | 500 | 63 | 410 | 27 | 139 |

The 69 above-floor differences require the executing-code comparison
from the protocol before attribution. Window `APPROX_COUNT_DISTINCT`
completed in all three configurations. It retained nine samples in
each Before, After, A and B arm in every block, 972 samples in total.

[Function timing table](../x86_confirmation/before_after/function-timing-04/function-cells.csv.gz),
[completed receipt](../x86_confirmation/before_after/function-timing-04/receipt.json),
[raw members](../x86_confirmation/before_after/function-raw-04/)

## Interrupted statement timing

The first statement session ended with guard exit 73 during block 9.
The exit record does not identify which host condition changed. The
gzip stream closed normally and retains 14,022 successful process
records and 125,550 samples. Eight blocks are complete and block 9
contains 1,414 of its 1,576 processes. No statement comparison uses
these samples. The statement repeat starts at block 1. The completed
function session has its own receipt and remains valid.
[Statement interruption receipt](../x86_confirmation/before_after/statement-raw-01/status.json),
[raw samples](../x86_confirmation/before_after/statement-raw-01/samples.jsonl.gz)

The second statement session used the same protocol, builds and inputs.
The guard detected a concurrent Cargo process during block 1. The
archive retains 1,558 of the 1,576 process records for that block,
with 13,950 samples. No statement comparison uses either interrupted
session's samples.
[Second statement interruption receipt](../x86_confirmation/before_after/statement-raw-02/status.json),
[raw samples](../x86_confirmation/before_after/statement-raw-02/samples.jsonl.gz)

## Completed statement timing

Session 03 completed all nine blocks. Each has 1,576 successful process
records, with 127,008 retained samples in total. The order audit
verified all 394 configurations and their Before, After and two A/A
arms in every block. The table was rebuilt from the compressed sample
stream. It includes the 25-statement planning median.

| Linux x86 statement metrics | Count |
| --- | ---: |
| Below the negative floor | 45 |
| Within the floor | 588 |
| Above the floor | 6 |

The six above-floor statement metrics and the 69 above-floor function
cells await the executing-code comparison in the protocol.
[Statement timing table](../x86_confirmation/before_after/statement-timing-03/statement-cells.csv.gz),
[completed receipt](../x86_confirmation/before_after/statement-timing-03/receipt.json),
[raw samples](../x86_confirmation/before_after/statement-timing-03/samples.jsonl.gz)

## Reading the first session

The first JSON line identifies the host and the binaries. Each subsequent
line records one process, including its block, arm, SQL configuration,
function IDs, retained samples, exit status and peak RSS. Arms `a` and
`b` both run After. Each gzip file holds one full or partial block from the same session.
[Linux x86 raw samples](../x86_confirmation/before_after/function-timing-01/)

Run this from the repository root to read the blocks in acquisition order.

```sh
gzip -cd crates/delta-arrow-reader-spark-sql/benches/x86_confirmation/before_after/function-timing-01/block-*.jsonl.gz
```
