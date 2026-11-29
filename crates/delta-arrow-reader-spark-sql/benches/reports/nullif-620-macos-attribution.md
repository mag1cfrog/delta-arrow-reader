# NULLIF execution phases on macOS (#620)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Native arm64 Rust 1.96.0 release. Staging product `b707a1c3`.

## Apple Silicon, native macOS

The [baseline table](macos-baseline-1560.csv) has 144 dedicated ANSI
comparisons across 72 input shapes. Of the 110 positive paired gaps
across 57 shapes, 86 across 46 shapes exceed their A/A floor. The
[baseline list on #620](https://github.com/mag1cfrog/delta-arrow-reader/issues/620#issuecomment-7251755256)
gives both modes for each of the 57 shapes. The independent BIGINT
function sweep case is also slower in both modes.

The instrumented release passed the same exact 72 native and formula
comparisons recorded in #1560. The BIGINT case passed the function
sweep's typed native comparison. Each table below comes from the
instrumented release. The uninstrumented baseline and the phase clocks
were recorded in separate sessions.

| Physical path | Spark dispatch minus native | Filter input | Scatter | Normalize operands |
| --- | ---: | ---: | ---: | ---: |
| BIGINT with widened right INT | +4.457 / +4.441 | 2.724 / 2.707 | 1.735 / 1.726 | 0 / 0 |
| DOUBLE columns, sparse NULL, 8192 | +0.444 / +0.433 | 0 / 0 | 0 / 0 | 0.426 / 0.413 |
| DOUBLE computed right, sparse NULL, 8192 | +0.374 / +0.345 | 0 / 0 | 0 / 0 | 0.399 / 0.389 |
| DOUBLE column versus zero, sparse NULL, 8192 | +0.274 / +0.274 | 0 / 0 | 0 / 0 | 0.219 / 0.219 |
| DOUBLE column versus one, sparse NULL, 1024 | +0.164 / +0.167 | 0 / 0 | 0 / 0 | 0 / 0 |
| DOUBLE one versus column, sparse NULL, 1024 | +0.180 / +0.153 | 0 / 0 | 0 / 0 | 0 / 0 |

Values are ns per input row. ANSI off precedes ANSI on. Phase
medians are separate estimates from nested clocks. Their A/A floors
are in the [phase results](nullif-620-macos-phases.json).

For `NULLIF(i, CAST(p AS BIGINT))`, the Spark plan wraps the widened
INT column in a result metadata expression. The physical NULL-first
evaluator filters the input batch, evaluates the right argument on
selected rows and scatters the results. Filtering and scatter account
for about 4.46/4.43 ns per input row of the 4.46/4.44 ns dispatch gap.
The NULLIF kernel itself takes 0.309/0.306 ns against 0.336 ns in native.
An INT-to-BIGINT widening on a direct column gives a route to avoid
selection while preserving Spark's typed comparison and the behavior
of unknown or fallible operands.

For the three two-array DOUBLE shapes, the medians of normalization
across baseline-slow cells were 0.426, 0.404 and 0.399 ns per input row
for columns, computed left and computed right, respectively. The
corresponding kernel gaps were 0.434, 0.444 and 0.426 ns. The
computed-right path already avoids filtering and scatter. For the
column versus zero cases the normalization median is 0.219 ns out of
a 0.267 ns kernel gap. For an ordinary nonzero scalar, the source
delegates to the native kernel after Spark comparison setup, and the
small-batch column versus one example has a kernel gap of 0.132/0.142
ns. A DOUBLE candidate can reduce comparison preparation while
retaining Arrow equality, output validity and the existing path for
signed zero and NaN inputs that require normalization.

The phases account for these portions of dispatch. The dedicated SQL
plans have a second Spark projection for the result name. The session
does not isolate projection time or explain the entire gap in the
unmodified #1560 timings. The rejected fused equality kernel from the
earlier round remains archived.

The [protocol](nullif-620-macos-attribution-protocol.md) was committed
before timing. The [compressed samples](nullif-620-macos-phase-samples.jsonl.gz)
retain 3,942 processes and 35,478 measured observations.
The [preflight receipt](nullif-620-macos-phase-preflight.json) binds
the original typed results, release binaries and protocol.
