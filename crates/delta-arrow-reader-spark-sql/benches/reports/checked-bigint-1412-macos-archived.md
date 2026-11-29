# Archived checked BIGINT arithmetic replay on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Hold the bounded candidate. The replay of `166cf246` has the
same product hunks. The provenance note was appended to the
current UPSTREAM.md. The candidate scans both BIGINT operands
for signed INT bounds before the wrapping operation. All three
checked ANSI-on cells slow down beyond their floors.

## Apple Silicon, native macOS

Times are ns per input row above projection. Paired changes are
medians of the block-level differences. Each A/A floor is the
maximum of the arm median difference and the two arm half-ranges.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| MULTIPLY (*) | Native | 0.629 | 0.623 | -0.006 | 0.018 | within floor |
| MULTIPLY (*) | ANSI off | 0.562 | 0.560 | -0.005 | 0.073 | within floor |
| MULTIPLY (*) | ANSI on | 3.845 | 4.814 | +0.961 | 0.071 | slower |
| ADD (+) | Native | 0.562 | 0.564 | +0.001 | 0.022 | within floor |
| ADD (+) | ANSI off | 0.492 | 0.499 | -0.012 | 0.140 | within floor |
| ADD (+) | ANSI on | 3.754 | 4.705 | +0.956 | 0.032 | slower |
| SUBTRACT (-) | Native | 0.565 | 0.559 | -0.003 | 0.020 | within floor |
| SUBTRACT (-) | ANSI off | 0.494 | 0.497 | -0.011 | 0.023 | within floor |
| SUBTRACT (-) | ANSI on | 3.754 | 4.694 | +0.942 | 0.032 | slower |
| TRY_MULTIPLY | Native | 0.626 | 0.622 | -0.005 | 0.011 | within floor |
| TRY_MULTIPLY | ANSI off | 3.833 | 3.834 | +0.006 | 0.048 | within floor |
| TRY_MULTIPLY | ANSI on | 3.847 | 3.842 | +0.004 | 0.066 | within floor |
| TRY_ADD | Native | 0.566 | 0.564 | -0.006 | 0.078 | within floor |
| TRY_ADD | ANSI off | 3.752 | 3.759 | +0.011 | 0.189 | within floor |
| TRY_ADD | ANSI on | 3.757 | 3.761 | +0.004 | 0.048 | within floor |
| TRY_SUBTRACT | Native | 0.565 | 0.565 | -0.002 | 0.018 | within floor |
| TRY_SUBTRACT | ANSI off | 3.769 | 3.749 | -0.001 | 0.131 | within floor |
| TRY_SUBTRACT | ANSI on | 3.770 | 3.763 | +0.014 | 0.050 | within floor |

The ANSI-on changes are +0.961 ns for multiply, +0.956 ns for
add and +0.942 ns for subtract. All 15 controls are within their
floors and are not resolvable on Apple Silicon. The TRY paths
return before the new guard in the same UDF. The time added
by a separate operand scan makes this candidate ineligible.

The same-session Spark-minus-native gaps are below. Staging's
checked and TRY gaps remain above their native floors.

| Statement | ANSI mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| MULTIPLY (*) | ANSI off | -0.064 | -0.063 | 0.018 |
| MULTIPLY (*) | ANSI on | +3.218 | +4.193 | 0.018 |
| ADD (+) | ANSI off | -0.053 | -0.062 | 0.022 |
| ADD (+) | ANSI on | +3.188 | +4.140 | 0.022 |
| SUBTRACT (-) | ANSI off | -0.055 | -0.067 | 0.020 |
| SUBTRACT (-) | ANSI on | +3.190 | +4.131 | 0.020 |
| TRY_MULTIPLY | ANSI off | +3.210 | +3.216 | 0.011 |
| TRY_MULTIPLY | ANSI on | +3.221 | +3.222 | 0.011 |
| TRY_ADD | ANSI off | +3.186 | +3.195 | 0.078 |
| TRY_ADD | ANSI on | +3.192 | +3.202 | 0.078 |
| TRY_SUBTRACT | ANSI off | +3.207 | +3.184 | 0.018 |
| TRY_SUBTRACT | ANSI on | +3.201 | +3.207 | 0.018 |

Both releases matched all 1,000,000 decoded rows and executed
types for each of the six statements in native and both ANSI
modes. The ten committed boundary statements matched decoded
rows and three signed BIGINT arithmetic error pairs, including
both overflow directions. The remaining controls covered both
signed INT endpoints, full-width BIGINT, NULLs, scalars and
empty input. Formatting, strict Spark-package Clippy and the
full workspace passed, with 3,342 passing tests, 3 skipped
and 249 targets.

The updated [protocol](../macos_rounds/1412-bounded-checked-bigint.md)
was committed at `9c97ce546c99e64abf980c361b0ea9af7ce1cb47`
before the session. All 648 processes and 5,832 retained
query/projection pairs completed.

- [Held Mac replay](https://github.com/mag1cfrog/delta-arrow-reader/tree/perf/1412-macos-bounded-checked-bigint)
- [Original archived branch](https://github.com/mag1cfrog/delta-arrow-reader/tree/perf/1412-bound-checked-bigint-arithmetic)
- [Preflight and release receipts](checked-bigint-1412-macos-archived-preflight.json)
- [Exact paired estimates and native gaps](checked-bigint-1412-macos-archived-comparisons.json)
- [Compressed raw samples](checked-bigint-1412-macos-archived-samples.jsonl.gz)
