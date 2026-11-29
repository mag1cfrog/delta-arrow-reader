# Archived direct zero-divisor replay on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Hold the direct scan. The Mac replay retains the exact archived
product hunk from `3822f3f6` and appends the original note to
UPSTREAM.md. The candidate scans array divisors and checks both
validity masks at zero slots. The checked ANSI-on path slows
beyond its A/A floor.

## Apple Silicon, native macOS

Times are ns per input row above projection. Each paired change
uses the median of the block-level differences. The A/A floor
is the maximum of the difference between arm medians and the
half-ranges of the two arms.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| DIVIDE (/) | Native | 1.719 | 1.722 | +0.001 | 0.010 | within floor |
| DIVIDE (/) | ANSI off | 2.098 | 2.103 | +0.006 | 0.082 | within floor |
| DIVIDE (/) | ANSI on | 2.033 | 2.239 | +0.211 | 0.011 | slower |

ANSI on slows by 0.211 ns against a 0.011 ns floor. The native
and ANSI-off controls are not resolvable on Apple Silicon in
this pair. Staging retains the bitmap check for checked division.
Its native gaps are detectable under this session's tighter floor.

| Statement | ANSI mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| DIVIDE (/) | ANSI off | +0.377 | +0.381 | 0.010 |
| DIVIDE (/) | ANSI on | +0.311 | +0.515 | 0.010 |

Both builds matched all one million decoded rows and executed
types with native in both ANSI modes. The nine archived boundary
statements matched values, types and exact old errors. They cover
positive and negative zeros, masked zeros, NaN and infinities,
scalar broadcasting, Float32 and Float64 remainder, and empty
input. Formatting, strict Spark-package Clippy and the full
workspace passed, with 3,342 passing tests, 3 skipped tests and
249 targets.

The [protocol](../macos_rounds/1412-direct-zero-divisor.md)
was committed at `89b026953c23d291eb5239a8791aeaae2b09ebd3`
before the run. All 108 processes and 972 retained
query/projection pairs completed.

- [Held Mac replay](https://github.com/mag1cfrog/delta-arrow-reader/tree/perf/1412-macos-direct-zero-divisor)
- [Original archive](https://github.com/mag1cfrog/delta-arrow-reader/tree/perf/1412-find-zero-divisors-without-a-mask)
- [Preflight and release receipts](float-divisor-1412-macos-archived-preflight.json)
- [Exact paired estimates and native gaps](float-divisor-1412-macos-archived-comparisons.json)
- [Compressed raw samples](float-divisor-1412-macos-archived-samples.jsonl.gz)
