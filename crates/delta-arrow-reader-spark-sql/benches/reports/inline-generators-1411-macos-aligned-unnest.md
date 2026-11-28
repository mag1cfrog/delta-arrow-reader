# Aligned BIGINT list expansion on macOS (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The aligned singleton candidate passed. It removes the length,
flattening and repetition work identified by the
[profile](inline-generators-1411-macos-attribution.md). This path
takes an existing BIGINT child slice and uses parent validity to
preserve the NULL row for outer expansion or filter it for inner
expansion. Non-singleton offsets and other types use the original
implementation. The DataFusion fork change is recorded in
[UPSTREAM.md](../../UPSTREAM.md).

## Apple Silicon, native macOS

Times are ns per input row above projection. Paired changes use
the median of the block-level differences. The floor is the
maximum of the A/A arm median difference and the two arm
half-ranges.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| INLINE | Native | 1.703 | 1.689 | -0.014 | 0.073 | within floor |
| INLINE | ANSI off | 9.410 | 2.107 | -7.308 | 0.101 | faster |
| INLINE | ANSI on | 9.435 | 2.109 | -7.320 | 0.017 | faster |
| INLINE_OUTER | Native | 0.047 | 0.046 | -0.002 | 0.001 | faster |
| INLINE_OUTER | ANSI off | 12.704 | 2.750 | -9.951 | 0.189 | faster |
| INLINE_OUTER | ANSI on | 12.668 | 2.741 | -9.927 | 0.184 | faster |
| STACK | Native | 42.847 | 42.842 | -0.011 | 0.117 | within floor |
| STACK | ANSI off | 42.662 | 42.749 | +0.118 | 0.295 | within floor |
| STACK | ANSI on | 42.711 | 42.790 | +0.228 | 0.345 | within floor |
| UNNEST_ALIGNED_BIGINT | Native | 23.019 | 15.963 | -7.089 | 0.055 | faster |
| UNNEST_ALIGNED_BIGINT | ANSI off | 23.003 | 15.862 | -7.070 | 0.150 | faster |
| UNNEST_ALIGNED_BIGINT | ANSI on | 22.912 | 15.829 | -7.086 | 0.072 | faster |

The native UNNEST control builds a one-element BIGINT list
from each row and reaches UnnestExec. It improves by 7.089 ns
against its 0.055 ns floor. Native STACK still takes the general
expansion route. No native or Spark control was slower beyond
its floor. STACK changes within their floors are not resolvable
on Apple Silicon.

The next table gives the within-block Spark-minus-native gaps
from this session. The remaining positive INLINE and
INLINE_OUTER gaps stay open.

| Statement | ANSI mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| INLINE | ANSI off | +7.710 | +0.419 | 0.073 |
| INLINE | ANSI on | +7.727 | +0.420 | 0.073 |
| INLINE_OUTER | ANSI off | +12.656 | +2.703 | 0.001 |
| INLINE_OUTER | ANSI on | +12.621 | +2.696 | 0.001 |
| STACK | ANSI off | -0.219 | -0.058 | 0.117 |
| STACK | ANSI on | -0.128 | -0.013 | 0.117 |
| UNNEST_ALIGNED_BIGINT | ANSI off | -0.058 | -0.069 | 0.055 |
| UNNEST_ALIGNED_BIGINT | ANSI on | -0.078 | -0.129 | 0.055 |

All four statements matched complete decoded rows and executed
types between builds, and against native in both ANSI modes.
INLINE returned 937,500 rows, INLINE_OUTER and aligned UNNEST
returned 1,000,000 each, and STACK returned 2,000,000. Both
generator boundary statements also matched 24 and 32 rows
and the executed names and types in both modes. The independent
fork differential passed with the workspace's dependency patches
and pinned versions. It covered slices, independent child and
parent NULLs, nullable ids, empty and longer lists, and all-NULL
inner and outer input. Formatting and strict Spark-package Clippy
passed. The full workspace passed 3,338 tests with 3 skipped
across 249 targets.

The [protocol](../macos_rounds/1411-aligned-unnest-pair.md)
was committed at `40756c002c7e053d964e7504277aaaf371ec5ee6`
before the run. The two releases completed all 432 processes and
3,888 retained query/projection pairs. Staging's release source
was `36fd528bed1c4495b21bb8868af5f36f79030be3`. The candidate source
and both executable digests are in the preflight receipt.

- [Preflight and releases](inline-generators-1411-macos-aligned-unnest-preflight.json)
- [Exact paired estimates and native gaps](inline-generators-1411-macos-aligned-unnest-comparisons.json)
- [Compressed raw samples](inline-generators-1411-macos-aligned-unnest-samples.jsonl.gz)
