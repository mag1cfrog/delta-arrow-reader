# Archived BIGINT INLINE projection replay (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The archived candidate passes the #1560 merge rule. INLINE improved
by 0.226 and 0.212 ns per input row in the two ANSI modes. Its floors
were 0.185 and 0.027 ns. No one of the nine cells slowed beyond
its floor. The final Spark-native INLINE gaps in this session were
7.714 and 7.721 ns per row.

The [saved branch](https://github.com/mag1cfrog/delta-arrow-reader/tree/perf/1411-reuse-inline-int64-child-buffer)
had mixed paired changes in the earlier x86 session. This replay
uses the same product and test hunks from `89a7c3d6` and `503ff44a`.
The only cherry-pick conflict was the placement of the provenance
entry in UPSTREAM.md. It was appended after the current entries.

The change reuses a BIGINT child when its existing validity covers
the parent STRUCT's NULLs. It preserves the list offsets, the
item fields and the existing validity union for remaining inputs.
INLINE_OUTER keeps the original parent projection route. Native
STACK and ANSI-off INLINE_OUTER moved faster in this session.
Those measurements are controls and are not attributed to the
child reuse.

## Results and types

All three statements consumed one million rows and produced 937,500
INLINE, 1,000,000 INLINE_OUTER and 2,000,000 STACK rows. The
[preflight](inline-1411-macos-archived-preflight.json) verified the exact decoded rows
and executed types in both releases and against native in both
ANSI modes. The committed boundary query matched all 24 rows, the
id, x and y names, and the executed Int64, Int64 and Utf8 types.
The archived differential, formatting, Clippy and the full Spark
workspace passed on the candidate with 3,338 tests passed and
three skipped in 249 targets.

## Apple Silicon, native macOS

Times are ns per input row above projection. The paired changes
are medians of nine block differences. The floor is the largest
of the two A/A medians' absolute difference and either A/A arm's
half-range. The decision uses unrounded medians.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing verdict |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `inline` | native | 1.702 | 1.700 | -0.001 | 0.016 | within floor |
| `inline` | spark-off | 9.650 | 9.409 | -0.226 | 0.185 | faster |
| `inline` | spark-on | 9.650 | 9.429 | -0.212 | 0.027 | faster |
| `inline_outer` | native | 0.047 | 0.048 | 0.000 | 0.002 | within floor |
| `inline_outer` | spark-off | 12.946 | 12.678 | -0.262 | 0.040 | faster |
| `inline_outer` | spark-on | 12.965 | 12.684 | -0.287 | 0.299 | within floor |
| `stack` | native | 44.027 | 42.799 | -1.231 | 0.311 | faster |
| `stack` | spark-off | 43.021 | 42.664 | -0.348 | 0.716 | within floor |
| `stack` | spark-on | 42.980 | 42.674 | -0.323 | 0.702 | within floor |

## Apple Silicon, native macOS native-reference gaps

The gap is the block-aligned Spark minus native median in the
same session. The native A/A floor is reported in the last column.

| Statement | Mode | Spark before | Native before | Gap before | Spark after | Native after | Gap after | Native A/A floor |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `inline` | spark-off | 9.650 | 1.702 | 7.945 | 9.409 | 1.700 | 7.714 | 0.016 |
| `inline` | spark-on | 9.650 | 1.702 | 7.950 | 9.429 | 1.700 | 7.721 | 0.016 |
| `inline_outer` | spark-off | 12.946 | 0.047 | 12.898 | 12.678 | 0.048 | 12.631 | 0.002 |
| `inline_outer` | spark-on | 12.965 | 0.047 | 12.917 | 12.684 | 0.048 | 12.637 | 0.002 |
| `stack` | spark-off | 43.021 | 44.027 | -1.023 | 42.664 | 42.799 | -0.100 | 0.311 |
| `stack` | spark-on | 42.980 | 44.027 | -1.047 | 42.674 | 42.799 | -0.102 | 0.311 |

## Reproduction

The [protocol](../macos_rounds/1411-inline-int64-buffer.md) was
committed at `44836ca7` before timing. The session at `028aea2b`
bound native Rust 1.96.0 staging release `8d71062d` and candidate
`36fd528b`. They use identical function harness overlays. Staging
matched the product and test inputs of `c1bd7988`.

The [raw archive](inline-1411-macos-archived-samples.jsonl.gz) contains all 324
successful processes and 2,916 retained query and projection
pairs. The [comparison data](inline-1411-macos-archived-comparisons.json) reproduces
the paired decisions and gaps. The Mac remained on mains power
and in High Power mode with sleep prevented. The main and worker
threads verified user-interactive QoS.
