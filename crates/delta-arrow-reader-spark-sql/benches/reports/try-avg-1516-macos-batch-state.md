# Batch state for ordered Float64 TRY_AVG on macOS (#1516)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The aggregate improves by 0.551 / 0.550 ns per input row with ANSI
off / on, beyond both floors. The affected Spark windows and the
native controls stay within their floors. The aggregate still costs
0.120 ns per row more than native against a 0.056 ns floor.

The [profile](try-avg-1516-macos-profile.md) found that the prior
ordered Float64 path checks and writes the count for each valid
value. The candidate checks the combined count once and keeps the
running sum local. It uses the same ordered adds and retains the
original row loop for a potentially overflowing count.

The [protocol](../macos_rounds/1516-try-avg-batch-state.md) pins the
sealed `8ad75c1f` staging release and candidate `5da5ce01`. Staging
`8a14c4f0` has the same product inputs as the sealed release.
Both binaries use the same measurement overlay and Rust 1.96.0.
The session used mains power, High Power mode, `caffeinate` and
verified user-interactive QoS on all benchmark threads. Linux CPU
pinning, the address-space limit and peak RSS were omitted.

**Apple Silicon, native macOS.** Query cost above projection in ns
per input row. Change is the median of the nine within-block
candidate-minus-staging differences.

| Case | Mode | Staging | Candidate | Paired change | A/A floor | Judgment |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| Aggregate | Native | 0.697 | 0.699 | +0.000 | 0.056 | not resolvable on Apple Silicon |
| Aggregate | ANSI off | 1.369 | 0.819 | -0.551 | 0.004 | faster |
| Aggregate | ANSI on | 1.368 | 0.819 | -0.550 | 0.023 | faster |
| Window | Native | 266.271 | 264.370 | -1.901 | 5.914 | not resolvable on Apple Silicon |
| Window | ANSI off | 218.429 | 216.941 | -0.571 | 5.845 | not resolvable on Apple Silicon |
| Window | ANSI on | 218.890 | 217.209 | -1.681 | 6.321 | not resolvable on Apple Silicon |

**Apple Silicon, native macOS.** Median of the within-block
Spark-minus-native differences, in ns per input row. Both gap
columns use the native A/A floor.

| Case | Mode | Staging gap | Candidate gap | Native floor |
| --- | --- | ---: | ---: | ---: |
| Aggregate | ANSI off | +0.670 | +0.120 | 0.056 |
| Aggregate | ANSI on | +0.671 | +0.120 | 0.056 |
| Window | ANSI off | -47.661 | -46.291 | 5.914 |
| Window | ANSI on | -45.998 | -46.368 | 5.914 |

The linked release comparison matched complete decoded rows,
executed types, physical plans and source guards across releases
on the original and restricted million-row inputs. The focused
differential matched the original accumulator state on 198 slice
and initial-state combinations, including signed zero, NULL,
cancellation, infinite values and count overflow.

The 20 focused tests, formatting, strict root-package Clippy and
the full Spark workspace suite passed at `5da5ce01`. The
workspace suite completed 249 targets with 3,334 tests passed
and three ignored. Nine reversed blocks completed 216 processes
and 1,944 retained query/projection pairs.

The residual stays open. Spark carries one ordered sum across
input rows. The native nullable aggregate uses Arrow lane sums,
which can change the rounding order on other inputs.

- [Exact preflight and sealed release identities](try-avg-1516-macos-batch-state-preflight.json)
- [Paired comparisons and native gaps](try-avg-1516-macos-batch-state-comparisons.json)
- [Compressed raw samples](try-avg-1516-macos-batch-state-samples.jsonl.gz)
