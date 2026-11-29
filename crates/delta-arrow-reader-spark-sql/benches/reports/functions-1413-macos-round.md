# Remaining function round on macOS (#1413)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [#1560 baseline](macos-baseline-1560.csv) identifies all
37 functions in this round. LIKE was the only function whose
baseline gap exceeded the Mac floor. The
[maintainer scope](https://github.com/mag1cfrog/delta-arrow-reader/issues/1413#issuecomment-7154431967)
also requires decisions on five archived candidates.

## Archived replays

- GROUPING presence was originally held after a gain for
  GROUPING in ANSI on only. All six cells stay within their
  paired Mac floors, so the branch remains held in #1638.
  [Replay and samples](grouping-presence-1413-macos.md)
- MIN_BY's required-key filter was originally held because the
  gains were within the floor. The Mac replay slows ANSI on by
  0.551 ns per row against a 0.431 ns floor. #1640 is held.
  [Replay and samples](min-by-required-key-1413-macos.md)
- Result aliases were originally held after RIGHT and ROW_NUMBER
  met the rule in ANSI on only. All 37 release comparisons match
  on the Mac. The full workspace finds four failures involving
  CASE callback count, two recorded plan shapes and the exact
  timezone failure text. #1642 is held before timing.
  [Replay and preflight](result-names-1413-macos.md)
- The regression accumulator was originally held after slower
  ANSI-on INTERCEPT and within-floor SXX gains. The Mac replay
  preserves #1512's window frame behavior and improves all eight
  targets by 0.252 to 0.273 ns. The affected aggregate REGR_COUNT
  control slows with ANSI off by 0.008 ns against a 0.007 ns floor.
  #1644 is held. Twelve other regression statements keep their
  recorded native differences and their exact cross-release
  outcomes, with no timing for those statements.
  [Replay and samples](regr-moments-1413-macos.md)
- RTRIM was originally held because a filtered join changes the
  final input nullability. The Mac replay reproduces the field
  difference in ANSI off with four equal row values. #1646 is
  held before timing. [Replay and preflight](rtrim-native-nullability-1413-macos.md)

## LIKE

The [profile in #1648](like-1413-macos-attribution.md) measured
2.839 to 2.853 ns per row in the input batch filter and 1.125
to 1.132 ns in result scattering. These phases account for
approximately the whole 3.943 to 3.963 ns native gap in the
instrumented session. The actual comparison uses Arrow LIKE.

The [merged change in #1649](like-selection-1413-macos.md)
uses the existing physical evaluator's operand check to bypass
selection for a proven plain ASCII prefix over a Utf8 column.
It saves 3.608 and 3.612 ns per row in ANSI off and on. The
retained gaps are -0.038 and -0.036 ns against a 0.133 ns native
floor. All seven timing controls pass, and the existing Spark
initialization and dynamic NULL behavior retain their results.

The three timed replays, profile and product comparison record
12,150 retained query/projection pairs. Their reports link the
precommitted protocols, release receipts and raw samples.
The final product and test tree matches #1649, which passed
formatting, strict Spark-package Clippy and the full workspace
with 3,346 passing tests, 3 skipped tests and 249 targets.

## Remaining differences

The GROUPING replay's tighter native floors resolve a gap of
2.389 to 2.398 ns per row from the count and empty-group filter.
The changed predicate stays within its own comparison floors.
The ILIKE control also resolves a retained gap of 0.285 and
0.252 ns against its 0.200 ns native floor. Its ASCII
case-insensitive prefix path keeps a Unicode fallback. Its
paired change remains within the floor in both modes.
These gaps remain open for the Linux x86 confirmation.

## Apple Silicon, native macOS

All times are ns per input row above projection. Off and on
refer to the ANSI modes. Each gap is paired Spark minus native,
followed by its session's native A/A floor. The latest rows for
held replays report their staging arms, and LIKE and ILIKE use
#1649. The other rows use their baseline status. The path column
describes what the existing plans run or what the Mac profile
measured. An inconclusive baseline leaves its difference open.

| Function | Baseline Spark / native (off, on) | Baseline gap / floor (off, on) | Last Spark / native (off, on) | Last gap / floor (off, on) | Mac status | Measured or existing path | Archive or change |
| --- | --- | --- | --- | --- | --- | --- | --- |
| LIKE | 19.863/6.514, 19.714/6.514 | +13.489/0.507, +12.948/0.507 | 2.126/2.164, 2.126/2.164 | -0.038/0.133, -0.036/0.133 | Not resolvable on Apple Silicon | First-NULL filter and scatter bypassed for a proven prefix | Merged [#1649](like-selection-1413-macos.md) |
| UNBASE64 | 20.495/15.910, 20.455/15.910 | +4.523/21.725, +4.506/21.725 | - | - | Not resolvable on Apple Silicon | Spark decoder and output buffer | - |
| STDDEV_SAMP (WINDOW) | 308.944/307.136, 308.478/307.136 | +2.734/568.621, +1.086/568.621 | - | - | Not resolvable on Apple Silicon | Window sort and result projection | Held [#1642](result-names-1413-macos.md) |
| GROUPING | 17.413/14.999, 17.402/14.999 | +2.420/21.710, +2.424/21.710 | 17.353/14.963, 17.357/14.963 | +2.389/0.058, +2.398/0.058 | Open gap | Count and filter for empty grouping sets | Held [#1638](grouping-presence-1413-macos.md) |
| GROUPING_ID | 17.412/15.030, 17.411/15.030 | +2.422/24.285, +2.422/24.285 | 17.360/14.964, 17.359/14.964 | +2.389/0.021, +2.397/0.021 | Open gap | Count and filter for empty grouping sets | Held [#1638](grouping-presence-1413-macos.md) |
| SPLIT | 25.407/24.370, 25.319/24.370 | +1.213/33.046, +1.108/33.046 | - | - | Not resolvable on Apple Silicon | Spark literal splitter and list output | - |
| REPEAT | 27.103/26.531, 26.455/26.531 | +0.461/26.100, +0.149/26.100 | - | - | Not resolvable on Apple Silicon | Public result alias projection | Held [#1642](result-names-1413-macos.md) |
| ILIKE | 3.930/3.642, 3.907/3.642 | +0.309/7.551, +0.279/7.551 | 3.908/3.619, 3.876/3.619 | +0.285/0.200, +0.252/0.200 | Open gap | ASCII prefix with Unicode fallback | - |
| LOG | 3.858/3.602, 3.844/3.602 | +0.282/6.054, +0.277/6.054 | - | - | Not resolvable on Apple Silicon | Spark logarithm domain mask | - |
| LN | 3.737/3.448, 3.704/3.448 | +0.282/4.981, +0.271/4.981 | - | - | Not resolvable on Apple Silicon | Spark logarithm domain mask | - |
| LOG10 | 3.968/3.678, 3.947/3.678 | +0.268/5.138, +0.275/5.138 | - | - | Not resolvable on Apple Silicon | Spark logarithm domain mask | - |
| LOG2 | 3.675/3.440, 3.691/3.440 | +0.237/4.745, +0.260/4.745 | - | - | Not resolvable on Apple Silicon | Spark logarithm domain mask | - |
| LOG1P | 6.176/5.952, 6.163/5.952 | +0.205/5.699, +0.195/5.699 | - | - | Not resolvable on Apple Silicon | Spark logarithm domain mask | - |
| CHAR | 3.510/3.510, 3.483/3.510 | +0.021/4.922, -0.013/4.922 | - | - | Not resolvable on Apple Silicon | Public result alias projection | Held [#1642](result-names-1413-macos.md) |
| DAY | 4.801/4.825, 4.814/4.825 | -0.001/7.854, +0.014/7.854 | - | - | Not resolvable on Apple Silicon | Shared DataFusion date part kernel | - |
| REGEXP_LIKE | - | - | - | - | Same verified plan | Literal pattern route through native comparison | - |
| WEEKOFYEAR | 8.109/8.066, 8.153/8.066 | -0.007/14.300, -0.022/14.300 | - | - | Not resolvable on Apple Silicon | Shared DataFusion date part kernel | - |
| LPAD | 9.806/9.803, 9.723/9.803 | -0.015/10.051, -0.108/10.051 | - | - | Not resolvable on Apple Silicon | Existing string kernel and output adapter | - |
| REPLACE | 27.457/27.598, 27.402/27.598 | -0.046/36.121, -0.024/36.121 | - | - | Not resolvable on Apple Silicon | Public result alias projection | Held [#1642](result-names-1413-macos.md) |
| RLIKE | 5.042/5.073, 5.034/5.073 | -0.027/6.047, -0.042/6.047 | - | - | Not resolvable on Apple Silicon | Literal pattern route through native comparison | - |
| REGEXP | 5.045/5.085, 5.029/5.085 | -0.028/5.852, -0.041/5.852 | - | - | Not resolvable on Apple Silicon | Literal pattern route through native comparison | - |
| YEARS | 4.237/4.279, 4.221/4.279 | -0.038/8.413, -0.037/8.413 | - | - | Not resolvable on Apple Silicon | Shared DataFusion date part kernel | - |
| CHARACTER_LENGTH | 0.791/0.837, 0.798/0.837 | -0.051/1.531, -0.054/1.531 | - | - | Not resolvable on Apple Silicon | ASCII and Unicode character-count paths | - |
| DAYOFYEAR | 4.241/4.288, 4.228/4.288 | -0.056/7.803, -0.066/7.803 | - | - | Not resolvable on Apple Silicon | Shared DataFusion date part kernel | - |
| RTRIM | 5.426/5.488, 5.400/5.488 | -0.069/7.810, -0.063/7.810 | - | - | Not resolvable on Apple Silicon | Native trim with the Spark result field adapter | Held [#1646](rtrim-native-nullability-1413-macos.md) |
| REGR_SLOPE | 5.511/5.595, 5.521/5.595 | -0.080/3.782, -0.075/3.782 | 5.506/5.800, 5.500/5.800 | -0.292/0.151, -0.307/0.151 | Faster | Shared regression accumulator | Held [#1644](regr-moments-1413-macos.md) |
| REGR_SYY | 5.513/5.601, 5.518/5.601 | -0.082/3.968, -0.083/3.968 | 5.509/5.812, 5.504/5.812 | -0.202/0.147, -0.231/0.147 | Faster | Shared regression accumulator | Held [#1644](regr-moments-1413-macos.md) |
| REGR_SXX | 5.506/5.635, 5.505/5.635 | -0.112/3.964, -0.091/3.964 | 5.508/5.711, 5.504/5.711 | -0.183/0.140, -0.222/0.140 | Faster | Shared regression accumulator | Held [#1644](regr-moments-1413-macos.md) |
| REGR_INTERCEPT | 5.502/5.612, 5.508/5.612 | -0.092/3.813, -0.097/3.813 | 5.501/5.658, 5.507/5.658 | -0.154/0.151, -0.137/0.151 | Faster in one mode, other within floor | Shared regression accumulator | Held [#1644](regr-moments-1413-macos.md) |
| RPAD | 10.236/10.470, 10.246/10.470 | -0.234/15.405, -0.106/15.405 | - | - | Not resolvable on Apple Silicon | Existing string kernel and output adapter | - |
| RIGHT | 15.837/16.043, 15.887/16.043 | -0.249/26.578, -0.165/26.578 | - | - | Not resolvable on Apple Silicon | Public result alias projection | Held [#1642](result-names-1413-macos.md) |
| OVERLAY | 40.761/41.178, 41.147/41.178 | -0.342/65.453, -0.266/65.453 | - | - | Not resolvable on Apple Silicon | Existing string kernel and output adapter | - |
| ROW_NUMBER (WINDOW) | 129.118/128.141, 128.791/128.141 | -0.283/242.325, -0.353/242.325 | - | - | Not resolvable on Apple Silicon | Window sort and result projection | Held [#1642](result-names-1413-macos.md) |
| MIN_BY | 2.550/3.135, 2.753/3.135 | -0.341/2.903, -0.590/2.903 | 2.312/2.751, 2.340/2.751 | -0.389/0.456, -0.289/0.456 | Not resolvable on Apple Silicon | Ordered LAST_VALUE and required-key filter | Held [#1640](min-by-required-key-1413-macos.md) |
| YEAR | 3.904/4.243, 3.887/4.243 | -0.397/10.544, -0.439/10.544 | - | - | Not resolvable on Apple Silicon | Spark Date32 year extraction | - |
| MEDIAN | 2.720/3.780, 2.724/3.780 | -1.013/3.932, -1.006/3.932 | - | - | Not resolvable on Apple Silicon | Spark percentile frequency buffer | - |
| PERCENTILE | 2.853/4.423, 2.851/4.423 | -1.542/5.446, -1.533/5.446 | - | - | Not resolvable on Apple Silicon | Spark percentile frequency buffer | - |
