# Restricted function round on Apple Silicon (#1516)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The Mac round covered all 29 cases from the committed restricted
manifest. Both percentile windows and ARRAY_INSERT are below their
native references on these inputs. The percentile aggregates and
aggregate TRY_AVG improved and retain measured gaps. The typed
DATE_FORMAT candidate stays held. The issue remains open for x86
confirmation.

## Restricted paired cases

**Apple Silicon, native macOS.** Query cost above projection in ns per
input row. Each triplet gives native, Spark ANSI off and Spark ANSI on.
The last-gap column gives the paired Spark-minus-native differences with the
native A/A floor in parentheses. A gap within its floor is not resolvable
on Apple Silicon. The last observation comes from the linked trial or
the restricted baseline.

| Case | Baseline native / Spark off / on | Last native / Spark off / on | Last gap off / on (floor) | Receipt |
| --- | ---: | ---: | ---: | --- |
| APPROX_PERCENTILE (aggregate) | 3.604 / 8.379 / 8.374 | 3.610 / 7.701 / 7.681 | +4.096 / +4.087 (0.032) | [#1599](https://github.com/mag1cfrog/delta-arrow-reader/pull/1599) |
| PERCENTILE_APPROX (aggregate) | 3.604 / 8.353 / 8.365 | 3.615 / 7.698 / 7.690 | +4.079 / +4.077 (0.051) | [#1599](https://github.com/mag1cfrog/delta-arrow-reader/pull/1599) |
| REGR_AVGX (aggregate) | 5.678 / 5.509 / 5.512 | Baseline only | -0.172 / -0.170 (0.178) | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593) |
| REGR_AVGY (aggregate) | 5.675 / 5.516 / 5.504 | Baseline only | -0.174 / -0.090 (0.296) | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593) |
| REGR_R2 (aggregate) | 5.806 / 5.510 / 5.499 | Baseline only | -0.186 / -0.307 (0.173) | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593) |
| REGR_SXY (aggregate) | 5.716 / 5.507 / 5.499 | Baseline only | -0.210 / -0.227 (0.163) | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593) |
| TRY_AVG (aggregate) | 0.698 / 1.370 / 1.370 | 0.699 / 0.819 / 0.819 | +0.120 / +0.120 (0.056) | [#1603](https://github.com/mag1cfrog/delta-arrow-reader/pull/1603) |
| ARRAY_APPEND (scalar) | 21.712 / 21.476 / 21.513 | Baseline only | -0.241 / -0.190 (0.487) | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593) |
| ARRAY_INSERT (scalar) | 72.011 / 75.569 / 75.577 | 72.373 / 30.397 / 30.387 | -41.946 / -41.999 (1.427) | [#1601](https://github.com/mag1cfrog/delta-arrow-reader/pull/1601) |
| ARRAY_PREPEND (scalar) | 21.734 / 21.600 / 21.512 | Baseline only | -0.064 / -0.163 (0.718) | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593) |
| CARDINALITY (scalar) | 44.283 / 44.299 / 44.228 | Baseline only | -0.019 / -0.041 (1.284) | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593) |
| CONCAT (scalar) | 14.212 / 14.512 / 15.060 | Baseline only | -0.238 / +1.264 (3.215) | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593) |
| SIZE (scalar) | 44.426 / 44.150 / 44.287 | Baseline only | -0.287 / -0.054 (1.355) | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593) |
| EXPM1 (scalar) | 2.418 / 2.485 / 2.483 | Baseline only | +0.069 / +0.068 (0.071) | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593) |
| BASE64 (scalar) | 26.996 / 23.735 / 23.818 | Baseline only | -3.377 / -3.137 (0.740) | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593) |
| APPROX_PERCENTILE (window) | 497.729 / 681.420 / 681.593 | 500.614 / 373.488 / 373.292 | -126.838 / -129.012 (4.632) | [#1599](https://github.com/mag1cfrog/delta-arrow-reader/pull/1599) |
| ARRAY_AGG (window) | 739.120 / 612.929 / 613.219 | Baseline only | -125.856 / -125.093 (18.637) | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593) |
| COLLECT_LIST (window) | 739.238 / 613.194 / 613.667 | Baseline only | -126.395 / -127.460 (18.178) | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593) |
| COLLECT_SET (window) | 941.023 / 941.361 / 940.436 | Baseline only | +1.050 / +1.600 (30.371) | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593) |
| PERCENTILE_APPROX (window) | 496.930 / 682.788 / 683.275 | 498.472 / 372.534 / 373.444 | -124.495 / -125.738 (5.501) | [#1599](https://github.com/mag1cfrog/delta-arrow-reader/pull/1599) |
| REGR_AVGX (window) | 374.761 / 376.360 / 375.966 | Baseline only | +1.491 / +0.065 (2.595) | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593) |
| TRY_AVG (window) | 264.776 / 218.189 / 218.407 | 264.370 / 216.941 / 217.209 | -46.291 / -46.368 (5.914) | [#1603](https://github.com/mag1cfrog/delta-arrow-reader/pull/1603) |

The two percentile windows first gained 310.225 to 312.340 ns per row
by reusing the preceding result for an identical ordered small frame.
The profile counted 4,591,500 non-NULL replay entries and 4,610,700
including initial frame growth per million input rows. The accuracy-1
counterexample showed why identical compressed tuples cannot support
exact retraction. The follow-up compression trial kept the windows
below native in both ANSI modes. [Frame attribution](percentile-1516-macos-profile.md),
[Exact frame reuse](percentile-1516-macos-exact.md)

The aggregate percentile aliases retain +4.077 to +4.096 ns per row
above native, against native floors of 0.032 and 0.051 ns. The rank
buffer reservation trial was held. Its gains of 0.336 to 0.362 ns per
row were below floors of 0.837 to 0.903 ns. In-place compression
merged after gains of 0.658 to 0.697 ns per row. The native percentile
window flagged +6.481 ns against a 4.632 ns floor. Its 31 linked
routines, 13,049 normalized instructions and 19 vtable records
matched, so the flag was a build-layout shift. The remaining Spark
cost includes ordered summary updates and rank work. [Aggregate attribution](percentile-1516-macos-aggregate-profile.md),
[Held reservation](percentile-1516-macos-rank-capacity.md),
[Merged compression](percentile-1516-macos-in-place-compression.md)

ARRAY_INSERT moved from about 75.4 to 30.4 ns per row in both ANSI
modes. The original SELECT value and its ANSI error behavior matched.
Its remaining paired gaps are -41.946 and -41.999 ns per row against
a 1.427 ns floor. [Predicate attribution](array-insert-1516-macos-profile.md),
[Merged offset predicate](array-insert-1516-macos-offset-predicate.md)

Aggregate TRY_AVG remains +0.120 ns per row above native in each ANSI
mode, against a 0.056 ns floor. The change keeps the Spark addition
order and eliminates the per-value count and state writes on admitted
batches. Native uses Arrow lane sums for the nullable input. The
windows remain below native. [Update attribution](try-avg-1516-macos-profile.md),
[Merged batch state](try-avg-1516-macos-batch-state.md)

The x86 gaps for COLLECT_SET and REGR_AVGX windows and REGR_AVGY
aggregate are not resolvable on Apple Silicon at their restricted
baseline floors. REGR_SXY aggregate is faster than native in both Mac
modes. ARRAY_APPEND, SIZE and CARDINALITY are also within their
baseline floors. [Restricted baseline and compressed samples](functions-1516-macos-restricted.md)

## Source-only cases and prior judgment

**Apple Silicon, native macOS.** Typed DATE_FORMAT time above Spark
projection in ns per input row. The candidate was held. Staging
retains the stage-column cost and the repeated UTC work.

| Mode | Stage | Held candidate | Paired change | A/A floor |
| --- | ---: | ---: | ---: | ---: |
| ANSI off | 251.213 | 169.960 | -80.723 | 5.741 |
| ANSI on | 250.099 | 169.979 | -80.639 | 4.939 |

The probe observed 937,500 duplicate UTC metadata resolutions per
query. The candidate removed them, but FROM_UNIXTIME slowed by
3.283 / 3.571 ns per row against floors of 1.007 / 2.636. Its
executed timestamp-second formatter dispatcher has different
instructions. The gate stands. Spark and native interpret the DATE_FORMAT
pattern differently, so the target comparison uses Spark
projection and A/A arms. [Typed UTC attribution](typed-date-format-1516-macos-profile.md),
[Held DATE_FORMAT trial and control evidence](typed-date-format-1516-macos-utc.md)

- ARRAY_COMPACT remains excluded. At id 1 native returns NULL and
  Spark returns [4,3] on the restricted input. The result types agree.
- ARRAYS_ZIP remains source-only. Spark's nested field names and
  nullability differ from native. Offsets and child values depend
  on the input batches.
- BITMAP_AND_AGG, BITMAP_CONSTRUCT_AGG and BITMAP_OR_AGG windows
  have no native reference in the manifest. Frame positions, bytes
  and output copies depend on the input. The source review found
  no constant SQL argument to prepare once.
- REGEXP_REPLACE carries the prior Mac judgment, including the native
  build-layout shift. The Linux x86 number after #1551 is still
  pending. [Prior Mac report](https://github.com/mag1cfrog/delta-arrow-reader/pull/1554)

## Staging and held branches

The four product changes merged in
[#1595](https://github.com/mag1cfrog/delta-arrow-reader/pull/1595),
[#1599](https://github.com/mag1cfrog/delta-arrow-reader/pull/1599),
[#1601](https://github.com/mag1cfrog/delta-arrow-reader/pull/1601)
and [#1603](https://github.com/mag1cfrog/delta-arrow-reader/pull/1603).
The held branches are `perf/1516-macos-percentile-rank-capacity`
and `perf/1516-macos-typed-date-format-utc`. Their evidence merged in
[#1598](https://github.com/mag1cfrog/delta-arrow-reader/pull/1598)
and [#1606](https://github.com/mag1cfrog/delta-arrow-reader/pull/1606).

The checkpoint was dispatched on staging `495c6d6d`, with the same
product and test inputs as the verified `5da5ce01` workspace suite.
That suite passed format, strict root-package Clippy and 3,334 tests
across 249 targets. [Three-platform checkpoint](https://github.com/mag1cfrog/delta-arrow-reader/actions/runs/46162057927)
