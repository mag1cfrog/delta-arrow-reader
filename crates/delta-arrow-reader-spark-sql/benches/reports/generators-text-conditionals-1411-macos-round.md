# Generator, text and conditional round on macOS (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The round covered every statement owned by #1411 in the
[#1560 baseline](macos-baseline-1560.csv). That baseline assigned
four slower statements, in order of their largest gap, to
INLINE_OUTER, INLINE, NANVL and ENCODE. The platform confirmation
remains open under the [maintainer scope](https://github.com/mag1cfrog/delta-arrow-reader/issues/1411#issuecomment-7154431102).

## Replay and changes

- The archived BIGINT INLINE projection merged first in #1618.
  The replay saved 0.226 and 0.212 ns per input row in the two
  ANSI modes. The original branch remains available.
  [Replay and samples](inline-1411-macos-archived.md)
- The generator profile in #1619 attributed general unnesting
  and the outer CASE. Aligned singleton BIGINT expansion in
  #1620 saved 7.308 and 7.320 ns for INLINE and 9.951 and
  9.927 ns for INLINE_OUTER. Native UNNEST on the changed
  route saved 7.089 ns. The same-session output rows and types
  matched throughout. [Profile](inline-generators-1411-macos-attribution.md)
  [Comparison and samples](inline-generators-1411-macos-aligned-unnest.md)
- INLINE_OUTER column projection in #1621 folds the empty-list
  mask into field projection. It saved 1.936 and 1.932 ns.
  [Comparison and samples](inline-outer-1411-macos-column-mask.md)
- The NANVL and ENCODE profile in #1622 attributed the DOUBLE
  buffer scan, NANVL replacement evaluation and the UTF-8 NULL
  range guard. NANVL's block scan in #1623 saved 0.716 and
  0.717 ns. Deferring the matching DOUBLE addition in #1624
  saved another 0.291 and 0.299 ns. The initial untimed planning
  check missed the resolver's casts. The final preflight reached
  the new route and preserved the original failing replacement.
  [Profile](scalars-1411-macos-attribution.md)
  [Buffer scan](nanvl-1411-macos-buffer-scan.md)
  [Deferred addition](nanvl-1411-macos-deferred-add.md)
- Contiguous UTF-8 range checks in #1625 saved 0.399 and 0.403 ns
  in ENCODE and 0.414 and 0.417 ns in the affected DECODE control.
  Values, executed types, shared entry points and the malformed
  UTF-8 error matched. [Comparison and samples](utf8-1411-macos-null-ranges.md)

Both modes and the appropriate native controls passed each merge
gate. Each timed PR includes its precommitted protocol, preflight
and compressed samples. The eight measured sessions retained
15,552 query/projection pairs. The final product and test tree
matches #1625, which passed formatting, strict Spark-package
Clippy and the full Spark workspace with 3,342 passing tests,
3 skipped tests and 249 targets.

## Apple Silicon, native macOS

All entries are ns per input row above projection. A gap is paired
Spark minus native, with the native A/A floor from that session.
Baseline and last readings come from separate sessions. Each linked
comparison gives the paired change used for its merge decision. The
last readings for generators, NANVL and text come from #1621,
#1624 and #1625 respectively.

| Statement | ANSI | Baseline Spark / native | Baseline gap / floor | Last Spark / native | Last gap / floor | Last Mac status |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| INLINE_OUTER | Off | 45.853 / 0.145 | +45.762 / 0.099 | 0.805 / 0.047 | +0.758 / 0.001 | Open gap |
| INLINE_OUTER | On | 44.642 / 0.145 | +44.497 / 0.099 | 0.806 / 0.047 | +0.758 / 0.001 | Open gap |
| INLINE | Off | 32.729 / 6.395 | +26.355 / 0.740 | 2.115 / 1.694 | +0.414 / 0.018 | Open gap |
| INLINE | On | 33.044 / 6.395 | +27.037 / 0.740 | 2.106 / 1.694 | +0.413 / 0.018 | Open gap |
| NANVL | Off | 4.220 / 1.332 | +2.931 / 0.252 | 0.212 / 0.224 | -0.015 / 0.028 | Within floor |
| NANVL | On | 4.298 / 1.332 | +2.966 / 0.252 | 0.248 / 0.224 | -0.014 / 0.028 | Within floor |
| ENCODE | Off | 1.754 / 0.247 | +1.518 / 0.047 | 0.192 / 0.071 | +0.121 / 0.002 | Open gap |
| ENCODE | On | 1.626 / 0.247 | +1.393 / 0.047 | 0.190 / 0.071 | +0.120 / 0.002 | Open gap |
| DECODE | Off | 1.438 / 0.886 | +0.549 / 0.903 | 1.023 / 0.904 | +0.118 / 0.027 | Open gap |
| DECODE | On | 1.429 / 0.886 | +0.552 / 0.903 | 1.024 / 0.904 | +0.117 / 0.027 | Open gap |
| STACK | Off | 42.887 / 43.540 | -0.653 / 49.820 | 43.062 / 43.210 | -0.156 / 0.696 | Within floor |
| STACK | On | 42.883 / 43.540 | -0.657 / 49.820 | 43.063 / 43.210 | -0.080 / 0.696 | Within floor |
| CASE with ELSE | Off | 17.380 / 17.490 | -0.078 / 14.682 | - / - | - / - | Baseline within floor |
| CASE with ELSE | On | 17.439 / 17.490 | -0.103 / 14.682 | - / - | - / - | Baseline within floor |
| CASE without ELSE | Off | - / - | - / - | - / - | - / - | Same plan verified |
| CASE without ELSE | On | - / - | - / - | - / - | - / - | Same plan verified |
| COUNT_IF | Off | 2.473 / 2.493 | -0.019 / 4.261 | - / - | - / - | Baseline within floor |
| COUNT_IF | On | 2.465 / 2.493 | -0.027 / 4.261 | - / - | - / - | Baseline within floor |

## Remaining differences

- INLINE_OUTER and INLINE remain 0.758 ns and 0.413 to 0.414 ns
  above native in their last session. Spark still projects STRUCT
  fields and expands or filters list rows. The native fixtures
  project the known child and use a parent filter for INLINE.
  The round addressed the observed generic expansion and outer
  CASE costs.
- ENCODE retains a 0.120 to 0.121 ns gap. DECODE retains
  0.117 to 0.118 ns under the tighter paired floor of this session.
  Both still dispatch through the UTF-8 adapter and check NULL
  spans before conversion. The round addressed the per-row scan
  identified by the profile.
- NANVL meets its native reference on this Mac. Any remaining
  difference is not resolvable on Apple Silicon at the 0.028 ns
  floor. STACK and CASE with ELSE also remain within their Mac
  floors. Their historical Linux x86 differences need confirmation.
- CASE without ELSE has the same verified plan in the baseline.
  COUNT_IF stays within its baseline floor.

The scoped candidates all merged. The open differences and the
untested Linux x86 results remain with #1411.
