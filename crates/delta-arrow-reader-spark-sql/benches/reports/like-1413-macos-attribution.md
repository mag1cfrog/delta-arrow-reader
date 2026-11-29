# LIKE attribution on macOS (#1413)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The Spark LIKE adapter filters the input batch around the nullable
source, evaluates the literal on the retained rows, applies Arrow
LIKE and scatters the result. The native plan applies the same
comparison without selection. The profile measures those executed
routes with the unchanged #1413 statements and fixture.

## Apple Silicon, native macOS

Times are ns per input row above projection. Each query gap is
Spark minus native, paired by block and A/A arm. Phase floors
describe the same-binary repeats of each measured phase.

| Mode | Query minus projection | A/A floor | Gap to native |
| --- | ---: | ---: | ---: |
| Native | 2.356 | 0.092 | |
| ANSI off | 6.300 | 0.165 | +3.963 |
| ANSI on | 6.291 | 0.126 | +3.943 |

| Phase | Native | ANSI off | ANSI on |
| --- | ---: | ---: | ---: |
| First-NULL selection, inclusive | | 6.182 (0.128) | 6.163 (0.111) |
| Input batch filter | | 2.853 (0.089) | 2.839 (0.066) |
| Selected literal evaluation | | 0.004 (0.000) | 0.004 (0.000) |
| Output scatter | | 1.125 (0.028) | 1.132 (0.020) |
| LIKE expression or UDF, inclusive | 2.251 (0.066) | 2.172 (0.036) | 2.168 (0.027) |
| Spark pattern preparation | | 0.004 (0.001) | 0.004 (0.000) |
| Arrow comparison, inclusive of its dispatch | 2.240 (0.065) | 2.154 (0.036) | 2.151 (0.025) |

The values in parentheses are A/A floors. Every retained sample
has 123 batches. The native comparator takes all 1,000,000
rows. Spark's selected right argument and comparator run on
937,500 rows. The inclusive selection clock includes filtering,
right evaluation, the UDF and scattering. Its nested clocks
should be read individually.

Filtering and scattering together cost 3.978 ns with ANSI off
and 3.971 ns with ANSI on, which accounts for approximately the
whole native gap in this session. Both plans use Arrow LIKE.
Spark pattern preparation and literal evaluation together cost
0.008 ns per source row and do not explain a material share.
The literal pattern is already in the existing eligible prefix
form. First-NULL selection in DataFusion's scalar expression
still applies because the Spark adapter advertises a potentially
fallible second argument in the general case.

The source and output checks match the uninstrumented release
for all one million rows, executed types and physical plans in
native and both ANSI modes. The product and test inputs match
the #1634 full workspace gate with 3,345 tests passing and 3
skipped. The scratch build first rejected three unused inherited
probe phases before clocks. The [committed protocol](../macos_rounds/1413-like-profile.md)
at `ddd1f5fe76706e8f48e84adc9a6009995b1e6d56` uses the corrected 19-phase manifest.

All 54 processes completed with 486 retained query/projection
pairs.

- [Preflight and release receipt](like-1413-macos-attribution-preflight.json)
- [Per-phase medians and floors](like-1413-macos-attribution-phases.json)
- [Compressed raw samples and phase snapshots](like-1413-macos-attribution-samples.jsonl.gz)
