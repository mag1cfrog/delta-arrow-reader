# NANVL and ENCODE attribution on macOS (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [uninstrumented release](scalars-1411-macos-profile-reference.json)
matches native and both ANSI modes on all one million rows per
statement. NANVL executes as Float64 and ENCODE as Binary.
The release with batch clocks matches those decoded rows, executed
types and physical plans in all six cells.

## Apple Silicon, native macOS

Times and floors are ns per input row above projection. The gap
is the paired Spark-minus-native difference in the instrumented
session.

| Function | Mode | Query minus projection | A/A floor | Gap |
| --- | --- | ---: | ---: | ---: |
| NANVL | Native | 0.223 | 0.008 | |
| NANVL | ANSI off | 1.345 | 0.017 | +1.120 |
| NANVL | ANSI on | 1.345 | 0.035 | +1.120 |
| ENCODE | Native | 0.068 | 0.001 | |
| ENCODE | ANSI off | 0.607 | 0.003 | +0.539 |
| ENCODE | ANSI on | 0.608 | 0.008 | +0.540 |

Each phase entry gives the observed cost and its A/A floor in
parentheses. The UDF clocks include the nested work.

| Function | Phase | Native | ANSI off | ANSI on |
| --- | --- | ---: | ---: | ---: |
| NANVL | CASE | 0.174 (0.007) | | |
| NANVL | Replacement argument | | 0.215 (0.013) | 0.215 (0.027) |
| NANVL | UDF (inclusive) | | 1.034 (0.002) | 1.034 (0.008) |
| NANVL | Left buffer check | | 1.014 (0.002) | 1.015 (0.008) |
| ENCODE | UDF (inclusive) | | 0.594 (0.002) | 0.594 (0.006) |
| ENCODE | NULL byte ranges | | 0.569 (0.002) | 0.569 (0.006) |
| ENCODE | UTF-8 cast | | 0.015 (0.001) | 0.015 (0.001) |

Each listed phase runs 123 times and covers all 1,000,000 input
rows per query. The counts hold for every retained sample.
The native NANVL kernel fallback does not run in either Spark
cell. The native reference runs CASE.

- **NANVL left buffer check.** Checking every value and validity
  bit costs about 91% of the measured 1.120 ns gap. The check
  rejects NaNs and nonzero payloads under NULL before reusing the
  left buffer. Both conditions must still hold after a change.
- **NANVL replacement argument.** Spark computes the replacement
  for every batch, even when the buffer check succeeds. Its
  0.215 ns is about 19% of the gap before accounting for the
  native CASE's 0.174 ns. Any shortcut must retain eager
  evaluation of replacements that can fail or have side effects.
- **ENCODE NULL byte ranges.** The guard checks every validity
  bit and the offsets of NULL rows before sharing contiguous
  UTF-8 buffers. It costs 0.569 ns, more than the 0.539 to
  0.540 ns paired gap. The phase and the gap have different
  scopes, since the latter also subtracts native execution.
  The cast itself is 0.015 ns. A narrower guard should check
  only the offsets that can contain hidden NULL payload bytes.

The clocks add overhead. Their costs explain the routes in this
probe and do not predict savings in a release pair. All 108
processes and 972 retained pairs completed. The
[protocol](../macos_rounds/1411-scalar-profile.md) was committed
at `58a2f96c60e9ebd99c5ffdc9dd0bb02231025f45` before the session.

- [Instrumented preflight and executable receipt](scalars-1411-macos-attribution-preflight.json)
- [Phase medians and floors](scalars-1411-macos-attribution-phases.json)
- [Compressed raw samples and snapshots](scalars-1411-macos-attribution-samples.jsonl.gz)

Product and test inputs are identical to #1621, where formatting,
strict Spark-package Clippy and the full workspace passed.
