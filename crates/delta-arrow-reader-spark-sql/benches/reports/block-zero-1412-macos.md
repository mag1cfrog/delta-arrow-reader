# Block zero checks for floating divisors on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Hold the candidate. The ANSI-on target slows by 0.270 ns per input row against a
0.019 ns floor. Its native gap rises from 0.091 to 0.366 ns.
The native and ANSI-off controls are both within their floors.

The candidate scans divisor values in blocks, then checks both
validity masks in blocks containing zero. The branch uses the
original mask below 64 rows and keeps the scalar checks. Both
Spark plans and the native plan are byte-identical.

## Apple Silicon, native macOS

Times are ns per input row above projection. Paired changes and
native gaps are medians of within-block differences. The two
staging A/A arms determine each floor.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| DIVIDE (/) | Native | 1.722 | 1.720 | -0.001 | 0.011 | within floor |
| DIVIDE (/) | ANSI off | 1.870 | 1.856 | -0.012 | 0.027 | within floor |
| DIVIDE (/) | ANSI on | 1.811 | 2.087 | +0.270 | 0.019 | slower |

| Statement | ANSI mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| DIVIDE (/) | ANSI off | +0.146 | +0.134 | 0.011 |
| DIVIDE (/) | ANSI on | +0.091 | +0.366 | 0.011 |

Both release executables matched all 1,000,000 decoded rows and
executed types with native in both modes. Nine frozen statements
matched exact results and errors, including signed zeros, masked
zeros, NaN, infinities, scalar positions, modulo and empty input.
The focused differential compares the candidate with the original
Arrow mask for both float widths and sliced masks, including
zeros at the first row, the 64-row boundary and a partial tail.
Formatting, strict Spark-package Clippy and the full workspace
passed with 3,346 passing tests, 3 skipped tests and 249 targets.
An initial standalone Sail test command lacked the SQL feature
used by existing tests. The full workspace supplies that feature
and includes the new differential.

The [protocol](../macos_rounds/1412-block-zero-check.md)
was committed at `e6229ae838729bdb1c45153699af44b3f04d04f2`
before clocks. The session completed 108 processes and retained
972 query/projection pairs.

- [Preflight and release receipts](block-zero-1412-macos-preflight.json)
- [Exact paired estimates and native gaps](block-zero-1412-macos-comparisons.json)
- [Compressed raw samples](block-zero-1412-macos-samples.jsonl.gz)
