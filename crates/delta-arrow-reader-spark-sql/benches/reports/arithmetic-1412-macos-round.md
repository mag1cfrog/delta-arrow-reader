# Arithmetic round on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [#1560 baseline](macos-baseline-1560.csv) assigned 30 cells
to #1412. The six statements with a gap beyond the baseline
floor were TRY_MULTIPLY, multiplication, addition, TRY_SUBTRACT,
TRY_ADD and subtraction, in that order. A tighter floor in the
archived divisor replay also resolved the floating division gap.
The [maintainer scope](https://github.com/mag1cfrog/delta-arrow-reader/issues/1412#issuecomment-7154431511)
keeps the issue open for Linux x86 confirmation.

## Replays and changes

- The bounded checked BIGINT replay #1627 slowed the three
  checked operators by 0.942 to 0.961 ns per input row. The
  direct zero-divisor replay #1629 slowed ANSI-on division by
  0.211 ns against a 0.011 ns floor. Both branches are held.
  [BIGINT replay and samples](checked-bigint-1412-macos-archived.md)
  [Divisor replay and samples](float-divisor-1412-macos-archived.md)
- Profiles in #1631 measured 2.661 to 2.667 ns in batch filtering
  and 0.526 to 0.534 ns in scattering around checked nullable
  integer operations. The checked Arrow call used 0.340 to 0.420 ns
  per input row, and no TRY input overflowed in the timed data.
  The floating profile found the extra integer cast in both
  modes and the Boolean zero check in ANSI on.
  [Arithmetic profile](arithmetic-1412-macos-attribution.md)
  [Selection profile](arithmetic-1412-macos-null-selection.md)
- Proven scan operands in #1632 bypass selection and combine
  operand validity in the checked kernel. The nine targets saved
  2.409 to 2.704 ns, and all nine controls stayed within their
  floors. Fallible right operands retain first-NULL selection.
  [Comparison and samples](checked-scan-1412-macos.md)
- The whole-batch overflow flag in #1633 saved 0.284 to 0.298 ns
  in multiplication and 0.063 to 0.080 ns in addition and
  subtraction. All nine controls stayed within their floors.
  Flagged batches use the old checked or TRY path. The
  differential covers all signed widths, first, middle and last
  rows, sliced NULLs, and both ANSI modes.
  [Comparison and samples](batch-overflow-1412-macos.md)
- Direct conversion of a widened INT divisor in #1634 saved
  0.229 ns in ANSI off and 0.216 ns in ANSI on. The native control
  stayed within its floor. Both zero policies and executed DOUBLE
  results agree across releases.
  [Comparison, plans and samples](direct-division-cast-1412-macos.md)
- The block zero test in #1635 slowed ANSI-on division by
  0.270 ns against a 0.019 ns floor. Both untouched controls
  stayed within their floors. The branch is held, and #1636
  records its complete comparison. A standalone Sail test
  command missed the SQL feature used by existing tests.
  The full workspace enabled that feature and passed.
  [Comparison and samples](block-zero-1412-macos.md)

The eight sessions retained 26,730 query/projection pairs. Each
timed change or attribution has its protocol, preflight and
compressed raw samples. The final product and test tree matches
#1634, which passed formatting, strict Spark-package Clippy
and the full workspace with 3,345 passing tests, 3 skipped
tests and 249 targets.

## Apple Silicon, native macOS

Times are ns per input row above projection. A gap is the paired
Spark-minus-native difference. Each line uses the native floor
of its own session. Baseline and last readings come from separate
sessions. The linked comparisons give the paired changes used
for merge decisions. Integer readings come from #1633.
The last division readings are from the staging arm of #1635,
which retains the #1634 product change.

| Statement | ANSI | Baseline Spark / native | Baseline gap / floor | Last Spark / native | Last gap / floor | Last Mac status |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| TRY_MULTIPLY | Off | 12.970 / 2.583 | +10.280 / 0.209 | 1.148 / 0.626 | +0.512 / 0.011 | Open gap |
| TRY_MULTIPLY | On | 13.040 / 2.583 | +10.416 / 0.209 | 1.137 / 0.626 | +0.506 / 0.011 | Open gap |
| Multiply (*) | Off | 2.465 / 2.531 | -0.093 / 0.304 | 0.558 / 0.623 | -0.067 / 0.035 | Faster |
| Multiply (*) | On | 13.092 / 2.531 | +10.384 / 0.304 | 1.137 / 0.623 | +0.516 / 0.035 | Open gap |
| Add (+) | Off | 2.194 / 2.343 | -0.166 / 0.267 | 0.492 / 0.564 | -0.071 / 0.008 | Faster |
| Add (+) | On | 12.446 / 2.343 | +10.103 / 0.267 | 0.993 / 0.564 | +0.432 / 0.008 | Open gap |
| TRY_SUBTRACT | Off | 12.298 / 2.363 | +9.936 / 0.479 | 0.988 / 0.566 | +0.427 / 0.015 | Open gap |
| TRY_SUBTRACT | On | 12.277 / 2.363 | +9.915 / 0.479 | 0.998 / 0.566 | +0.438 / 0.015 | Open gap |
| TRY_ADD | Off | 12.293 / 2.327 | +9.924 / 0.477 | 0.999 / 0.565 | +0.438 / 0.015 | Open gap |
| TRY_ADD | On | 12.218 / 2.327 | +9.902 / 0.477 | 1.014 / 0.565 | +0.449 / 0.015 | Open gap |
| Subtract (-) | Off | 2.389 / 2.452 | -0.154 / 0.966 | 0.491 / 0.562 | -0.077 / 0.015 | Faster |
| Subtract (-) | On | 12.363 / 2.452 | +9.895 / 0.966 | 0.984 / 0.562 | +0.416 / 0.015 | Open gap |
| DECIMAL division with ROUND | Off | 21.375 / 19.514 | +1.972 / 32.017 | - / - | - / - | Baseline within floor |
| DECIMAL division with ROUND | On | 21.496 / 19.514 | +2.357 / 32.017 | - / - | - / - | Baseline within floor |
| HEX | Off | 10.055 / 8.233 | +1.880 / 10.533 | - / - | - / - | Baseline within floor |
| HEX | On | 10.140 / 8.233 | +1.973 / 10.533 | - / - | - / - | Baseline within floor |
| TRY_SUM | Off | 0.778 / 0.381 | +0.403 / 0.532 | - / - | - / - | Baseline within floor |
| TRY_SUM | On | 0.775 / 0.381 | +0.405 / 0.532 | - / - | - / - | Baseline within floor |
| Divide (/) | Off | 2.115 / 1.733 | +0.384 / 1.995 | 1.870 / 1.722 | +0.146 / 0.011 | Open gap |
| Divide (/) | On | 2.062 / 1.733 | +0.333 / 1.995 | 1.811 / 1.722 | +0.091 / 0.011 | Open gap |
| NEGATIVE | Off | 0.209 / 0.238 | -0.028 / 0.684 | - / - | - / - | Baseline within floor |
| NEGATIVE | On | 0.270 / 0.238 | +0.035 / 0.684 | - / - | - / - | Baseline within floor |
| BITMAP_BUCKET_NUMBER | Off | 12.874 / 12.870 | +0.021 / 13.630 | - / - | - / - | Baseline within floor |
| BITMAP_BUCKET_NUMBER | On | 12.857 / 12.870 | -0.013 / 13.630 | - / - | - / - | Baseline within floor |
| SHIFTRIGHTUNSIGNED | Off | 1.182 / 1.782 | -0.620 / 2.862 | - / - | - / - | Baseline within floor |
| SHIFTRIGHTUNSIGNED | On | 1.193 / 1.782 | -0.609 / 2.862 | - / - | - / - | Baseline within floor |
| PMOD | Off | 1.739 / 2.923 | -1.198 / 4.820 | - / - | - / - | Baseline within floor |
| PMOD | On | 1.733 / 2.923 | -1.190 / 4.820 | - / - | - / - | Baseline within floor |
| Unsigned right shift (>>>) | Off | 2.384 / 13.413 | -11.043 / 14.896 | - / - | - / - | Baseline within floor |
| Unsigned right shift (>>>) | On | 2.400 / 13.413 | -11.043 / 14.896 | - / - | - / - | Baseline within floor |

## Remaining differences

- Floating division remains 0.146 ns above native in ANSI off
  and 0.091 ns in ANSI on against a 0.011 ns floor. The optimized
  casts still feed NULLIF in ANSI off and a validity-aware
  Boolean mask check in ANSI on. These zero policies are required
  for Spark and the two alternative checks did not meet the gate.

- The checked integer gap remains 0.416 to 0.516 ns per input
  row. Checked Spark execution keeps the overflow flag and
  NULL handling, and can
  revisit a flagged batch to emit the first error or TRY NULLs.
  The native reference wraps. The round addressed both observed
  selection and checked-kernel work.
- DECIMAL division with ROUND, TRY_SUM, HEX, BITMAP_BUCKET_NUMBER,
  PMOD, negation and unsigned shifts stay within their Mac
  baseline floors. The scoped differences for these cells are
  not resolvable on Apple Silicon at the floors in the table.
- Sail's `hex_non_byte_inputs_keep_native_udf_selection` in
  `vendor/sail/crates/sail-plan/src/function/scalar/math.rs`
  asserts that the resolver returns exactly `math_fn::hex(value)`
  in both ANSI modes for NULL, Boolean, signed and unsigned
  integers, three float widths, four decimal widths and Date32.
  It protects the native UDF selection and the original argument.
  `tests/hex.rs::hex_matches_spark` separately checks executed
  values and types against the two committed Spark captures.
  The numeric HEX gaps stay within the 10.533 ns Mac baseline
  floor, so the formatter stays on its existing route.

The Linux x86 confirmation remains open under #1412.
