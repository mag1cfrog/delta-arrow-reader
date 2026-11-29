# Whole-batch integer overflow flag on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Merge the candidate. All nine target cells improve beyond their paired floors. Multiplication
saves 0.284 to 0.298 ns per input row, and addition and subtraction
save 0.063 to 0.080 ns. All nine controls are within their floors.

The candidate computes wrapping values and one overflow flag over
equal-length arrays of the same signed integer width. The original
checked route handles a flagged batch, including an overflow masked
by NULL. Both validity masks and the original zero storage under
NULL are preserved. Scalar and unsupported inputs use the original
path.

## Apple Silicon, native macOS

Times are ns per input row above projection. Paired changes and
native gaps are medians of within-block differences. Each floor uses
the two staging A/A arms of this session.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| TRY_MULTIPLY | Native | 0.629 | 0.626 | -0.001 | 0.011 | within floor |
| TRY_MULTIPLY | ANSI off | 1.432 | 1.148 | -0.284 | 0.010 | faster |
| TRY_MULTIPLY | ANSI on | 1.431 | 1.137 | -0.298 | 0.020 | faster |
| MULTIPLY (*) | Native | 0.629 | 0.623 | -0.006 | 0.035 | within floor |
| MULTIPLY (*) | ANSI off | 0.561 | 0.558 | -0.002 | 0.006 | within floor |
| MULTIPLY (*) | ANSI on | 1.434 | 1.137 | -0.292 | 0.018 | faster |
| ADD (+) | Native | 0.567 | 0.564 | -0.003 | 0.008 | within floor |
| ADD (+) | ANSI off | 0.490 | 0.492 | +0.005 | 0.019 | within floor |
| ADD (+) | ANSI on | 1.060 | 0.993 | -0.065 | 0.056 | faster |
| TRY_SUBTRACT | Native | 0.570 | 0.566 | -0.004 | 0.015 | within floor |
| TRY_SUBTRACT | ANSI off | 1.061 | 0.988 | -0.080 | 0.017 | faster |
| TRY_SUBTRACT | ANSI on | 1.061 | 0.998 | -0.065 | 0.014 | faster |
| TRY_ADD | Native | 0.568 | 0.565 | -0.002 | 0.015 | within floor |
| TRY_ADD | ANSI off | 1.061 | 0.999 | -0.073 | 0.022 | faster |
| TRY_ADD | ANSI on | 1.064 | 1.014 | -0.063 | 0.012 | faster |
| SUBTRACT (-) | Native | 0.566 | 0.562 | -0.004 | 0.015 | within floor |
| SUBTRACT (-) | ANSI off | 0.493 | 0.491 | -0.000 | 0.016 | within floor |
| SUBTRACT (-) | ANSI on | 1.060 | 0.984 | -0.077 | 0.013 | faster |

| Statement | ANSI mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| TRY_MULTIPLY | ANSI off | +0.804 | +0.512 | 0.011 |
| TRY_MULTIPLY | ANSI on | +0.801 | +0.506 | 0.011 |
| MULTIPLY (*) | ANSI off | -0.067 | -0.067 | 0.035 |
| MULTIPLY (*) | ANSI on | +0.805 | +0.516 | 0.035 |
| ADD (+) | ANSI off | -0.076 | -0.071 | 0.008 |
| ADD (+) | ANSI on | +0.491 | +0.432 | 0.008 |
| TRY_SUBTRACT | ANSI off | +0.493 | +0.427 | 0.015 |
| TRY_SUBTRACT | ANSI on | +0.498 | +0.438 | 0.015 |
| TRY_ADD | ANSI off | +0.494 | +0.438 | 0.015 |
| TRY_ADD | ANSI on | +0.499 | +0.449 | 0.015 |
| SUBTRACT (-) | ANSI off | -0.067 | -0.077 | 0.015 |
| SUBTRACT (-) | ANSI on | +0.494 | +0.416 | 0.015 |

All outcomes matched across releases and with native for six
one-million-row statements in both ANSI modes. The ten frozen
BIGINT boundary statements matched values, executed types and exact
failures. A focused SQL differential checked all four widths, two
overflow directions, first, middle and last positions, safe limits,
NULLs on either side, sliced bitmaps and both ANSI modes. It
compared against the existing checked, row-wise TRY and wrapping
behavior. Formatting, strict Spark-package Clippy and the full
workspace passed with 3,344 passing tests, 3 skipped tests and
249 targets.

The [protocol](../macos_rounds/1412-batch-overflow.md)
was committed at `9d4b0316468f56ca6edeca10fef91b784ded1771`
before timing. All 648 processes completed with 5,832 retained
query/projection pairs.

- [Preflight and release receipts](batch-overflow-1412-macos-preflight.json)
- [Exact paired estimates and native gaps](batch-overflow-1412-macos-comparisons.json)
- [Compressed raw samples](batch-overflow-1412-macos-samples.jsonl.gz)
