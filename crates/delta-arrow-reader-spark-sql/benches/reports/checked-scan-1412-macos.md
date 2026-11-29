# Checked arithmetic over proven scan operands on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The checked and TRY operators now let the arithmetic kernel
combine validity when the planner proves both operands are scan
columns or safe widening casts. The earlier profile measured
2.661 to 2.667 ns per row in batch filtering and 0.526 to 0.534 ns
in scattering. The new route removes those stages. The existing
selection still protects fallible right operands.

All nine target cells improve beyond their paired floors. The
six native controls and three ANSI-off wrapping operators are
within their respective floors.

## Apple Silicon, native macOS

Times are ns per input row above projection. Paired changes and
native gaps are medians of within-block differences.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| TRY_MULTIPLY | Native | 0.625 | 0.627 | +0.006 | 0.037 | within floor |
| TRY_MULTIPLY | ANSI off | 3.844 | 1.428 | -2.411 | 0.035 | faster |
| TRY_MULTIPLY | ANSI on | 3.849 | 1.430 | -2.416 | 0.136 | faster |
| MULTIPLY (*) | Native | 0.625 | 0.627 | -0.001 | 0.029 | within floor |
| MULTIPLY (*) | ANSI off | 0.559 | 0.560 | -0.000 | 0.017 | within floor |
| MULTIPLY (*) | ANSI on | 3.843 | 1.432 | -2.409 | 0.037 | faster |
| ADD (+) | Native | 0.563 | 0.568 | +0.005 | 0.012 | within floor |
| ADD (+) | ANSI off | 0.485 | 0.495 | -0.001 | 0.026 | within floor |
| ADD (+) | ANSI on | 3.751 | 1.059 | -2.691 | 0.107 | faster |
| TRY_SUBTRACT | Native | 0.569 | 0.569 | -0.002 | 0.039 | within floor |
| TRY_SUBTRACT | ANSI off | 3.764 | 1.057 | -2.701 | 0.092 | faster |
| TRY_SUBTRACT | ANSI on | 3.754 | 1.061 | -2.688 | 0.045 | faster |
| TRY_ADD | Native | 0.563 | 0.566 | +0.002 | 0.038 | within floor |
| TRY_ADD | ANSI off | 3.759 | 1.059 | -2.704 | 0.042 | faster |
| TRY_ADD | ANSI on | 3.763 | 1.065 | -2.694 | 0.187 | faster |
| SUBTRACT (-) | Native | 0.568 | 0.562 | -0.005 | 0.012 | within floor |
| SUBTRACT (-) | ANSI off | 0.492 | 0.491 | +0.004 | 0.028 | within floor |
| SUBTRACT (-) | ANSI on | 3.757 | 1.063 | -2.695 | 0.162 | faster |

Checked multiplication remains about 0.8 ns per row above
native. Checked addition and subtraction remain about 0.5 ns
above native. Those differences are resolved at this session's
native A/A floors.

| Statement | ANSI mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| TRY_MULTIPLY | ANSI off | +3.219 | +0.802 | 0.037 |
| TRY_MULTIPLY | ANSI on | +3.226 | +0.802 | 0.037 |
| MULTIPLY (*) | ANSI off | -0.068 | -0.068 | 0.029 |
| MULTIPLY (*) | ANSI on | +3.218 | +0.805 | 0.029 |
| ADD (+) | ANSI off | -0.073 | -0.074 | 0.012 |
| ADD (+) | ANSI on | +3.185 | +0.493 | 0.012 |
| TRY_SUBTRACT | ANSI off | +3.193 | +0.489 | 0.039 |
| TRY_SUBTRACT | ANSI on | +3.186 | +0.492 | 0.039 |
| TRY_ADD | ANSI off | +3.193 | +0.497 | 0.038 |
| TRY_ADD | ANSI on | +3.199 | +0.495 | 0.038 |
| SUBTRACT (-) | ANSI off | -0.074 | -0.057 | 0.012 |
| SUBTRACT (-) | ANSI on | +3.199 | +0.497 | 0.012 |

All six statements matched across releases and with native in
both ANSI modes across 1,000,000 decoded rows and their executed
types. Ten stored boundaries matched in both modes, including six
exact ANSI overflow messages. The focused differential also
checked the physical route for a safe widening cast and a
computed cast whose error is masked by a NULL left operand.
Formatting, strict Spark-package Clippy and the full workspace
passed with 3,343 passing tests, 3 skipped tests and 249 targets.

The [protocol](../macos_rounds/1412-checked-scan-operands.md)
was committed at `8cd21bab43f82adf0ecb2d856c3a2cf0a8e811b8`
before timing. All 648 processes and 5,832 retained
query/projection pairs completed.

- [Selection profile](arithmetic-1412-macos-null-selection.md)
- [Preflight and release receipts](checked-scan-1412-macos-preflight.json)
- [Exact paired estimates and native gaps](checked-scan-1412-macos-comparisons.json)
- [Compressed raw samples](checked-scan-1412-macos-samples.jsonl.gz)
