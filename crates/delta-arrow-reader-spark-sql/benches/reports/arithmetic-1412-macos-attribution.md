# Checked arithmetic attribution on macOS (#1412)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

This is the first probe of the remaining arithmetic costs after
the two archived replays. The release with clocks matches the
uninstrumented release on input and output counts, all decoded
rows, executed types and physical plans for each of seven cases.

## Apple Silicon, native macOS

Times and floors are ns per input row above projection. The
gap is the paired difference from native in the instrumented
session.

| Function | Mode | Query minus projection | A/A floor | Gap |
| --- | --- | ---: | ---: | ---: |
| TRY_MULTIPLY | Native | 0.627 | 0.008 | +0.000 |
| TRY_MULTIPLY | ANSI off | 3.823 | 0.027 | +3.193 |
| TRY_MULTIPLY | ANSI on | 3.827 | 0.120 | +3.198 |
| MULTIPLY | Native | 0.626 | 0.009 | +0.000 |
| MULTIPLY | ANSI off | 0.566 | 0.042 | -0.060 |
| MULTIPLY | ANSI on | 3.825 | 0.094 | +3.203 |
| ADD | Native | 0.570 | 0.042 | +0.000 |
| ADD | ANSI off | 0.491 | 0.018 | -0.082 |
| ADD | ANSI on | 3.740 | 0.045 | +3.168 |
| TRY_SUBTRACT | Native | 0.564 | 0.016 | +0.000 |
| TRY_SUBTRACT | ANSI off | 3.747 | 0.155 | +3.182 |
| TRY_SUBTRACT | ANSI on | 3.746 | 0.017 | +3.189 |
| TRY_ADD | Native | 0.568 | 0.016 | +0.000 |
| TRY_ADD | ANSI off | 3.742 | 0.055 | +3.175 |
| TRY_ADD | ANSI on | 3.747 | 0.041 | +3.178 |
| SUBTRACT | Native | 0.566 | 0.027 | +0.000 |
| SUBTRACT | ANSI off | 0.496 | 0.019 | -0.070 |
| SUBTRACT | ANSI on | 3.748 | 0.101 | +3.181 |
| DIVIDE | Native | 1.723 | 0.007 | +0.000 |
| DIVIDE | ANSI off | 2.122 | 0.015 | +0.400 |
| DIVIDE | ANSI on | 2.051 | 0.011 | +0.329 |

## Integer arithmetic

The checked ANSI operators and both modes of TRY invoke the
checked Arrow kernel for 937,500 rows in 123 calls per query.
Native and ANSI-off wrapping arithmetic evaluate their binary
expressions on all 1,000,000 rows. The nullable Spark input
first passes through physical selection of the non-NULL left
operand. The TRY overflow fallback has no calls on the timed
fixture.

| Statement | Checked or TRY UDF | Checked kernel | Native binary expression | Spark checked cast |
| --- | ---: | ---: | ---: | ---: |
| Multiply and TRY_MULTIPLY | 0.424-0.425 | 0.418-0.419 | 0.566-0.567 | 0.156-0.157 |
| Add and TRY_ADD | 0.346-0.347 | 0.340 | 0.508-0.510 | 0.156-0.157 |
| Subtract and TRY_SUBTRACT | 0.346-0.347 | 0.340-0.341 | 0.506 | 0.156-0.159 |

The checked kernel is 11% to 13% of the measured native gap
and almost the entire UDF envelope. It is too small to explain
the rest by itself. The source route filters the input for the
right argument and scatters results into the original rows.
A separate probe will measure these stages before proposing
a change to them. The scoped whole-batch overflow candidate
still addresses the checked kernel.

## Floating division

| Mode | Physical binary | Inclusive casts | Zero-divisor test | NULLIF invocation |
| --- | ---: | ---: | ---: | ---: |
| Native | 1.662 (0.007) | 1.403 (0.007) | | |
| ANSI off | 2.148 (0.012) | 1.975 (0.014) | | 0.204 (0.003) |
| ANSI on | | 1.753 (0.009) | 0.157 (0.002) | |

Each number is followed by its A/A floor. The physical cast
clock overlaps NULLIF with ANSI off. Spark executes three casts
per batch, including the explicit BIGINT cast of the divisor,
where native executes two. The checked division UDF costs
0.407 ns in ANSI mode, including the 0.157 ns zero test. The
zero test is about 48% of that mode's 0.329 ns paired gap. The
cast totals rise by 0.350 ns with ANSI on and 0.572 ns with
ANSI off before accounting for the nested NULLIF call. These
inclusive phases have different scopes from the paired gap.

The source plan and probe name two places for a bounded change.
The checked branch materializes a Boolean mask to find a visible
zero. Both modes convert the INT divisor through BIGINT before
DOUBLE, with NULLIF on the intermediate value in ANSI off.

The [protocol](../macos_rounds/1412-arithmetic-profile.md)
was committed at `e40a17b6448efeeb883a25918a33d0526e2f1f14` before measurement.
All 378 processes and 3,402 retained pairs completed.
Formatting, strict Spark-package Clippy and the full workspace
passed on the matching uninstrumented product and test inputs.

- [Preflight and release receipt](arithmetic-1412-macos-attribution-preflight.json)
- [All phase medians and A/A floors](arithmetic-1412-macos-attribution-phases.json)
- [Compressed raw samples and phase snapshots](arithmetic-1412-macos-attribution-samples.jsonl.gz)
