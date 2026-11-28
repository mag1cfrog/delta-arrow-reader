# SLICE field and ordered-error adapters on macOS (#1410)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Bypassing the runtime field wrapper on this nullable-element input
changed Spark SLICE by +0.030 and -0.010 ns per row, within the
respective A/A floors of 0.281 and 0.225 ns. The field effect is
not resolvable on Apple Silicon. Bypassing the ordered-error
interface changed Spark by +0.168 ns with ANSI off, above its
0.121 ns floor, and by +0.129 ns with ANSI on, within its 0.447 ns
floor. Both staging arms ran within their session's native floor
in both ANSI modes. Neither adapter build supplies a faster path
for this staging case.

The [committed protocol](../macos_rounds/1410-slice-adapters.md)
uses the same List(Int64) rows and positive scalar boundaries
in both experiments. The proof selects the runtime field case
whose input elements are nullable. Restoring a required field
and planning the output schema are outside this workload. The
ordered-error trial leaves the native kernel and that field
adapter intact.

## Apple Silicon, native macOS field adapter

Times in both tables are ns per input row above projection. Each
paired change is the median of nine block differences. A/A uses
two further staging arms in the same session.

| Mode | Staging | Isolated build | Paired change | A/A floor | Result |
| --- | ---: | ---: | ---: | ---: | --- |
| native | 21.672 | 21.835 | +0.114 | 0.095 | build-layout shift |
| spark-off | 21.633 | 21.581 | +0.030 | 0.281 | within floor |
| spark-on | 21.614 | 21.607 | -0.010 | 0.225 | within floor |

The native flag of +0.113584 ns against a 0.094771 ns floor is a
build-layout shift. The [linked comparison](slice-1410-macos-field-control-layout.json)
matched 21 routines and 8,986 normalized instructions
in the native query, including the array slice dispatch, list kernel,
coordinate plan and buffer work. The checked state layouts match.
The ArraySlice state is 96 bytes at eight-byte alignment.

## Apple Silicon, native macOS ordered-error interface

| Mode | Staging | Isolated build | Paired change | A/A floor | Result |
| --- | ---: | ---: | ---: | ---: | --- |
| native | 21.665 | 21.604 | -0.016 | 1.492 | within floor |
| spark-off | 21.560 | 21.761 | +0.168 | 0.121 | slower |
| spark-on | 21.621 | 21.750 | +0.129 | 0.447 | within floor |

The ANSI-off slowdown belongs to the changed Spark execution path.
In both ANSI modes the unchanged staging call uses the ordered-error
protocol, and the isolated build uses ordinary evaluation for this
safe column and literal-bound shape.

## Validation and samples

The [field preflight](slice-1410-macos-field-preflight.json) and
[row-error preflight](slice-1410-macos-row-errors-preflight.json) confirm all one
million rows, executed types and displayed plans, with native agreement
in both ANSI modes. The two isolated source overlays were built from
`8d71062d`, which matches the product and test inputs of staging
`31f8d79b`. Neither overlay changes product files on staging.
Formatting, Clippy and all 3,337 workspace tests on those product and
test inputs passed, with three skipped.

The [field samples](slice-1410-macos-field-samples.jsonl.gz) and the
[row-error samples](slice-1410-macos-row-errors-samples.jsonl.gz) contain 108
successful processes and 972 retained pairs per session. The
[field calculations](slice-1410-macos-field-comparisons.json) and
[row-error calculations](slice-1410-macos-row-errors-comparisons.json) include
the same-session native gaps. The Mac stayed on mains power and in
High Power mode. The benchmark main thread and its workers verified
user-interactive QoS.

## Apple Silicon, native macOS round selection

The #1560 baseline placed all eighteen configurations within
their own floors. The table records those baseline values, in
ns per input row above projection. The two SLICE tables above
are separate same-session adapter diagnostics.

| Function | ANSI | Spark | Native | Gap | Floor |
| --- | --- | ---: | ---: | ---: | ---: |
| `array_max` | off | 5.181 | 5.673 | -0.507 | 8.271 |
| `array_max` | on | 5.188 | 5.673 | -0.493 | 8.271 |
| `array_min` | off | 5.058 | 5.512 | -0.456 | 7.619 |
| `array_min` | on | 5.042 | 5.512 | -0.470 | 7.619 |
| `arrays_overlap` | off | 6.963 | 18.027 | -11.076 | 21.475 |
| `arrays_overlap` | on | 6.966 | 18.027 | -11.079 | 21.475 |
| `flatten` | off | 1.560 | 0.893 | 0.661 | 2.383 |
| `flatten` | on | 1.555 | 0.893 | 0.658 | 2.383 |
| `sequence` | off | 20.092 | 9.864 | 10.206 | 13.778 |
| `sequence` | on | 20.345 | 9.864 | 10.485 | 13.778 |
| `slice` | off | 21.695 | 21.804 | -0.054 | 24.331 |
| `slice` | on | 21.809 | 21.804 | -0.034 | 24.331 |
| `element_at` | off | 2.936 | 11.986 | -9.042 | 12.563 |
| `element_at` | on | 2.939 | 11.986 | -9.029 | 12.563 |
| `try_element_at` | off | 2.930 | 11.974 | -9.046 | 12.351 |
| `try_element_at` | on | 2.920 | 11.974 | -9.052 | 12.351 |
| `vector_inner_product` | off | 9.458 | 22.220 | -12.764 | 42.516 |
| `vector_inner_product` | on | 9.499 | 22.220 | -12.720 | 42.516 |

The remaining historical SEQUENCE, SLICE and FLATTEN gaps are not
resolvable on Apple Silicon in the frozen baseline. SLICE also
stayed within its native floor in both isolated sessions. This
round leaves the staging paths in place. The issue remains open
for Linux x86 confirmation.
