# INLINE_OUTER and INLINE attribution (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The release probe ran on the product tree merged in #1618.
Preflight matched every decoded row, executed type and physical plan
with that release in native and both ANSI modes. Each case starts
with 1,000,000 rows. INLINE_OUTER returns 1,000,000 and INLINE returns
937,500. The fixture stores one child position per input row,
including under NULL parents. The native references project the
known child directly, with a parent validity filter for INLINE.
Neither native plan reaches the probed phases.

## Apple Silicon, native macOS

All times are ns per input row. Each entry is the median followed by
its A/A floor in parentheses. The inclusive phases overlap their
component phases.

| Function | Mode | Query minus projection | Unnest batch (inclusive) | List lengths | Child flatten | Repeat indices | Repeat columns |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| INLINE_OUTER | Native | 0.047 (0.002) | 0.000 (0.000) | 0.000 (0.000) | 0.000 (0.000) | 0.000 (0.000) | 0.000 (0.000) |
| INLINE_OUTER | ANSI off | 12.742 (0.221) | 10.352 (0.204) | 1.676 (0.011) | 5.916 (0.108) | 2.079 (0.005) | 0.487 (0.066) |
| INLINE_OUTER | ANSI on | 12.739 (0.051) | 10.343 (0.049) | 1.676 (0.020) | 5.912 (0.045) | 2.079 (0.003) | 0.488 (0.013) |
| INLINE | Native | 1.658 (0.035) | 0.000 (0.000) | 0.000 (0.000) | 0.000 (0.000) | 0.000 (0.000) | 0.000 (0.000) |
| INLINE | ANSI off | 8.986 (0.391) | 8.895 (0.366) | 1.751 (0.061) | 4.430 (0.168) | 2.060 (0.044) | 0.466 (0.061) |
| INLINE | ANSI on | 8.995 (0.130) | 8.908 (0.120) | 1.752 (0.031) | 4.434 (0.067) | 2.060 (0.021) | 0.469 (0.073) |

| Function | Mode | Outer CASE (inclusive) | Outer emptiness | STRUCT field projection |
| --- | --- | ---: | ---: | ---: |
| INLINE_OUTER | ANSI off | 1.927 (0.030) | 1.211 (0.020) | 0.069 (0.010) |
| INLINE_OUTER | ANSI on | 1.927 (0.006) | 1.212 (0.003) | 0.070 (0.003) |
| INLINE | ANSI off | 0.000 (0.000) | 0.000 (0.000) | 0.053 (0.008) |
| INLINE | ANSI on | 0.000 (0.000) | 0.000 (0.000) | 0.053 (0.007) |

The Spark plans execute the field projection, unnest and each inner
unnest phase 123 times per retained query, covering 1,000,000 input
rows. INLINE_OUTER also executes the CASE 123 times. The emptiness UDF
records 246 calls covering 1,000,123 rows. The counts agree across every
retained query and both ANSI modes.

- **General list expansion for aligned singleton children.** Unnest
  costs 10.343 to 10.352 ns for INLINE_OUTER and 8.895 to 8.908 ns for
  INLINE. That is about 82% of the instrumented INLINE_OUTER gap. The
  INLINE phase exceeds the 7.33 ns query-minus-projection gap,
  which subtracts a separate projection and native execution. The generic path makes length
  and take-index arrays, then takes both the list children and the
  pass-through id column. A guarded path can use the aligned child
  positions and parent validity directly.
- **Empty-list detection and CASE for INLINE_OUTER columns.** The
  CASE costs 1.927 ns in each mode, about 15% of the instrumented
  gap. The emptiness UDF inside it costs 1.211 to 1.212 ns. A plain
  list column can set empty parent slots to NULL in one pass.

The field projection costs 0.053 to 0.070 ns per row, including clock
overhead, under 1% of either gap. The archived field candidate is
already merged. The dominant remaining work is in unnest and the
outer CASE.

The clocks add overhead. They identify where work runs and do not
predict a candidate's gain. The session used nine reversed blocks,
108 processes and 972 retained pairs. The
[protocol](../macos_rounds/1411-generator-profile.md) was committed
at `393ead470ac9a44710b6c48038ec4919819a4377` before measurement.

- [Preflight and executable receipt](inline-generators-1411-macos-attribution-preflight.json)
- [Phase medians and floors](inline-generators-1411-macos-attribution-phases.json)
- [Compressed samples and phase snapshots](inline-generators-1411-macos-attribution-samples.jsonl.gz)

The product and test inputs match #1618, where formatting, strict
Spark-package Clippy and the full workspace passed.
