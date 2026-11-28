# Typed UTC DATE_FORMAT attribution on macOS (#1516)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The typed formatter resolves the same UTC metadata once per non-NULL
row. The nested clock measures 73.704 / 72.662 ns per input row in
ANSI off / on, about 26% of the instrumented formatter cost.
Both measurements exceed their A/A floors.

The [protocol](../macos_rounds/1516-typed-date-format-profile.md)
pins staging `6f3e1713` and the committed million-row statement.
The input field is `Timestamp(Microsecond, Some("UTC"))`. Each
valid timestamp is on January 1, 2020 UTC. The row audit checked
every id, 62,500 NULLs and 937,500 instances of `2020-01-01`.
The instrumented and uninstrumented releases have identical Spark
rows, executed types, source guards and physical plans in both modes.

Native treats `yyyy-MM-dd` as literal Chrono text. At id 1 Spark
returns `2020-01-01` and native returns `yyyy-MM-dd`. This source-only
case uses Spark projection and A/A arms.

**Apple Silicon, native macOS.** Probe median / A/A floor in ns
per input row. UTC resolution is nested in the typed formatter.

| Phase | Spark ANSI off | Spark ANSI on |
| --- | ---: | ---: |
| Typed microsecond formatter | 277.552 / 5.253 | 276.823 / 5.746 |
| UTC metadata resolution | 73.704 / 3.011 | 72.662 / 2.529 |

Each retained query makes 123 typed formatter calls and 937,500 UTC
resolutions. Both parsers and the abbreviation lookup see constant
array metadata. The candidate can prepare the zero offset, zone name
and abbreviation once for that typed path and keep row conversion
and formatting unchanged. The probe clocks include overhead.

Nine reversed A/A blocks completed 36 processes and 324 retained
query/projection pairs and phase snapshots. Formatting, strict
root-package Clippy and the full Spark workspace suite passed on
identical product and test inputs at `5da5ce01`.

- [Exact preflight and independent expected results](typed-date-format-1516-macos-profile-preflight.json)
- [Phase medians, floors and calls](typed-date-format-1516-macos-profile-phases.json)
- [Compressed raw samples and phase snapshots](typed-date-format-1516-macos-profile-samples.jsonl.gz)
