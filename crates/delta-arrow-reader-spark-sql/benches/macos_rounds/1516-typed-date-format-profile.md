# Typed UTC DATE_FORMAT attribution on Apple Silicon (#1516)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [source review](../reports/functions-1516-macos-restricted.md)
found that the typed DATE_FORMAT input uses one UTC metadata value
for the entire array. Spark's pattern is `yyyy-MM-dd`. The native
statement interprets that pattern as Chrono text. This session
times only Spark against its own projection and A/A arms.

The [manifest](1516-typed-date-format-profile.json) pins current staging
and the original million-row statement. The [adapter](typed_date_format_profile_1516.py)
builds a native Rust 1.96.0 release with scratch clocks for the typed
microsecond formatter and its nested UTC metadata work. Before timing,
require exact complete Spark results, executed types, source guards and
physical plans against the uninstrumented #1603 release in both ANSI
modes. The preflight also records the native output digest to confirm
the existing pattern difference.

Use mains power, High Power mode and `caffeinate`. The main thread and
all benchmark workers set and verify user-interactive QoS. Linux CPU
pinning, the address-space limit and peak RSS are omitted. Check for
other builds and benchmarks before each process.

Run two A/A arms of the instrumented staging binary for each Spark
mode in nine reversed blocks. Keep nine query/projection pairs after
warm-up. Cap each process at 130 seconds and the session at one hour.
Commit every emitted sample and phase snapshot.

Report per-process phase medians and their two-arm A/A floors in ns
per input row. Record the number of calls to the typed array formatter
and the number of UTC metadata resolutions. Repeated UTC resolution
qualifies for a candidate if the typed route is observed in all
retained samples and its nested cost exceeds its floor in both ANSI
modes. Otherwise record the observed route and costs. The clocks
include probe overhead. The candidate will use the uninstrumented
query-minus-projection metric and compare only the two Spark builds.
