# Literal UTC conversion attribution on Apple Silicon (#1409)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The current #1560 baseline lists TO_UTC_TIMESTAMP, FROM_UTC_TIMESTAMP
and CONVERT_TIMEZONE as slower than their native references on the
three literal UTC statements. This probe uses those committed
million-row inputs. TO_UTC_TIMESTAMP and FROM_UTC_TIMESTAMP have
the same physical Spark conversion expression. CONVERT_TIMEZONE
uses the separate #1555 lazy identity route.

The [manifest](1409-literal-utc-profile.json) pins staging and the
existing function SQL. The [adapter](literal_utc_profile_1409.py)
builds Rust 1.96.0 release with scratch clocks. Before timing,
require exact Spark/native rows and executed types and agreement
with the uninstrumented #1603 release on complete decoded rows,
executed types, physical plans and source coverage in each mode.

For the UTC shifts, time the ConvertTz call, its nested strict
output tag cast, and the physical casts outside the call. For
CONVERT_TIMEZONE, time preparation of the lazy arguments, the
timestamp lambda, the timestamp-to-NTZ call inside the lambda
and the final array extraction. Record which phases the
physical plan actually reaches and the number of input rows.

Use mains power, High Power mode and `caffeinate`. The main
thread and all benchmark workers set and verify user-interactive
QoS. CPU pinning, the Linux address-space limit and peak RSS are
omitted. Check for other builds and benchmarks before each process.

Run two A/A arms of the instrumented staging release for each
case in native and both ANSI modes. Use nine reversed blocks,
one warm-up and nine retained query/projection pairs per process.
Cap a process at 130 seconds and the session at 90 minutes.
Commit all emitted samples and phase snapshots.

Report query-minus-projection medians and phase costs in ns per
input row. Report the A/A floor for every observed phase.
A phase can support attribution only when it executes in every
retained sample and exceeds its floor. The clocks are nested
and include probe overhead. Keep the #1560 uninstrumented
numbers separate from the probe. No candidate is judged by this run.
