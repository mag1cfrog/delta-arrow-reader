# Checked calendar conversion attribution (#1409)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Profile the six committed Los Angeles and fixed-offset statements in
both ANSI modes. They use the corrected Spark path and have no native
equivalent in this harness. This session uses the #1609 release source
and measures the calendar route after direct UTC tagging. The
[session pins](1409-calendar-conversion-profile.json) identify the
source, statement manifest, evidence and Rust 1.96.0 release recipe.

Measure the checked conversion, fixed-offset fallible collection and
named-zone calendar collection around full batches. Sample individual
calendar projections when the input microseconds have residue 0
modulo 257. Sample Los Angeles offset lookups and local-time
resolution at residue 1. With a lookup sample in a different row,
its clock does not enter a projection sample. Run an empty timer
at each sampled point. Report the call counts, raw elapsed costs and
empty-clock-adjusted costs. The projection includes necessary
calendar arithmetic. The lookup phases include the resolver work on
the sampled rows. Read the release instructions to identify the
fallible result handling within those paths. Keep nested and sampled
costs separate from whole-batch clock readings.

Require one million full decoded rows and the same executed types
in each ANSI mode as the sealed #1609
[preflight](../reports/time-conversions-1409-macos-utc-output-tag-preflight.json).
Allow five minutes per process and thirty minutes for all preflight.
A failed preflight stops before timing. Failed timed processes and
their emitted records stay in the archive.

Use mains power, High Power mode, sleep prevention and verified
user-interactive QoS on each benchmark thread. Omit Linux CPU pinning,
the address-space limit and peak RSS. Check for concurrent builds or
benchmarks before each process. Use two arms of the same instrumented
release, nine reversed blocks and the frozen nine retained query and
projection pairs per process. Bound the session to 216 processes, up
to 130 seconds each and 90 minutes overall.

Use the #1560 A/A floor for each phase. The evidence names a cause
when the phase executes in the stated route, its measured cost
exceeds its floor, and the source and released instructions identify
the operations. Report other phase differences as not resolvable on
Apple Silicon. This session attributes work. Subsequent paired
release comparisons decide candidate merges.
