# UTC TIMESTAMP to TIMESTAMP_NTZ arrays (#1409)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [profile](../reports/time-conversions-1409-macos-literal-profile.md)
measured 36.107 and 36.093 ns per input row inside the TIMESTAMP-to-NTZ
coercion of the literal UTC CONVERT_TIMEZONE lambda. In a UTC session,
the stored microseconds already represent the local date-time. This
candidate shares the values and validity bitmap and returns an untagged
timestamp array. Scalars and other session zones use the existing
conversion.

The [pins](1409-utc-ntz-array.json) identify two Rust 1.96.0 native
release sources. The sealed #1609 candidate matches all product and
test inputs on staging. Both builds use the same
[function overlay](restricted_1516.py) and read the committed
[time conversion statements](../time_conversions_1409/manifest.json).

Run the focused old-calendar differential for a tagged slice with
NULLs and both BIGINT limits, an empty slice and both overflow modes.
Require the existing #1513 Spark 4.2.0 captures and the full workspace
to pass. Compare the complete one-million-row results and executed
types of each statement in both releases. The literal SQL cases must
also match native. The other cases use corrected Spark staging as their
reference. Exclude any failed preflight cell and hold the candidate.

Follow the [first paired protocol](1409-checked-utc-output-tag.md) for
power, QoS, preflight bounds, 21 cells, nine reversed blocks, paired
medians and A/A floors. The timed session is bounded to 756 processes
with 130 seconds per process and three hours overall. Keep every raw
sample emitted. A paired difference within the A/A floor is not
resolvable on Apple Silicon.

UTC CONVERT_TIMEZONE is the target. The Los Angeles and fixed-offset
CONVERT_TIMEZONE statements share the coercion and are affected
controls. The UTC shifts and the native references leave this coercion
out of their plans. Merge only if the target improves in at least one
ANSI mode and zero affected cells slow beyond the floor. For untouched
slower controls, compare the executed routines' normalized instructions
and state layouts. Matching code and state qualify as a build-layout
shift. Hold for a remaining slowdown, incomplete comparison, mismatch
or failed workspace gate.
