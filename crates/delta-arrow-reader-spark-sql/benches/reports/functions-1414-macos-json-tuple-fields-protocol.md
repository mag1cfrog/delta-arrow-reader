# JSON_TUPLE literal field names (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. Staging product `a0d2ebdd` and candidate `9614820a`.

## Apple Silicon, native macOS

The staging profile measured 0.351 ns per input row preparing arguments
in each ANSI mode. The candidate supplies one entry per fitting Utf8
literal field name. It retains the original conversion if the broadcast
would exceed the signed offset range. Compare the original array route
and the literal route on valid, missing, malformed and NULL JSON, repeated
fields, nested values, empty batches and the oversized field boundary.

Use the frozen JSON_TUPLE statement in both ANSI modes. It is the only
statement in the function harness that calls this fork routine. The native
registry has no JSON_TUPLE reference. As a native control, use the frozen
CHARACTER_LENGTH query on its original string column in native DataFusion
and both Spark modes. Require identical full million-row outputs and
executed types across releases. Require Spark and native agreement on
the control. Exclude any case that fails the preflight.

Measure both release binaries and two staging A/A arms in turn. Alternate
order over nine blocks with nine retained samples per process. Limit each
process to 120 seconds and the full session to 60 minutes. Keep the Mac
on mains in High Power mode, prevent sleep and verify user-interactive
QoS on main and worker threads. The scheduler places threads on cores.
Omit Linux CPU pinning, the address-space limit and peak RSS. No other
build or timing runs during the session.

Use ns per input row above projection. For each cell, take the median of
the nine paired differences of process medians. The A/A floor is the
greatest of the absolute difference of arm medians and either arm's
half-range. Merge if at least one JSON_TUPLE mode is faster beyond its
floor, neither mode is slower, and every control passes. A control slower
beyond its floor passes only when the normalized executed instructions
and state layouts match across builds. Require the differential, native
result checks, formatting, strict Clippy, full Spark workspace tests and
review to pass. An incomplete run or a failed gate holds the branch.
