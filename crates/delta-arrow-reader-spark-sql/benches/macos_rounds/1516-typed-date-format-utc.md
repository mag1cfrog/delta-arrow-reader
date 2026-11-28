# Prepared UTC metadata for typed DATE_FORMAT (#1516)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [profile](../reports/typed-date-format-1516-macos-profile.md)
counted 937,500 repeated UTC resolutions in each million-row typed
DATE_FORMAT query. The candidate prepares the zero offset, zone name
and abbreviation once per UTC microsecond array for scalar patterns.
Timestamp conversion and formatting still run in order for each
non-NULL value. Other types and patterns use the existing routes.

The [manifest](1516-typed-date-format-utc.json) pins the two native
Rust 1.96.0 releases and the original function manifest. The staging
binary is the sealed #1603 candidate. Staging product inputs still
match it. Both builds use the same driver overlay.

Time the DATE_FORMAT target in both ANSI modes. Native interprets
its pattern as literal Chrono text, so the target uses Spark
projection and A/A arms. Also time the existing FROM_UNIXTIME
statement from the same harness in all three modes. It shares the
formatter dispatcher and takes the timestamp-second route. It serves
as a control for this change.

Before timing, require exact complete output, executed types,
physical plans and source guards for the two statements across the
releases. Require full source coverage of the committed
million-row fixtures and the established native pattern difference
for DATE_FORMAT. Require Spark/native agreement for FROM_UNIXTIME.
The focused differential covers the general formatter's values,
NULLs, date bounds, zone displays and timestamp conversion errors.

Follow the [paired protocol](1516-exact-percentile-frame.md) for
the power and thread controls, nine reversed blocks, nine retained
samples and two staging A/A arms per cell. This session has 180
processes with 130-second per-process and 90-minute total bounds.
Use the same query-minus-projection metric, paired median and
A/A floor. Commit every emitted raw sample.

Merge only if the target is faster beyond its floor in at least
one ANSI mode and slower in neither. Confirm from the typed route
and differential that the repeated UTC resolution is gone. A
flagged untouched control requires matching normalized executed
routines and state layouts to qualify as a build-layout shift.
Hold for a remaining slowdown, incomplete session, failed
differential or failed workspace gate. Exclude any statement
whose preflight failed.
