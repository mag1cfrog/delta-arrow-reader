# Archived result projection aliases on macOS (#1413)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [original trial](../reports/functions-1413-result-aliases.md)
was held because no statement met the original rule in both ANSI
modes. RIGHT and ROW_NUMBER met it in ANSI on only. This replay
preserves the archived product and test hunks.

The candidate can name the existing top projection directly when
its fields and schema metadata match and it does not preserve a
row-error prefix. The archived differential checks both ANSI
modes, repeated names, NULLs, empty rows, metadata, projected errors
and the original fallback routes.

The [session manifest](1413-result-names.json) pins both native
Rust 1.96.0 releases and the 37 unchanged statements of #1413.
Use CHAR, REPEAT, REPLACE, RIGHT, ROW_NUMBER and STDDEV_SAMP as
the six original targets in both ANSI modes. The public result
projection is shared, so compare the remaining 31 statements
as controls in both ANSI modes. Native is a control for every
statement.

Run the [Mac pairing adapter](remaining_pair_1413.py) for exact
decoded rows, executed types and the one-million-row input guard
on both builds. Save the physical plans and record which Spark
cells remove the outer result projection. Require the original
six targets to reach the intended route. Exclude a mismatched
reference before clocks and record its outcome. A cross-release
difference, untimable required cell or missing target route holds
this broad archive. Limit preflight to 180 seconds per process
and one hour overall.

Use mains power, High Power mode and caffeinate. Main and
worker threads verify user-interactive QoS. Omit CPU pinning,
the Linux address-space limit and peak RSS. Check for other
builds and benchmarks before each measurement process.

Use two staging A/A arms for each cell. Run nine blocks and
reverse cell and arm order in alternate blocks. Retain nine
query/projection pairs per process. Limit the run to 3,996
processes, 130 seconds per process and four hours overall.
Commit all compressed raw samples with the report.

Use the #1560 paired median and A/A floor. Merge if at least
one of the twelve original target cells improves beyond its
floor and no cell is slower. An affected control that slows
holds the candidate. For a slower untouched control, compare
normalized instructions and state layouts of the routines it
executes. Waive only a matching route as a build-layout shift.
Hold for a remaining slowdown, incomplete case, changed
outcome or failed workspace gate. Changes within their floors
are not resolvable on Apple Silicon.
