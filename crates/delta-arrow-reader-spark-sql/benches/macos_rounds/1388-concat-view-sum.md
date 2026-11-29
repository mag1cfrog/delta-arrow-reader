# Archived CONCAT view length sum on macOS (#1388)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [original trial](../reports/strings-1388-round2-concat.md)
improved CONCAT alone and was held after a slower combined
ANSI-off cell in a session with native control drift. Replay
the exact archived Spark CONCAT hunk on the current staging
head and append its provenance entry. The hunk sums encoded
view lengths, including NULL slots, within the existing proof
and retains the checked fold for larger view counts.

The [protocol manifest](1388-concat-view-sum.json) pins both
native Rust 1.96.0 release binaries and the verified SF1 snapshot
from #1560. Measure the unchanged standalone CONCAT and combined
SUBSTRING, CONCAT and UPPER statements. Both ANSI modes of
standalone CONCAT are targets. The combined query also runs the
CONCAT capacity path, and both native expressions are untouched
controls.

The [Mac adapter](strings_pair_1388.py) checks all 6,001,215
decoded rows, executed SQL and Arrow types, output partitions,
source files and source bytes in both releases and all three
modes. The full workspace includes the existing exact Utf8
capacity, encoded NULL length and argument-error differentials.
Hold before timing if any value, type, source count or workspace
outcome differs. Limit preflight to 300 seconds per process
and one hour overall.

Use mains power, High Power mode and caffeinate. The main
thread and each benchmark worker verify user-interactive QoS.
Omit CPU pinning, the Linux address-space limit and peak RSS.
Check for other builds and benchmarks before each process.

Use two staging A/A arms per cell. Run nine blocks and reverse
the cell and arm order in alternate blocks. Keep nine
completion-time samples per process, as fixed for strings in
#1560. Bound the run to 216 processes, 300 seconds per process
and four hours overall. Commit all compressed samples with the
report. Source bytes and file identities must also agree in
the timed samples.

Use the #1560 paired median and A/A floor. Hold if neither
staging CONCAT ANSI mode is slower than native beyond the
same-session native floor. Record those cells as not resolvable
on Apple Silicon. With a resolved gap, merge only if at least
one CONCAT mode gains beyond its paired floor and no cell is
slower. For a slower untouched control, compare the normalized
instructions and state layouts of its executed routines. Waive
only a matching route as a build-layout shift. Hold for any
remaining slowdown, incomplete result or test failure.
