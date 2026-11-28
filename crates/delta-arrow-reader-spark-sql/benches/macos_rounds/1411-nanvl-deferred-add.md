# Deferred NANVL DOUBLE addition on macOS (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [profile](../reports/scalars-1411-macos-attribution.md)
measured 0.215 ns per input row evaluating the NANVL replacement.
After the buffer check in #1623, NANVL remains 0.272 and 0.268 ns
above native in the two ANSI modes. This candidate can defer the
addition when the first argument is a DOUBLE column and the
second is that same column plus a DOUBLE literal. The existing
left-buffer guard decides whether to run the original borrowed
addition and NANVL kernel. Other replacements still run eagerly.

The first untimed preflight did not reach the candidate route.
The resolved plan carries an identity DOUBLE cast on the column
and a DECIMAL literal cast to DOUBLE. The final candidate keeps
the literal cast as an evaluated argument and recognizes the
identity cast. No timing ran on the first candidate executable.

The [session manifest](1411-nanvl-deferred-add.json) pins both
native Rust 1.96.0 releases. Staging is the checked #1623 product
tree. Use the same SQL and native CASE reference as the buffer
check comparison. In both ANSI modes, require the candidate's
timed plan to use the deferred addition. The failing replacement
control must stay on the original eager path.

Use the [NANVL preflight](nanvl_pair_1411.py) to compare all
1,000,000 rows and executed types across both releases and
native. The failing replacement must return the same 24 rows
with ANSI off and the exact invalid cast with ANSI on. The
focused differential checks NaNs, infinity, signed zeros, NULL
storage, scalar and sliced inputs against eager evaluation.
Exclude any case with differing results or types and hold the
candidate. Cap a preflight process at 300 seconds and the full
preflight at one hour.

Use mains power, High Power mode and caffeinate. The main thread
and all workers verify user-interactive QoS. Omit CPU pinning,
Linux address-space limits and peak RSS. Check for other builds
and benchmarks before each process.

Use nine blocks with staging, candidate and two staging A/A arms.
Reverse cells and arms in alternate blocks. Keep nine query and
projection pairs per process. Cap the session at 108 processes,
130 seconds per process and two hours overall. Commit all raw
samples with the report.

Use the #1560 paired median and A/A floor in ns per input row.
Merge if at least one ANSI mode is faster beyond its floor and
neither is slower. If the native CASE control is slower, compare
its executed instructions and state layouts. Matching comparisons
qualify as a build-layout shift. Hold for any remaining
slowdown, missing cell, failed correctness or workspace check.
Changes within their floor are not resolvable on Apple Silicon.
