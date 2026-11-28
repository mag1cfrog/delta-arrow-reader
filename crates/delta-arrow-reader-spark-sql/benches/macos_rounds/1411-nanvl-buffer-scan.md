# NANVL buffer check comparison on macOS (#1411)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [profile](../reports/scalars-1411-macos-attribution.md)
measured 1.014 to 1.015 ns per input row in the DOUBLE left-buffer
check. The candidate separates a blockwise NaN scan from the
positive-zero check at NULL positions. Both arguments still
evaluate, with the existing native kernel for other inputs.

The [session manifest](1411-nanvl-buffer-scan.json) pins staging
and candidate. Staging is the #1621 Rust 1.96.0 release, which
matches the current checked product and test tree. Use the
unchanged #1411 NANVL SQL and its native CASE reference.

Require exact decoded rows and executed types across both
releases, native and both ANSI modes. The
[failing replacement statement](../generators_text_conditionals_1411/nanvl-validation.json)
must still return the same 24 Float64 results with ANSI off
and the same invalid cast failure with ANSI on. The
[adapter](nanvl_pair_1411.py) compares those outcomes.
Run the fork-independent differential on NULL storage, NaN
payloads and sliced bitmap boundaries. A failed preflight
holds the candidate and excludes the statement from timing.
Cap a preflight process at 300 seconds and the full preflight
at one hour.

Use mains power, High Power mode and caffeinate. The main
thread and workers verify user-interactive QoS. Omit CPU
pinning, Linux address-space limits and peak RSS. Check for
other builds and benchmarks before each process.

Run nine blocks, with staging, candidate and two staging A/A
arms in each cell. Reverse cell and arm order in alternate
blocks. Keep nine query/projection pairs per process. Cap the
session at 108 processes, 130 seconds per process and two hours
overall. Commit all emitted raw samples.

Use the #1560 paired median and A/A floor in ns per input row
above projection. Merge if at least one NANVL ANSI cell is
faster beyond its floor and neither is slower. A native CASE
slowdown counts if the executed instructions or state layouts
differ. If both match, record the build-layout shift. Hold for
an incomplete comparison, a failed correctness or workspace
check, or any remaining slowdown. Call changes within the floor
not resolvable on Apple Silicon.
