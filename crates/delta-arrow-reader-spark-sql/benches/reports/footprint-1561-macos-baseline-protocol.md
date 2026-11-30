# Linked CLI build and startup protocol (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0. All builds and processes run natively.

## Apple Silicon, native macOS

Use the [three pinned source commits](../macos_footprint/baseline.json).
Stock is the staging head at entry. Forks-only declares the eighteen
Spark dependency patches at the root. Linked also retains Spark session
configuration, logical planning and physical planning in the CLI. Only
the scratch branch has the link. All three keep the four root members.

Build stock, forks-only and linked in order, each with an empty target
directory. Use the locked default Cargo release profile, the native
aarch64-apple-darwin target, the repository's macOS 12.0 deployment
target and the two build jobs used in #1381. Keep the native release
optimization, LTO and code generation settings. Bound each build at
90 minutes. Each receipt records that clean build's wall time, original
and stripped bytes, binary hashes and selected normal/build packages.
Clean wall time is one observation per build at each stage. Startup
has its own repeated paired measurement.

Use Apple's strip on a copy. For the local three-member archive, use
the original dar executable, LICENSE and NOTICE with the #1381 USTAR
headers and zero-time gzip level 9. Generate the dependency notices
for the measured arm64 graph. Record all three member hashes and sizes.
Compare the final three source states by the same method.

For startup, apply the shared #1560 macOS QoS instrumentation to
each source in isolation and link with the same release settings.
The clean size results use the ordinary uninstrumented binaries.
Check the complete logical query result and executed type across all
three builds, and the version output. Run the linked planning proof
once outside timing. Use the frozen footprint commands for version
and the trivial BIGINT query, the existing SF1 table binding and the
original Arrow output for measurement.

Run nine blocks. In each block, run all three builds in turn for each
cell. Each build gets a primary arm and two A/A arms. Reverse the order
of cases, builds and arms on alternating blocks. Take the median of
three fresh process times in each arm. Bound each process at 120 seconds
and the session at 30 minutes. For each pair report the median of the
nine block differences. For each build the A/A floor is the greatest
of the absolute arm median difference and the two arm half-ranges.
Use the larger of the paired builds' floors. Above that floor is slower,
below its negative is faster, and the range between is not resolvable
on Apple Silicon. Report linked and forks-only against stock and linked
against forks-only. Publish every process time compressed.

Require mains, High Power, sleep prevention and no competing build or
benchmark. The timing harness sets and checks user-interactive QoS.
The shared overlay checks it on the CLI main and benchmark worker
threads. macOS schedules the cores. Omit Linux CPU pinning, the
address-space limit and peak RSS. A failed result comparison excludes
the affected cell. A size reduction requires fewer stripped bytes and
no slower timing cell. A hot-path change also needs its own committed
function protocol and the #1560 merge gates before merging.
