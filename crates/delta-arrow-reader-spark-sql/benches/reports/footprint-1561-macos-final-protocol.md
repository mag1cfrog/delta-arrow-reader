# Final linked CLI footprint and startup (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release on aarch64-apple-darwin.

## Apple Silicon, native macOS

Build stock, forks-only and linked at the revisions in the [final
manifest](../macos_footprint/final.json). Stock is the staging product at the end of the three trials.
Forks-only applies the Spark workspace overrides to the stock graph.
Linked adds the same proof-only Spark planning entry point as the
initial linked build. Use all four root workspace members and the
original release profile, flags, target and two compiler jobs. Each
clean build gets a new, empty target directory and a 5,400-second bound.
Keep each elapsed wall time as a single observation.

Use the #1561 archive recipe, ordinary executables, native notices and
the same strip command. Verify the archive member hashes and count the
selected packages from the resolved native build graphs. Capture the
forks-only and linked maps with the existing attribution tool. Check
the mapped section sizes against the ordinary executables and list the
remaining linked-minus-forks code and read-only data for every crate.
Account for the remaining other sections separately.

Time the three fresh-process builds together using the original
version and trivial query commands. Verify ordinary and QoS-instrumented
results, the complete typed BIGINT query, and both linked planning
probes. Use mains, High Power, caffeinate and verified user-interactive
QoS. macOS chooses the cores. Run no other benchmark, build or Cargo
query during the session.

Run all nine alternating blocks. Each of the two commands has one
primary arm and two A/A arms per build, with three fresh processes per
arm in each block. The session has 486 processes, a 120-second
per-process bound and a 1,800-second overall bound. For each command
compare stock with forks-only, stock with linked, and forks-only with
linked. Take medians within blocks, then the median paired change.
For each build the floor is the greatest of the absolute difference
between its A/A medians and either A/A half-range. Use the larger
floor of the compared builds. A change strictly above the floor is
slower, strictly below its negative is faster, and otherwise is within
the floor. Retain all raw observations.

Report initial and final figures side by side. Each startup judgment
uses only its own paired session. The footprint table records sizes,
counts and the observed clean build times. The initial and final
single clean-build observations do not set a timing gate.
