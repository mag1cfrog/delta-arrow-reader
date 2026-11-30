# Native CLI startup and artifact timing (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release on aarch64-apple-darwin.

## Apple Silicon, native macOS

Use the four CLI builds in the [schedule](../macos_footprint/cli-artifact-digest-timing.json).
Compare staging with the candidate separately for the stock and linked
graphs. Before timing, check the hash of each ordinary and QoS release,
the six input data files and the derived Delta log. Check the native
version, typed literal query and both linked Spark planning probes.
Require exact equality of the six JSON and Arrow result artifacts,
manifests, replay-input hashes and CLI receipts among the four
executables of each graph. Also compare complete decoded JSON documents
and exact Arrow bytes between graphs. The unchanged staging graphs
already serialize schema-field properties in a different order. Stock
places data_type before name, and linked places name before data_type.
The original preflight stopped on that byte difference before any clock
started. All three staging JSON documents decode identically and all
three staging Arrow streams match byte for byte. Each timing decision compares the two releases within its graph. Use the original startup commands and the [committed
queries](../macos_footprint/cli-artifact-queries.json).

Time fresh processes for version, the trivial query, and publication of
65,536 rows in JSON and Arrow with and without a manifest. The measure
is wall time through process exit. Remove the completed files outside
the timed interval. Keep every invocation in the compressed raw archive.

Run nine blocks in one session, reversing cell, arm, graph and build
order in alternate blocks. Each build has one primary arm and two
A/A arms, with three invocations per arm and cell in each block. The
1,944 processes have a 120-second individual and one-hour overall bound.
Use mains and High Power, verified user-interactive QoS on the calling
and worker threads, and caffeinate. macOS chooses the cores. Keep the
machine free of other benchmarks, builds and Cargo invocations.

For each graph and cell, take the median of the three invocations for
each arm in each block. The paired change is the median of the nine
candidate-minus-staging primary differences. For each build, take the
largest of the absolute difference between its two A/A medians and the
half-range of either A/A arm. The greater of the two builds' floors is
the comparison floor. A paired change strictly above it is slower,
strictly below its negative is faster, and otherwise is within it.

Hold the candidate if an affected publication cell is slower beyond
its floor. For a slower control, compare normalized executed routines
and state layouts in both binaries. Identical routines and layouts
count as a build-layout shift. A different executed routine or layout
leaves the gate in force. Record unresolved controls explicitly. The
stage keeps a candidate only when all applicable gates are decided
and pass.
