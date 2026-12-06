# Check the remaining VARIANT and decimal differences with the original closing driver

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The [seventeen-release history](../reports/second-round-1695-closing-function-history.md) used one row-export driver throughout. It found different compiled VARIANT parsers, but no adjacent increase that persisted through the final release. The decimal ANSI-off increase appeared before #1695. Across separate builds of the same product, adding the proof adapter can affect code generation. This session checks these four functions using the ordinary driver from the original closing run. It includes the exact original and final executables and the integrated products before #1695, at #1709 and #1711 where the parser changes shape, at #1752, and immediately before #1788. The [manifest](1695-closing-ordinary-history.json) pins all seven sources and the driver digest. The other two missing ordinary executables are built on the same Mac with the frozen Rust 1.96.0 release recipe.

## Apple Silicon, native macOS

Bind each product to its committed complete output proof for both ANSI modes. Require the same source, ordered row digests, executed types, eligibility and projection. Run the ordinary executable's full-input preflight to confirm status, executed types, input and output counts and projection. An unequal function is excluded throughout the session. Preflight is bounded to four hours.

Use the existing million-row SQL fixture, warmup and measure command for each cell. The [initial sweep](../reports/second-round-1695-closing-sweep.md) groups SQL by family. This focused comparison launches one process per cell and arm so that every version follows the same schedule. Run nine blocks, reversing the order of cells, builds and arms on even blocks. Run the original once per cell and each later version with a measured arm and two A/A arms. All five cells retain nine observations per process. The maximum is 855 processes and 7,695 observations. Bound each process to 120 seconds and the session to eight hours.

Keep the Mac on mains in High Power mode with the lid open. Prevent sleep and keep other builds and benchmarks idle. Check user-interactive QoS on the main and worker threads. macOS schedules cores. Leave out Linux pinning, address-space limits and peak RSS collection. Record power at both endpoints and monitor transitions. An interrupted session is archived separately and restarts at block one.

## Decision

Measure ns/input row after subtraction of each process's projection. For every source pair use the median of the nine within-block differences between process medians. The later release's A/A floor is the maximum of the absolute A/A median difference and the half-range of either arm. Above the floor is slower, below minus the floor is faster and otherwise the difference is within the floor.

An increase belongs to this round only if it is above the floor from the start of #1695 to the final product. Select an adjacent retained interval for source attribution when the cost increases beyond its floor and remains above the floor from the earlier endpoint to the final product. For an interval with multiple integrations, check the fifteen individual product boundaries already measured and the compiled path at the endpoints. Without evidence of a specific changed path and a persistent increase at that boundary, leave the cause open. Keep both earlier comparisons and their original floors.
