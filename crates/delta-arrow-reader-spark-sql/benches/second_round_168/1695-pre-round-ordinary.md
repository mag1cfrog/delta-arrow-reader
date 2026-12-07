# Locate pre-round decimal and VARIANT changes

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The original closing run flagged two Decimal128 TO_VARCHAR configurations and three VARIANT configurations. The [ordinary-driver history](../reports/second-round-1695-closing-ordinary-history.md) left five product integrations between the original release and the start of #1695 in one interval. This session measures every distinct Spark product in that interval and the final closing release. It includes the XML and JSON tuple changes, the MAP generator, MAP_ENTRIES and the native MAP broadcasting change. The CLI-only revert leaves the last Spark product identical. Keep the actual original and final closing executables.

## Apple Silicon, native macOS

Reuse the unchanged one-million-row SQL inputs and the five configurations from the ordinary history. Check the complete ordered outputs, executed types, failures and projection references in both ANSI modes with the row-export release of each source. Bind the ordinary build of the same source to those checks. Exclude the whole function for any disagreement. Both proof and ordinary releases use the same frozen compiler and recipe within each series.

Before timing, commit both build bindings by source and driver digest. Apply the nine-block schedule of the ordinary history with one measured original arm and measured, A and B arms of each later build. Reverse the cell and build visits on even blocks. Retain nine executions per process after warmup. With five eligible cells, the upper bound is 855 processes and 7,695 samples. Each process has 120 seconds and the session has eight hours. Measure ns/input row above projection with all comparisons drawn from this session. Run on mains with the lid open in High Power mode. Use the existing user-interactive QoS hint on the main and worker threads. macOS selects the cores. Check at both ends and monitor throughout. Preserve interrupted observations separately before restarting at block one.

## Decision

For every ordered pair, take the median of the nine within-block differences. The later build's floor is the greatest of the absolute difference between its A/A medians and the half-range of each A/A arm. Above the floor is slower, below minus the floor is faster and a tie is within the floor.

Call an early boundary a persistent candidate for attribution only if the original to start, adjacent predecessor to successor, predecessor to start and predecessor to final comparisons all clear their own slowdown floors for that cell. Report every qualifying interval. If none qualify, retain the original closing flag and record that this history did not isolate the cause. If a boundary qualifies, compare the actual timed SQL path, normalized instructions, linked constants and receiver layouts. An unchanged executed path counts as a build-layout shift. A changed routine needs a reachable source cause before a product candidate. A historical timing alone does not authorize a product change.
