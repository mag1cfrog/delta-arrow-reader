# Trace the twelve function cells above the closing floor

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The closing sweep and repeat found twelve slower function cells across eight SQL functions. This session tests the original product, the product before the first #1695 change, and all fifteen integrated product changes in order. The manifest pins the existing local release executable at each step by source and driver. Each product tree was checked against its staging merge. The final release includes the #1788 product.

## Apple Silicon, native macOS

Use the same release recipe, toolchain and function driver on all seventeen builds. These binaries have the committed row-export adapter for preflight. Its measure command runs the frozen SQL and projection. The initial closing sweep used the ordinary driver. Compare builds only within this session.

Before timing, compare the complete ordered output digest, executed types, failure status, eligibility and projection of each of the eight functions in each release with the [closing proof](../reports/second-round-1695-closing-function-proof.jsonl.gz). Exclude a function from timing throughout if any build differs. Bound preflight to four hours.

Follow [the manifest](1695-closing-function-history.json) in nine blocks. Run builds in turn, reversing cells, builds and arms on even blocks. The original product has a measured arm. Every later product has a measured arm and two A/A arms. The three VARIANT cells retain three observations per process. The other nine cells retain nine. Each process includes the original warmup and projection. The schedule covers 5,292 processes and 39,690 retained observations if every cell passes preflight. Bound each process to 120 seconds and the session to 30 hours.

Keep the Mac on mains in High Power mode with its lid open and sleep inhibited. Verify user-interactive QoS on main and worker threads. macOS selects the cores. Omit Linux CPU pinning, address-space limits and peak RSS. Keep other builds and benchmarks idle. Record power at both ends and watch transitions. A transition invalidates the session. Archive it separately and restart at block one.

## Decision

Use projection-subtracted ns/input row. For each listed pair, take the median of the nine within-block differences in process medians. The later release supplies the floor, the maximum of the absolute difference of its two A/A medians and the half-range of either arm. A paired difference strictly above the floor is slower, strictly below its negative is faster, and otherwise is within the floor.

Compare each adjacent product, progress from the original and pre-round products, and the final product against the intermediate releases. Treat an adjacent increase as a candidate cause when the final product retains the increase against the release before it. Check the executed SQL path, normalized instructions and state layout at that boundary before attributing it to a product edit. Report isolated increases, reversals, and cases where timing and source do not isolate an edit. Retain the initial closing decisions. Differences within this session's floor are not resolvable on Apple Silicon.

The frozen UTC-to-UTC conversion reaches the singleton conversion that #1771 changed. Check that boundary explicitly against both its predecessor and the final product. The three VARIANT cases parse a nullable UTF-8 JSON column. Their compiled parser changed between the closing endpoints. A change elsewhere in the binary does not by itself identify the cause. The remaining cells exercise the native string search, split and logarithm or Spark's decimal formatter. Compare the ordinary paths used by their frozen inputs.
