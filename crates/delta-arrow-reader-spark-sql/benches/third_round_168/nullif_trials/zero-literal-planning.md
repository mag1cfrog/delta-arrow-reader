# #620 NULLIF zero-literal planning rework

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The second-round zero-literal candidate made all 18 target cells faster. It added a batch entry check that made the nonzero DOUBLE literal control slower by 2,499 ns over its 2,291.5 ns floor. Its entry grew from 1,672 to 1,727 instructions. The rework selects Sail's existing zero-validity kernel during simplification for a DOUBLE column and a DOUBLE literal of either signed zero. The per-batch Spark NULLIF entry remains unchanged. [Earlier comparison and control review](https://github.com/mag1cfrog/delta-arrow-reader/pull/1763).

## Apple Silicon, native macOS

Build the release at 0f38a54eaf42440c79ee2fb639a1a7f2721fa9a2 and the release at bad43f913008db4fb5f6b391d1ec064841a6a087 on this Mac with Rust 1.96.0. The before release has the exact product files of staging 868b85844ab7eba363d92508b13c1c5d5bfc42b1. Both builds use the floor study's retained counts and macOS worker controls. Run the committed DOUBLE differential in both ANSI modes. Use the existing result proof for all 72 dedicated inputs and the function-sweep control. Compare complete Arrow IPC results between builds in the native and both Spark configurations.

Require the old two-argument NULLIF and the new zero-validity kernel in the target plans. The same rewrite may appear in the all-NULL zero-literal control plans because the planner sees a typed column, irrespective of the runtime null fraction. Record both plans for each change. Require identical physical plans outside these admitted Spark cells. If an executed value or type differs, report it and exclude it from timing.

Use the chosen 9, 36 or 144 retained samples from the [NULLIF floor study](../../reports/third-round-168-floor-nullif-620-attempt-04-cells.csv) for each of 216 dedicated configurations. The three configurations of the general BIGINT NULLIF control use nine retained samples. Always run before, after and the two before A/A arms in one session. Alternate the cell and arm order in nine blocks. A complete run has 7,884 processes and 978,804 retained observations. Use a 180-second bound per process and an eight-hour session bound.

Keep the Mac on mains power with the lid open in High Power mode, prevent sleep, and check for competing builds and benchmarks. The main thread and workers set and verify user-interactive QoS. macOS schedules the performance cores. Omit Linux CPU pinning, address-space limits and peak RSS. Check power and lid at the start and end and throughout the run. Archive any interrupted session separately, and restart it from block 1 with the same releases.

The paired change is the median of the nine within-block candidate medians minus their staging medians. The floor is the greatest of the absolute difference between the A/A medians and the two half-ranges. A change below minus its floor is faster. A change above its floor is slower. Endpoints are within the floor. Compare dedicated cells in ns per statement and the general function control in ns per row above projection.

Each of the nine zero-literal statements from the previous target set must improve beyond its floor in at least one ANSI mode and be slower in neither. The all-NULL cells remain controls. Other cells cannot be slower after the comparison of actual linked instructions and state layouts. Rework a candidate with an above-floor gain and a changed slower control before a hold decision. Time only cells with an executed result proof. A missing required target or control comparison cannot qualify the candidate. Commit the raw samples, power receipt, proof and disposition together.

[Exact releases and cells](zero-literal-planning.json).
