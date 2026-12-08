# Planning and NULLIF floor study for #1807

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).
All timings and tables are Apple Silicon, native macOS.

## Product and inputs

Build release binaries on this Mac from staging af818a8681e3d3561a3b502351160c00824c5529. The last Spark product change is a9d621dd02c33d336173a55f2bf82a6959afb652. Use the #1560 drivers and release settings. The build adapter admits the additional sample counts at argument parsing. Both A/A arms run the same executable. Save source, overlay and executable digests.

Expand the configurations and references in macos_baseline/baseline-cells.json. For planning, run 30 statements in all four modes and retain logical, physical and total time for each of the 120 configurations. For NULLIF, run all 72 combinations in the three modes and retain execution time for each of the 216 configurations. Use the original fixtures, warmups, setup and metrics.

Before measuring, check the planning rows and executed schemas against the frozen per-mode hashes in second-round-1695-closing-statement-proof.json.gz and verify the scan checks. For NULLIF, compare every decoded result and schema with the native output and formula, then check all eligibility records against the #1560 receipt. List a mismatch with its reference, omit the affected statement from timing and report it. Archive the proof used to select the cells.

## Session and decision

Run one session per harness, planning first. Each has nine blocks. At each block run all three schedules, with one process per arm and cell and respectively 9, 36 or 144 retained observations per process. Reverse the schedule order, cell order and arm order on even blocks. Preserve each process's raw samples. Limit each session to 72 hours and a process to 300 seconds. A timeout or missing arm gives an incomplete cell and cannot provide a floor.

Use mains power, High Power mode, an open lid and caffeinate. Set and verify user-interactive QoS on the main and worker threads to prefer performance cores. macOS chooses the cores. Omit Linux CPU pinning, the address-space limit and peak RSS. Check for other builds and benchmarks before measuring. Check power and lid at both ends, poll during measurement and examine power history for transitions. If the conditions change, keep the partial archive and start a separate attempt at block one.

For each metric take a process median per block and arm. Cost is the median of the two arm medians over blocks. The A/A floor is the greatest of the absolute difference of those arm medians and the half-range of each arm's nine process medians. Report cost and floor in ns and floor as a percentage of cost.

Choose the smallest schedule with a floor at most 3% of cost for every metric of the harness. If none passes for the whole harness, choose the smallest passing schedule for each metric. Where all three exceed 3%, use the one with the lowest floor percentage, breaking ties in favor of fewer samples. Report the limiting arm and block extrema or arm offset. Use the selected schedule throughout the round. A future session covering metrics with different schedules must collect each required count. Keep every above-threshold cell open.
