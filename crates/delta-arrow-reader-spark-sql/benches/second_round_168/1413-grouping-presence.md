# Input presence for grouping sets

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The two grouping sets visit two million positions for the hidden COUNT(1) update. It took about 2.27 ns per input row on both Spark statements, while the final filter took about 0.006. The candidate records which groups have seen a valid row and skips redundant updates once all current groups are present. It keeps COUNT on queries with visible aggregates or HAVING.

The two frozen grouping-set statements are targets. Add their HAVING TRUE equivalents to force the original hidden count as Spark controls. These predicates are true for every output, so the new statements use the original closed row references and native queries. Native produces the same 4,097 rows for this nonempty fixture. The direct accumulator differential checks the first valid input, masked synthetic rows, partial state, reindexing after emission and merging overlapping groups. Existing SQL tests also cover empty input and rollups. Inspect the physical plans before timing to confirm the private aggregate appears only in the two candidate targets.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `5ac37b0def2eaade3451084c78f397f7d86033d0` and `8defadaa2608637c791d9a04fbed4b8fbb72de56`. The first has the same product files as staging `209cf653faa6b859407bfd420f76c9dce7d7a2ff`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1413-grouping-presence-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1413-grouping-presence-statements.json) and [schedule](1413-grouping-presence.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 12 cells admitted, the session has 432 processes and 3,888 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The Spark targets are `aggregate.aggregate.grouping_id`, `aggregate.aggregate.grouping`. Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.
