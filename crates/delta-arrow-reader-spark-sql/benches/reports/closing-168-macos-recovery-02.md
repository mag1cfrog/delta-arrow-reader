# Part E paired measurements

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The [second recovery protocol](../macos_closing/recovery-02.md) ran from block 1 on December 1. All three sessions completed nine blocks on mains in High Power mode. The host checks found no power transition during any session. The original product was `70a77d2d`. The final product was `ced1c29d`, also present at staging `ae08b151`. The two earlier interrupted archives remain separate.

**Apple Silicon, native macOS.** Each completed comparison uses its paired nine-block median and its own two final-release A/A arms. A function result is in ns per input row after subtracting its projection. Statement totals and planning phases are in ns per statement.

| Session | Processes | Complete sample observations | Faster | Within floor | Slower |
| --- | ---: | ---: | ---: | ---: | ---: |
| Function sweep | 3,240 | 152,280 | 83 | 1,312 | 15 |
| Nine-sample repeat | 432 | 48,600 | 37 | 113 | 0 |
| Statements and controls | 14,184 | 127,008 | 39 | 590 | 5 |

The sweep timed 470 of the 471 admitted functions in all three configurations. Native window APPROX_COUNT_DISTINCT reached its 120-second limit in the original arm of block 1 after two additional retained samples. Its three configuration comparisons are untimable. All 50 repeat functions completed. All 394 statement and control configurations completed, producing 634 phase or execution comparisons. The raw-sample audit independently reproduced the medians, paired differences, floors and decisions of all 2,194 completed comparisons. [Audit](closing-168-macos-recovery-02-raw-audit.json), [session events](closing-168-macos-recovery-02-session-events.jsonl).

**Apple Silicon, native macOS.** In the [1,722-row historical comparison](closing-168-macos-recovery-02-before-after.csv), 112 rows were faster, 1,269 were within the floor and 15 were slower. The table records 324 preflight exclusions and two window timeout rows. It uses the repeat where both function sessions measured a case. The [full cell table](closing-168-macos-recovery-02-all-measured-cells.csv) also retains the first sweep and independent control decisions. Both 25-statement logical medians were within their floors. The [projection-subtracted statement table](closing-168-macos-recovery-02-projection-subtracted.csv) gives both net results and their floors.

The [20 above-floor comparisons](closing-168-macos-recovery-02-above-floor.csv) are listed individually. They cover nine functions in the sweep, physical planning for IN-1000 in both Spark modes, and three native timezone projection controls. The [three native projection judgments](closing-168-macos-native-timezone-projections.md) classify those controls as build-layout shifts. The [#1568 comparison](closing-168-macos-isolate-1568.md) accounts for native FIND_IN_SET and the [#1675 linked comparison](closing-168-macos-1675-layout.md) accounts for five Spark interval and string cells. The [date history](closing-168-macos-datetime-history.md) also reproduced TRY_MAKE_INTERVAL ANSI off at #1675. On the final dependency graph, [restoring general UNNEST](closing-168-macos-final-unnest-general.md) improved three closing cells, including two with a separate layout shift at #1675. Six generator regressions ruled out that revert. The [cell-by-cell judgments](closing-168-macos-recovery-02-judgments.csv) therefore leave 12 comparisons open at this stage. The final-versus-native difference is a separate comparison. Its full historical table still has 342 rows above their native floors.

## Raw data

- Function sweep. [Compressed process records](closing-168-macos-recovery-02-sweep.jsonl.gz), [comparisons](closing-168-macos-recovery-02-sweep-comparisons.json.gz).
- Nine-sample repeat. [Compressed process records](closing-168-macos-recovery-02-repeat.jsonl.gz), [comparisons](closing-168-macos-recovery-02-repeat-comparisons.json.gz).
- Statements. [Compressed process records](closing-168-macos-recovery-02-statements.jsonl.gz), [comparisons and block values](closing-168-macos-recovery-02-statements-comparisons.json.gz).
- [Archive checksums](closing-168-macos-recovery-02-raw-sha256.json), [preflight and input evidence](closing-168-macos.md), [first recovery interruption](closing-168-macos-recovery-01.md).

## Final Mac disposition

The 1,722-row table and all nine-block sessions are complete. Of the 20 original flags, 8 were build-layout shifts and 12 remain open. The merged timestamp fix reduced two of the 12 beyond their floors. Seven other margins were below the replay floors and the general UNNEST revert for the remaining three failed its generator controls. Native window APPROX_COUNT_DISTINCT reached its process bound. [Final table](closing-168-macos-final-before-after.csv), [all 20 judgments](closing-168-macos-recovery-02-judgments.csv), [x86 confirmation list](closing-168-x86-recovery.md). The [timestamp trial](https://github.com/mag1cfrog/delta-arrow-reader/blob/67936c03c0e8874a0c6da32cb08feb803d35b2fe/crates/delta-arrow-reader-spark-sql/benches/reports/closing-168-macos-timestamp-suffix.md) was merged. Each final table row identifies its measured source. Cells outside that trial retain their closing measurement. The [complete order inventory](closing-168-macos-final-inventory.md) includes all PRs, held candidates and correctness findings.
