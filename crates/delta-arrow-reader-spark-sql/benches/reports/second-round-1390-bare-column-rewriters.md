# Function rewrites on bare column projections

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Hold the candidate on `perf/1390-bare-column-rewriters`. The comparison misses the merge rule.

0 of 4 target statement and phase pairs improved beyond their A/A floor in at least one ANSI mode. 2 target cells slowed beyond the floor. The paired/distinct spark-on logical_ns control remains slower by 31,375 ns against a 24,062 ns floor. The paired/distinct spark-on total_ns control remains slower by 127,166 ns against a 100,667 ns floor. The paired/delta_projection spark-on logical_ns control remains slower by 19,083 ns against a 15,916 ns floor. The paired/delta_projection spark-on total_ns control remains slower by 103,291 ns against a 57,249 ns floor.

Four function rewriters rebuild the resolved expression list for a projection made up entirely of bare columns. None handles a column leaf.

The guard follows wildcard expansion. The source review checked every rewriter and kept later alias, metadata, aggregate and multi-expression handling intact. The differential compares the old four passes with the guarded path on empty, all-column and mixed inputs.

## Apple Silicon, native macOS

Times are ns per statement. The paired change is the median of the nine within-block differences. Cells in the final two columns compare the candidate with native-configured. Within-floor differences are not resolvable on Apple Silicon at the listed A/A floor.

| Statement | ANSI | Phase | Before | After | Change | Floor | Candidate gap to native | Native floor |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| paired/union_all | off | logical_ns | 106,625 | 161,208 | 55,834 | 40,792 | 81,375 | 21,250 |
| paired/union_all | off | total_ns | 366,334 | 579,250 | 212,916 | 139,792 | 330,500 | 64,187 |
| paired/union_all | on | logical_ns | 162,666 | 160,250 | -4,458 | 46,188 | 66,751 | 21,250 |
| paired/union_all | on | total_ns | 577,125 | 574,250 | -7,500 | 169,000 | 288,626 | 64,187 |
| stress/join_six | off | logical_ns | 350,584 | 347,791 | -22,666 | 43,833 | 147,958 | 23,374 |
| stress/join_six | on | logical_ns | 358,792 | 346,333 | -12,459 | 47,958 | 157,042 | 23,374 |
| paired/logical_median | off | logical_ns | 128,416 | 131,209 | -1,374 | 11,771 | 48,458 | 8,833 |
| paired/logical_median | on | logical_ns | 129,417 | 126,958 | -2,834 | 11,896 | 44,541 | 8,833 |

## Controls

Of 360 statement-phase comparisons and three derived ordinary logical medians, 10 control comparisons crossed their A/A slowdown floor.

paired/union_all/spark-off/physical_ns changed by +162,000 ns against 102,396. The physical timer builds a union over two projected memory scans after logical resolution finishes. The compared 37 planning bodies matched at 18,162 normalized instructions, including field and stack accesses. Linked state sizes and alignments in bytes also matched (union 40/8, projection 104/8, memory scan 32/8, query planner marker 0/1). This is a build-layout shift. [Executable comparison](second-round-1390-bare-column-rewriters-planning-control-layout.json.gz).

paired/distinct/spark-on/logical_ns changed by +31,375 ns against 24,062. The Spark projection resolver actually visits the bare-column rewrite once during logical planning. Its linked body changed from 724 to 589 instructions. The slowdown stands. [Executable comparison](second-round-1390-bare-column-rewriters-planning-control-layout.json.gz).

paired/distinct/spark-on/physical_ns changed by +93,334 ns against 75,604. The physical timer builds one grouped aggregate between projections on a memory scan. The compared 38 planning bodies matched at 21,546 normalized instructions, including field and stack accesses. Linked state sizes and alignments in bytes also matched (aggregate 176/8, projection 104/8, memory scan 32/8, query planner marker 0/1). This is a build-layout shift. [Executable comparison](second-round-1390-bare-column-rewriters-planning-control-layout.json.gz).

paired/distinct/spark-on/total_ns changed by +127,166 ns against 100,667. The Spark projection resolver actually visits the bare-column rewrite once during logical planning. Its linked body changed from 724 to 589 instructions. The slowdown stands. [Executable comparison](second-round-1390-bare-column-rewriters-planning-control-layout.json.gz).

paired/array_projection/native-plain/logical_ns changed by +26,875 ns against 22,521. The native SQL parser and select-item resolver construct a projection of two memory-table columns. The compared 12 planning bodies matched at 11,886 normalized instructions, including field and stack accesses. This is a build-layout shift. [Executable comparison](second-round-1390-bare-column-rewriters-planning-control-layout.json.gz).

paired/array_projection/native-plain/physical_ns changed by +26,625 ns against 22,125. The native query selects two columns from memory. The physical planner pushes the projection into the scan. The compared 20 planning bodies matched at 11,669 normalized instructions, including field and stack accesses. Linked state sizes and alignments in bytes also matched (memory scan 32/8). This is a build-layout shift. [Executable comparison](second-round-1390-bare-column-rewriters-planning-control-layout.json.gz).

paired/array_projection/native-plain/total_ns changed by +56,708 ns against 43,480. The native query selects two columns from memory. The physical planner pushes the projection into the scan. The compared 32 planning bodies matched at 23,555 normalized instructions, including field and stack accesses. Linked state sizes and alignments in bytes also matched (memory scan 32/8). This is a build-layout shift. [Executable comparison](second-round-1390-bare-column-rewriters-planning-control-layout.json.gz).

paired/delta_projection/spark-on/logical_ns changed by +19,083 ns against 15,916. The Spark projection resolver actually visits the bare-column rewrite once during logical planning. Its linked body changed from 724 to 589 instructions. The slowdown stands. [Executable comparison](second-round-1390-bare-column-rewriters-planning-control-layout.json.gz).

paired/delta_projection/spark-on/physical_ns changed by +84,459 ns against 45,271. The physical timer builds two projections above a Delta scan. The compared 34 planning bodies matched at 17,666 normalized instructions, including field and stack accesses. Linked state sizes and alignments in bytes also matched (projection 104/8, delta scan 120/8, query planner marker 0/1). This is a build-layout shift. [Executable comparison](second-round-1390-bare-column-rewriters-planning-control-layout.json.gz).

paired/delta_projection/spark-on/total_ns changed by +103,291 ns against 57,249. The Spark projection resolver actually visits the bare-column rewrite once during logical planning. Its linked body changed from 724 to 589 instructions. The slowdown stands. [Executable comparison](second-round-1390-bare-column-rewriters-planning-control-layout.json.gz).

The 4,320 processes retained 38,880 plans. All 678 traces and all 240 typed result checks passed. The Mac stayed on mains and its lid remained open. Baseline `3b871a14012f7ad01e9356191f86806f1e0190ff`. Candidate `8842229707b714bce27cead6d9803a8b7a242742`.

[Protocol](../second_round_168/1390-bare-column-rewriters.md), [all 360 phases](second-round-1390-bare-column-rewriters-comparisons.csv), [derived medians](second-round-1390-bare-column-rewriters-ordinary-logical.csv), [raw samples](second-round-1390-bare-column-rewriters-samples.jsonl.gz), [proof](second-round-1390-bare-column-rewriters-proof.json.gz) and [session](second-round-1390-bare-column-rewriters-session.json.gz).
