# Empty parent keys at a physical projection

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Hold the candidate on `perf/1390-empty-projection-requirements`. The comparison misses the merge rule.

0 of 7 target statement and phase pairs improved beyond their A/A floor in at least one ANSI mode. 3 target cells slowed beyond the floor. The stress/cte_eight spark-on total_ns control remains slower by 218,542 ns against a 52,126 ns floor. The paired/projection spark-on physical_ns control remains slower by 81,209 ns against a 49,271 ns floor. The paired/projection spark-on total_ns control remains slower by 120,166 ns against a 74,396 ns floor. The stress/wide_400 native-configured physical_ns control remains slower by 103,083 ns against a 88,874 ns floor. The stress/case_200 spark-off total_ns control remains slower by 547,668 ns against a 270,791 ns floor. The stress/case_200 spark-on total_ns control remains slower by 596,624 ns against a 181,167 ns floor.

Distribution enforcement constructs and drops an alias vector even when the parent requests zero join keys. The existing mapping returns an empty vector for that request.

The source review checked child requirements, transformation status and continued descent. The differential compares the original alias mapper with empty, nonempty, repeated-input and unmapped keys, including a child with existing keys.

## Apple Silicon, native macOS

Times are ns per statement. The paired change is the median of the nine within-block differences. Cells in the final two columns compare the candidate with native-configured. Within-floor differences are not resolvable on Apple Silicon at the listed A/A floor.

| Statement | ANSI | Phase | Before | After | Change | Floor | Candidate gap to native | Native floor |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| stress/cte_eight | off | physical_ns | 1,274,500 | 1,271,792 | -9,749 | 276,729 | 927,333 | 108,812 |
| stress/cte_eight | on | physical_ns | 1,154,334 | 1,274,833 | 171,333 | 32,792 | 983,208 | 108,812 |
| paired/cte_chain | off | physical_ns | 926,791 | 930,166 | 3,792 | 250,750 | 524,042 | 96,000 |
| paired/cte_chain | off | total_ns | 1,153,292 | 1,194,333 | 41,500 | 301,355 | 608,041 | 133,812 |
| paired/cte_chain | on | physical_ns | 920,833 | 928,125 | 5,792 | 210,396 | 512,293 | 96,000 |
| paired/cte_chain | on | total_ns | 1,142,541 | 1,193,167 | 49,667 | 261,937 | 566,791 | 133,812 |
| paired/delta_projection | off | physical_ns | 416,292 | 379,042 | -11,667 | 123,042 | 210,625 | 47,292 |
| paired/delta_projection | off | total_ns | 516,208 | 488,792 | -3,041 | 155,188 | 251,750 | 72,562 |
| paired/delta_projection | on | physical_ns | 416,083 | 422,709 | 9,043 | 112,125 | 264,250 | 47,292 |
| paired/delta_projection | on | total_ns | 515,751 | 533,251 | 19,958 | 135,688 | 304,709 | 72,562 |
| paired/array_projection | off | physical_ns | 242,459 | 243,833 | 291 | 64,334 | 184,083 | 33,666 |
| paired/array_projection | off | total_ns | 331,208 | 338,833 | -32,208 | 88,813 | 212,499 | 63,876 |
| paired/array_projection | on | physical_ns | 137,375 | 243,042 | 83,709 | 73,458 | 207,542 | 33,666 |
| paired/array_projection | on | total_ns | 187,583 | 338,417 | 121,707 | 100,312 | 249,250 | 63,876 |

## Controls

Of 360 statement-phase comparisons and three derived ordinary logical medians, 14 control comparisons crossed their A/A slowdown floor.

stress/cte_eight/spark-on/logical_ns changed by +73,417 ns against 55,834. This timer ends when Spark returns its logical plan, before distribution enforcement starts. The 58 linked parsing and resolution bodies matched at 90,745 normalized instructions, including their field and stack accesses. The boxed query resolver matched at 528 bytes with alignment 16. This is a build-layout shift. [Executable comparison](second-round-1390-empty-projection-requirements-planning-control-layout.json.gz).

stress/cte_eight/spark-on/total_ns changed by +218,542 ns against 52,126. The attribution counted 9 empty-key projection visits and measured 77,270.5 ns in distribution enforcement. The key-ordering routine changed from 1,815 to 1,853 instructions, including stack and field accesses. The slowdown stands. [Executable comparison](second-round-1390-empty-projection-requirements-planning-control-layout.json.gz).

paired/array_projection/spark-on/logical_ns changed by +40,501 ns against 26,770. This timer ends when Spark returns its logical plan, before distribution enforcement starts. The 44 linked parsing and resolution bodies matched at 79,892 normalized instructions, including their field and stack accesses. The boxed query resolver matched at 528 bytes with alignment 16. This is a build-layout shift. [Executable comparison](second-round-1390-empty-projection-requirements-planning-control-layout.json.gz).

stress/in_1000/spark-on/logical_ns changed by +59,500 ns against 38,416. This timer ends when Spark returns its logical plan, before distribution enforcement starts. The 53 linked parsing and resolution bodies matched at 90,263 normalized instructions, including their field and stack accesses. The boxed query resolver matched at 528 bytes with alignment 16. This is a build-layout shift. [Executable comparison](second-round-1390-empty-projection-requirements-planning-control-layout.json.gz).

paired/projection/spark-on/logical_ns changed by +38,917 ns against 25,021. This timer ends when Spark returns its logical plan, before distribution enforcement starts. The 44 linked parsing and resolution bodies matched at 79,892 normalized instructions, including their field and stack accesses. The boxed query resolver matched at 528 bytes with alignment 16. This is a build-layout shift. [Executable comparison](second-round-1390-empty-projection-requirements-planning-control-layout.json.gz).

paired/projection/spark-on/physical_ns changed by +81,209 ns against 49,271. The attribution counted 1 empty-key projection visits and measured 15,417.0 ns in distribution enforcement. The key-ordering routine changed from 1,815 to 1,853 instructions, including stack and field accesses. The slowdown stands. [Executable comparison](second-round-1390-empty-projection-requirements-planning-control-layout.json.gz).

paired/projection/spark-on/total_ns changed by +120,166 ns against 74,396. The attribution counted 1 empty-key projection visits and measured 15,417.0 ns in distribution enforcement. The key-ordering routine changed from 1,815 to 1,853 instructions, including stack and field accesses. The slowdown stands. [Executable comparison](second-round-1390-empty-projection-requirements-planning-control-layout.json.gz).

paired/except/spark-off/logical_ns changed by +97,208 ns against 58,667. This timer ends when Spark returns its logical plan, before distribution enforcement starts. The 52 linked parsing and resolution bodies matched at 84,575 normalized instructions, including their field and stack accesses. The boxed query resolver matched at 528 bytes with alignment 16. This is a build-layout shift. [Executable comparison](second-round-1390-empty-projection-requirements-planning-control-layout.json.gz).

stress/wide_400/native-configured/physical_ns changed by +103,083 ns against 88,874. The prior attribution measured 7,291.5 ns in distribution enforcement. The native wide scan skips the projection shortcut. The top-down walk still calls the key-ordering routine on its scan leaf. The key-ordering routine changed from 1,815 to 1,853 instructions, including stack and field accesses. The slowdown stands. [Executable comparison](second-round-1390-empty-projection-requirements-planning-control-layout.json.gz).

stress/case_200/spark-off/logical_ns changed by +693,542 ns against 66,604. This timer ends when Spark returns its logical plan, before distribution enforcement starts. The 52 linked parsing and resolution bodies matched at 89,187 normalized instructions, including their field and stack accesses. The boxed query resolver matched at 528 bytes with alignment 16. This is a build-layout shift. [Executable comparison](second-round-1390-empty-projection-requirements-planning-control-layout.json.gz).

stress/case_200/spark-off/total_ns changed by +547,668 ns against 270,791. The attribution counted 1 empty-key projection visits and measured 324,396.0 ns in distribution enforcement. The key-ordering routine changed from 1,815 to 1,853 instructions, including stack and field accesses. The slowdown stands. [Executable comparison](second-round-1390-empty-projection-requirements-planning-control-layout.json.gz).

stress/case_200/spark-on/logical_ns changed by +698,583 ns against 70,250. This timer ends when Spark returns its logical plan, before distribution enforcement starts. The 52 linked parsing and resolution bodies matched at 89,187 normalized instructions, including their field and stack accesses. The boxed query resolver matched at 528 bytes with alignment 16. This is a build-layout shift. [Executable comparison](second-round-1390-empty-projection-requirements-planning-control-layout.json.gz).

stress/case_200/spark-on/total_ns changed by +596,624 ns against 181,167. The attribution counted 1 empty-key projection visits and measured 324,146.0 ns in distribution enforcement. The key-ordering routine changed from 1,815 to 1,853 instructions, including stack and field accesses. The slowdown stands. [Executable comparison](second-round-1390-empty-projection-requirements-planning-control-layout.json.gz).

paired/logical_median/spark-off/logical_ns changed by +16,042 ns against 15,479. The median uses all 25 ordinary statements. Their plans matched separately, including the set operations, named tables, CTE references, aggregates, joins, windows and correlated queries. The 96 linked parsing and resolution bodies matched at 118,932 normalized instructions, including their field and stack accesses. The boxed query resolver matched at 528 bytes with alignment 16. This is a build-layout shift. [Executable comparison](second-round-1390-empty-projection-requirements-planning-control-layout.json.gz).

The 4,320 processes retained 38,880 plans. All 678 traces and all 240 typed result checks passed. The Mac stayed on mains and its lid remained open. Baseline `3b871a14012f7ad01e9356191f86806f1e0190ff`. Candidate `6cd2894da608e65a6fa1f8719c4efef7221d770d`.

[Protocol](../second_round_168/1390-empty-projection-requirements.md), [all 360 phases](second-round-1390-empty-projection-requirements-comparisons.csv), [derived medians](second-round-1390-empty-projection-requirements-ordinary-logical.csv), [raw samples](second-round-1390-empty-projection-requirements-samples.jsonl.gz), [proof](second-round-1390-empty-projection-requirements-proof.json.gz) and [session](second-round-1390-empty-projection-requirements-session.json.gz).
