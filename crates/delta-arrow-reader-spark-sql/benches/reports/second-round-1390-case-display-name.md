# CASE output name construction

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Hold the candidate on `perf/1390-case-display-name`. The comparison misses the merge rule.

0 of 2 target statement and phase pairs improved beyond their A/A floor in at least one ANSI mode. 0 target cells slowed beyond the floor.

The CASE formatter allocates intermediate strings for WHEN, THEN and ELSE while building the resolved output name. The observed span includes copying the final text.

The formatter differential checks the original output bytes for both function spellings, empty and long argument lists, nested expressions, UTF-8 names and both distinct flags. Name resolution and result types follow their existing paths.

## Apple Silicon, native macOS

Times are ns per statement. The paired change is the median of the nine within-block differences. Cells in the final two columns compare the candidate with native-configured. Within-floor differences are not resolvable on Apple Silicon at the listed A/A floor.

| Statement | ANSI | Phase | Before | After | Change | Floor | Candidate gap to native | Native floor |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| stress/case_200 | off | logical_ns | 2,385,291 | 2,368,292 | -14,791 | 74,396 | 1,071,625 | 40,271 |
| stress/case_200 | off | total_ns | 7,592,708 | 7,562,750 | -14,541 | 171,417 | 1,578,293 | 156,396 |
| stress/case_200 | on | logical_ns | 2,388,333 | 2,367,375 | -24,583 | 55,271 | 1,059,875 | 40,271 |
| stress/case_200 | on | total_ns | 7,665,541 | 7,593,750 | -81,500 | 168,688 | 1,563,251 | 156,396 |

## Controls

Of 360 statement-phase comparisons and three derived ordinary logical medians, 2 control comparisons crossed their A/A slowdown floor.

paired/except/native-configured/total_ns changed by +178,292 ns against 166,541. The two plans produced the same right anti hash join, aggregate, projection and scans. Native SQL lowering, the configured analyzer and planner, and physical planning matched across 54 linked bodies and 33,280 normalized instructions. Linked state sizes and alignments in bytes were hash join 240/8, aggregate 176/8, projection 104/8, memory scan 32/8, query planner marker 0/1. This is a build-layout shift. [Executable comparison](second-round-1390-case-display-name-native-control-layout.json.gz).

stress/wide_400/native-plain/logical_ns changed by +79,750 ns against 72,584. The native logical phase builds a 400-column projection on one scan. SQL parsing, wildcard expansion, select-item lowering and projection schema construction matched across 13 linked bodies and 12,655 normalized instructions, including stack and field accesses. This is a build-layout shift. [Executable comparison](second-round-1390-case-display-name-native-control-layout.json.gz).

The 4,320 processes retained 38,880 plans. All 678 traces and all 240 typed result checks passed. The Mac stayed on mains and its lid remained open. Baseline `3b871a14012f7ad01e9356191f86806f1e0190ff`. Candidate `92ee8fb8ec58aca1ad18e1676f55429d8eef98bf`.

[Protocol](../second_round_168/1390-case-display-name.md), [all 360 phases](second-round-1390-case-display-name-comparisons.csv), [derived medians](second-round-1390-case-display-name-ordinary-logical.csv), [raw samples](second-round-1390-case-display-name-samples.jsonl.gz), [proof](second-round-1390-case-display-name-proof.json.gz) and [session](second-round-1390-case-display-name-session.json.gz).
