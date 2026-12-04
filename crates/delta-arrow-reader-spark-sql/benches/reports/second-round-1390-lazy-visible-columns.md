# Visible column collection during hidden field checks

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Hold the candidate on `perf/1390-lazy-visible-columns`. The comparison misses the merge rule.

0 of 8 target statement and phase pairs improved beyond their A/A floor in at least one ANSI mode. 0 target cells slowed beyond the floor.

Hidden field removal constructs owned qualified columns before it knows whether a projection is required. The narrower measurement records this materialization.

The source review kept the order of all field lookups and the first error. The differential compares full plans and errors with the original collector, including empty schemas, hidden fields throughout the schema, both metadata settings and an unknown field.

## Apple Silicon, native macOS

Times are ns per statement. The paired change is the median of the nine within-block differences. Cells in the final two columns compare the candidate with native-configured. Within-floor differences are not resolvable on Apple Silicon at the listed A/A floor.

| Statement | ANSI | Phase | Before | After | Change | Floor | Candidate gap to native | Native floor |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| stress/join_six | off | logical_ns | 370,000 | 345,584 | -34,249 | 75,729 | 145,792 | 21,271 |
| stress/join_six | on | logical_ns | 346,250 | 355,417 | 8,084 | 86,917 | 158,124 | 21,271 |
| paired/correlated_scalar | off | total_ns | 1,377,917 | 1,364,875 | -20,958 | 282,500 | 472,500 | 254,980 |
| paired/correlated_scalar | on | total_ns | 1,379,417 | 1,376,499 | -4,500 | 108,020 | 703,208 | 254,980 |
| paired/intersect | off | logical_ns | 277,458 | 228,500 | 7,791 | 73,938 | 125,958 | 25,854 |
| paired/intersect | on | logical_ns | 250,542 | 277,916 | 5,666 | 60,396 | 182,834 | 25,854 |
| paired/except | off | logical_ns | 252,625 | 260,084 | -1,916 | 73,271 | 163,458 | 23,625 |
| paired/except | on | logical_ns | 252,875 | 257,084 | 4,209 | 70,792 | 164,793 | 23,625 |
| paired/having | off | total_ns | 810,166 | 815,542 | 69,332 | 196,042 | 434,790 | 136,896 |
| paired/having | on | total_ns | 811,374 | 815,791 | -79,125 | 214,208 | 363,084 | 136,896 |
| stress/case_200 | off | logical_ns | 2,378,375 | 2,369,542 | -10,876 | 35,417 | 1,066,542 | 102,834 |
| stress/case_200 | off | total_ns | 7,595,708 | 7,552,000 | -76,458 | 115,271 | 1,501,125 | 362,354 |
| stress/case_200 | on | logical_ns | 2,384,125 | 2,359,458 | -28,708 | 71,354 | 1,073,416 | 102,834 |
| stress/case_200 | on | total_ns | 7,579,791 | 7,562,500 | 8,668 | 215,478 | 1,485,708 | 362,354 |
| paired/logical_median | off | logical_ns | 126,667 | 128,875 | 4,250 | 16,542 | 49,459 | 7,500 |
| paired/logical_median | on | logical_ns | 130,417 | 134,583 | 5,959 | 11,646 | 54,874 | 7,500 |

## Controls

Of 360 statement-phase comparisons and three derived ordinary logical medians, 4 control comparisons crossed their A/A slowdown floor.

stress/case_200/native-plain/physical_ns changed by +138,458 ns against 131,042. The native physical planner builds a CASE expression and projects it over the memory scan. All 28 selected planning bodies matched across 12,348 normalized instructions, including object field and stack offsets. Linked state sizes and alignments in bytes also matched (scan 32/8, projection 104/8, case 144/8, column 32/8, binary 40/8, literal 80/16). This is a build-layout shift. [Executable comparison](second-round-1390-lazy-visible-columns-native-control-layout.json.gz).

paired/null_filter/native-plain/logical_ns changed by +28,208 ns against 20,376. The native SQL resolver builds a projection and an OR of two IS NULL expressions. All 15 selected planning bodies matched across 12,383 normalized instructions, including object field and stack offsets. This is a build-layout shift. [Executable comparison](second-round-1390-lazy-visible-columns-native-control-layout.json.gz).

paired/null_filter/native-plain/physical_ns changed by +52,583 ns against 35,770. The native plan produces a FilterExec on a memory scan for the two IS NULL predicates. All 25 selected planning bodies matched across 12,244 normalized instructions, including object field and stack offsets. Linked state sizes and alignments in bytes also matched (scan 32/8, filter 96/8, null 16/8, column 32/8, binary 40/8). This is a build-layout shift. [Executable comparison](second-round-1390-lazy-visible-columns-native-control-layout.json.gz).

paired/null_filter/native-plain/total_ns changed by +78,499 ns against 55,562. The native plan produces a FilterExec on a memory scan for the two IS NULL predicates. All 40 selected planning bodies matched across 24,627 normalized instructions, including object field and stack offsets. Linked state sizes and alignments in bytes also matched (scan 32/8, filter 96/8, null 16/8, column 32/8, binary 40/8). This is a build-layout shift. [Executable comparison](second-round-1390-lazy-visible-columns-native-control-layout.json.gz).

The 4,320 processes retained 38,880 plans. All 678 traces and all 240 typed result checks passed. The Mac stayed on mains and its lid remained open. Baseline `3b871a14012f7ad01e9356191f86806f1e0190ff`. Candidate `76abf812b1385009233310f1dc82adec5d7a4e9f`.

[Protocol](../second_round_168/1390-lazy-visible-columns.md), [all 360 phases](second-round-1390-lazy-visible-columns-comparisons.csv), [derived medians](second-round-1390-lazy-visible-columns-ordinary-logical.csv), [raw samples](second-round-1390-lazy-visible-columns-samples.jsonl.gz), [proof](second-round-1390-lazy-visible-columns-proof.json.gz) and [session](second-round-1390-lazy-visible-columns-session.json.gz).
