# Borrowed field equality in the scan rename check

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Hold the candidate on `perf/1390-borrow-rename-fields`. The comparison misses the merge rule.

The ordinal guard compares two renamed copies of a scan field per column. The paired comparison replay subtracts the cost of reading the same fields.

Arrow 58.4.0 field equality compares the data type, nullability, metadata and name. The old code overwrites the source name before the comparison. The differential uses that operation as its reference and includes nested fields and dictionaries.

## Apple Silicon, native macOS

Times are ns per statement. The paired change is the median of the nine within-block differences. Cells in the final two columns compare the candidate with native-configured.

| Statement | ANSI | Phase | Before | After | Change | Floor | Candidate gap to native | Native floor |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| stress/wide_400 | off | physical_ns | 9,867,042 | 9,820,625 | -32,292 | 438,021 | 6,280,208 | 346,438 |
| stress/wide_400 | off | total_ns | 11,976,167 | 11,925,459 | -32,084 | 612,291 | 6,194,041 | 618,396 |
| stress/wide_400 | on | physical_ns | 10,031,834 | 9,837,250 | -3,584 | 410,812 | 6,389,999 | 346,438 |
| stress/wide_400 | on | total_ns | 12,185,334 | 11,941,084 | 1,792 | 547,770 | 6,443,166 | 618,396 |

## Controls

Of 360 statement-phase comparisons and three derived ordinary logical medians, 1 control comparisons crossed their A/A slowdown floor.

paired/null_filter/native-plain/total_ns changed by +78,165 ns against 76,042. All 31 linked routine bodies (19,084 instructions) matched after normalization. The five linked plan and expression state layouts matched. This is a build-layout shift. [Executable comparison](second-round-1390-borrow-rename-fields-native-null-filter-layout.json.gz).

The 4,320 processes retained 38,880 plans. All 678 traces and all 240 typed result checks passed. The Mac stayed on mains and its lid remained open. Baseline `3b871a14012f7ad01e9356191f86806f1e0190ff`. Candidate `14185d73f66745b2d5b9577716a216174e98ffbb`.

[Protocol](../second_round_168/1390-borrow-rename-fields.md), [all 360 phases](second-round-1390-borrow-rename-fields-comparisons.csv), [derived medians](second-round-1390-borrow-rename-fields-ordinary-logical.csv), [raw samples](second-round-1390-borrow-rename-fields-samples.jsonl.gz), [proof](second-round-1390-borrow-rename-fields-proof.json.gz) and [session](second-round-1390-borrow-rename-fields-session.json.gz).
