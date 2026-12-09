# Bare identifier projection compiled in the frontend

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The [first attempt](../third_round_168/trials/identifier-frontend-recovery.md) stopped in block 6 and retained 376,416 observations. The power record and partial archives accompany the recovery. Both runs use 3f52ee48f1e7e0c60708d4aeed2854de430edb4a and a856bf86239cddb37155929b113711f211dbdf41. The restored scoped statement parser matches the before build at 915 normalized instructions and matching stack and state accesses. [Parser evidence](third-round-1390-identifier-frontend-scoped-layout.json.gz).

## Apple Silicon, native macOS

The restarted session completed 9 blocks with 632,448 observations and no power transition. The two focused parser tests, 678 traces and 120 execution checks passed. Times are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| paired/projection | spark-off | logical_ns | 64,979.50 | 47,583.50 | -16,458.00 | 30,156.25 | within floor |
| paired/projection | spark-on | logical_ns | 63,520.50 | 50,812.50 | -12,728.50 | 6,781.25 | faster |
| paired/window_sum | spark-on | physical_ns | 323,458.50 | 336,395.50 | 14,584.00 | 13,948.00 | slower |
| paired/delta_projection | spark-on | physical_ns | 276,854.00 | 281,875.00 | 10,375.50 | 6,281.00 | slower |
| stress/case_200 | spark-on | physical_ns | 4,775,833.50 | 4,863,750.00 | 86,292.00 | 69,322.75 | slower |

The projection meets the target with ANSI on. The controls that cross their floor are all in Spark physical planning. The scans, projection and window operator state records matched. The linked scan-rename routine has 381 instructions on each side, but uses different argument registers at its field-operation calls. For example, the same stack slots are passed in x8 and x0 in the before build and x0 and x1 in the after build. The ordinary logical parser now matches. The physical rule cannot waive these flags. Separate the restricted grammar from the Spark crate and keep the call-site type and result handling stable for the next check. [Physical instruction and state comparisons](third-round-1390-identifier-frontend-physical-control-layout.json.gz).

[Protocol](../third_round_168/trials/identifier-frontend.md), [cells](third-round-1390-identifier-frontend-cells.csv), [correctness proof](third-round-1390-identifier-frontend-proof.json), [power receipt](third-round-1390-identifier-frontend-receipt.json).

Compressed samples for the complete session: [1](third-round-1390-identifier-frontend-block-01.jsonl.gz), [2](third-round-1390-identifier-frontend-block-02.jsonl.gz), [3](third-round-1390-identifier-frontend-block-03.jsonl.gz), [4](third-round-1390-identifier-frontend-block-04.jsonl.gz), [5](third-round-1390-identifier-frontend-block-05.jsonl.gz), [6](third-round-1390-identifier-frontend-block-06.jsonl.gz), [7](third-round-1390-identifier-frontend-block-07.jsonl.gz), [8](third-round-1390-identifier-frontend-block-08.jsonl.gz), [9](third-round-1390-identifier-frontend-block-09.jsonl.gz).
