# Current planning costs for the 148 group A rows

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The canonical and observed releases at `3b871a14012f7ad01e9356191f86806f1e0190ff` agreed on all 678 plan traces and all 232 checks of rows, schema, executed Arrow types and Delta scan reads. The 29 SQL statements include all 25 ordinary statements used for the two logical median targets.

## Apple Silicon, native macOS

Of the 148 inventory rows, 81 were slower than native-configured beyond the combined A/A floor, 67 fell within it and 0 were faster. Each row uses the median of the nine block-paired differences in ns per statement. [All 148 decisions and their resolved phase costs](second-round-1390-group-a-inventory-attribution.csv).

| Planning target | Rows | Slower | Within floor | Faster | Largest paired gap, ns | Top resolved phase at that row |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/wide_400 | 4 | 4 | 0 | 0 | 6,386,832 | physical_ns/logical_optimizer |
| stress/case_200 | 6 | 6 | 0 | 0 | 1,611,583 | physical_ns/analyzer |
| stress/cte_eight | 4 | 3 | 1 | 0 | 921,874 | physical_ns/logical_optimizer |
| stress/join_six | 6 | 2 | 4 | 0 | 826,563 | physical_ns/logical_optimizer |
| paired/cte_chain | 4 | 4 | 0 | 0 | 665,207 | physical_ns/logical_optimizer |
| paired/exists | 6 | 3 | 3 | 0 | 415,480 | physical_ns/analyzer |
| paired/three_way_join | 5 | 4 | 1 | 0 | 529,812 | physical_ns/analyzer |
| paired/correlated_scalar | 5 | 4 | 1 | 0 | 680,646 | physical_ns/logical_optimizer |
| paired/inner_join | 6 | 2 | 4 | 0 | 453,124 | physical_ns/analyzer |
| paired/union_all | 6 | 6 | 0 | 0 | 372,230 | physical_ns/logical_optimizer |
| paired/left_join | 6 | 3 | 3 | 0 | 428,250 | physical_ns/analyzer |
| paired/row_number | 6 | 0 | 6 | 0 | 295,020 | physical_ns/analyzer |
| paired/having | 6 | 5 | 1 | 0 | 481,521 | physical_ns/logical_optimizer |
| paired/delta_filter | 6 | 2 | 4 | 0 | 363,292 | physical_ns/logical_optimizer |
| paired/delta_projection | 5 | 2 | 3 | 0 | 276,416 | physical_ns/logical_optimizer |
| paired/except | 4 | 3 | 1 | 0 | 340,396 | logical_ns/resolution |
| paired/struct_access | 6 | 1 | 5 | 0 | 263,980 | physical_ns/analyzer |
| paired/map_access | 6 | 0 | 6 | 0 | 180,833 | physical_ns/analyzer |
| paired/window_sum | 6 | 1 | 5 | 0 | 265,062 | logical_ns/parse |
| paired/grouped_aggregates | 3 | 3 | 0 | 0 | 402,374 | physical_ns/analyzer |
| paired/intersect | 3 | 2 | 1 | 0 | 306,980 | logical_ns/resolution |
| paired/filter | 6 | 2 | 4 | 0 | 228,646 | logical_ns/parse |
| paired/ordered_limit | 6 | 4 | 2 | 0 | 254,417 | physical_ns/analyzer |
| paired/null_filter | 5 | 0 | 5 | 0 | 155,937 | logical_ns/parse |
| paired/global_aggregates | 4 | 3 | 1 | 0 | 420,750 | physical_ns/analyzer |
| paired/array_projection | 5 | 4 | 1 | 0 | 210,812 | physical_ns/analyzer |
| paired/projection | 5 | 2 | 3 | 0 | 153,625 | logical_ns/parse |
| paired/distinct | 6 | 4 | 2 | 0 | 163,520 | logical_ns/parse |
| paired/logical_median | 2 | 2 | 0 | 0 | 54,125 | logical_ns/parse |

The [phase table](second-round-1390-group-a-phases.csv) gives the inclusive Spark and native times, paired excess and A/A floor for every logical and physical component. The [routine table](second-round-1390-group-a-routines.csv) contains the individual parser, resolver, analyzer and optimizer observations. Some phase intervals contain others. Their sums would double-count work.

The two ordinary logical median rows use the 25 member process medians in the same configuration, arm and block. The [canonical and observed wall times](second-round-1390-group-a-wall.csv) include the member statements, stress statements and derived rows.

The session ran from 2026-12-04T02:52:21.847149+00:00 to 2026-12-04T03:18:36.138502+00:00 with the lid open, mains power throughout and no recorded transition. It retained 37,584 plans from 4,176 processes. [Protocol](../second_round_168/1390-group-a.md). [Row and trace proofs](second-round-1390-group-a-proof.json.gz), [Power and release receipts](second-round-1390-group-a-session.json.gz), [Compressed raw samples](second-round-1390-group-a-samples.jsonl.gz).
