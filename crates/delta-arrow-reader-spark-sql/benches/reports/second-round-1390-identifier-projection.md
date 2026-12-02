# Bare identifier projection comparison

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Held.** The plain projection logical phase changed by -15,625 / -54,292 ns in ANSI off / on. Its floors were 64,270 / 67,916 ns. None of the 360 phases crossed its floor. Keep `perf/1390-identifier-projection` at `c3e83a8933db4ccc010bb5d01f537b2c7121f979`. The first draft admitted numeric words. The differential test caught the input `SELECT 1 FROM left_inputs` before either release was timed. The measured revision requires an ASCII identifier start and keeps numeric words, including exponents and literal suffixes, on the general parser.

At staging `9d101a55b1ba` and candidate `c3e83a8933db`, all 678 plan traces and 240 complete result and schema checks agreed with their references. The differential test passed before timing.

## Apple Silicon, native macOS

The nine-block session ran from 2026-12-02T19:24:23.070013+00:00 to 2026-12-02T19:53:37.997497+00:00 with mains power and the lid open throughout. It retained 38,880 planning measurements in 4,320 processes. The target is paired/projection, logical phase. Units are ns per statement.

| Configuration | Before | After | Paired change | A/A floor | Decision | Gap to native after | Native A/A floor |
| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| native-configured | 51,333 | 83,292 | -8,125 | 48,166 | within floor | +0 | 48,166 |
| spark-off | 63,833 | 41,792 | -15,625 | 64,270 | within floor | -32,833 | 48,166 |
| spark-on | 97,500 | 48,375 | -54,292 | 67,916 | within floor | +2,917 | 48,166 |
| native-plain | 41,375 | 83,250 | +21,875 | 33,250 | within floor | +6,458 | 48,166 |

## Review

The decoder selects the restricted expression parser only after the lexer recognizes a complete list of non-keyword identifiers and an unqualified table name. The original statement and table productions still construct the query. Keywords, quoted names, literals, aliases, predicates and additional statements use the complete parser. The parser differential compares the original AST, identifier flags and byte spans, as well as failure details.

## Controls

Of 360 phase comparisons, 0 crossed their slowdown floor. The per-cell table includes all 30 statements and all four configurations.

[Protocol](../second_round_168/1390-identifier-projection.md), [complete paired table](second-round-1390-identifier-projection-comparisons.csv), [typed reference checks](second-round-1390-identifier-projection-proof.json.gz), [binary and power receipts](second-round-1390-identifier-projection-session.json.gz), [raw planning samples](second-round-1390-identifier-projection-samples.jsonl.gz).

## Six group B rows at staging

All three candidates stayed on separate branches. The staging product for these rows is still `9d101a55`. This table uses the staging and native-before arms of the last complete session. Each gap pairs the process medians within blocks. Its native A/A floor is specific to that statement and phase. The round's closing run still decides the state of each inventory row.

**Apple Silicon, native macOS**, ns per statement.

| Statement | Configuration | Phase | Staging Spark | Staging native | Paired gap | Native floor |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| paired/intersect | spark-off | total | 690,291 | 423,417 | +306,625 | 375,250 |
| stress/in_1000 | spark-off | physical | 3,793,542 | 3,173,875 | +543,208 | 631,272 |
| stress/in_1000 | spark-on | physical | 3,799,667 | 3,173,875 | +554,084 | 631,272 |
| paired/grouped_aggregates | spark-on | total | 705,376 | 408,833 | +332,542 | 371,438 |
| paired/intersect | spark-off | physical | 427,125 | 342,500 | +122,417 | 309,208 |
| paired/projection | spark-on | logical | 97,500 | 51,333 | +24,958 | 48,166 |

The [original group B attribution](second-round-1390-group-b.md) separates the measured components. The two IN-1000 physical modes had two trials, one on [the correlated-subquery analyzer](second-round-1390-presence.md) and one on [the metadata walk](https://github.com/mag1cfrog/delta-arrow-reader/blob/af92f807f48b8c5ef3c65fe5dfb30404f08911eb/crates/delta-arrow-reader-spark-sql/benches/reports/second-round-1390-list-metadata.md). The bare projection had the parser comparison above. The grouped aggregate total and INTERSECT physical stayed inside their native floors in the attribution and final staging observation. The INTERSECT total crossed the native floor in the attribution. The measured resolver span covers both inputs, type coercion and set lowering. It did not isolate another redundant operation beyond the set-resolution work already in staging. All six rows remain open for the final run. The 148 group A rows on #1390 wait until all group B owners have been worked.
