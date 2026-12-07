# SF1 timestamp array clock results

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The original and final ordinary drivers and the two batch-clock builds ran in one native session. The frozen reference check covered decoded rows, executed types, output partitions and source I/O. There were 0 excluded configurations. All nine blocks completed on mains power with an open lid, giving 432 processes and 3,888 retained queries.

## Apple Silicon, native macOS

All times are milliseconds per query. The ordinary columns measure elapsed time for the whole statement. The next four columns sum the Utf8View parser and timestamp array collector batch intervals across partitions. The two native controls recorded zero Spark calls. Ordinary and observed wall times, batch counts and empty-clock totals are in the paired results file. Each driver and metric uses its own final A/A floor.

| Statement and mode | Ordinary original | Ordinary final | Change | Floor | Array original | Array final | Change | Floor | Matched cost |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| parsers/timestamp_ltz/native | 342.3843 | 345.0315 | 2.6472 | 6.9674 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | No |
| parsers/timestamp_ltz/spark-off | 296.1037 | 299.6372 | 3.7565 | 3.6509 | 98.0427 | 98.9287 | 1.2906 | 3.4097 | No |
| parsers/timestamp_ltz/spark-on | 295.9546 | 299.7620 | 2.3653 | 3.7810 | 98.1389 | 99.0124 | -0.0318 | 4.7919 | No |
| parsers/timestamp_ntz/native | 312.9277 | 315.4639 | 1.7363 | 3.4774 | 0.0000 | 0.0000 | 0.0000 | 0.0000 | No |
| parsers/timestamp_ntz/spark-off | 298.2185 | 300.5211 | 2.3645 | 4.5264 | 100.0766 | 101.5905 | 0.7323 | 3.8633 | No |
| parsers/timestamp_ntz/spark-on | 297.5724 | 299.8300 | 2.8483 | 7.8414 | 100.3662 | 100.8603 | 0.5321 | 5.1356 | No |

The observed executables retain the same reached Utf8View worker as their ordinary counterpart. On the original product it has 109 instructions and a 128-byte frame. On the final product it has 203 instructions and a 176-byte frame. Each pair agrees on worker opcodes, stack operations, and the sizes of the ASCII decoder and localize calls. [Call paths and stack comparisons](second-round-1695-timestamp-array-clock-worker.json.gz). None of the three original flags meets the full cost and worker rule for a parser trial. The three original differences remain open.

[Protocol](../second_round_168/1695-timestamp-array-clock.md), [all paired metrics](second-round-1695-timestamp-array-clock-pairs.csv), [compressed raw queries](second-round-1695-timestamp-array-clock-samples.jsonl.gz), [complete decoded comparisons](second-round-1695-timestamp-array-clock-proof.json.gz) and [host and release receipt](second-round-1695-timestamp-array-clock-receipt.json.gz).
