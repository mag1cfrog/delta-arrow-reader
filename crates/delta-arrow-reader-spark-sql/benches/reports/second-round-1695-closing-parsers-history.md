# Closing parsers source history

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The [protocol](../second_round_168/1695-closing-statement-history.md) registered 6 release builds. The Mac stayed on mains with the lid open throughout nine blocks. The schedule produced 864 processes and 7,776 retained observations. The [complete comparisons](second-round-1695-closing-parsers-history-pairs.csv) give all measured source pairs. The [proof](second-round-1695-closing-parsers-history-proof.json.gz), [power and release receipt](second-round-1695-closing-parsers-history-receipt.json.gz) and [raw samples](second-round-1695-closing-parsers-history-samples.jsonl.gz) accompany this report.

## Apple Silicon, native macOS

| Cell | Original | Final | Paired change | Floor | Decision | Adjacent slower boundaries retained at the final product |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| parsers/timestamp_ltz/native/query_complete_ns | 342,357,041.000 | 344,214,583.000 | 1,851,375.000 | 2,475,916.500 | within floor | None |
| parsers/timestamp_ltz/spark-off/query_complete_ns | 296,732,917.000 | 299,176,083.000 | 3,058,625.000 | 3,006,729.500 | slower | None |
| parsers/timestamp_ltz/spark-on/query_complete_ns | 296,048,000.000 | 299,464,125.000 | 3,451,375.000 | 5,580,791.500 | within floor | None |
| parsers/timestamp_ntz/native/query_complete_ns | 312,685,583.000 | 315,252,167.000 | 2,765,250.000 | 5,045,083.500 | within floor | None |
| parsers/timestamp_ntz/spark-off/query_complete_ns | 298,115,584.000 | 301,751,042.000 | 3,669,084.000 | 5,000,062.500 | within floor | None |
| parsers/timestamp_ntz/spark-on/query_complete_ns | 297,242,500.000 | 300,435,458.000 | 2,874,917.000 | 5,194,104.000 | within floor | None |

Statement costs are ns/statement.

Every one of the 36 release and configuration checks compared 6,001,215 decoded rows with the frozen output. LTZ returns a UTC-tagged microsecond timestamp. NTZ returns an untagged microsecond timestamp. All checks passed. The first timing invocation stopped at the clean-worktree check before creating a timing directory or recording a sample. The complete session started at block one with the registered binaries and schedule.

Four of the five initial parser flags were within the floor in this history. LTZ with ANSI off was +3.059 ms/statement from the original to the final product, against a floor of 3.007 ms. The change was +0.797 ms from the start of #1695 to the final product, within the same floor. The initial increase at #1709 reversed: the final product was 5.099 ms faster than #1709 (floor 3.007 ms). No measured interval retained an above-floor increase relative to its immediate predecessor through the final product.

Both timestamp statements construct the text with DataFusion's native concat. Native uses Arrow's timestamp cast. Spark uses the unformatted timestamp parser. These plans do not execute the SparkConcat change in #1709, the eager zone-shift change in #1771 or the text-to-DATE change in #1788. The six closing plan pairs match byte for byte. The executed query includes both planning and streaming. The selected native query driver, Arrow cast, concat, timestamp field parser, projection, scan and Parquet stream have matching normalized instructions. The non-EXPLAIN session uses the same 904-instruction optimizer body. The optimizer body that changed from 920 to 923 instructions belongs to the Spark LIKE guard, which skips these queries. Four address pairs in SparkTimestamp refer to identical strings or source-location data. Its two remaining differing calls handle Utf8 and LargeUtf8. The frozen Utf8View branch calls the same iterator and parser. These checks resolve the timestamp adapter's ten differing positions.

The SF1 scan reads data files through DirectParquetReader. The outer TryUnfold stream has size 904 and alignment 8 in both binaries. Its 683-instruction poll, the 345-instruction poll helper, the 531-instruction Next poll and the decoder's push_ranges and try_decode routines match. Both native queries read 25,585,934 bytes in 58 range requests. The earlier ParquetObjectReader entry belongs to a different kernel stream. The thirteen ProjectionExec receiver records all have size 104, alignment 8, and matching drop and execute slots. Together with the native planner, cast, projection and stream checks above, this accounts for the initial native LTZ and NTZ flags as build-layout shifts. The three initial Spark parser flags retain their closing decisions. Their shared Spark planning path has additional unresolved operands, and the history did not locate a persistent #1695 source boundary for any of them. See the [routine and state comparison](second-round-1695-closing-statement-history-layout.json.gz).
