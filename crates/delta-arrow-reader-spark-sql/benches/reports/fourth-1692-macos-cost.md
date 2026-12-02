# Corrected MAP_ENTRIES against native

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The native and both Spark paths agreed on the complete million-row fixture and executed types before timing. Both Spark paths return the singular key and value field names for the Arrow map in the benchmark.

**Apple Silicon, native macOS.** Times are ns/input row after projection subtraction. Each difference compares Spark and native within each block. The two independent native A/A arms establish the floor.

| Mode | Native | Spark | Spark minus native | Floor | Decision |
| --- | ---: | ---: | ---: | ---: | --- |
| spark-off | 0.1351 | 0.0202 | -0.1152 | 0.0022 | faster |
| spark-on | 0.1351 | 0.0201 | -0.1150 | 0.0022 | faster |

All nine blocks completed on mains with the lid open. The monitor found no power transition. The archive preserves 405 samples from 45 processes. [Protocol](../fourth_order/map-entries-native.md), [typed observations](fourth-1692-macos-typed.json.gz), [raw samples](fourth-1692-macos-samples.jsonl.gz), [block arms and comparisons](fourth-1692-macos-comparisons.json.gz), [power checks and archive checksum](fourth-1692-macos-audit.json).

Both Spark modes were faster than native beyond the native A/A floor. [The 13-form layout comparison](https://github.com/mag1cfrog/delta-arrow-reader/blob/c3e5da21/crates/delta-arrow-reader-spark-sql/benches/reports/fourth-1692-map-layouts.md) records the behavior of both Arrow layouts before and after correction.
