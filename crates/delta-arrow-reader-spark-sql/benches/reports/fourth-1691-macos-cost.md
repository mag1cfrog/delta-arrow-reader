# Ordinary XML and JSON tuple costs after the literal corrections

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

[FROM_XML #1696](https://github.com/mag1cfrog/delta-arrow-reader/pull/1696) supplies the schema once per nonempty batch. [JSON_TUPLE #1697](https://github.com/mag1cfrog/delta-arrow-reader/pull/1697) supplies literal field names once per batch. The calls use separate argument adapters. Both previously materialized a string scalar at the length of the input array.

At the combined product commit `560a672b829277c0f998fa174cb0445bb5b149e3`, each corrected statement matched the captured rows and executed schema for all 8,192 IDs in a single batch, in both ANSI modes. The source fixtures contain one full Spark 4.2.0 capture per statement and mode. [XML fixtures](../../tests/fixtures/from-xml-schema), [JSON fixtures](../../tests/fixtures/json-tuple-fields).

The original failure records document ANSI off for each case. The pre-fix executable was not run in this round for either ANSI mode. The registry-wide large-input probe was not performed. The two named cases have a post-fix result. Coverage of the full registry remains open.

**Apple Silicon, native macOS.** Times are ns per input row after subtracting the projection. FROM_XML compares the original product with the XML fix. JSON_TUPLE compares the XML fix with the combined product. Each comparison uses the later build's A/A arms.

| Function | Mode | Before | After | Paired change | Floor | Decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| FROM_XML | native | -0.0002 | -0.0001 | -0.0000 | 0.0004 | within floor |
| FROM_XML | spark-off | 1457.2358 | 1467.1995 | +10.6267 | 16.2624 | within floor |
| FROM_XML | spark-on | 1456.6154 | 1468.9665 | +13.2897 | 115.6017 | within floor |
| JSON_TUPLE | native | -0.0001 | -0.0001 | +0.0000 | 0.0006 | within floor |
| JSON_TUPLE | spark-off | 304.9514 | 310.7187 | +3.9417 | 4.5354 | within floor |
| JSON_TUPLE | spark-on | 304.2525 | 309.7155 | +4.2249 | 2.9413 | slower |

The session completed 378 processes with 3,402 samples. Independent recalculation reproduced 18 paired decisions. Mains power and the open lid were verified at the beginning and end. The session monitor recorded no transition. [Protocol](../fourth_order/cost-1691.md), [all comparisons](fourth-1691-macos-cells.csv), [raw samples](fourth-1691-macos-samples.jsonl.gz), [recomputed results and host checks](fourth-1691-macos-audit.json), [per-block arms](fourth-1691-macos-comparisons.json.gz).

The ordinary JSON_TUPLE ANSI-on path is slower by 4.225 ns/row against a floor of 2.941 for its own correction. This difference remains open on #1414. Across both corrections together JSON_TUPLE is slower by 5.267 ns/row with ANSI off (floor 4.535) and 5.427 with ANSI on (floor 2.941). Neither native projection control was slower beyond its floor in either adjacent pair.
