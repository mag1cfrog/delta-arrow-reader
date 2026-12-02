# IN-1000 subquery analyzer comparison

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Held.** IN-1000 physical improved by 114,459 ns with ANSI off and 132,374 ns with ANSI on. Its floors were 398,354 and 331,771 ns. Neither target passed the preregistered gain. No other phase was slower beyond its floor. The candidate remains on `perf/1390-subquery-presence` at `8940412f0d7cf7a078d5f4f18c5a0e9fcd4c56b2`.

Staging `9d101a55b1ba` and candidate `8940412f0d7c` matched all 678 plan traces and the 240 complete result and schema comparisons. The targeted differential compared the original and guarded analyzer on simple projections, filters and aggregates, SQL subqueries and a set operation.

## Apple Silicon, native macOS

The complete restart ran from 2026-12-02T17:27:32.898598+00:00 to 2026-12-02T17:57:26.809745+00:00. Power stayed on mains and the lid stayed open. The nine blocks retained 38,880 plans across 4,320 processes. The earlier interrupted attempt has its own archive in #1713. The unit throughout is ns per statement.

| IN-1000 physical | Before | After | Paired change | Floor | Decision | After native | Gap to native | Native floor |
| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| native-configured | 3,143,166 | 3,131,542 | -32,208 | 564,834 | within floor | 3,131,542 | +0 | 564,834 |
| spark-off | 3,852,500 | 3,553,625 | -114,459 | 398,354 | within floor | 3,131,542 | +467,500 | 564,834 |
| spark-on | 3,740,167 | 3,616,791 | -132,374 | 331,771 | within floor | 3,131,542 | +469,000 | 564,834 |
| native-plain | 2,685,125 | 2,718,083 | -15,708 | 399,042 | within floor | 3,131,542 | -405,250 | 564,834 |

## Controls

The runner checked 360 statement, phase and configuration combinations. 0 control observations crossed their slowdown floor before instruction comparison. The CSV includes all paired estimates and each configuration's state against native.


[Protocol](../second_round_168/1390-subquery-presence.md), [full comparison table](second-round-1390-presence-comparisons.csv), [complete reference checks](second-round-1390-presence-proof.json.gz), [power and release checks](second-round-1390-presence-session.json.gz), [compressed raw samples](second-round-1390-presence-samples.jsonl.gz).

## Review and remaining difference

Only projection, filter, aggregate, relation alias and scan nodes qualify for the shortcut. DataFusion exposes scalar, EXISTS, IN and set-comparison subqueries as logical subquery nodes in this traversal. Any other node or traversal error selects the original rule. Native plain has no Spark analyzer. Native configured keeps its existing early return when Spark expression semantics are absent.

The staging gaps to native were +455,959 and +563,084 ns against a native floor of 564,834 ns in this session. The earlier group B attribution resolved both gaps against its native A/A floor of 281,166 ns. Both observations remain open for confirmation. The evidence leaves the separate measured metadata-alias walk available for a bounded trial on the original staging code.
