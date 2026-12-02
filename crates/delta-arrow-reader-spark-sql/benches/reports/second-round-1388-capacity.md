# SF1 CONCAT batch capacity comparison

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Pass.** At `d72e3c66`, standalone SF1 CONCAT improved beyond its paired floor in both ANSI modes. Its remaining difference to native was 1.416 ms off (3.253 ms floor) and 1.322 ms on (1.940 ms floor). No admitted control was slower. Both target rows meet their macOS native references, so the proposed second change to their NULL-mask handling is unnecessary.

## Apple Silicon, native macOS

The nine-block session ran from 2026-12-02T13:34:03.802692+00:00 to 2026-12-02T13:47:32.153671+00:00 on mains with the lid open throughout. It retained 2,916 measurements in 324 processes. SF1 rows are milliseconds per statement. FIND_IN_SET is ns/input row. Before and after are process-series medians. The change is the median of the per-block paired differences.

| Statement | Configuration | Unit | Before | After | Change | Floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| concat_only | native | ms/statement | 149.669 | 147.260 | -2.676 | 1.940 | faster |
| concat_only | spark-off | ms/statement | 152.748 | 148.587 | -4.155 | 3.253 | faster |
| concat_only | spark-on | ms/statement | 153.102 | 148.638 | -4.198 | 0.869 | faster |
| string_functions | native | ms/statement | 368.102 | 371.204 | +1.843 | 3.160 | within floor |
| string_functions | spark-off | ms/statement | 359.720 | 355.101 | -4.437 | 3.406 | faster |
| string_functions | spark-on | ms/statement | 360.091 | 355.659 | -4.666 | 2.997 | faster |
| scalar.string.find_in_set | native | ns/row | 28.781 | 27.842 | -1.017 | 0.581 | faster |
| scalar.string.find_in_set | spark-off | ns/row | 28.950 | 27.559 | -1.467 | 0.986 | faster |
| scalar.string.find_in_set | spark-on | ns/row | 28.468 | 27.669 | -0.897 | 1.026 | within floor |

## Correctness and review

The candidate reached the existing native concat builder using a new sufficient capacity bound for one argument shape. A valid non-null view has at most the larger of its inline limit and the largest backing buffer's byte length. Dividing the Utf8 byte budget by the number of rows avoids an overflowing product. NULL slots can contain encoded lengths outside that bound, so the shortcut rejects nullable inputs. Any inconclusive bound falls back to the exact guard. The differential tests compare the original materialization and the encoded-length decision across inline/external values, NULLs, both scalar string representations, offset strings and the budget boundary. All six targeted tests passed.

All 6,001,215 SF1 rows, executed types, partitions and source reads matched the original reference for every admitted shape and mode in both releases. All one million FIND_IN_SET rows and types matched. The scalar collection CONCAT reproduced its earlier semantic mismatch against native, with every same-mode outcome identical to the recorded reference. It was excluded before timing. [Admission record](second-round-1388-capacity-proof.json.gz)

[Protocol](../second_round_168/1388-capacity.md), [all estimates and native gaps](second-round-1388-capacity-comparisons.csv), [compressed samples](second-round-1388-capacity-samples.jsonl.gz), [power, source and test receipts](second-round-1388-capacity-session.json.gz).
