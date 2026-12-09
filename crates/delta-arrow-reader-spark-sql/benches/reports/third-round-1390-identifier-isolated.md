# Bare identifier projection in a separate parser module

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

## Apple Silicon, native macOS

Compared 3f52ee48f1e7e0c60708d4aeed2854de430edb4a with 1f9707072e141a7cb75de8be7c01ff01f05200ea. Both focused parser tests, 678 trace comparisons and 120 execution checks passed. Nine blocks retained 632,448 observations and recorded no power transition. All costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Raw decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| paired/projection | spark-off | logical_ns | 62,937.00 | 48,854.50 | -15,812.00 | 9,375.00 | faster |
| paired/projection | spark-on | logical_ns | 63,625.00 | 50,625.00 | -15,291.50 | 11,999.75 | faster |
| paired/ordered_limit | native-plain | logical_ns | 44,000.00 | 47,917.00 | 3,917.00 | 3,073.00 | slower |
| paired/ordered_limit | native-plain | physical_ns | 132,521.00 | 144,416.50 | 11,374.50 | 9,718.75 | slower |
| paired/ordered_limit | native-plain | total_ns | 176,875.00 | 192,354.50 | 15,334.00 | 11,562.50 | slower |
| paired/row_number | spark-off | logical_ns | 94,104.00 | 98,104.00 | 4,021.00 | 2,875.50 | slower |
| paired/row_number | spark-off | physical_ns | 334,333.00 | 350,062.00 | 16,063.00 | 9,302.00 | slower |
| paired/row_number | spark-off | total_ns | 427,270.50 | 448,458.50 | 21,479.50 | 12,051.75 | slower |
| stress/case_200 | spark-off | physical_ns | 4,767,833.00 | 4,803,645.50 | 33,000.00 | 20,187.50 | slower |
| stress/case_200 | spark-off | total_ns | 6,997,063.00 | 7,020,167.00 | 25,688.50 | 20,708.25 | slower |
| stress/in_1000 | spark-off | logical_ns | 560,083.50 | 563,125.00 | 3,229.00 | 2,729.25 | slower |
| stress/in_1000 | spark-off | physical_ns | 3,185,791.00 | 3,194,666.50 | 8,583.50 | 7,323.00 | slower |
| stress/in_1000 | spark-off | total_ns | 3,745,729.50 | 3,765,542.50 | 18,603.00 | 7,021.25 | slower |
| stress/in_1000 | native-plain | physical_ns | 2,501,979.00 | 2,520,333.50 | 17,812.50 | 11,958.50 | slower |
| stress/in_1000 | native-plain | total_ns | 3,163,645.50 | 3,177,333.50 | 14,709.00 | 14,291.25 | slower |

Both projection targets pass. The code in the original Sail parser module is the same, but the linked statement entry differs (915 versus 882 instructions). The native comparison matched 89 of 90 routines and 60,598 instructions, including parser, IN-list, sort and the linked physical state layouts. The ordered-limit logical control has matching parser and logical lowering instructions. One optimizer routine differs, so the native physical and total flags remain open. [Native executable comparison](third-round-1390-identifier-isolated-native-layout.json.gz). The remaining slowdowns preclude a merge of this executable. The next source check removes the restricted parser from the Sail analyzer crate entirely, so its Rust compilation has only the original parser code.

[Protocol](../third_round_168/trials/identifier-isolated.md), [cells](third-round-1390-identifier-isolated-cells.csv), [proof](third-round-1390-identifier-isolated-proof.json), [instruction comparison](third-round-1390-identifier-isolated-scoped-layout.json.gz), [power receipt](third-round-1390-identifier-isolated-receipt.json).

Compressed samples by block: [1](third-round-1390-identifier-isolated-block-01.jsonl.gz), [2](third-round-1390-identifier-isolated-block-02.jsonl.gz), [3](third-round-1390-identifier-isolated-block-03.jsonl.gz), [4](third-round-1390-identifier-isolated-block-04.jsonl.gz), [5](third-round-1390-identifier-isolated-block-05.jsonl.gz), [6](third-round-1390-identifier-isolated-block-06.jsonl.gz), [7](third-round-1390-identifier-isolated-block-07.jsonl.gz), [8](third-round-1390-identifier-isolated-block-08.jsonl.gz), [9](third-round-1390-identifier-isolated-block-09.jsonl.gz).
