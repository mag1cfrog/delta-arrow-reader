# Native MAP with scalar list arguments

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The stock CLI at `e05994cb` registered neither `map` nor `make_array`. The proof build that linked the Spark crate registered both. On the four BIGINT ids 0 through 3, this statement failed in the linked build:

```sql
SELECT id, "map"(make_array('a'), make_array(id)) AS value
FROM bench ORDER BY id
```

Replacing the key with `make_array(CASE WHEN id >= 0 THEN 'a' ELSE 'z' END)` returned one map per row, each containing `a` and the row's id. The released DataFusion 54.1.0 crate independently produced the same length error and four-row control. Its `datafusion/functions-nested/src/map.rs` was byte-identical to the fork before this change. In `make_map_batch`, the scalar key list was unpacked to one entry and checked against the four outer rows in the value argument. Broadcasting the entire scalar list preserves the row count and its validity. The corrected linked build returned `{a: 0}`, `{a: 1}`, `{a: 2}` and `{a: 3}` for the original statement. [Fork provenance](../../UPSTREAM.md)

## Native controls

The matrix covers list widths one and two, every combination of constant and column operands, and NULL on either side, both sides or neither. Each case uses the result or error of its original two-column control. For MAP a NULL key list produces a NULL map. With a non-NULL key list and a NULL value list, the control raises a length error.

| Registered function names | Cases | Matched control before | Matched control after |
| --- | ---: | ---: | ---: |
| map | 32 | 16 | 32 |
| array_distance, list_distance | 64 | 64 | 64 |
| inner_product, dot_product | 64 | 64 | 64 |
| cosine_distance | 32 | 32 | 32 |

The #1559 registry replay returned rows for 114 names and the same errors as before for seven names. Only the original MAP statement changed, from the length error to four rows. The replay retains each statement, status and row count or diagnostic. [Native case results](fourth-1693-native-list-cases.json.gz), [121-name replay](fourth-1693-native-registry-replay.csv), [original replay](native-registry-1559-fixed-probes.csv)

## Spark path

The Spark SQL path and Spark 4.2.0 received the same four non-nullable BIGINT ids. In both ANSI modes, all 64 MAP_FROM_ARRAYS observations and 32 MAP observations matched every row and the complete executed schema. The other 32 MAP observations supplied a NULL map key. Spark returned NULL_MAP_KEY and the local Arrow error identified a null in the non-nullable key field. [Spark capture and generator](../../tests/fixtures/native-map-broadcast/), [local Spark observations](fourth-1693-spark-list-cases.json.gz)
