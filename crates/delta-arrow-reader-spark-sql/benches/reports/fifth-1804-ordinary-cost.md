# Ordinary execution cost of the #1804 corrections

Apple Silicon, native macOS. MacBook Pro Mac14,6, Apple M2 Max, macOS 26.7.3.

The [cell table](fifth-1804-ordinary-cost.csv) gives the predecessor, corrected build, paired change, floor, and decision in ns per input row. Each cost uses both builds in the same nine-block session. The [protocol](../fifth_order/ordinary_cost/protocol.md) defines the schedule and preflight.

**Apple Silicon, native macOS**

| Cause | Attempt | Session | Distinct timed configurations | Raw samples | Receipt and proof |
| ---: | ---: | --- | ---: | --- | --- |
| 1 | 1 | complete | 21 | [samples](fifth-1804-ordinary-cost-01-01-samples.jsonl.gz) | [receipt](fifth-1804-ordinary-cost-01-01-receipt.json.gz) |
| 2 | 1 | complete | 9 | [samples](fifth-1804-ordinary-cost-02-01-samples.jsonl.gz) | [receipt](fifth-1804-ordinary-cost-02-01-receipt.json.gz) |
| 3 | 1 | complete | 9 | [samples](fifth-1804-ordinary-cost-03-01-samples.jsonl.gz) | [receipt](fifth-1804-ordinary-cost-03-01-receipt.json.gz) |
| 4 | 1 | complete | 3 | [samples](fifth-1804-ordinary-cost-04-01-samples.jsonl.gz) | [receipt](fifth-1804-ordinary-cost-04-01-receipt.json.gz) |
| 5 | 1 | complete | 3 | [samples](fifth-1804-ordinary-cost-05-01-samples.jsonl.gz) | [receipt](fifth-1804-ordinary-cost-05-01-receipt.json.gz) |
| 6 | 1 | complete | 3 | [samples](fifth-1804-ordinary-cost-06-01-samples.jsonl.gz) | [receipt](fifth-1804-ordinary-cost-06-01-receipt.json.gz) |
| 7 | 1 | complete | 5 | [samples](fifth-1804-ordinary-cost-07-01-samples.jsonl.gz) | [receipt](fifth-1804-ordinary-cost-07-01-receipt.json.gz) |

## Cells above their floor

**Apple Silicon, native macOS**

| Cause and configuration | Predecessor | Corrected | Paired change | Floor | Judgment |
| --- | ---: | ---: | ---: | ---: | --- |
| 1. window.window.max_by.filtered (spark-on) | 555.855709 | 556.674250 | +2.539041 | 1.751959 | slower, review pending |
| 6. scalar.string.overlay (spark-off) | 35.530292 | 35.832166 | +0.304541 | 0.119146 | slower, review pending |
| 6. scalar.string.overlay (spark-on) | 35.541292 | 35.793458 | +0.359669 | 0.281876 | slower, review pending |
| 7. scalar.url.try_parse_url (spark-off) | 181.047625 | 286.025958 | +104.978333 | 7.070313 | slower, review pending |
| 7. scalar.url.try_parse_url (spark-on) | 181.261792 | 287.604250 | +106.056209 | 9.716083 | slower, review pending |

## Exclusions and repeated controls

<details><summary>Statements, modes and reasons</summary>

| Cause | Configuration | Stage | Reason |
| ---: | --- | --- | --- |
| 1 | `functions/window.window.max_by.b68c2fca/native` | preflight | Identical query, projection and configuration scheduled as window.window.min_by.95264ad1/native |
| 1 | `functions/window.window.max_by.b68c2fca/spark-off` | preflight | Identical query, projection and configuration scheduled as window.window.max_by/spark-off |
| 1 | `functions/window.window.max_by.b68c2fca/spark-on` | preflight | Identical query, projection and configuration scheduled as window.window.max_by/spark-on |
| 1 | `functions/window.window.max_by.filtered/native` | preflight | Identical query, projection and configuration scheduled as window.window.min_by.95264ad1/native |
| 1 | `functions/window.window.max_by.range/native` | preflight | Identical query, projection and configuration scheduled as window.window.min_by.95264ad1/native |
| 1 | `functions/window.window.min_by.95264ad1/spark-off` | preflight | Identical query, projection and configuration scheduled as window.window.min_by/spark-off |
| 1 | `functions/window.window.min_by.95264ad1/spark-on` | preflight | Identical query, projection and configuration scheduled as window.window.min_by/spark-on |
| 1 | `functions/window.window.min_by.filtered/native` | preflight | Identical query, projection and configuration scheduled as window.window.min_by.95264ad1/native |
| 1 | `functions/window.window.min_by.range/native` | preflight | Identical query, projection and configuration scheduled as window.window.min_by.95264ad1/native |
| 7 | `functions/scalar.url.try_parse_url/native` | preflight | Identical query, projection and configuration scheduled as scalar.url.parse_url/native |

</details>
