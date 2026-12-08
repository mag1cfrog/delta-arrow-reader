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
| 8 | 1 | complete | 16 | [samples](fifth-1804-ordinary-cost-08-01-samples.jsonl.gz) | [receipt](fifth-1804-ordinary-cost-08-01-receipt.json.gz) |
| 11 | 1 | complete | 4 | [samples](fifth-1804-ordinary-cost-11-01-samples.jsonl.gz) | [receipt](fifth-1804-ordinary-cost-11-01-receipt.json.gz) |
| 12 | 1 | complete | 6 | [samples](fifth-1804-ordinary-cost-12-01-samples.jsonl.gz) | [receipt](fifth-1804-ordinary-cost-12-01-receipt.json.gz) |
| 13 | 1 | complete | 2 | [samples](fifth-1804-ordinary-cost-13-01-samples.jsonl.gz) | [receipt](fifth-1804-ordinary-cost-13-01-receipt.json.gz) |
| 14 | 1 | complete | 34 | [samples](fifth-1804-ordinary-cost-14-01-samples.jsonl.gz) | [receipt](fifth-1804-ordinary-cost-14-01-receipt.json.gz) |

## Results

The twelve release pairs completed nine blocks each and retained 37,260 samples. All 115 eligible configurations finished. Both endpoints and monitoring throughout each session recorded mains power, High Power mode and an open lid. The paired change exceeded the floor in 20 slower configurations. Three were build-layout shifts. Seventeen ordinary-path increases remain open. Another 93 configurations were within their floor. SEQUENCE was faster by 0.552 ns/row with ANSI off and 0.580 ns/row with ANSI on.

The filtered two-argument MAX_BY window had the same physical plan in both releases. It used the 56-byte sliding accumulator, with the same queue fields and 32-byte entries. The comparison matched 25 distinct routines and 9,186 normalized instructions, including the sort, filter, update, retract and result paths. The two addresses in the factory refer to equal 24-byte Arrow type objects. The update routine refers to the same 36-byte panic message. All six window-operator tables and the concrete accumulator table matched through their invoked methods. [Window plan, routines and state layouts](fifth-1804-ordinary-cost-01-layout.json.gz)

The three-argument STRING OVERLAY plan was also identical in the two releases. Its projection, scalar expression and UDF states matched in size, alignment and method slots. The comparison covered 25 distinct routines and 6,482 normalized instructions, including the result collectors. Two address pairs in the UDF referred to the same byte at the same string-section offset. The neighboring symbols, 406 bytes between them and 4,096 bytes at the target matched. [OVERLAY plans, routines and state layouts](fifth-1804-ordinary-cost-06-layout.json.gz)

The valid URL now goes through URI syntax validation. All seven VARIANT queries now run the corrected number parser. The two typed readers also use the corrected numeric conversion. Their measurements cover the entire query. Sixteen slower configurations remain on #1414. [URL measurements](https://github.com/mag1cfrog/delta-arrow-reader/issues/1414#issuecomment-7505733688) and [VARIANT measurements](https://github.com/mag1cfrog/delta-arrow-reader/issues/1414#issuecomment-7507413612)

REGEXP_INSTR now casts its BIGINT output to INT. Its ANSI-off cell remains open pending assignment of a performance owner. [Both physical plans](fifth-1804-ordinary-cost-13-plans.json.gz) and [tracking comment](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7507799023)

## Cells above their floor

**Apple Silicon, native macOS**

| Cause and configuration | Predecessor | Corrected | Paired change | Floor | Judgment |
| --- | ---: | ---: | ---: | ---: | --- |
| 1. window.window.max_by.filtered (spark-on) | 555.855709 | 556.674250 | +2.539041 | 1.751959 | build-layout shift [review](fifth-1804-ordinary-cost-01-layout.json.gz) |
| 6. scalar.string.overlay (spark-off) | 35.530292 | 35.832166 | +0.304541 | 0.119146 | build-layout shift [review](fifth-1804-ordinary-cost-06-layout.json.gz) |
| 6. scalar.string.overlay (spark-on) | 35.541292 | 35.793458 | +0.359669 | 0.281876 | build-layout shift [review](fifth-1804-ordinary-cost-06-layout.json.gz) |
| 7. scalar.url.try_parse_url (spark-off) | 181.047625 | 286.025958 | +104.978333 | 7.070313 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/50b72120c1993d51dc885762373ac15c1fd19ef9/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/url/spark_try_parse_url.rs#L82) |
| 7. scalar.url.try_parse_url (spark-on) | 181.261792 | 287.604250 | +106.056209 | 9.716083 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/50b72120c1993d51dc885762373ac15c1fd19ef9/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/url/spark_try_parse_url.rs#L82) |
| 8. aggregate.aggregate.schema_of_variant_agg (spark-off) | 842.809959 | 1054.998667 | +213.979166 | 19.594292 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/f4c6766b2ce64b34a7eb216a08a6756499299070/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/variant/json_numbers.rs#L12) |
| 8. aggregate.aggregate.schema_of_variant_agg (spark-on) | 844.935458 | 1055.371458 | +213.449251 | 16.443083 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/f4c6766b2ce64b34a7eb216a08a6756499299070/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/variant/json_numbers.rs#L12) |
| 8. scalar.variant.is_variant_null (spark-off) | 651.813208 | 868.987042 | +216.901124 | 12.977938 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/f4c6766b2ce64b34a7eb216a08a6756499299070/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/variant/json_numbers.rs#L12) |
| 8. scalar.variant.is_variant_null (spark-on) | 650.693458 | 866.581875 | +217.543917 | 13.338813 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/f4c6766b2ce64b34a7eb216a08a6756499299070/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/variant/json_numbers.rs#L12) |
| 8. scalar.variant.parse_json (spark-off) | 617.921333 | 829.108208 | +212.846291 | 11.788708 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/f4c6766b2ce64b34a7eb216a08a6756499299070/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/variant/json_numbers.rs#L12) |
| 8. scalar.variant.parse_json (spark-on) | 618.561625 | 831.899875 | +212.889166 | 14.261563 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/f4c6766b2ce64b34a7eb216a08a6756499299070/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/variant/json_numbers.rs#L12) |
| 8. scalar.variant.schema_of_variant (spark-off) | 1157.157541 | 1375.821875 | +218.889001 | 20.849396 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/f4c6766b2ce64b34a7eb216a08a6756499299070/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/variant/json_numbers.rs#L12) |
| 8. scalar.variant.schema_of_variant (spark-on) | 1157.328082 | 1373.558875 | +217.274458 | 13.898396 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/f4c6766b2ce64b34a7eb216a08a6756499299070/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/variant/json_numbers.rs#L12) |
| 8. scalar.variant.try_parse_json (spark-off) | 617.675000 | 828.657334 | +212.129251 | 7.961125 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/f4c6766b2ce64b34a7eb216a08a6756499299070/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/variant/json_numbers.rs#L12) |
| 8. scalar.variant.try_parse_json (spark-on) | 618.390125 | 829.659083 | +210.616333 | 5.960270 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/f4c6766b2ce64b34a7eb216a08a6756499299070/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/variant/json_numbers.rs#L12) |
| 8. scalar.variant.try_variant_get (spark-off) | 697.923375 | 987.781167 | +289.857792 | 11.406500 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/f4c6766b2ce64b34a7eb216a08a6756499299070/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/variant/spark_variant_get.rs#L158) |
| 8. scalar.variant.try_variant_get (spark-on) | 696.952959 | 987.979876 | +292.263709 | 4.466042 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/f4c6766b2ce64b34a7eb216a08a6756499299070/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/variant/spark_variant_get.rs#L158) |
| 8. scalar.variant.variant_get (spark-off) | 696.719209 | 986.894500 | +291.679125 | 8.337271 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/f4c6766b2ce64b34a7eb216a08a6756499299070/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/variant/spark_variant_get.rs#L158) |
| 8. scalar.variant.variant_get (spark-on) | 695.746750 | 987.842875 | +292.006251 | 14.149375 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/f4c6766b2ce64b34a7eb216a08a6756499299070/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-function/src/scalar/variant/spark_variant_get.rs#L158) |
| 13. scalar.string.regexp_instr (spark-off) | 56.614791 | 56.856291 | +0.450250 | 0.281583 | slower, open [review](https://github.com/mag1cfrog/delta-arrow-reader/blob/b279f362474d54aa76ccf345826462c5d59c3bdc/crates/delta-arrow-reader-spark-sql/vendor/sail/crates/sail-plan/src/function/scalar/string.rs#L332) |

The [REGEXP_COUNT row comparison](fifth-1804-ordinary-cost-regexp-count.json) locates every value difference on the frozen fixture. All 62,500 SQL NULL string inputs return zero in both builds and NULL in Spark 4.2.0. The other 937,500 rows agree in value. This case was excluded from timing.

The [excluded arithmetic and SHUFFLE observations](fifth-1804-ordinary-cost-null-inputs.json) give the query, input and outputs for each release and ANSI mode. ACOSH, HYPOT, POW and POWER have the same DOUBLE differences before and after the NULL correction. Each SHUFFLE result preserves every input element, duplicate and NULL across all four million checked rows. The unseeded order differs from the Spark capture, so the timing comparison excludes that query as well.

## Corrected integer widths

These ordinary statements exercise an executed type corrected by #1804. The row hashes cover every returned row. Each query consumes the complete one-million-row input.

| Statement | Mode | Predecessor Arrow type | Corrected Arrow type | Output rows | Row values agree |
| --- | --- | --- | --- | ---: | --- |
| `aggregate.aggregate.regr_count` | spark-off | UInt64 | Int64 | 1 | yes |
| `aggregate.aggregate.regr_count` | spark-on | UInt64 | Int64 | 1 | yes |
| `window.window.regr_count` | spark-off | UInt64 | Int64 | 1,000,000 | yes |
| `window.window.regr_count` | spark-on | UInt64 | Int64 | 1,000,000 | yes |
| `scalar.string.regexp_count` | spark-off | Int64 | Int32 | 1,000,000 | yes |
| `scalar.string.regexp_count` | spark-on | Int64 | Int32 | 1,000,000 | yes |
| `scalar.string.regexp_instr` | spark-off | Int64 | Int32 | 1,000,000 | yes |
| `scalar.string.regexp_instr` | spark-on | Int64 | Int32 | 1,000,000 | yes |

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
| 8 | `functions/generator.generator.variant_explode/native` | preflight | before spark-off: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-off: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  before spark-on: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-on: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION |
| 8 | `functions/generator.generator.variant_explode/spark-off` | preflight | before spark-off: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-off: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  before spark-on: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-on: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION |
| 8 | `functions/generator.generator.variant_explode/spark-on` | preflight | before spark-off: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-off: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  before spark-on: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-on: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION |
| 8 | `functions/generator.generator.variant_explode_outer/native` | preflight | before spark-off: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-off: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  before spark-on: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-on: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION |
| 8 | `functions/generator.generator.variant_explode_outer/spark-off` | preflight | before spark-off: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-off: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  before spark-on: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-on: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION |
| 8 | `functions/generator.generator.variant_explode_outer/spark-on` | preflight | before spark-off: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-off: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  before spark-on: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-on: Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION |
| 8 | `functions/scalar.variant.parse_json/native` | preflight | Identical query, projection and configuration scheduled as scalar.variant.is_variant_null/native |
| 8 | `functions/scalar.variant.schema_of_variant/native` | preflight | Identical query, projection and configuration scheduled as scalar.variant.is_variant_null/native |
| 8 | `functions/scalar.variant.try_parse_json/native` | preflight | Identical query, projection and configuration scheduled as scalar.variant.is_variant_null/native |
| 8 | `functions/scalar.variant.try_variant_get/native` | preflight | Identical query, projection and configuration scheduled as scalar.variant.is_variant_null/native |
| 8 | `functions/scalar.variant.variant_get/native` | preflight | Identical query, projection and configuration scheduled as scalar.variant.is_variant_null/native |
| 8 | `functions/scalar.variant.variant_to_json/native` | preflight | before spark-off: Spark 4.2.0 rejected the statement: UNRESOLVED_ROUTINE  /  after spark-off: Spark 4.2.0 rejected the statement: UNRESOLVED_ROUTINE  /  before spark-on: Spark 4.2.0 rejected the statement: UNRESOLVED_ROUTINE  /  after spark-on: Spark 4.2.0 rejected the statement: UNRESOLVED_ROUTINE |
| 8 | `functions/scalar.variant.variant_to_json/spark-off` | preflight | before spark-off: Spark 4.2.0 rejected the statement: UNRESOLVED_ROUTINE  /  after spark-off: Spark 4.2.0 rejected the statement: UNRESOLVED_ROUTINE  /  before spark-on: Spark 4.2.0 rejected the statement: UNRESOLVED_ROUTINE  /  after spark-on: Spark 4.2.0 rejected the statement: UNRESOLVED_ROUTINE |
| 8 | `functions/scalar.variant.variant_to_json/spark-on` | preflight | before spark-off: Spark 4.2.0 rejected the statement: UNRESOLVED_ROUTINE  /  after spark-off: Spark 4.2.0 rejected the statement: UNRESOLVED_ROUTINE  /  before spark-on: Spark 4.2.0 rejected the statement: UNRESOLVED_ROUTINE  /  after spark-on: Spark 4.2.0 rejected the statement: UNRESOLVED_ROUTINE |
| 11 | `functions/aggregate.aggregate.regr_count/native` | preflight | Native SQL is not an equivalent Spark reference: Executed type differs from Spark |
| 11 | `functions/window.window.regr_count/native` | preflight | Native SQL is not an equivalent Spark reference: Executed type differs from Spark |
| 13 | `functions/scalar.string.regexp_count/native` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark  /  Native SQL is not an equivalent Spark reference: Complete row count or row hash differs from Spark |
| 13 | `functions/scalar.string.regexp_count/spark-off` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark |
| 13 | `functions/scalar.string.regexp_count/spark-on` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark |
| 13 | `functions/scalar.string.regexp_instr/native` | preflight | Native SQL is not an equivalent Spark reference: Executed type differs from Spark |
| 14 | `functions/scalar.array.shuffle/native` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark |
| 14 | `functions/scalar.array.shuffle/spark-off` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark |
| 14 | `functions/scalar.array.shuffle/spark-on` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark |
| 14 | `functions/scalar.lambda.reduce/native` | preflight | Identical query, projection and configuration scheduled as scalar.lambda.aggregate/native |
| 14 | `functions/scalar.lambda.transform/native` | preflight | Identical query, projection and configuration scheduled as scalar.lambda.aggregate/native |
| 14 | `functions/scalar.math.acosh/native` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark  /  Native SQL is not an equivalent Spark reference: Complete row count or row hash differs from Spark |
| 14 | `functions/scalar.math.acosh/spark-off` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark |
| 14 | `functions/scalar.math.acosh/spark-on` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark |
| 14 | `functions/scalar.math.hypot/native` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark  /  Native SQL is not an equivalent Spark reference: Complete row count or row hash differs from Spark |
| 14 | `functions/scalar.math.hypot/spark-off` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark |
| 14 | `functions/scalar.math.hypot/spark-on` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark |
| 14 | `functions/scalar.math.pow/native` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark  /  Native SQL is not an equivalent Spark reference: Complete row count or row hash differs from Spark |
| 14 | `functions/scalar.math.pow/spark-off` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark |
| 14 | `functions/scalar.math.pow/spark-on` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark |
| 14 | `functions/scalar.math.power/native` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark  /  Native SQL is not an equivalent Spark reference: Complete row count or row hash differs from Spark |
| 14 | `functions/scalar.math.power/spark-off` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark |
| 14 | `functions/scalar.math.power/spark-on` | preflight | before spark-off: Complete row count or row hash differs from Spark  /  after spark-off: Complete row count or row hash differs from Spark  /  before spark-on: Complete row count or row hash differs from Spark  /  after spark-on: Complete row count or row hash differs from Spark |

</details>
