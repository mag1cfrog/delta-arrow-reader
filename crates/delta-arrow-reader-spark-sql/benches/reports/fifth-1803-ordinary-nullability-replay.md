# Field nullability in the #1802 ordinary replay

Apple Silicon, native macOS. MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3.

Staging `fd06a63b0777cae1db993646ce318d8385b36412`. Reference: Spark 4.2.0, UTC. The replay uses all 1,432 frozen statements in each ANSI mode. Both engines returned rows for 2,418 observations. Among them, 120 had a different nullability flag and 0 had a nested path or field without a counterpart. The flag differences affect 60 distinct SQL examples across 33 registrations.

| Primary verdict | ANSI off | ANSI on |
| --- | ---: | ---: |
| Spark only returns rows | 131 | 131 |
| all flags agree | 1150 | 1148 |
| both unavailable | 55 | 57 |
| different nullability | 60 | 60 |
| staging only returns rows | 36 | 36 |

## Calls with different field flags or unmatched structure

Each count is one SQL example in one ANSI mode, regardless of how many fields differ. The compressed list identifies each example by its #1802 ID and the digest of its frozen SQL. It contains the SQL, both schemas and every differing path. Comparison uses field ordinal, including struct children, array element nullability and map value nullability. Expression-derived column labels and uncommon names are represented by their ordinal. The reported types and nullability flags retain their engine values.

| Registration | Comparable off / on | Different flags off / on | Unmatched paths off / on |
| --- | ---: | ---: | ---: |
| `aggregate.aggregate.bitmap_and_agg` | 2 / 2 | 2 / 2 | 0 / 0 |
| `aggregate.aggregate.bitmap_construct_agg` | 2 / 2 | 2 / 2 | 0 / 0 |
| `aggregate.aggregate.bitmap_or_agg` | 2 / 2 | 2 / 2 | 0 / 0 |
| `aggregate.aggregate.count_min_sketch` | 1 / 1 | 1 / 1 | 0 / 0 |
| `aggregate.aggregate.percentile` | 5 / 5 | 2 / 2 | 0 / 0 |
| `aggregate.aggregate.regr_count` | 5 / 5 | 5 / 5 | 0 / 0 |
| `aggregate.aggregate.schema_of_variant_agg` | 2 / 2 | 2 / 2 | 0 / 0 |
| `aggregate.aggregate.theta_intersection_agg` | 1 / 1 | 1 / 1 | 0 / 0 |
| `aggregate.aggregate.theta_sketch_agg` | 1 / 1 | 1 / 1 | 0 / 0 |
| `aggregate.aggregate.theta_union_agg` | 2 / 2 | 2 / 2 | 0 / 0 |
| `scalar.array.array_repeat` | 1 / 1 | 1 / 1 | 0 / 0 |
| `scalar.array.shuffle` | 1 / 1 | 1 / 1 | 0 / 0 |
| `scalar.lambda.exists` | 5 / 5 | 2 / 2 | 0 / 0 |
| `scalar.map.map_concat` | 1 / 1 | 1 / 1 | 0 / 0 |
| `scalar.map.map_values` | 1 / 1 | 1 / 1 | 0 / 0 |
| `scalar.math.uniform` | 2 / 2 | 2 / 2 | 0 / 0 |
| `scalar.misc.theta_difference` | 1 / 1 | 1 / 1 | 0 / 0 |
| `scalar.misc.theta_intersection` | 1 / 1 | 1 / 1 | 0 / 0 |
| `scalar.misc.theta_sketch_estimate` | 1 / 1 | 1 / 1 | 0 / 0 |
| `scalar.misc.theta_union` | 2 / 2 | 2 / 2 | 0 / 0 |
| `scalar.string.elt` | 1 / 1 | 1 / 1 | 0 / 0 |
| `scalar.string.randstr` | 2 / 2 | 2 / 2 | 0 / 0 |
| `scalar.string.sentences` | 3 / 3 | 3 / 3 | 0 / 0 |
| `scalar.string.split` | 3 / 3 | 3 / 3 | 0 / 0 |
| `window.window.bitmap_and_agg` | 2 / 2 | 2 / 2 | 0 / 0 |
| `window.window.bitmap_construct_agg` | 2 / 2 | 2 / 2 | 0 / 0 |
| `window.window.bitmap_or_agg` | 2 / 2 | 2 / 2 | 0 / 0 |
| `window.window.count_min_sketch` | 1 / 1 | 1 / 1 | 0 / 0 |
| `window.window.percentile` | 5 / 5 | 2 / 2 | 0 / 0 |
| `window.window.regr_count` | 5 / 5 | 5 / 5 | 0 / 0 |
| `window.window.theta_intersection_agg` | 1 / 1 | 1 / 1 | 0 / 0 |
| `window.window.theta_sketch_agg` | 1 / 1 | 1 / 1 | 0 / 0 |
| `window.window.theta_union_agg` | 2 / 2 | 2 / 2 | 0 / 0 |

## TIME-enabled observations

The separate TIME-enabled capture contains 86 observations. 48 Spark only returns rows / 38 all flags agree.

[Both schemas and different paths](fifth-1803-ordinary-nullability-differences.json.gz) | [All primary observations](fifth-1803-ordinary-nullability-coverage.json.gz) | [TIME-enabled comparisons](fifth-1803-ordinary-nullability-time-enabled.json.gz)

## Reproduction

Generate the source statements with the #1802 registration review. Verify the statement digests in its frozen ordinary results. Run the [Spark schema collector](../fifth_order/generator_schema/reference.py) against Spark 4.2.0 with UTC and default TIME support. Its supplementary observations explicitly enable TIME when the primary call rejects the type.

Build the [staging probe](../fifth_order/generator_schema/probe.rs) as an integration test of the Spark crate at the reported commit. Run its `documented_schemas` test in the directory containing the generated `queries.json`. The probe collects each physical plan and records its row count and physical schema. Run the [comparison](../fifth_order/generator_schema/compare.py) with the queries, frozen ordinary results, Spark observations, staging observations and an output directory.

[All Spark schemas](fifth-1803-ordinary-nullability-spark.json.gz) | [All staging schemas](fifth-1803-ordinary-nullability-staging.jsonl.gz)
