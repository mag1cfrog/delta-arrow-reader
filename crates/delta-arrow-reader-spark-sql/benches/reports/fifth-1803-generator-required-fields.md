# Required fields from Spark generators

Apple Silicon, native macOS. MacBook Pro Mac14,6, Apple M2 Max, macOS 26.7.3.

The [staging reproduction](fifth-1803-generator-reproduction.json.gz) checks the three reported statements and their outer forms on two Arrow map layouts in both ANSI modes. At staging commit `a49e2958deb7`, all 24 observations returned Spark's rows. The 12 plain-form observations marked the key or position nullable. The 12 outer-form observations matched Spark's schema.

The [Spark 4.2.0 reference](../../tests/fixtures/generator-fields/spark.json.gz) captures 88 statements in two ANSI modes. The generator rewriter now keeps required outputs when unnesting a single collection. A plain POSEXPLODE always emits a position. A map always emits a key, and a required value stays required. A list with required elements keeps that declaration. INLINE preserves a required struct field when every emitted struct must exist.

Comparing the [predecessor](fifth-1803-generator-before.json.gz) with the [correction](fifth-1803-generator-required-fields.json.gz), 26 executed schemas changed. Every previously returned result kept its rows and every previous failure remained a failure. The integration test compares 116 complete row sets and field trees directly with Spark.

Nested fields of nullable INLINE elements and VARIANT table functions are covered by later comparisons under #1803. Independent differences in row counts and call acceptance are recorded on [#168](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7508764297).

The #1236 interval test had overridden Spark's non-nullable executed INT
field for `CAST(x AS INT)` after `explode(array(INTERVAL '1' DAY,
INTERVAL '2' DAY))`. The override is removed. In UTC and America/Los_Angeles,
with ANSI on and off and batch sizes 1 and 32, the corrected field matches
Spark. All eight checks retain the existing day-to-second value difference
and the earlier rows. The Spark capture is unchanged.
