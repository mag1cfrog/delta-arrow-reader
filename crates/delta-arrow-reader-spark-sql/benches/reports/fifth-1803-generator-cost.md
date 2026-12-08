# Generator execution after the field corrections

Apple Silicon, native macOS. MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3.

Each table compares consecutive staging releases using the same million input rows. All times are median execution ns per input row after subtracting the input projection. Values and floors are displayed to six decimals. Decisions use the unrounded differences.
All 59 eligible configurations completed nine blocks. The three archives contain 19,116 retained samples. Thirteen configurations were faster, 44 were within the measured floor, one control had matching code and state, and the ANSI-on constant VARIANT table remained slower.


## Required generator fields

Predecessor `a49e2958deb76bf0678d2eb02bf9baa714a1fb4a`. Corrected staging `9817f15a704a9f6bcdb8bea953e1fd53986dba63`. [Committed session protocol](../fifth_order/generator_cost/cause-01.json).

### Apple Silicon, native macOS

| Cell | Before | After | Paired difference | A/A floor | Decision |
| --- | ---: | ---: | ---: | ---: | --- |
| `functions/generator.generator.explode/native/primary` | 16.274959 | 15.520000 | -0.740958 | 0.342125 | faster |
| `functions/generator.generator.explode/spark-off/primary` | 16.184584 | 15.409291 | -0.789709 | 0.343000 | faster |
| `functions/generator.generator.explode/spark-on/primary` | 16.191084 | 15.456751 | -0.730167 | 0.135687 | faster |
| `functions/generator.generator.explode_outer/native/primary` | -0.000292 | -0.000251 | +0.000291 | 0.001375 | within floor |
| `functions/generator.generator.explode_outer/spark-off/primary` | 61.051459 | 60.407457 | -0.780000 | 18.952083 | within floor |
| `functions/generator.generator.explode_outer/spark-on/primary` | 60.871584 | 60.470417 | -0.627376 | 1.004292 | within floor |
| `functions/generator.generator.inline/native/primary` | 1.698833 | 1.692751 | -0.003999 | 0.043584 | within floor |
| `functions/generator.generator.inline/spark-off/primary` | 2.105834 | 2.108125 | +0.000375 | 0.083209 | within floor |
| `functions/generator.generator.inline/spark-on/primary` | 2.112458 | 2.109209 | -0.018583 | 0.059584 | within floor |
| `functions/generator.generator.inline_outer/native/primary` | 0.046583 | 0.044583 | -0.002125 | 0.002271 | within floor |
| `functions/generator.generator.inline_outer/spark-off/primary` | 0.586667 | 0.589126 | +0.003834 | 0.007292 | within floor |
| `functions/generator.generator.inline_outer/spark-on/primary` | 0.585376 | 0.589500 | +0.005000 | 0.004604 | build-layout shift |
| `functions/generator.generator.posexplode/spark-off/primary` | 21.345708 | 20.567084 | -0.775623 | 0.569874 | faster |
| `functions/generator.generator.posexplode/spark-on/primary` | 21.321874 | 20.590666 | -0.774124 | 0.277334 | faster |
| `functions/generator.generator.posexplode_outer/spark-off/primary` | 68.051041 | 68.075126 | +0.024335 | 0.934312 | within floor |
| `functions/generator.generator.posexplode_outer/spark-on/primary` | 68.520916 | 67.182791 | -1.129001 | 0.705209 | faster |
| `functions/generator.generator.stack/native/primary` | 43.433375 | 42.906917 | -0.516084 | 0.333458 | faster |
| `functions/generator.generator.stack/spark-off/primary` | 43.294500 | 42.730125 | -0.568251 | 0.160542 | faster |
| `functions/generator.generator.stack/spark-on/primary` | 43.290959 | 42.741166 | -0.526665 | 0.497333 | faster |
| `functions/generator.ordinary.explode_map/native/primary` | -0.000250 | -0.000042 | +0.000207 | 0.000979 | within floor |
| `functions/generator.ordinary.explode_map/spark-off/primary` | 20.610292 | 20.267667 | -0.379416 | 0.168146 | faster |
| `functions/generator.ordinary.explode_map/spark-on/primary` | 20.494958 | 20.250916 | -0.226250 | 0.192584 | faster |
| `functions/generator.ordinary.explode_outer_map/spark-off/primary` | 133.342959 | 133.085082 | -0.251209 | 0.666645 | within floor |
| `functions/generator.ordinary.explode_outer_map/spark-on/primary` | 133.543459 | 133.094417 | -0.136041 | 0.696291 | within floor |
| `functions/generator.ordinary.inline_map/spark-off/primary` | 29.759125 | 29.250084 | -0.445709 | 0.624313 | within floor |
| `functions/generator.ordinary.inline_map/spark-on/primary` | 29.634916 | 29.256417 | -0.310666 | 0.453938 | within floor |
| `functions/generator.ordinary.inline_outer_map/spark-off/primary` | 141.763083 | 141.617667 | -0.162375 | 1.551437 | within floor |
| `functions/generator.ordinary.inline_outer_map/spark-on/primary` | 142.087209 | 141.799333 | -0.649833 | 0.616021 | faster |
| `functions/generator.ordinary.posexplode_map/spark-off/primary` | 24.417125 | 24.445583 | +0.061417 | 0.169875 | within floor |
| `functions/generator.ordinary.posexplode_map/spark-on/primary` | 24.431918 | 24.415709 | -0.018250 | 0.315772 | within floor |
| `functions/generator.ordinary.posexplode_outer_map/spark-off/primary` | 139.075500 | 138.868793 | -0.105832 | 1.861501 | within floor |
| `functions/generator.ordinary.posexplode_outer_map/spark-on/primary` | 138.953709 | 138.962625 | +0.180166 | 1.134937 | within floor |
| `functions/scalar.json.json_tuple/native/primary` | -0.000333 | 0.000125 | +0.000375 | 0.000958 | within floor |
| `functions/scalar.json.json_tuple/spark-off/primary` | 312.473083 | 300.737834 | -11.353625 | 2.918730 | faster |
| `functions/scalar.json.json_tuple/spark-on/primary` | 304.133958 | 304.454791 | -2.589751 | 4.194791 | within floor |

### Eligibility and samples

| Cell excluded | Reason |
| --- | --- |
| `functions/generator.generator.posexplode/native` | Identical control or query measured at functions/generator.generator.explode_outer/native |
| `functions/generator.generator.posexplode_outer/native` | Identical control or query measured at functions/generator.generator.explode_outer/native |
| `functions/generator.ordinary.explode_outer_map/native` | Identical control or query measured at functions/generator.ordinary.explode_map/native |
| `functions/generator.ordinary.inline_map/native` | Identical control or query measured at functions/generator.ordinary.explode_map/native |
| `functions/generator.ordinary.inline_outer_map/native` | Identical control or query measured at functions/generator.ordinary.explode_map/native |
| `functions/generator.ordinary.posexplode_map/native` | Identical control or query measured at functions/generator.ordinary.explode_map/native |
| `functions/generator.ordinary.posexplode_outer_map/native` | Identical control or query measured at functions/generator.ordinary.explode_map/native |

Attempt 1 was complete. Retained 11,340 samples. [Raw samples](fifth-1803-generator-cost-01-01-samples.jsonl.gz) [Power, verification and decisions](fifth-1803-generator-cost-01-01-receipt.json.gz).

## Nested fields from INLINE

Predecessor `9817f15a704a9f6bcdb8bea953e1fd53986dba63`. Corrected staging `bfd831c03962c7dea611f59613031e0f6878f4dd`. [Committed session protocol](../fifth_order/generator_cost/cause-02.json).

### Apple Silicon, native macOS

| Cell | Before | After | Paired difference | A/A floor | Decision |
| --- | ---: | ---: | ---: | ---: | --- |
| `functions/generator.generator.inline/native/primary` | 1.739624 | 1.696083 | -0.003333 | 0.035729 | within floor |
| `functions/generator.generator.inline/spark-off/primary` | 2.100917 | 2.107000 | +0.006083 | 0.085271 | within floor |
| `functions/generator.generator.inline/spark-on/primary` | 2.107458 | 2.105042 | -0.000208 | 0.090562 | within floor |
| `functions/generator.generator.inline_outer/native/primary` | 0.045125 | 0.047250 | +0.002125 | 0.002917 | within floor |
| `functions/generator.generator.inline_outer/spark-off/primary` | 0.587874 | 0.593084 | +0.005332 | 0.025583 | within floor |
| `functions/generator.generator.inline_outer/spark-on/primary` | 0.593791 | 0.592416 | +0.001583 | 0.032021 | within floor |
| `functions/generator.ordinary.inline_map/native/primary` | -0.000166 | -0.000041 | +0.000125 | 0.000354 | within floor |
| `functions/generator.ordinary.inline_map/spark-off/primary` | 29.348082 | 29.349833 | +0.042750 | 0.725458 | within floor |
| `functions/generator.ordinary.inline_map/spark-on/primary` | 29.399917 | 29.427625 | +0.161167 | 0.316625 | within floor |
| `functions/generator.ordinary.inline_nested/native/primary` | -0.000084 | -0.000167 | +0.000209 | 0.000312 | within floor |
| `functions/generator.ordinary.inline_nested/spark-off/primary` | 58.607332 | 59.001417 | +0.343834 | 0.692646 | within floor |
| `functions/generator.ordinary.inline_nested/spark-on/primary` | 58.706292 | 59.174292 | +0.431250 | 1.409145 | within floor |
| `functions/generator.ordinary.inline_outer_map/spark-off/primary` | 141.256084 | 142.169376 | +0.653458 | 2.191063 | within floor |
| `functions/generator.ordinary.inline_outer_map/spark-on/primary` | 141.495624 | 142.328416 | +1.167500 | 2.255979 | within floor |
| `functions/generator.ordinary.inline_outer_nested/spark-off/primary` | 150.523084 | 150.947625 | +0.305584 | 1.353021 | within floor |
| `functions/generator.ordinary.inline_outer_nested/spark-on/primary` | 150.994209 | 150.922791 | -0.045751 | 1.803979 | within floor |

### Eligibility and samples

| Cell excluded | Reason |
| --- | --- |
| `functions/generator.ordinary.inline_outer_map/native` | Identical control or query measured at functions/generator.ordinary.inline_map/native |
| `functions/generator.ordinary.inline_outer_nested/native` | Identical control or query measured at functions/generator.ordinary.inline_nested/native |

Attempt 1 was complete. Retained 5,184 samples. [Raw samples](fifth-1803-generator-cost-02-01-samples.jsonl.gz) [Power, verification and decisions](fifth-1803-generator-cost-02-01-receipt.json.gz).

## VARIANT_EXPLODE table fields

Predecessor `bfd831c03962c7dea611f59613031e0f6878f4dd`. Corrected staging `fd06a63b0777cae1db993646ce318d8385b36412`. [Committed session protocol](../fifth_order/generator_cost/cause-03.json).

### Apple Silicon, native macOS

| Cell | Before | After | Paired difference | A/A floor | Decision |
| --- | ---: | ---: | ---: | ---: | --- |
| `functions/generator.ordinary.variant_lateral/native/primary` | -0.000083 | -0.000334 | -0.000209 | 0.000625 | within floor |
| `functions/generator.ordinary.variant_lateral/spark-off/primary` | 1365.861084 | 1365.297208 | -1.094042 | 5.508354 | within floor |
| `functions/generator.ordinary.variant_lateral/spark-on/primary` | 1364.096458 | 1365.727500 | -0.298625 | 13.245000 | within floor |
| `functions/generator.ordinary.variant_table/native/primary` | -0.000083 | -0.000250 | +0.000041 | 0.000541 | within floor |
| `functions/generator.ordinary.variant_table/spark-off/primary` | 3486.919916 | 3524.315582 | +43.882334 | 45.118062 | within floor |
| `functions/generator.ordinary.variant_table/spark-on/primary` | 3499.639500 | 3543.623124 | +53.057667 | 40.992584 | slower |
| `functions/generator.ordinary.variant_table_outer/spark-off/primary` | 3490.924208 | 3508.252792 | +25.388542 | 45.731124 | within floor |
| `functions/generator.ordinary.variant_table_outer/spark-on/primary` | 3496.216791 | 3523.530708 | +28.378584 | 43.398688 | within floor |

### Eligibility and samples

| Cell excluded | Reason |
| --- | --- |
| `functions/generator.generator.variant_explode/native` | before spark-off Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-off Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  before spark-on Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-on Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION |
| `functions/generator.generator.variant_explode/spark-off` | before spark-off Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-off Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  before spark-on Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-on Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION |
| `functions/generator.generator.variant_explode/spark-on` | before spark-off Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-off Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  before spark-on Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-on Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION |
| `functions/generator.generator.variant_explode_outer/native` | before spark-off Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-off Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  before spark-on Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-on Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION |
| `functions/generator.generator.variant_explode_outer/spark-off` | before spark-off Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-off Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  before spark-on Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-on Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION |
| `functions/generator.generator.variant_explode_outer/spark-on` | before spark-off Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-off Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  before spark-on Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION  /  after spark-on Spark 4.2.0 rejected the statement: NOT_A_SCALAR_FUNCTION |
| `functions/generator.ordinary.variant_lateral_outer/native` | before spark-off Complete row count or row hash differs from Spark  /  after spark-off Complete row count or row hash differs from Spark  /  before spark-on Complete row count or row hash differs from Spark  /  after spark-on Complete row count or row hash differs from Spark |
| `functions/generator.ordinary.variant_lateral_outer/spark-off` | before spark-off Complete row count or row hash differs from Spark  /  after spark-off Complete row count or row hash differs from Spark  /  before spark-on Complete row count or row hash differs from Spark  /  after spark-on Complete row count or row hash differs from Spark |
| `functions/generator.ordinary.variant_lateral_outer/spark-on` | before spark-off Complete row count or row hash differs from Spark  /  after spark-off Complete row count or row hash differs from Spark  /  before spark-on Complete row count or row hash differs from Spark  /  after spark-on Complete row count or row hash differs from Spark |
| `functions/generator.ordinary.variant_table_outer/native` | Identical control or query measured at functions/generator.ordinary.variant_table/native |

Attempt 1 was complete. Retained 2,592 samples. [Raw samples](fifth-1803-generator-cost-03-01-samples.jsonl.gz) [Power, verification and decisions](fifth-1803-generator-cost-03-01-receipt.json.gz).

## VARIANT_EXPLODE on a constant input

The corrected plan checks the position and value on the two rows produced by the constant table. Both versions then join these rows to the million-row input and run the same BIGINT cast on the two million output rows. The required-field checks enter the physical execution. This session measures the whole statement. The ANSI-on increase remains open on [#1414](https://github.com/mag1cfrog/delta-arrow-reader/issues/1414#issuecomment-7516008267). [Plans from the two measured builds](fifth-1803-generator-cost-03-plans.json.gz).

## Controls with matching code and state

The ANSI-on INLINE_OUTER query had a paired increase of 0.005000 ns/input row against a floor of 0.0046035. Its physical plan and input projection are identical in both timed executables. The outer rewrite preserves nulls and returns the prior alias. It does not add a required-field check on this path.

The comparison covers 67 distinct routines and 13,185 normalized instructions, including the i32 list field projection, aligned BIGINT unnest, validity handling, surrounding projections, memory source and timed drain. Their instruction, field-access and stack digests agree. The 14 plan, expression and stream layout comparisons agree, as do 6 Arrow trait-object layouts located at their construction sites. The three address pairs in the struct downcast point to equivalent type-erasure tables with the same object size, alignment and type-identity routines. The control therefore counts as a build-layout shift.

[Measured physical plans](fifth-1803-generator-cost-01-plans.json.gz) | [Normalized routines and state layouts](fifth-1803-inline-outer-instructions.json.gz) | [Control judgment](fifth-1803-generator-cost-layout.json.gz).
