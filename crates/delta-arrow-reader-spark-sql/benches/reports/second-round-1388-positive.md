# Positive literal Utf8 substring comparison

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Pass.** Both scalar aliases improved beyond their paired floors in both ANSI modes. All four candidate gaps to native were within their native floors. No SF1 or native control was slower. The initial attribution's scalar argument expansion needs no second candidate for these rows.

## Apple Silicon, native macOS

The release builds were staging `3d266885` and candidate `8f284646`. Nine paired blocks retained 3,888 observations across 432 processes from 2026-12-02T14:56:07.376169+00:00 to 2026-12-02T15:11:31.725034+00:00. The Mac stayed on mains power with its lid open. The scalar unit is ns/input row after projection subtraction and the SF1 unit is ms/statement.

| Statement | Configuration | Unit | Before | After | Paired change | Floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| substring_only | native | ms/statement | 152.519 | 149.418 | -3.032 | 1.315 | faster |
| substring_only | spark-off | ms/statement | 137.393 | 137.320 | -0.038 | 0.670 | within floor |
| substring_only | spark-on | ms/statement | 137.106 | 137.102 | -0.001 | 1.645 | within floor |
| string_functions | native | ms/statement | 370.486 | 368.013 | -2.620 | 1.582 | faster |
| string_functions | spark-off | ms/statement | 355.116 | 354.719 | +0.283 | 1.500 | within floor |
| string_functions | spark-on | ms/statement | 355.555 | 354.687 | -0.715 | 2.216 | within floor |
| scalar.string.substr | native | ns/row | 14.470 | 14.456 | -0.014 | 0.084 | within floor |
| scalar.string.substr | spark-off | ns/row | 15.478 | 14.412 | -1.063 | 0.087 | faster |
| scalar.string.substr | spark-on | ns/row | 15.479 | 14.415 | -1.065 | 0.070 | faster |
| scalar.string.substring | native | ns/row | 14.451 | 14.458 | +0.009 | 0.097 | within floor |
| scalar.string.substring | spark-off | ns/row | 15.470 | 14.413 | -1.061 | 0.516 | faster |
| scalar.string.substring | spark-on | ns/row | 15.463 | 14.411 | -1.045 | 0.564 | faster |

## Correctness and review

For positive starts, the Spark adjustment returns the same 1-based position. The original Spark string implementation and native function call the same character-bound routine for nonnegative lengths. The candidate admits offset Utf8 arrays and two non-null scalar bounds. It supplies the native Utf8View intermediate field, then casts back to the declared Utf8 type. The native view references slices of the original array; the result's total string bytes cannot exceed the input's Utf8 offset capacity. Other input forms take the existing paths.

The first local draft supplied the wrong intermediate field. Two differential tests caught the type error before clocks. The corrected candidate passed all five targeted tests, including mixed Unicode, empty and NULL strings, sliced and zero-row arrays, and large literal bounds. The suite includes the existing string and binary fallback comparisons. Both releases matched all one million scalar rows and their executed types for every configuration. For both SF1 statements all 6,001,215 rows, types, partitions and source reads matched the committed reference.

[Precommitted protocol and correction](../second_round_168/1388-substr.md), [full estimates and native gaps](second-round-1388-positive-comparisons.csv), [typed comparison receipts](second-round-1388-positive-proof.json.gz), [compressed raw samples](second-round-1388-positive-samples.jsonl.gz), [power and binary source receipts](second-round-1388-positive-session.json.gz).
