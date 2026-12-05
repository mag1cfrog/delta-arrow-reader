# Checked integer arithmetic after the first round

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Both releases matched all 36 full query results and executed types. Each query returned one million rows. The three ordinary ANSI-off operators and six native statements were measured alongside the nine inventory rows. The former range pre-scan, scan-operand selection and whole-batch overflow trials are documented in the [first-round report](arithmetic-1412-macos-round.md).

## Apple Silicon, native macOS

| Statement | ANSI | Inventory target | Spark | Native | Paired gap | Native A/A floor | Result |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| TRY_MULTIPLY | off | yes | 1.1698 | 0.6239 | 0.5462 | 0.0080 | slower |
| TRY_MULTIPLY | on | yes | 1.1675 | 0.6239 | 0.5453 | 0.0080 | slower |
| Multiply | on | yes | 1.1635 | 0.6235 | 0.5398 | 0.0280 | slower |
| TRY_ADD | off | yes | 1.0195 | 0.5649 | 0.4622 | 0.0292 | slower |
| Subtract | on | yes | 1.0214 | 0.5631 | 0.4548 | 0.0352 | slower |
| Add | on | yes | 1.0062 | 0.5625 | 0.4500 | 0.0163 | slower |
| TRY_ADD | on | yes | 1.0142 | 0.5649 | 0.4490 | 0.0292 | slower |
| TRY_SUBTRACT | off | yes | 1.0079 | 0.5614 | 0.4457 | 0.0535 | slower |
| TRY_SUBTRACT | on | yes | 1.0030 | 0.5614 | 0.4373 | 0.0535 | slower |
| Multiply | off | control | 0.5599 | 0.6235 | -0.0634 | 0.0280 | faster |
| Add | off | control | 0.4843 | 0.5625 | -0.0732 | 0.0163 | faster |
| Subtract | off | control | 0.4848 | 0.5631 | -0.0765 | 0.0352 | faster |

Times are ns per input row after subtracting the projection. The denominator includes all 62,500 NULL rows. Only the ordinary arms determine the gaps above. The observed arms measured individual routines on the same inputs.

## Observed routines

| Statement | Mode | Widen | Native wrapping kernel | Checked UDF | Value/overflow collection | Validity union | Invert bitmap | Clear NULL slots | Build output | Argument fields |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Multiply | native | 0.1801 | 0.3671 | - | - | - | - | - | - | - |
| Multiply | spark-off | 0.1877 | 0.3687 | - | - | - | - | - | - | 0.0122 |
| Multiply | spark-on | 0.3710 | - | 0.8141 | 0.4960 | 0.0184 | 0.0081 | 0.2542 | 0.0070 | 0.0146 |
| Add | native | 0.1839 | 0.2968 | - | - | - | - | - | - | - |
| Add | spark-off | 0.1911 | 0.2899 | - | - | - | - | - | - | 0.0123 |
| Add | spark-on | 0.3662 | - | 0.6689 | 0.3500 | 0.0188 | 0.0079 | 0.2543 | 0.0071 | 0.0152 |
| Subtract | native | 0.1822 | 0.2880 | - | - | - | - | - | - | - |
| Subtract | spark-off | 0.1902 | 0.2915 | - | - | - | - | - | - | 0.0125 |
| Subtract | spark-on | 0.3699 | - | 0.6667 | 0.3502 | 0.0183 | 0.0081 | 0.2542 | 0.0072 | 0.0149 |
| TRY_ADD | native | 0.1823 | 0.2904 | - | - | - | - | - | - | - |
| TRY_ADD | spark-off | 0.3607 | - | 0.6676 | 0.3495 | 0.0183 | 0.0079 | 0.2542 | 0.0071 | 0.0147 |
| TRY_ADD | spark-on | 0.3705 | - | 0.6668 | 0.3503 | 0.0184 | 0.0082 | 0.2545 | 0.0072 | 0.0151 |
| TRY_MULTIPLY | native | 0.1803 | 0.3676 | - | - | - | - | - | - | - |
| TRY_MULTIPLY | spark-off | 0.3724 | - | 0.8144 | 0.4976 | 0.0179 | 0.0081 | 0.2543 | 0.0070 | 0.0147 |
| TRY_MULTIPLY | spark-on | 0.3676 | - | 0.8155 | 0.4982 | 0.0180 | 0.0080 | 0.2543 | 0.0068 | 0.0149 |
| TRY_SUBTRACT | native | 0.1817 | 0.2959 | - | - | - | - | - | - | - |
| TRY_SUBTRACT | spark-off | 0.3703 | - | 0.6667 | 0.3497 | 0.0179 | 0.0080 | 0.2542 | 0.0070 | 0.0148 |
| TRY_SUBTRACT | spark-on | 0.3697 | - | 0.6713 | 0.3514 | 0.0184 | 0.0081 | 0.2544 | 0.0070 | 0.0148 |

Each value is the observed routine time per input row. The checked UDF includes collection, validity handling and output construction. The collection builds the values and detects overflow in one pass. A wrapping native kernel and the shared widening cast can be compared directly across the recorded plans. See the phase table for A/A floors, calls, row counts and an empty batch clock.

## Registered causes

All nine inventory targets remain slower than native by 0.4373 to 0.5462 ns per input row. The three ordinary ANSI-off operators use native wrapping arithmetic. The nine checked targets each entered the batch path 123 times per execution, with no calls to the overflow fallback.

1. Sparse NULL output slots. Clearing hidden values after collection took 0.2542 to 0.2545 ns per input row. Materializing the inverted validity buffer took another 0.0079 to 0.0082. The inputs have one NULL in every sixteen rows. Try walking missing bits by word and writing zero directly for sparse BIGINT results. Keep the existing range fill for dense masks and the original paths for other types and overflowing batches.
2. Equal operand validity. Combining the two input masks took 0.0179 to 0.0188 ns per input row. Both columns are nullable at the same rows in the fixture. Arrow's two-mask union allocates the bitwise intersection and counts its NULLs. Try reusing one complete aligned mask only when the two logical masks agree, under bounds that preserve the existing representation. Keep union for all other masks, including different masks with the same NULL count.
3. The field annotation around widening. Spark's checked expressions evaluate an identity result annotation around the INT-to-BIGINT widening cast. Its UDF body took 0.0038 ns per row. Two scalar expression calls build argument fields, with 0.0146 to 0.0152 ns in field construction across both calls. Native directly evaluates the same widening cast. Try omitting the operand annotation only inside the existing infallible checked scan rewrite when the underlying primitive cast gives the same input type and nullability to checked arithmetic. Keep the widening conversion, preserve the externally visible field, and retain annotations on every other path.

The value/overflow collection took 0.3495 to 0.4982 ns including construction of the output vector. The clock does not isolate a further avoidable cost within that pass. The first round already implemented its whole-batch overflow flag. All three trials above use ordinary builds for their decisions.

The Mac stayed on mains with the lid open. The nine blocks completed 648 processes and retained 5,832 samples. See the [protocol](../second_round_168/1412-group-a.md), [elapsed times](second-round-1412-group-a-elapsed.csv), [paired gaps](second-round-1412-group-a-gaps.csv), [phase measurements](second-round-1412-group-a-phases.csv), [full result checks and plans](second-round-1412-group-a-proof.json.gz), [power receipt](second-round-1412-group-a-session.json.gz), [raw samples](second-round-1412-group-a-samples.jsonl.gz).
