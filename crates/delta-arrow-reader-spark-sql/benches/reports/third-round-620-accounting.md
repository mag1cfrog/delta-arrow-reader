# Third-round NULLIF attribution

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

At staging `c995063819e64ace7774f4277f3c08390e9a893b`, 85 of the 90 inventory rows were slower than native. The other 5 were within their same-session floors. The 85 positive gaps sum to 8,771,353 ns across these statements. Across the same rows, 606,286.75 ns remain unexplained by the named spans. No row is closed by this report.

The first bench-only DOUBLE kernel returned the correct results. Spark already beats that kernel beyond floor in 81 rows. It is slower than the kernel in 8 rows and within floor in 1. The first kernel is slower than native in 90 rows. Its per-row validity checks and bit packing carry overhead of their own. These timings provide no estimate of a required semantic cost. Keep all three times and compare a fused reference that works on blocks of DOUBLE values and validity bits.

## Apple Silicon, native macOS

Times are ns per 262,144-row statement. The gap and unexplained ranges are for rows still slower than native. The row table gives both ANSI modes, both floors and all three same-session times. It also retains the second-round numbers for comparison.

| Shape | Inventory rows | Slower | Spark minus native | Unexplained |
| --- | ---: | ---: | ---: | ---: |
| column_zero | 18 | 13 | 1,875.5 to 86,374.5 | 0 to 52,245.25 |
| column_nonzero | 11 | 11 | 10,562.5 to 86,063 | 0 to 27,228.5 |
| columns | 18 | 18 | 90,937.5 to 203,479 | 0 to 6,178.25 |
| scalar_column | 8 | 8 | 75,228.5 to 82,875.5 | 17,897.25 to 25,228.75 |
| computed_left | 18 | 18 | 93,375 to 206,562 | 0 to 10,079 |
| computed_right | 17 | 17 | 91,709 to 206,209 | 0 to 21,396 |

### Named parts

- The native plan has one projection over a scan. Spark places a second projection above the expression to restore the output name. Both expression projections produce one DOUBLE column. The outer Spark projection receives one column and one expression and constructs a record batch. Its timed span starts after it receives the batch. It does no SQL operand evaluation.
- The generic Spark callback receives two DOUBLE inputs. It looks up timestamp conversion and comparison coercion and prepares the argument types before choosing the equality route. A nonzero DOUBLE literal on either side delegates to the native kernel after this setup. The recorded delegate span includes the native kernel itself. The accounting uses only the setup before the delegate.
- The two-column and computed-operand shapes use the generic callback. Both plans receive two referenced DOUBLE columns. They evaluate one NULLIF expression, with a DOUBLE addition in the computed shape. Spark runs the comparison normalizer on each operand before equality. The normalized values are temporaries. Spark applies the returned mask to the original left values. Both normalization subspans are in the routine table. The accounting uses their parent span once.
- In sparse or half-null computed-right inputs, the physical conditional evaluator checks whether the right expression is a DOUBLE column-plus-literal before invoking the nullable-input path. Native does not run that eligibility check. The recorded lookup receives the two-column batch and the right-hand addition.
- The current zero-literal path receives one DOUBLE column and a zero scalar. It runs the zero-detection routine and applies the resulting mask. Native passes the same operand shapes to its standard equality kernel. The surplus measured in the separate zero-detection span is a routine difference. The reference result in this report does not determine how much work the zero semantics require.

The attribution sums disjoint, above-floor spans, using the observed build only for the named operations. The point estimate reaches 90 percent of the ordinary gap in 55 of 85 slow rows. In 27 of those rows the diagnostic sum exceeds the ordinary gap. The CSV retains the unaccounted time and the diagnostic excess for each row. The excess is shown separately because the probe clocks, process medians and ordinary timing boundary differ. Dispatch, kernel and per-operation remainders remain visible in the routine CSV.

The typed proof contains 276 ordinary and observed comparisons against the retained reference, 138 full reference-kernel comparisons and 70 edge comparisons with both ANSI modes. None of the 46 statements was excluded. The nine blocks retained 844,992 observations across 6,624 processes. The start and end checks confirmed mains, lid open and High Power, with no recorded transition.

[Protocol](../third_round_168/nullif_trials/account.md), [attribution rows](third-round-620-accounting-attribution.csv), [elapsed times](third-round-620-accounting-elapsed.csv), [routine spans](third-round-620-accounting-routines.csv), [typed proof](third-round-620-accounting-proof.json.gz), [session receipt](third-round-620-accounting-receipt.json) and [raw samples](third-round-620-accounting-samples.jsonl.gz).
