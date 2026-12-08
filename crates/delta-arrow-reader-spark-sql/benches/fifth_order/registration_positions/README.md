# Registration and argument evidence for #1691

Apple Silicon, native macOS. MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3. The staging product is `fd06a63b0777cae1db993646ce318d8385b36412`. The evidence includes the subsequent report merges through `35a270127423f1fb5d5884d771e6d0955c1ac147`.

## Existing full-batch outcomes

The [full-batch ledger](existing-full-batch.csv) contains 72 successful ANSI outcomes at 36 typed SQL argument positions across 17 registrations. The compact scalar fixture supplies 33 positions. FROM_XML and JSON_TUPLE supply one each, and LISTAGG supplies its delimiter position. Each observation used 8,192 input rows. Seventy returned 8,192 output rows. LISTAGG returned one aggregate row in each mode. Each row in the ledger gives its output types and a repository-relative link to the individual fixture or case collection.

The [historical ANSI-on entries](../../fourth_order/registration_review/old-ansi-on.csv) remain unobserved. The maintainer withdrew those two pre-fix runs on December 7. Both corrected functions have post-fix evidence in both modes. The ordinary ANSI-on cost of JSON_TUPLE belongs to #1807.

## Ordinary resolved inputs

The [registration table](registrations.csv) retains all 632 source entries from #1802. Spark resolved an expression for 597 registrations. The [ordinary input table](ordinary-resolved-inputs.csv) records each observed STRING or BINARY child, expression class, resolved input types, child ordinal, ANSI mode, example IDs and the product's execution status on those examples. TIME-enabled references have their own entries.

| Evidence in the ordinary examples | Registrations | Resolved input signatures | Typed child positions |
| --- | ---: | ---: | ---: |
| At least one STRING or BINARY child | 234 | 294 | 450 |
| Such a child was a literal in an example | 190 | 231 | 339 |

A signature in this table is a registration and its ordered input types. A position adds the child ordinal. Counts pool both ANSI modes and the two reference configurations. Spark may insert a default argument, reorder children, or lower a call to a different expression. The child ordinal describes the resolved expression. The existing full-batch ledger uses SQL argument ordinals.

Of the 536 registrations previously recorded without a full-batch verdict, 174 have an observed STRING or BINARY child, and 145 have an example with a literal in such a child. An ordinary example can establish the type for that call. It cannot establish the full-batch outcome or rule out other overloads. The historical six registrations with archived differences and two with group-level evidence retain their separate dispositions.

## Remaining acceptance

The full-batch coverage count remains 36 verified positions across 17 registrations. Additional positions and overloads lack a full-batch verdict. This review reused committed observations and introduced no new large-literal executions. Step 4 remains open. No new product fix or cost measurement follows from this report.

Run `python3 -B benches/fifth_order/registration_positions/reconcile.py` from the Spark crate to reproduce the three CSV files. The inputs are the #1802 [ordinary results](../../fourth_order/registration_review/ordinary-results.json.gz), the [registration ledger](../../fourth_order/registration_review/registrations.csv), the [#1803 execution coverage](../../reports/fifth-1803-ordinary-nullability-coverage.json.gz), and the sources identified in the full-batch ledger.
