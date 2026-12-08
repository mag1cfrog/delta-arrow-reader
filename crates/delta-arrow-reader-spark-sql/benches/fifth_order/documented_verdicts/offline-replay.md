# Ordinary Spark documentation replay

Machine: Apple M2 Max (Mac14,6), native macOS 26.7.3. The reference is Spark 4.2.0 with UTC as the session time zone.

The [integration test](../../../tests/documented_spark_examples.rs) executes 1,432 frozen SQL statements in both ANSI modes through the Spark session, physical planner and executor. It reads the [compressed fixture](../../../tests/fixtures/documented-replay/ordinary.json.gz) offline. Each example includes the SQL and both mode results. Each result includes its verdict, the Spark capture and the expected staging observation. An open difference has its owner number. The supplementary capture for TIME appears beside the default Spark outcome.

After the BINARY REVERSE correction in #1830, 2,392 mode results match, 8 have a documented limit and 464 remain open. The [initial verdict table](verdicts.json.gz) records the judgment before the fix. Only the two outcomes for the documented BINARY REVERSE call changed in a fresh full comparison with Spark. The [disposition table](dispositions.json.gz) gives the SQL, input, Spark result and staging failure or type for the 340 observations reviewed for repair. It includes corrected ordered-set window statements and the cases with an explicit support exclusion.

## What the test checks

Successful results retain all rows, duplicates, NULLs and the executed column types. Row order is normalized because the corpus compares multisets. For 44 examples with SQL qualifiers, TIME precision or a VARIANT extension, the test also projects TYPEOF from the original query in both ANSI modes. Nested lists keep their order. Map entries and the two COLLECT_SET examples compare without an order. Floating-point values use their exact bits. The test uses the recorded platform-specific reference for the nine #1804 statements when the three-platform capture found different bits. Tied MODE outputs must be a most frequent member of the input, and every row of the window must pick the same member. Each live clock result must fall within its query's UTC time interval, allowing one second for clock precision.

For failures the test checks the stage, the reported condition codes and the error category. It reports changed example IDs and ANSI settings. A change that fixes an open difference requires an updated expected outcome. A deliberate gap in the table remains visible until its owner decides it.

## Results of the repair review

The previous release sent BINARY to the array REVERSE kernel. #1830 added byte reversal to the Spark adapter. The reference includes the original literal, a nullable binary column, empty data, arbitrary bytes, a STRING and an ARRAY.

A local MODE accumulator trial returned ten months from both the aggregate and the window. For an input qualified MONTH, its executed SQL type was YEAR TO MONTH. Spark returned MONTH. For an input qualified YEAR TO MONTH, both engines agreed. Preserving MONTH through the projection requires a planner change. Both original failures remain open. The [trial observations](mode-qualifier-trial.json.gz) contain the SQL and both results.

Binary LPAD and RPAD select the native Unicode padding implementation. Spark uses a binary operation and a zero-byte default. Other deferred causes include named argument resolution, window and ordered-set argument binding, retention of interval qualifiers and the VARIANT result type, Spark-specific input coercion, TIME precision, and registrations with no implementation. The disposition table states the reason for each form.

Of the 52 observations for corrected calls and their companion controls, 26 matched directly, and 2 returned matching calendar interval values. In 18 Spark returned rows and staging rejected the corrected ordered-set window syntax. In 6 both still failed. A further MEASURE replay created the metric view in the local Spark catalog. The original SQL returned (1, 25) and (2, 7) in both modes. Staging rejects CREATE, and supplying the named columns through a CTE reaches the unimplemented MEASURE registration. The Protobuf examples require the optional Spark module after supplying the descriptor and well-typed input. The [corrected observations](corrected-calls.json.gz) preserve the results in both modes. The 36 original calls that staging accepts and Spark rejects remain for the maintainer's decision.
