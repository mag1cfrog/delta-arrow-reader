# Documented SQL examples before the #1805 fixes

Machine: Apple M2 Max (Mac14,6), native macOS 26.7.3. Spark 4.2.0 ran locally with UTC as the session time zone. Staging was at 76507c8963b5.

[The verdict table](verdicts.json.gz) has one entry per original statement and ANSI mode. The ID and digest identify the frozen #1802 statement. The table records 2,390 matches, 8 documented limits and 466 open differences or calls awaiting a maintainer decision. For the 45 statements assigned to #1804, the table uses the post-correction replay.

| Review group | Calls | Both-mode findings |
| --- | ---: | --- |
| Spark produces rows, staging fails | 155 | 296 analysis failures, 8 physical planning failures, 6 execution failures. The 3 ZIP_WITH examples fall under the ordinary-array exclusion in #1248, line 87. The other 152 calls have no identified exclusion. |
| Staging accepts a call rejected by default Spark | 36 | 38 UNSUPPORTED_TIME_TYPE, 28 UNRESOLVED_ROUTINE and 6 UNSUPPORTED_EXPR_FOR_WINDOW results. Each row gives the exact condition. |
| Both engines fail | 33 | 64 failing modes. The table gives the Spark condition, staging phase and diagnostic. Corrected or companion forms for 26 statements ran in both modes. Two original timestamp calls failed in ANSI mode only. |
| Interval values previously compared without a qualifier | 34 | 64 mode results agree in value and SQL type. Four agree in months but return YEAR TO MONTH where Spark returns YEAR. |
| Other executed types outside #1804 | 10 | 14 mode results agree, including arrays of intervals. Four VARIANT generator results expose their storage struct as the SQL type. Two CURRENT_TIME results have nanosecond precision where Spark has microsecond precision. |

The 58 unimplemented registrations account for 109 of the 155 calls. The remaining 46 use an implemented registration. In one of those examples the inner one-argument ST_GEOMFROMWKB succeeds independently, but its ST_SRID consumer has no implementation. The original valid SQL stays in the table. The 24 calls that produce rows only with TIME enabled use that setting for the positive reference.

The support statement requested by #1377 awaits the adoption decision. Its line 12 refers to the owner records. A missing implementation alone does not establish a published exclusion. Step 2 leaves all 36 decisions with the maintainer. In step 3 a corrected grouping aggregate exercises Spark's supported aggregate spelling. Spark rejects the original window spelling. The MEASURE control supplies the missing input columns through a CTE, but still needs a metric view. The Protobuf controls supplied a local descriptor and typed arguments. Spark reported its missing Protobuf module.

The supplementary TIME capture covers 86 mode results. Eighteen already matched. For another 20, the table records equal values and matches Spark TIME(6) to Arrow Time64(Microsecond). Staging fails on the other 48. For the interval checks, a separate SELECT projected TYPEOF from each original result and observed its value in both modes. The Arrow month count alone cannot distinguish YEAR from YEAR TO MONTH.

Sources: [original ordinary results](../../fourth_order/registration_review/ordinary-results.json.gz), [Spark schemas](../../reports/fifth-1803-ordinary-nullability-spark.json.gz), [#1804 replay](../../reports/fifth-1804-final-ordinary.md), [support statement scope](https://github.com/mag1cfrog/delta-arrow-reader/issues/1377), [nested value exclusions](https://github.com/mag1cfrog/delta-arrow-reader/issues/1248).
