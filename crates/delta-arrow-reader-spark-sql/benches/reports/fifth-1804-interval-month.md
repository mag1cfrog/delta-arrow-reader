# Interval month field, #1804 cause 3

Apple Silicon, native macOS. Mac14,6, Apple M2 Max, macOS 26.7.3.

For the documented year-month interval, EXTRACT, DATE_PART and DATEPART
already returned the month component 11. They now return it as TINYINT in
both ANSI modes. The corrected path uses the signed remainder of the
stored month count modulo 12 for year-month and calendar intervals.

**Apple Silicon, native macOS**

| Captured outcome | After cause 2 | After cause 3 |
| --- | ---: | ---: |
| Spark accepts, rows and type match | 750 | 822 |
| Spark accepts, rows match and type differs | 72 | 0 |
| Spark rejects, staging returns a value | 582 | 582 |
| Spark rejects, staging fails | 864 | 864 |

Exactly 72 of the 2,268 observations changed. They cover MONTH, MON, MONS
and MONTHS on INTERVAL MONTH, INTERVAL YEAR TO MONTH and the calendar
interval, across all three function names and both ANSI modes. The
negative and NULL inputs keep their captured rows. Each of the other
2,196 observations retains its previous values, type or failure stage.

[Spark capture](../../tests/fixtures/interval-extract-fields/spark.json.gz),
[differential test](../../tests/interval_extract_fields.rs),
[predecessor observations](fifth-1804-interval-time-after.json.gz) and
[candidate observations](fifth-1804-interval-month-after.json.gz).
