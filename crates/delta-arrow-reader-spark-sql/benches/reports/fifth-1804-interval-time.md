# Interval time fields, #1804 cause 2

Apple Silicon, native macOS. Mac14,6, Apple M2 Max, macOS 26.7.3.

Spark 4.2.0 returns 55 as TINYINT for the documented MINUTE extraction.
Staging returned 178555 as INT. HOUR took the same path and returned 2975
as INT where Spark returns 23 as TINYINT. The Spark adapter had delegated
both fields to a duration operation that returns accumulated units.

On calendar intervals the day and clock portions have separate storage.
Complete days in the clock portion contribute to DAY. HOUR and MINUTE
use the remainder within the day or hour. SECOND includes fractional
microseconds. In the calendar fixture, 1 day, 49 hours and 92 minutes
give DAY 3, HOUR 2 and MINUTE 32.

**Apple Silicon, native macOS**

| Captured outcome | Predecessor | Corrected |
| --- | ---: | ---: |
| Spark accepts, rows and type match | 282 | 750 |
| Spark accepts, rows or type differ | 540 | 72 |
| Spark rejects, staging returns a value | 582 | 582 |
| Spark rejects, staging fails | 864 | 864 |

The 468 corrected outcomes include both ANSI modes and all three spellings
of the SQL function. The remaining 72 accepted cases are MONTH, tracked
under cause 3. The 1,446 Spark rejections have identical staging observations
before and after this correction. The resolver supplies the exact qualifier
when known so a field outside its range retains its prior execution path.

The reference covers all 13 ANSI interval qualifiers and the calendar
interval, all 27 field spellings from Spark's ExtractIntervalPart, positive
and negative values, and NULL. The three documented MINUTE statements
change in both modes. Their broader input class also changes HOUR on
duration and calendar inputs, and DAY and SECOND on calendar inputs.

[Spark reference and capture script](../../tests/fixtures/interval-extract-fields)
and [differential test](../../tests/interval_extract_fields.rs).

The [predecessor observations](fifth-1804-interval-time-before.json.gz) are
from `b41254ac8c632b5b133bb5ae45e29f4a28415694`. The
[candidate observations](fifth-1804-interval-time-after.json.gz) use the same
[SQL runner](../fourth_order/registration_review/replay.rs). Each record is
identified by qualifier, function, field and ANSI mode. For successful calls
it contains the executed Arrow type and every ordered row. For failed calls
it records the processing stage. Separate, named executables were linked
after rebuilding the Sail function, Sail planner and Spark SQL crate
from each checkout. The predecessor also reproduced the original staging
records in all 2,268 cases.
