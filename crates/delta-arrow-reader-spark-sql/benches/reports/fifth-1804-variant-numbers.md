# Decimal fields in SCHEMA_OF_VARIANT_AGG, #1804 cause 8

Apple Silicon, native macOS. Mac14,6, Apple M2 Max, macOS 26.7.3.

The documented aggregate now returns
`OBJECT<a: BIGINT, b: BOOLEAN, c: DECIMAL(3,2)>` in both ANSI modes.
Parsing had already rounded the token `1.23` to a DOUBLE before the
aggregate saw it. The reader now retains the original decimal, and the
aggregate merges the integer and fractional widths of nested fields.

**Apple Silicon, native macOS**

| Observations matching Spark 4.2.0 | Before | After |
| --- | ---: | ---: |
| Grouped schemas, out of 80 | 38 | 76 |
| Window controls, out of 80 | 0 | 0 |
| Other readers and strict failures, out of 74 | 48 | 66 |

All 76 grouped outcomes in the decimal correction agree. They include
plain fractions, exponent notation, large integers, the 38-digit limit,
positive and negative zero, and nested decimal merging. Strict and
tolerant VARIANT_GET now use the stored number for numeric targets.
The focused test checks the Spark error condition for all eight strict
failures. The other 58 matching reader observations agree in rows and type.

The two other grouped statements still differ in both modes. They cover
BIGINT mixed with DOUBLE and a field name that needs quoting. The 80
window observations retain their previous analysis failure. Four other
reader statements still have differences in both modes. They cover DOUBLE
formatting, string-to-decimal extraction, string and timestamp extraction.
The statements and outputs are recorded on
[#168 for grouped controls](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7495895443)
and [#168 for reader and window controls](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7496073900).

Among the 35 ordinary catalog examples using VARIANT or PARSE_JSON, only
the documented aggregate changed its verdict. Both ANSI modes now match.

[Spark captures and control list](../../tests/fixtures/variant-number-schema/),
[differential test](../../tests/variant_number_schema.rs),
[grouped and window observations before](fifth-1804-variant-before.json.gz)
and [after](fifth-1804-variant-after.json.gz),
[reader observations before](fifth-1804-variant-consumers-before.json.gz)
and [after](fifth-1804-variant-consumers-after.json.gz), and
[ordinary comparison](fifth-1804-variant-ordinary.json.gz).
