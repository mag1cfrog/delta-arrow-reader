# BINARY input to LEFT, #1804 cause 5

Apple Silicon, native macOS. Mac14,6, Apple M2 Max, macOS 26.7.3.

The documented LEFT over the UTF-8 encoding of "Spark SQL" returned the
text "Spa". It now returns the three bytes 53 70 61 in a BINARY column.
LEFT on BINARY uses the existing Spark SUBSTRING implementation at byte 1.

**Apple Silicon, native macOS**

| Matching observations in both ANSI modes | Before | After |
| --- | ---: | ---: |
| LEFT, out of 20 | 0 | 20 |
| OVERLAY, out of 40 | 0 | 0 |
| Other functions, out of 66 | 29 | 29 |

The inputs cover empty and NULL bytes, invalid UTF-8, fixed and column
lengths, lengths on both sides of the byte count, NULL length and both
INT limits. All 106 observations outside LEFT kept the same rows, Arrow
type or failure stage.

Spark's function registry supplied its 73 string function names. The
signature probe also checked CONCAT, HEX and REVERSE. It tried BINARY
at each argument position and in combinations where the operands must
share a type. Spark's analyzed expressions gave 28 input signatures
across 26 names. RIGHT, which coerces BINARY to STRING, is an additional
control. The separate results capture runs the byte cases in both ANSI
modes. Open differences for other functions are on
[#168](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7494395270).

[Resolved Spark signatures](../../tests/fixtures/binary-string-signatures/resolved.json),
[Spark results](../../tests/fixtures/binary-string-signatures/spark.json.gz),
[differential test](../../tests/binary_left_overlay.rs),
[predecessor observations](fifth-1804-binary-before.json.gz) and
[corrected observations](fifth-1804-binary-left.json.gz).
