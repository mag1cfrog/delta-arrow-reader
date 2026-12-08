# Bitmap coordinate types, #1804 cause 12

Apple Silicon, native macOS. Mac14,6, Apple M2 Max, macOS 26.7.3.

BITMAP_BIT_POSITION and BITMAP_BUCKET_NUMBER now calculate in BIGINT for
TINYINT, SMALLINT, INT and untyped NULL inputs. The four documented calls
now have the Spark executed type. Widening before arithmetic also corrects
the position for TINYINT -128, which previously wrapped and returned -128.
Spark returns 128.

**Apple Silicon, native macOS**

| Comparison in both ANSI modes | Before | After |
| --- | ---: | ---: |
| Bitmap results matching Spark, out of 28 | 4 | 28 |
| Other observations retaining their prior outcome | 102 | 102 |

The capture includes both ends of each signed integer range, NULL,
zero and positions immediately above and below the 32,768-bit bucket
boundary. The implementation retains the original BIGINT path.

[Spark capture](../../tests/fixtures/ordinary-integer-types/bitmap-integers/),
[differential test](../../tests/ordinary_integer_types.rs),
[before](fifth-1804-types-regr-count.json.gz) and [after](fifth-1804-types-bitmap-integers.json.gz).
