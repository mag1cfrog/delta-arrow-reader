# BINARY input to OVERLAY, #1804 cause 6

Apple Silicon, native macOS. Mac14,6, Apple M2 Max, macOS 26.7.3.

The four documented overlays previously returned a STRING. They now return
Spark's BINARY bytes, including insertion with a removal length of zero.
Inputs containing invalid UTF-8 reach the same byte operation.

**Apple Silicon, native macOS**

| Matching observations in both ANSI modes | Before | After |
| --- | ---: | ---: |
| OVERLAY, out of 40 | 0 | 40 |
| LEFT, out of 20 | 20 | 20 |
| Other functions, out of 66 | 29 | 29 |

The cases include the clause and function-call forms, NULL operands,
empty bytes, literal and column positions, default and negative removal
lengths, positions outside the source, and both INT bounds. Each of the
86 observations outside OVERLAY retained its rows, Arrow type or failure
stage. The other functions' 37 differences are tracked on
[#168](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7494395270).

[Spark signatures and results](../../tests/fixtures/binary-string-signatures/),
[differential test](../../tests/binary_left_overlay.rs),
[predecessor observations](fifth-1804-binary-left.json.gz) and
[corrected observations](fifth-1804-binary-overlay.json.gz).
