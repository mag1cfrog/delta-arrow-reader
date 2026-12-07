# Signed destination bases in CONV, #1804 cause 4

Apple Silicon, native macOS. Mac14,6, Apple M2 Max, macOS 26.7.3.

The documented `conv(-10, 16, -10)` now returns STRING `-16` in both ANSI
modes. The previous evaluator rejected every negative destination base
before reading the input digits. Spark accepts bases -36 through -2.

**Apple Silicon, native macOS**

| Spark 4.2.0 comparison | Before | After |
| --- | ---: | ---: |
| Signed destination, matching outcomes out of 178 | 8 | 178 |
| Fixed-base controls, matching outcomes out of 42 | 14 | 14 |
| Column-base controls, matching outcomes out of 2 | 0 | 0 |

The fixture covers every supported signed destination base, negative and
zero inputs, integer and string columns, NULLs, digit prefixes, the signed
64-bit boundaries and unsigned overflow. The differential test checks
Spark's error condition for the 3 signed-destination failures, and checks
the returned strings and executed type for the other 175 observations.

Each of the 44 controls retained its predecessor's rows and type or its
failure stage. The open control differences are recorded on #168 for
[positive destinations](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7495496734)
and [column bases](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7494594400).

[Spark fixtures and capture script](../../tests/fixtures/conv-signed-bases/),
[differential test](../../tests/conv_signed_bases.rs),
[predecessor observations](fifth-1804-signed-conv-before.json.gz) and
[corrected observations](fifth-1804-signed-conv-after.json.gz).
