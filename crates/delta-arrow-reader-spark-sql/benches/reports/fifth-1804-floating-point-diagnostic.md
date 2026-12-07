# Documented DOUBLE results, #1804 causes 9 and 10

Apple Silicon, native macOS. Mac14,6, Apple M2 Max, macOS 26.7.3.

The Spark 4.2.0 capture and native staging test each execute nine SQL
statements in both ANSI modes. The window forms repeat the grouped value on
every input row. All 18 staging observations reproduce the archived Mac bits.

**Apple Silicon, native macOS**

| Input | Spark DOUBLE bits | Staging DOUBLE bits |
| --- | --- | --- |
| CORR on (3,2), (3,3), (6,4) | 3febb67ae8584cab | 3febb67ae8584caa |
| KURTOSIS on -10, -20, 100, 1000 | bfe6722b9913fd94 | bfe6722b9913fd9c |
| SKEWNESS on -10, -20, 100, 1000 | 3ff1d12a510e4095 | 3ff1d12a510e4096 |
| SKEWNESS on -1000, -100, 10, 20 | bff1d12a510e4094 | bff1d12a510e4095 |
| COT(1) | 3fe48c05d04e1cfd | 3fe48c05d04e1cfe |

**CORR.** The centered cross-product is 3 and the sums of squares are 6
and 2. Spark divides 3 by the square root of 12. Staging divides the
population covariance by each population standard deviation in turn. The
two evaluation orders reproduce the observed last bit.

**SKEWNESS and KURTOSIS.** Spark updates each central moment from the row
and the updated lower moment. Staging merges each row as a singleton
group. At the third row of the first input, Spark's M2 has bits
`40c1515555555555` and staging's has `40c1515555555556`. For the second
input, that update rounds in the opposite direction. Replaying each
formula reproduces the differing M3 and M4 and the final DOUBLEs.

**COT.** Both evaluators take the reciprocal of the tangent. The JVM
returns `3ff8eb245cbee3a6` for the tangent of 1. Native macOS returns
`3ff8eb245cbee3a5`. Taking those reciprocals produces the two reported
COT values.

The earlier Linux x86 Spark acceptance captures searched for these specific
statements have no matching input and output. The Linux x86 Spark reference
bits are therefore unknown. The diagnostic test emits the computed bits for
each staging platform in the checkpoint.

[Spark SQL and captures](../../tests/fixtures/ordinary-float-bits/),
[per-row arithmetic trace](../../tests/fixtures/ordinary-float-bits/macos-arithmetic.json)
and [cross-platform staging test](../../tests/ordinary_float_bits.rs).
