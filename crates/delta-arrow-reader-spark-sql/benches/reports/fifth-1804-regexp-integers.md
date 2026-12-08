# REGEXP_COUNT and REGEXP_INSTR return INT, #1804 cause 13

Apple Silicon, native macOS. Mac14,6, Apple M2 Max, macOS 26.7.3.

The three documented calls returned BIGINT. They now return Spark's INT
and the same counts or positions. The planner applies the narrowing to
the two-argument REGEXP_COUNT and the two- and three-argument REGEXP_INSTR.

**Apple Silicon, native macOS**

| Comparison in both ANSI modes | Before | After |
| --- | ---: | ---: |
| Regex observations with Spark's executed type, out of 38 | 0 | 38 |
| Regex observations with both values and type matching, out of 38 | 0 | 20 |
| Other functions retaining their earlier outcome | 92 | 92 |

All 38 observations retained their pre-fix rows. Nine statements differ
from Spark in a value in both modes. REGEXP_COUNT returns zero for NULL
operands and REGEXP_INSTR returns zero for an empty pattern where Spark
returns one. The test checks the Spark type and records these separate
values explicitly. [Value differences on #168](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7496334021).

The arity capture runs each function with one through seven operands.
All six accepted function/arity/mode observations now return Spark's INT
and match Spark's rows. All 22 arity observations Spark rejected retain
their old staging result or failure stage.
[Extra accepted arities on #168](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7496527477).

[Spark fixtures](../../tests/fixtures/ordinary-integer-types/regexp-integers/),
[differential test](../../tests/ordinary_integer_types.rs),
[before](fifth-1804-types-bitmap-integers.json.gz),
[after](fifth-1804-types-regexp-integers.json.gz) and
[separate arity observations](fifth-1804-regexp-arities.json.gz).
