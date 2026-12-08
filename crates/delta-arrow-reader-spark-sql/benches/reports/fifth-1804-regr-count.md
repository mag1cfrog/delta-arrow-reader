# REGR_COUNT returns BIGINT, #1804 cause 11

Apple Silicon, native macOS. Mac14,6, Apple M2 Max, macOS 26.7.3.

REGR_COUNT already counted non-NULL pairs correctly. Its aggregate
declared and returned an unsigned 64-bit result. It now declares and
returns an Arrow Int64, Spark's BIGINT, for both groups and windows.

**Apple Silicon, native macOS**

| Comparison with Spark in both ANSI modes | Before | After |
| --- | ---: | ---: |
| REGR_COUNT rows and executed type match, out of 46 | 2 | 46 |
| REGR_COUNT values match, out of 46 | 46 | 46 |

The two previously matching cases used a string operand and already had
a planner cast to BIGINT. The other 44 now have the same type. Tests cover
all ten documented statements, empty and filtered groups, sliding windows,
NULL pairs and multiple numeric input types. All 84 observations for the
other functions in this comparison retained their previous result.

The inventory walks array elements, map keys and values, and struct fields
in all 2,864 original ordinary outcomes. It found 20 unsigned BIGINT
results (all REGR_COUNT), 12 INT results where Spark returned TINYINT
(interval extraction), eight INT results where Spark returned BIGINT
(bitmap functions), and six BIGINT results where Spark returned INT
(REGEXP_COUNT and REGEXP_INSTR). It records the Arrow time and interval
representations separately in its leaf counts.

[Integer inventory](../../tests/fixtures/ordinary-integer-types/integer-audit.json),
[Spark REGR_COUNT fixture](../../tests/fixtures/ordinary-integer-types/regr-count/),
[differential test](../../tests/ordinary_integer_types.rs),
[before](fifth-1804-types-before.json.gz) and [after](fifth-1804-types-regr-count.json.gz).

## Previously recorded regression controls

The existing #1512 Spark 4.2.0 capture gives BIGINT for the count in
`original_regr_count`, `two_preceding`, `preceding_following`, `range`,
`growing`, `whole_partition`, `nullable_arguments`, `constant_independent`,
`constant_dependent`, `single_row` and `plain_aggregates`. In both ANSI modes
the test now expects Arrow Int64 for that column, replacing UInt64. All
1,922 recorded count values agree between the old staging fixture and Spark.
The test retains the row assertions and checks the corrected type at batch
sizes 4 and 8,192.
