# Typed NULL results for untyped inputs, #1804 cause 14

Apple Silicon, native macOS. Mac14,6, Apple M2 Max, macOS 26.7.3.

Spark 4.2.0 returns a DATE for `make_date(2019, 7, NULL)`. Staging
returned a NULL with no type. Six more spellings had the same problem.
ARRAY_DISTINCT, SHUFFLE and SLICE require ARRAY<VOID>, REVERSE requires
STRING, and POSITIVE and unary + require DOUBLE when their input is
untyped. The fixes preserve evaluation of the existing expression.

**Apple Silicon, native macOS**

| Check across both ANSI modes | Before | After |
| --- | ---: | ---: |
| Results with Arrow's Null type where Spark returned a typed NULL, out of 2,108 | 36 | 0 |
| Targeted neighbors with matching values and executed types, out of 114 measured | 58 | 112 |
| MAKE_DATE observations matching Spark, out of 18 | 0 | 18 |

The survey ran 1,578 distinct statements across 435 scalar functions and
operator spellings in each mode. Another 22 forms take no operand.
Spark returned one typed NULL 2,108 times, rejected 812 inputs and
returned VOID for 16. The remaining 220 results fell outside the single
typed NULL comparison. On the 2,108 comparable inputs, staging produced
1,754 results. The same 354 failed in both builds during analysis (268),
physical planning (20) or execution (66). All 2,072 observations outside
the 36 corrected results retained their earlier status, Arrow type and
row and NULL counts. This screen compares result types and NULLs. Its
input set and exclusion counts are in the [Spark fixtures](../../tests/fixtures/ordinary-null-result-types/).

The 36 corrected observations comprise 18 MAKE_DATE, six SLICE, four
REVERSE and two each for ARRAY_DISTINCT, SHUFFLE, POSITIVE and unary +.
The targeted capture includes inferred NULL columns, CASE expressions,
empty arrays, typed arrays and valid scalar inputs. SLICE of an inferred
NULL column still fails execution in both modes. A predecessor process
also exited before recording SHUFFLE on a typed NULL ARRAY<INT> in
ANSI-off mode. The two Spark observations for that statement remain in
the fixture. The 114-observation comparison excludes that statement in
both modes. [Statements and outcomes on #168](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7496705923).

[Screen before](fifth-1804-null-screen-before.json.gz),
[screen after](fifth-1804-null-screen-after.json.gz),
[prior failures by Spark manifest index](fifth-1804-null-existing-failures.json.gz),
[targeted observations before](fifth-1804-null-targeted-before.json.gz),
[targeted observations after](fifth-1804-null-targeted-after.json.gz),
[MAKE_DATE and integer controls](fifth-1804-types-make-date-null.json.gz)
and [Rust tests](../../tests/ordinary_integer_types.rs).
