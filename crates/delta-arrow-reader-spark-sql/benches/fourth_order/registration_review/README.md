# Registration and overload evidence for #1691

MacBook Pro Mac14,6, Apple M2 Max, native macOS 26.7.3 (25G342). Staging `bb51c569866a245c27ba0542570139b876eec8d3`, Rust 1.96.0 and Apache Spark 4.2.0.

The [registration ledger](registrations.csv) covers all 632 registrations, including the 616 that had no position evidence in #1798. Each row joins its current source location to ordinary SQL calls, observed Spark argument types and the available full-batch evidence. An aggregate and a window entry with the same spelling have separate rows. A statement can reach a frontend rewrite before a named handler.

## Full-batch evidence

LISTAGG adds one verified position. Its existing staging integration test supplies 8,192 input values in a single batch, with one non-NULL string and a long literal delimiter. Spark returned the single STRING value `kept` in both ANSI modes. The same staging test passed on this head. [Independent capture](listagg-spark.json), [capture code](listagg_reference.py), [existing staging test](../../../tests/listagg_string_path.rs).

| Registration disposition | Count | Evidence |
| --- | ---: | --- |
| Previously verified positions | 16 | Positions and both-mode results are in [#1798](../literal_coverage/README.md). Other overloads have their own evidence requirements. |
| Newly verified position | 1 | LISTAGG delimiter, argument 2. |
| Previously recorded difference | 6 | Each entry links its earlier report. No new boundary run was made for these entries. |
| Earlier group report only | 2 | The shared numeric format report does not establish an independent verdict for each spelling. |
| Unimplemented handler with no successful ordinary call | 67 | The source handler returns a planning error. Two other placeholder registrations have successful SQL routes, so they are recorded separately among the entries without a full-batch verdict. |
| No argument on this registration | 4 | The registered nullary adapter has no STRING or BINARY argument. |
| No full-batch verdict | 536 | Ordinary evidence is available per entry. The issue-sized comparison remains unverified. |
| Total | 632 | |

The historical records each stop in ANSI-off on the uncorrected release. Neither record contains an ANSI-on exit code or result. Post-fix captures are independent of that historical gap. [Old ANSI-on outcomes](old-ansi-on.csv).

## Ordinary SQL and executed types

The 632 registrations have 560 different spellings. The local Spark catalog supplied entries for 544 spellings. Ordinary calls came from Spark's installed SQL examples, explicit operator and alias forms, and the optional arguments listed in the catalog. The replay exercised all 699 registration and argument-count pairs for which the [usage reader](arities.py) could identify a finite positional form. Variadic and keyword grammars retain their usage text. The analyzed expressions identify 804 distinct registration and input-type combinations across 597 registrations, including the separately labelled TIME references. The other 35 registrations have a call outcome but no confirmed argument signature from the expression matcher. These counts describe the tested forms. Implicit casts and polymorphic signatures admit further combinations.

The comparison ran 1,432 calls in each ANSI mode. It compares complete row multisets, NULLs and normalized executed SQL types. It retains the Arrow result types when staging returns rows. Names that report session identity or input paths were checked through their result type. Random functions use designated properties where their values vary. The AES cases use typed NULLs. The local clock and unordered choices are labelled separately. A planning or execution error is recorded at the stage that returned it. Two errors alone do not prove equivalent failure behavior.

| Ordinary outcome under default Spark settings | Mode results |
| --- | ---: |
| Complete row multiset and normalized types match exactly | 2,230 |
| Unordered set contents or a permitted mode tie and types match | 8 |
| Interval values agree, SQL qualifier unverified | 68 |
| Staging produced no comparable result | 310 |
| Spark produced no comparable result | 72 |
| Both reported an error | 64 |
| Executed type difference or representation requiring review | 86 |
| Comparable types but differing values | 24 |
| Wall-clock value cannot be compared across processes | 2 |
| Total | 2,864 |

For 526 registrations at least one ordinary call agreed in both modes. The remaining registrations still have an explicit result for each attempted call. There were 86 mode results for which Spark's default TIME setting rejected the query. A second capture with Spark's TIME type enabled gave 18 additional exact results, 20 type comparisons requiring review and 48 cases with no staging result. This reference is kept alongside the default result. [Per-call results and resolved argument positions](ordinary-results.json.gz).

The [ordinary differences](ordinary-differences.json.gz) contain the SQL, ANSI mode, types and complete rows for 24 comparable value differences and 66 differences between directly comparable SQL types. For example, Spark evaluates `conv(-10, 16, -10)` to STRING `-16`. Staging returns STRING NULL. The other type comparisons remain in the per-call results with their physical representations. The ordinary suite establishes no additional issue-sized verdicts. #1691 remains open.

## Reproducing the ordinary review

Use a scratch directory and the Spark 4.2.0 Python distribution with Java 17. Run [catalog.py](catalog.py) with the scratch path to `catalog.json`. Run [cases.py](cases.py) with that file and the scratch directory to generate the SQL. Run [reference.py](reference.py) with the directory, then again with `--time-enabled`. [forms.py](forms.py) contains the additional ordinary calls.

Copy [replay.rs](replay.rs) into a disposable staging checkout as a Spark-crate integration test. Compile it with `cargo +1.96.0 test --locked --test registration_review_probe --no-run`, naming the copy `tests/registration_review_probe.rs`. Run the test executable in the scratch directory with `--exact documented_examples`. The driver writes each result as Arrow IPC. Run [compare.py](compare.py) with that directory using PyArrow and PySpark, then run [ledger.py](ledger.py) with the same directory. The result archive records each SQL digest so that regenerated calls can be checked against the captured results.
