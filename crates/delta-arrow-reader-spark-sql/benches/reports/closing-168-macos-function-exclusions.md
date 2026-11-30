# Closing function eligibility and differing outputs

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

## Function inventory on Apple Silicon, native macOS

The full comparison accounted for all 633 #1391 entries and admitted 471 to timing. The original release reproduced all 633 committed eligibility statuses and all 1,467 recorded per-configuration outcomes, row counts and executed types. The six additional timezone statements passed their separate comparison. [Full preflight](closing-168-macos-function-proof.jsonl.gz), [input and executable bindings](closing-168-macos-function-proof-receipt.json.gz).

| Full manifest outcome | Functions |
| --- | ---: |
| Admitted to timing after cross-build comparison | 471 |
| Unseeded SHUFFLE returned different permutations | 1 |
| Explicit manifest exclusions | 98 |
| Native and Spark outcomes differ on the committed input | 35 |
| Same physical function, complete values and executed types | 26 |
| Setup failure | 2 |
| Total | 633 |

## SHUFFLE on Apple Silicon, native macOS

The #1391 manifest uses `SELECT id,shuffle(arr) AS value FROM bench` without a seed. Both releases completed the million-row input in both ANSI modes. The executed columns were Int64 and List<Int64> with nullable elements. The array element order differed between releases, so the closing sweep excludes both ANSI cells under the exact-output rule.

| ANSI mode | Input ID | Original array result | Final array result |
| --- | ---: | --- | --- |
| Off | 1 | `[4, 3, NULL]` | `[NULL, 4, 3]` |
| On | 1 | `[3, NULL, 4]` | `[4, NULL, 3]` |

The implementation declares SHUFFLE volatile and chooses a random seed when the query omits one. The examples preserve all three elements, including NULL. The [comparison receipt](closing-168-macos-shuffle-exclusion.json) records the full typed output hashes for all four executions. [Function implementation](../../vendor/dependencies/datafusion-spark/src/function/array/shuffle.rs).
