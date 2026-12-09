# Bare identifier projection after moving the dispatch probe

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The [first confirmation](../../reports/third-round-1390-identifier-current.md) found a 1,479.5 ns slowdown above the 1,468.75 ns floor for the ANSI-on correlated scalar control. That statement uses the regular scoped grammar. The original candidate inserted its new token check in that routine.

Move the restricted parser behind a separate input-shape check at the statement dispatch. The whole ordinary scoped lexer and parser body returns to the before source. The shape check admits only comma-separated unquoted non-keyword ASCII names and an unqualified table. The token predicate and the original lexer still qualify restricted inputs. The raw check rejects numeric projections, DISTINCT and set operations before reaching the restricted lexer. Check both parser differential tests. Compare both executables for the scoped fallback and the changed dispatch, then compare all 678 traces and 120 executed configurations.

## Apple Silicon, native macOS

Use the same native release settings, proof, fixtures, bounds and nine-block schedule as the [first confirmation](identifier-current.md). The [binding](identifier-rework.json) fixes the source revisions, selected sample counts and all controls. Start at block 1 and retain the samples in separate archives from the initial candidate.

The original target and control rule applies to the reworked candidate. Measure both ANSI modes and both native modes. Keep all changed-code slowdowns over the floor visible and apply the registered normalization rule to unrelated controls.

The first start stopped at the checkout-cleanliness check before any benchmark process ran. The instruction comparison was present as an untracked report. Commit that comparison and the empty start receipt before resuming at block 1. The two executable hashes, proof, controls and decision rule stay the same.
