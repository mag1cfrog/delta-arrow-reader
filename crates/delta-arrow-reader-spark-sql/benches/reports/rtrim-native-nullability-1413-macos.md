# Archived RTRIM nullable-column adapter on macOS (#1413)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [original trial](functions-1413.md#remaining-paths) was held
because RTRIM kept a nullable output declaration after a LEFT
JOIN was rewritten as an INNER JOIN.

Hold the Mac replay before timing. It reproduces the original
executed-field mismatch with ANSI off. The nullable input
assumption holds when the one-argument call is simplified.
The later join rewrite makes the surviving field required, and
the retained Spark adapter derives the result field at execution
planning from that input.

## Apple Silicon, native macOS

| Check | Result |
| --- | --- |
| Frozen RTRIM statement | Exact 1,000,000 decoded rows and types across both releases, native and both ANSI modes |
| Filtered join with ANSI off, direct RTRIM | Four rows, nullable Utf8 field |
| Filtered join with ANSI off, explicit TRIM | Same four rows, non-nullable Utf8 field |
| Timing | Held before clocks |

The archived `nullable_utf8_rtrim_matches_the_explicit_space_path`
test in `tests/trim_case_fields.rs` compares these two expressions.

```sql
SELECT rtrim(b.s) AS trimmed
FROM trim_required a LEFT JOIN trim_required b ON a.s = b.s
WHERE b.s IS NOT NULL;

SELECT TRIM(TRAILING ' ' FROM b.s) AS trimmed
FROM trim_required a LEFT JOIN trim_required b ON a.s = b.s
WHERE b.s IS NOT NULL;
```

The focused target records 14 passing tests and one failure.
The differential stops at the ANSI-off field assertion. The
release preflight still checks both ANSI modes on the frozen
statement. Formatting and strict Spark-package Clippy pass.
The failed field gate holds the archive before the remaining
workspace run or clocks, so there are no timing samples.

The replay preserves the exact archived source and test hunks.
Its provenance entry is appended to today's UPSTREAM.md. The
[protocol](../macos_rounds/1413-rtrim-native-nullability.md) was
committed at `f35c0a447458143af89cf7df156f67ba849d735a`.

- [Original archive](https://github.com/mag1cfrog/delta-arrow-reader/tree/perf/1413-rtrim-native-nullability)
- [Preflight and release receipts](rtrim-native-nullability-1413-macos-preflight.json)
