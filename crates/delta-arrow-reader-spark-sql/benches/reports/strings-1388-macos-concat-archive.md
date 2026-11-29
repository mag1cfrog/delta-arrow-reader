# Archived CONCAT view length sum on macOS (#1388)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [original trial](strings-1388-round2-concat.md) improved
isolated CONCAT. Its combined ANSI-off cell slowed in a session
where the combined native control also shifted.

Hold the Mac replay. Both standalone CONCAT gains are within their paired floors.
ANSI off saves 1.878 ms against a 4.014 ms floor. ANSI on saves
2.412 ms against a 2.567 ms floor. Those gains are not resolvable
on Apple Silicon in this session. Both combined cells and both
native controls are within their own floors.

The retained staging gaps of 4.109 and 4.201 ms are resolved
against the native floor of 2.282 ms. That is approximately
0.685 and 0.700 ns per input row. The candidate's smaller gaps
remain within the native floor, and the paired gain gate still
holds the archive.

The exact archived hunk sums the lengths encoded in Utf8View
slots before checking the existing Utf8 limit. It includes
encoded NULL lengths and keeps the checked fold for view counts
outside its proof. Both Spark statements use Spark CONCAT and
the native statements use the existing native CONCAT.

## Apple Silicon, native macOS

Times are whole-query completion in ms for 6,001,215 rows.
Paired changes are candidate minus staging. The gap table is
Spark minus native. Both are medians of within-block differences.
Each floor comes from two staging A/A arms.

| Statement | Mode | Staging | Candidate | Paired change | A/A floor | Timing decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| CONCAT | Native | 152.568 | 152.587 | +0.087 | 2.282 | within floor |
| CONCAT | ANSI off | 156.423 | 154.457 | -1.878 | 4.014 | within floor |
| CONCAT | ANSI on | 156.546 | 154.304 | -2.412 | 2.567 | within floor |
| Combined strings | Native | 376.291 | 376.881 | -0.120 | 4.083 | within floor |
| Combined strings | ANSI off | 366.349 | 365.220 | +0.242 | 6.059 | within floor |
| Combined strings | ANSI on | 366.219 | 364.730 | -1.657 | 5.165 | within floor |

| Statement | Mode | Staging gap | Candidate gap | Native A/A floor |
| --- | --- | ---: | ---: | ---: |
| CONCAT | ANSI off | +4.109 | +1.961 | 2.282 |
| CONCAT | ANSI on | +4.201 | +1.709 | 2.282 |
| Combined strings | ANSI off | -10.509 | -10.900 | 4.083 |
| Combined strings | ANSI on | -10.416 | -10.889 | 4.083 |

Both SF1 shapes match all decoded rows, executed SQL and Arrow
types, output partitions, source files and source bytes across
releases and in both ANSI modes and native. The preflight checks
seven comparisons per statement. Timed runs retain the same source
identities and byte counts. Formatting, strict Spark-package
Clippy and all 249 workspace targets pass with 3,346
tests passing and 3 skipped.

The [protocol](../macos_rounds/1388-concat-view-sum.md) was
committed at `934a5170fd31cc3ff4701a02c26b1be52691c017` before clocks. All 216 processes completed with 1,944 retained samples.

- [Original archive](https://github.com/mag1cfrog/delta-arrow-reader/tree/perf/1388-sum-view-lengths-before-the-capacity-check)
- [Preflight and release receipts](strings-1388-macos-concat-archive-preflight.json)
- [Paired estimates and native gaps](strings-1388-macos-concat-archive-comparisons.json)
- [Compressed raw samples](strings-1388-macos-concat-archive-samples.jsonl.gz)
