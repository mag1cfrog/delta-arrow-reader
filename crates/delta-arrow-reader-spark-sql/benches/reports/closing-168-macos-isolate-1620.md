# Historical isolation of #1620

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Comparing `a1d85efa` with `51359dac` rules out an isolated slowdown from #1620 on the selected inputs under the [committed protocol](../macos_closing/isolate-1620.md). All 52 configurations passed typed preflight and completed nine blocks. The 1,872 processes supplied 11,016 samples and 60 independently verified phase or execution comparisons. Twelve were faster and 48 were within the floor. The original closing flags remain in their own session.

**Apple Silicon, native macOS.** The changes on singleton aligned BIGINT UNNEST were -7.115, -7.129 and -7.137 ns per input row for native, Spark ANSI off and Spark ANSI on. Their floors were 0.601, 0.383 and 0.261 ns. LEVENSHTEIN was faster in all three modes. The two IN-1000 physical planning changes were +35,166 and -5,417 ns per statement, with floors of 337,125 and 464,666.5 ns. The other closing flags were either faster or within their historical-pair floors. This trial gives no basis for reverting #1620.

[All cells, medians and floors](closing-168-macos-isolate-1620-cells.csv), [raw samples](closing-168-macos-isolate-1620-samples.jsonl.gz), [block values](closing-168-macos-isolate-1620-comparisons.json.gz), [typed output proof](closing-168-macos-isolate-1620-proof.json.gz), [audit and power history](closing-168-macos-isolate-1620-audit.json).
