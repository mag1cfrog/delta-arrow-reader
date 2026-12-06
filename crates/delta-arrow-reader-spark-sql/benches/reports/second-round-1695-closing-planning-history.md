# Closing planning source history

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The [protocol](../second_round_168/1695-closing-statement-history.md) registered 4 release builds. The Mac stayed on mains with the lid open throughout nine blocks. The schedule produced 180 processes and 1,620 retained observations. The [complete comparisons](second-round-1695-closing-planning-history-pairs.csv) give all measured source pairs. The [proof](second-round-1695-closing-planning-history-proof.json.gz), [power and release receipt](second-round-1695-closing-planning-history-receipt.json.gz) and [raw samples](second-round-1695-closing-planning-history-samples.jsonl.gz) accompany this report.

## Apple Silicon, native macOS

| Cell | Original | Final | Paired change | Floor | Decision | Adjacent slower boundaries retained at the final product |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| planning_attribution/paired/array_projection/native-configured/logical_ns | 57,375.000 | 32,625.000 | -15,416.000 | 17,354.000 | within floor | None |
| planning_attribution/paired/array_projection/native-configured/physical_ns | 60,500.000 | 35,000.000 | -16,541.000 | 19,479.000 | within floor | None |
| planning_attribution/paired/array_projection/native-configured/total_ns | 117,875.000 | 67,542.000 | -29,916.000 | 35,979.000 | within floor | None |
| planning_attribution/paired/struct_access/spark-off/logical_ns | 122,625.000 | 94,500.000 | -9,917.000 | 48,333.000 | within floor | None |
| planning_attribution/paired/struct_access/spark-off/physical_ns | 468,459.000 | 343,042.000 | -55,334.000 | 189,249.000 | within floor | None |
| planning_attribution/paired/struct_access/spark-off/total_ns | 592,084.000 | 437,125.000 | -74,291.000 | 235,791.000 | within floor | None |

Statement costs are ns/statement.

The initial closing run found struct field access slower by 120,500 ns for physical planning and 120,167 ns in total with ANSI off. Native logical planning of the two-column array projection was slower by 18,625 ns. In this session all three endpoint changes were within their A/A floors. None of the three intervals isolated an increase in these phases. The original three differences remain in the closing table.

The native array query selects two existing columns. The logical clock stops after DataFusion builds the DataFrame. Twelve timed driver, SQL parsing, lowering, projection and schema routines have identical normalized instructions, stack accesses and receiver field accesses in the closing executables (11,886 instructions). The configuration and frozen schema are the same. The initial native logical difference is a build-layout shift under #1560.

The Spark struct query resolves two GetField expressions. Its physical plan has two projections and an in-memory scan. The four product histories did not reproduce the physical or total regression. GetField resolution and its three selected UDF methods match. The plan still traverses Spark's expression preparation. The closing executables differ in parts of the shared planner and generator rewriter. This query has no generator, grouping set or arithmetic CAST. No executed edit from #1695 was isolated for the two Spark timings. Their initial differences remain open. The [routine and state comparison](second-round-1695-closing-statement-history-layout.json.gz) records the unresolved entries as well as the matches.
