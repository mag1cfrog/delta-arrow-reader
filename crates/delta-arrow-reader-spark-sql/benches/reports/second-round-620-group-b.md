# Group B NULLIF attribution (#620)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The two Rust 1.96.0 release executables use staging `af92f807f48b8c5ef3c65fe5dfb30404f08911eb`. Each passed 15 full Arrow comparisons against the final product's closing-run reference. All 262,144 rows, executed types and schemas, input and output batch counts, partition counts and formula results agreed in each comparison. The Mac stayed on mains power with the lid open in High Power mode throughout the nine blocks.

## Apple Silicon, native macOS

Elapsed ns per statement. Each gap is the median of within-block Spark minus native differences. The native reference has two A/A arms. The floor and paired gap use full precision.

| Statement | ANSI | Native | Spark | Paired gap | Native floor | Decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| nullif-computed_right-none-1024 | on | 631,312 | 906,458.5 | 285,875 | 55,646 | slower |
| nullif-scalar_column-all-1024 | off | 471,958.5 | 537,291.5 | 93,396 | 74,937.5 | slower |
| nullif-scalar_column-none-1024 | off | 431,708 | 507,124.5 | 77,167 | 59,333 | slower |
| nullif-column_nonzero-none-8192 | on | 98,458.5 | 116,021 | 17,562.5 | 20,979 | within floor |
| nullif-column_nonzero-none-8192 | off | 98,458.5 | 109,687.5 | 11,937.5 | 20,979 | within floor |
| nullif-column_nonzero-half-8192 | off | 106,666 | 115,770.5 | 7,624.5 | 28,833 | within floor |

### Work selected for a trial

- In the computed-right statement, Spark spends 191,069 ns per statement normalizing the two operands, with a 27,584 ns span floor. It does this 256 times. The left operand is also the possible result and must retain its bits. The right operand comes from an addition and is consumed by the comparison. The normalizer currently allocates a fresh DOUBLE values buffer for it even when the temporary already owns its buffer. Test reusing uniquely owned storage for normalization. Keep the comparison and validity kernels, and retain ordinary normalization for shared or otherwise ineligible inputs. The earlier held trials scanned input values to decide whether normalization was necessary, or replaced Arrow equality and validity with a fused per-row loop.
- With a nonzero DOUBLE literal on the left and a DOUBLE column on the right, the Spark kernel repeats type and coercion setup for every batch before delegating to native NULLIF. Type setup takes 21,107.5 ns with all-null left input data and 21,542.5 ns with no nulls, over 256 calls. The respective span floors are 2,267.5 and 3,205.5 ns. In both statements the SQL left operand is the literal one. The fixture's null fraction changes the generated columns. Test selecting the existing native kernel once during simplification for this literal and column shape. Prove the resulting values, executed type and failure behavior against the existing Spark path. The native-delegate span includes the equality work native SQL already performs. Its inclusive time does not measure adapter overhead.

The three inventory rows with the column on the left and one on the right are not resolvable on Apple Silicon in this session. Their paired gaps range from 7,624.5 to 17,562.5 ns, with native floors of 20,979 or 28,833 ns. They remain controls. Spark's filter and scatter spans make zero calls in the five statements. Each trial has its own protocol and review.

The [elapsed table](second-round-620-group-b-elapsed.csv) includes the ordinary and observed releases in both ANSI modes. The [routine table](second-round-620-group-b-routines.csv) gives elapsed time, calls, paired excess and floor for all 14 spans. It uses the sum of the Spark and native A/A floors. Parent and child times overlap. Zero calls mean the code did not enter that span.

The [protocol](../second_round_168/620-group-b.md) preceded the session. The [raw archive](second-round-620-group-b-samples.jsonl.gz) contains 540 processes and 4,860 retained statement executions. The [session receipt](second-round-620-group-b-session.json.gz) records the two binaries and continuous power checks. The [typed comparisons](second-round-620-group-b-proof.json.gz) bind the release and reference IPC digests.
