# NULLIF with a right-hand DOUBLE zero trial (#620)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Held.** 9 of 9 target statements improved beyond their floor in at least one ANSI mode. Across both modes, 18 target cells were faster, 0 were within their floor and 0 were slower. 1 slower control configurations ran different instructions. The largest target reduction was 474,334 to 345,375 ns per statement for `nullif-column_zero-sparse-1024` in spark-off, paired change -125,917 ns and floor 23,271 ns. Keep `perf/620-zero-literal-validity` at `7d11166c34d89a620796f46d38fea6d67d458b69`.

## Apple Silicon, native macOS

Both release binaries ran in the same nine blocks. Times below are ns per statement. Each paired change is the median of nine within-block differences. The A/A arms determine the floor. The native gap uses the corresponding release's native arm, paired within blocks.

| Target statement | ANSI | Staging | Candidate | Paired change | Floor | Decision | Candidate minus native | Native floor |
| --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| nullif-column_zero-half-1024 | off | 465,708 | 346,583 | -116,833 | 28,500 | faster | 61,833 | 13,791.5 |
| nullif-column_zero-half-1024 | on | 467,875 | 346,958 | -120,917 | 29,437.5 | faster | 61,459 | 13,791.5 |
| nullif-column_zero-half-262144 | off | 91,917 | 47,750 | -44,625 | 22,916.5 | faster | 2,083 | 2,687.5 |
| nullif-column_zero-half-262144 | on | 91,625 | 47,500 | -44,083 | 9,791.5 | faster | 1,459 | 2,687.5 |
| nullif-column_zero-half-8192 | off | 153,958 | 89,042 | -66,000 | 12,791.5 | faster | 10,750 | 4,458 |
| nullif-column_zero-half-8192 | on | 155,750 | 89,000 | -66,916 | 9,020.5 | faster | 9,708 | 4,458 |
| nullif-column_zero-none-1024 | off | 453,125 | 327,709 | -123,542 | 21,417 | faster | 55,250 | 14,812 |
| nullif-column_zero-none-1024 | on | 455,417 | 333,250 | -122,667 | 41,312.5 | faster | 61,125 | 14,812 |
| nullif-column_zero-none-262144 | off | 96,542 | 47,458 | -48,001 | 9,395.5 | faster | 1,625 | 6,208.5 |
| nullif-column_zero-none-262144 | on | 92,167 | 47,125 | -43,916 | 16,896 | faster | 2,333 | 6,208.5 |
| nullif-column_zero-none-8192 | off | 150,500 | 84,416 | -64,166 | 9,187.5 | faster | 8,374 | 5,708.5 |
| nullif-column_zero-none-8192 | on | 151,500 | 85,458 | -67,959 | 9,041.5 | faster | 10,000 | 5,708.5 |
| nullif-column_zero-sparse-1024 | off | 474,334 | 345,375 | -125,917 | 23,271 | faster | 59,875 | 15,604 |
| nullif-column_zero-sparse-1024 | on | 471,875 | 347,583 | -120,499 | 21,375 | faster | 62,084 | 15,604 |
| nullif-column_zero-sparse-262144 | off | 92,084 | 46,958 | -45,459 | 9,187.5 | faster | -666 | 2,500 |
| nullif-column_zero-sparse-262144 | on | 91,541 | 48,125 | -43,458 | 26,604 | faster | -1 | 2,500 |
| nullif-column_zero-sparse-8192 | off | 155,667 | 89,167 | -68,000 | 7,687.5 | faster | 7,333 | 8,437.5 |
| nullif-column_zero-sparse-8192 | on | 155,542 | 89,125 | -65,416 | 14,541.5 | faster | 9,458 | 8,437.5 |

The source review traced the right argument through expression evaluation before the runtime guard. Only an actual DOUBLE array and a non-NULL DOUBLE scalar equal to zero take the new path. The existing NULLIFZERO kernel computes a zero mask and applies it to the original array, so surviving NaNs retain their original bits. The differential compares the new scalar path with the previous two-array comparison using a broadcast array of the same signed zero. It checks both ANSI modes, slices, empty and all-NULL inputs, the output type and each surviving value bit for bit.

### Controls

All 219 configurations completed. 2 control configurations exceeded their timing floors. The paired decision retained 1 slower controls.

| Statement | Configuration | Unit | Staging | Candidate | Paired change | Floor | Control judgment |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| nullif-column_nonzero-none-262144 | spark-off | ns/statement | 46,583 | 48,916 | +2,499 | 2,291.5 | Slower. This physical plan invokes SparkNullIf with a nonzero scalar, then delegates to native. The Spark entry grew from 1,672 to 1,727 instructions. The control gate stands. |
| nullif-column_zero-sparse-262144 | native | ns/statement | 47,916 | 48,209 | +2,876 | 2,500 | Build-layout shift. All 16,521 normalized instructions on the native path agree. State sizes, alignment and method slots agree, including the last of 13 ProjectionExec records. |

The [per-control paths and comparisons](second-round-620-zero-literal-validity-controls.json.gz) identify the linked routines and states used for each decision.

[nullif_620-extra-layout.json.gz](second-round-620-zero-literal-validity-nullif_620-extra-layout.json.gz)

[nullif_620-layout.json.gz](second-round-620-zero-literal-validity-nullif_620-layout.json.gz)

[nullif_620-state-slots.json.gz](second-round-620-zero-literal-validity-nullif_620-state-slots.json.gz)

The [comparison table](second-round-620-zero-literal-validity-comparisons.csv) records every configuration, including both native gaps. The general BIGINT function uses ns per input row over a projection. The dedicated harness uses ns per 262,144-row statement.

The [protocol](../second_round_168/620-zero-literal-validity.md) binds staging `ee1a63bacb4b10ee53c5fdd546e475423b6d6897` and candidate `7d11166c34d89a620796f46d38fea6d67d458b69`. The [proof](second-round-620-zero-literal-validity-proof.json.gz) includes the new differential in both ANSI modes, the existing 72-shape preflight, the general function plans and 432 full comparisons to the closing reference. All agreed on rows, executed schemas and types, and batch and partition counts. The [raw samples](second-round-620-zero-literal-validity-samples.jsonl.gz) contain 7,884 processes and 70,956 retained timings. The [session receipt](second-round-620-zero-literal-validity-session.json.gz) records mains power and an open lid throughout.
