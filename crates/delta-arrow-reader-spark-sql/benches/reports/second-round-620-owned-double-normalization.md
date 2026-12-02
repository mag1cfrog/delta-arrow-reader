# Owned DOUBLE normalization trial (#620)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Held.** Reusing the owned DOUBLE buffer changed computed-right execution by +32,249 ns with ANSI off and +48,125 ns with ANSI on. The floors were 138,749.5 and 149,521 ns. Neither target showed a gain beyond its floor. Keep `perf/620-owned-double-normalization` at `be48a12cf7627bdbc2856c086eda528c62635962`. The staging product for this trial stays at `9d101a55`.

## Apple Silicon, native macOS

Both release binaries ran in the same nine blocks. Times below are ns per statement. Each paired change is the median of nine within-block differences. The A/A arms determine the floor. The native gap uses the corresponding release's native arm, paired within blocks.

| Target statement | ANSI | Staging | Candidate | Paired change | Floor | Decision | Candidate minus native | Native floor |
| --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| nullif-computed_right-none-1024 | off | 928,750 | 972,250 | 32,249 | 138,749.5 | within floor | 327,584 | 140,145.5 |
| nullif-computed_right-none-1024 | on | 927,625 | 943,542 | 48,125 | 149,521 | within floor | 363,459 | 140,145.5 |

The source review checked ownership at both levels. A unique array reference can still share its value buffer. Arrow checks the buffer before mutation, and the returned shared array goes through the previous normalizer. The saved left value preserves the original bit pattern. The candidate uses the same normalization function and the existing Arrow equality and validity operations. The differential compares owned, shared and sliced operands, NULLs, NaNs, signed zero and empty batches in both ANSI modes.

All 219 configurations completed. No control was slower beyond its floor. The target differences are not resolvable on Apple Silicon in this session. The attribution on #1717 still records the cost of normalizing two operands on the computed-right path.

The [comparison table](second-round-620-owned-double-normalization-comparisons.csv) records every configuration, including both native gaps. The general BIGINT function uses ns per input row over a projection. The dedicated harness uses ns per 262,144-row statement.

The [protocol](../second_round_168/620-owned-double-normalization.md) binds staging `20eb360ce3b86491da467d6f07cb3f22d6644739` and candidate `be48a12cf7627bdbc2856c086eda528c62635962`. The [proof](second-round-620-owned-double-normalization-proof.json.gz) includes the new differential in both ANSI modes, the existing 72-shape preflight, the general function plans and 432 full comparisons to the closing reference. All agreed on rows, executed schemas and types, and batch and partition counts. The [raw samples](second-round-620-owned-double-normalization-samples.jsonl.gz) contain 7,884 processes and 70,956 retained timings. The [session receipt](second-round-620-owned-double-normalization-session.json.gz) records mains power and an open lid throughout.
