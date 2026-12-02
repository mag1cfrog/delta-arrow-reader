# Group B string attribution on the Mac

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

At `3977787d`, native and both Spark modes matched the committed references for all four query shapes. SUBSTR and SUBSTRING each returned the same million rows and executed types. Each SF1 export matched all 6,001,215 rows, types, partitions and source reads. Both ordinary and instrumented releases passed admission. [Typed results](second-round-1388-group-b-proof.json.gz)

## Apple Silicon, native macOS

Nine paired blocks ran from 2026-12-02T13:03:43.199306+00:00 to 2026-12-02T13:16:26.902291+00:00 with mains power and the lid open throughout. The session retained 3,888 observations from 432 processes. SF1 numbers below are milliseconds per statement. Scalar numbers are nanoseconds per input row after projection subtraction.

| Shape | ANSI | Unit | Spark | Native | Paired difference | Floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| concat_only | off | ms/statement | 153.043 | 149.679 | +3.397 | 0.980 | slower |
| concat_only | on | ms/statement | 153.269 | 149.679 | +3.451 | 1.029 | slower |
| upper_only | off | ms/statement | 201.724 | 200.629 | +1.324 | 2.856 | within floor |
| upper_only | on | ms/statement | 201.800 | 200.629 | +0.619 | 2.143 | within floor |
| scalar.string.substr | off | ns/row | 15.502 | 14.467 | +1.038 | 0.276 | slower |
| scalar.string.substr | on | ns/row | 15.505 | 14.467 | +1.046 | 0.276 | slower |
| scalar.string.substring | off | ns/row | 15.500 | 14.460 | +1.049 | 0.178 | slower |
| scalar.string.substring | on | ns/row | 15.505 | 14.460 | +1.049 | 0.111 | slower |

## Costs and candidates

**SF1 CONCAT.** With ANSI off, the Spark adapter spent 4.217 ms of cumulative worker time checking the encoded view lengths, 0.233 ms constructing the NULL mask and 0.491 ms restoring the result. The shared builder's paired excess was 0.994 ms against a 1.370 ms floor. Worker durations overlap across partitions. The elapsed completion difference was 3.397 ms off and 3.451 ms on. First test whether a batch-level upper bound proves the existing 32-bit string capacity without scanning the views. Fall back to the existing exact check whenever the bound is inconclusive. The earlier archived trial summed each encoded length. A second attributable cost is the NULL mask and restoration on batches where all eligible string inputs are valid.

**SF1 UPPER.** Both modes ran the native uppercase kernel. ANSI off spent 0.065 ms of worker time in the Spark wrapper outside that kernel. The ordinary elapsed gap was 1.324 ms against a 2.856 ms floor. The shared kernel's change was also within its floor. No further cause for a resolved Spark excess can be named from this session. The original group B row remains open as not resolvable on Apple Silicon.

**SUBSTR and SUBSTRING.** These aliases use the same expression. In ANSI off, the native substring took 9.427 and 9.412 ns/row, respectively. Including the native result cast, the two physical casts took 14.411 and 14.384 ns/row. The Spark substring adapters took 15.450 and 15.438 ns/row. Less than 0.007 ns/row went to the ASCII check. Materializing scalar arguments outside the Spark kernel took 0.263 ns/row for each alias. The Spark row kernel constructs the declared string representation; the native implementation slices views and the reference converts the result to Utf8. Test positive literal bounds against the native slice and the required result cast. Retain the existing handling of other positions, counts and input types. If this leaves a resolved gap, the scalar argument expansion is a separately measured cause.

The complete tables record inclusive phase values and measured nested differences for both modes, including the whole-query effect of adding clocks. For a nested difference, an absent parent contributes zero on that path. A shared kernel running on its own is counted in its own row. The tables use the units of the original metric (ns/statement for SF1). The protocol defines the floors and the distinction between worker and elapsed time. [Protocol](../second_round_168/1388-group-b.md), [wall comparisons](second-round-1388-group-b-wall.csv), [phases](second-round-1388-group-b-phases.csv), [compressed raw samples](second-round-1388-group-b-samples.jsonl.gz), [power and binary receipts](second-round-1388-group-b-session.json.gz).
