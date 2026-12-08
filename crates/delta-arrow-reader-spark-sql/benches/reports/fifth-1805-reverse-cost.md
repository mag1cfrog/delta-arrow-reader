# Ordinary REVERSE cost after the BINARY correction

Apple Silicon, native macOS. MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3.

The eligible cells completed nine paired blocks and retained 1,944 samples. Both eligible forms ran on the same million input rows in both executables. Differences and floors are in nanoseconds per input row after subtracting each arm's input projection.

## Apple Silicon, native macOS

| Statement and configuration | Before | After | Paired difference | Floor | Decision |
| --- | ---: | ---: | ---: | ---: | --- |
| `functions/reverse.string/native/primary` | 8.791001 | 8.804041 | -0.020542 | 0.265458 | within floor |
| `functions/reverse.string/spark-off/primary` | 8.779667 | 8.820417 | -0.038333 | 0.189501 | within floor |
| `functions/reverse.string/spark-on/primary` | 8.783875 | 8.834250 | -0.076083 | 0.245770 | within floor |
| `functions/scalar.collection.reverse/native/primary` | 7.685124 | 7.672708 | -0.005624 | 0.254896 | within floor |
| `functions/scalar.collection.reverse/spark-off/primary` | 7.557833 | 7.820917 | +0.257542 | 0.206771 | slower |
| `functions/scalar.collection.reverse/spark-on/primary` | 7.570709 | 7.828833 | +0.187167 | 0.261770 | within floor |

The predecessor fails during BINARY REVERSE execution in both ANSI modes. The corrected release returns all one million rows with the Spark 4.2.0 types and row hash. A paired execution time for the binary input is unavailable.

Attempt 1 was complete. [Raw samples](fifth-1805-reverse-cost-01-01-samples.jsonl.gz). [Power, release proof and decisions](fifth-1805-reverse-cost-01-01-receipt.json.gz).

[Committed protocol](../fifth_order/reverse_cost/protocol.md) and [release binding](../fifth_order/reverse_cost/cause-01.json).

The ANSI-off ARRAY REVERSE difference remains open on #1410. The measured releases executed the same plan. The array kernel has 2,456 identical normalized instructions. Both adapter vtable observations give a 72-byte state with 8-byte alignment. The adapter that both plans invoke changed from 497 to 994 normalized instructions, including its first instruction. The timing gate therefore stands. See the [executed plans](fifth-1805-reverse-cost-plans.json.gz) and [routine and state comparison](fifth-1805-reverse-cost-code.json.gz).
