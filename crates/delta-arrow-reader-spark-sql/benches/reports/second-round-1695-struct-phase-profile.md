# Struct planning and SF1 timestamp execution

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

## Apple Silicon, native macOS

The ordinary closing release had flagged struct access with ANSI off at +120.500 us for physical planning (floor 95.729 us) and +120.167 us for total planning (floor 118.604 us). Each plan's total includes its physical time. The four-release replay put both within its floor. This two-product session checks the exact closing executables again and adds the same nested observer at both endpoints. All four programs returned the frozen rows, schemas and executed types without extra scan I/O. The ordinary and observed plan traces agreed on all 678 checks at each source.

Each entry is microseconds per plan. The two final-release A/A arms set the floor for their own driver and mode.

| Mode | Driver | Phase | Original | Final | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| spark-off | canonical | logical | 77.041 | 122.792 | 16.167 | 28.146 | within floor |
| spark-off | canonical | physical | 279.084 | 466.000 | 66.625 | 100.271 | within floor |
| spark-off | canonical | total | 355.959 | 589.041 | 85.792 | 126.895 | within floor |
| spark-off | profile | logical | 127.875 | 127.666 | -0.626 | 36.125 | within floor |
| spark-off | profile | physical | 503.959 | 532.667 | 5.626 | 150.812 | within floor |
| spark-off | profile | total | 631.834 | 660.500 | 10.126 | 185.083 | within floor |
| native-configured | canonical | logical | 89.375 | 85.042 | -3.542 | 25.750 | within floor |
| native-configured | canonical | physical | 267.291 | 263.167 | -4.416 | 80.230 | within floor |
| native-configured | canonical | total | 353.417 | 346.542 | -6.875 | 105.062 | within floor |
| native-configured | profile | logical | 89.042 | 92.417 | 2.084 | 28.291 | within floor |
| native-configured | profile | physical | 328.500 | 330.667 | 5.708 | 97.625 | within floor |
| native-configured | profile | total | 414.501 | 421.376 | 5.666 | 124.938 | within floor |

No nested physical event met all three preregistered conditions. The existing source comparisons and the phase measurements do not identify a planning change to fix or revert. Both original flags remain open.

The map generator change in #1700 runs during logical planning. The field projections in this statement skip the #1749 guard. Comparisons of six constants used by PrepareSparkExpressions found the same referenced bytes, including both 32-byte regions. The empty hash-table records and the zero-valued projection optimizer operands also agree. These checks cover selected instructions and state. They do not prove that the entire physical planning path is identical.

The event file records the number of plans that emitted each event and sums inclusive durations within each repetition. Some spans contain other spans. Adding their times would double-count work. Missing events contribute zero to the totals and the coverage column identifies them.

## SF1 timestamp strings

Each statement forms the third output expression from an order key and a ship date. It evaluates a CASE expression, casts the date to text, concatenates the fixed time with DataFusion's concat, then calls Spark's timestamp parser. Each query returned 6,001,215 rows. The original execution samples split the difference as follows. Times are milliseconds. Expression metrics sum two partition times and can exceed the change in elapsed wall time.

### Apple Silicon, native macOS

| Parser and mode | Planning change / floor | After first batch change / floor | Inner expression change / floor |
| --- | ---: | ---: | ---: |
| LTZ, ANSI off | -0.0066 / 0.1417 | +1.8265 / 1.3157 | +4.5512 / 2.4263 |
| NTZ, ANSI off | +0.0550 / 0.1414 | +2.7861 / 2.2847 | +5.2109 / 4.4702 |
| NTZ, ANSI on | +0.0025 / 0.1750 | +3.2543 / 2.8183 | +6.3324 / 4.5638 |

The Utf8View row worker that invokes the shared timestamp parser changes at #1709. The original and start releases allocate 128 stack bytes and contain 109 instructions. The other four releases allocate 176 bytes and contain 203 instructions. Ordinary strings reach the changed prologue and epilogue. The fallback parsing work that the compiler moved into the function is skipped for these strings. The fast ASCII decoder and the localize routine contain 122 and 145 instructions respectively at each release. The SQL runs native concat and does not call the Spark concat edited in #1709.

From the start release to #1709 the whole query changed by +6.6833 ms (floor 3.3554) for LTZ off, +5.8775 ms (7.2527) for NTZ off, and +8.7158 ms (6.9928) for NTZ on. LTZ off then recovered 5.099 ms by the final release while retaining the same larger worker. None of the three query histories identifies an issue change with an increase that persists to the final product. The 3.059 ms original-to-final LTZ difference narrowly repeats in the six-release comparison (floor 3.007 ms). The two NTZ differences fall within its floors. The data narrow the stage and a real compiled difference but do not measure the stack-frame cost in isolation. All three initial flags stay open. A follow-up batch clock will measure the timestamp array parser and collector inside the projection, with ordinary controls on both products.

[Protocol](../second_round_168/1695-struct-phase-profile.md), [paired events](second-round-1695-struct-phase-profile-events.csv), [compressed raw plans](second-round-1695-struct-phase-profile-samples.jsonl.gz), [host and release receipts](second-round-1695-struct-phase-profile-receipt.json.gz), [plan and result checks](second-round-1695-struct-phase-profile-proof.json.gz), [SF1 called worker](second-round-1695-sf1-worker.json.gz), [original phase results](second-round-1695-statement-phase-breakdown.csv) and [six-release SF1 history](second-round-1695-closing-parsers-history.md).
