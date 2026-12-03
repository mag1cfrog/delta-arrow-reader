# Group B costs for TIME and default DATE conversion

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The ordinary and observed releases matched 24 of 24 full references. Each of the four statements read and returned one million rows. [Typed output checks and physical plans](second-round-1409-group-b-proof.json.gz).

## Apple Silicon, native macOS

The ordinary release determines the gap to native. Each time is in ns per input row above projection. The gap is paired within a block.

| Function | ANSI | Spark | Native | Paired gap | Native A/A floor | Decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| TIME | off | 12.148 | 7.827 | 4.330 | 0.101 | slower |
| TIME | on | 12.135 | 7.827 | 4.306 | 0.101 | slower |
| DATE | off | 16.555 | 12.927 | 3.609 | 0.239 | slower |
| DATE | on | 16.528 | 12.927 | 3.587 | 0.239 | slower |
| TO_DATE | off | 16.522 | 12.899 | 3.653 | 0.122 | slower |
| TO_DATE | on | 16.615 | 12.899 | 3.711 | 0.122 | slower |
| TRY_TO_DATE | off | 16.646 | 13.314 | 3.371 | 0.460 | slower |
| TRY_TO_DATE | on | 16.566 | 13.314 | 3.292 | 0.460 | slower |

## Attribution

### TIME

The existing Spark array loop took 12.104 / 12.103 ns per input row (ANSI off / on). The native cast took 7.762. The sampled Spark and Arrow parser replays cost 10.348 / 10.437 and 5.552 / 5.544 after the traversal correction. The separate Spark shape guard cost 0.530 / 0.544 with floors of 0.030 / 0.040. No row called the Chrono fallback. The boxed-minus-typed scan was 0.022 / 0.033, inside its 0.087 / 0.065 floors. That comparison does not support a collection change.

The [earlier whole-second change](time-strings-1409.md) selected Arrow's checked parser for these rows. The current Spark code still inspects the clock shape before calling a parser that extracts and validates its fields again, considers optional components and converts through nanoseconds. Try one checked decode of exactly eight ASCII bytes in HH:MM:SS format with ordinary hours, minutes and seconds. Keep the original parser on every miss, including leap seconds. Include the three default time functions, their separate native SQL and nonmatching formats in the comparison. Replay costs include caller effects and do not predict the saving.

### DATE

The Spark Utf8 row loop took 17.150 / 17.010 ns per input row and the native cast took 12.804. The corrected Spark parser replay was 12.425 / 12.400, compared with 10.900 / 10.885 using Arrow. Extracting the numeric fields cost 3.807 / 3.803 and the checked calendar conversion cost 7.465 / 7.459, with calendar floors of 0.156 / 0.020. No input reached the broader Spark parser. These replays have separate callers and timings.

Every valid input supplies the same year and month to the calendar conversion. Test one shared change across DATE, TO_DATE and TRY_TO_DATE: prepare a checked month anchor once in each unformatted Utf8 batch and reuse it only for an exact matching prefix and a valid day. All other rows keep their existing parser and error order. Earlier work already [parses numeric fields directly](date-cast-1389-macos-direct.md) and [preallocates the Utf8View output](date-cast-1389-macos-collection.md). The current fixture uses ordinary Utf8. The evidence identifies repeated calendar construction; it does not separately isolate a cost for changing the output builder.

### TO_DATE

The Spark Utf8 row loop took 16.988 / 16.971 ns per input row and the native cast took 12.779. The corrected Spark parser replay was 12.405 / 12.404, compared with 10.880 / 10.891 using Arrow. Extracting the numeric fields cost 3.808 / 3.800 and the checked calendar conversion cost 7.461 / 7.456, with calendar floors of 0.038 / 0.149. No input reached the broader Spark parser. These replays have separate callers and timings.

Every valid input supplies the same year and month to the calendar conversion. Test one shared change across DATE, TO_DATE and TRY_TO_DATE: prepare a checked month anchor once in each unformatted Utf8 batch and reuse it only for an exact matching prefix and a valid day. All other rows keep their existing parser and error order. Earlier work already [parses numeric fields directly](date-cast-1389-macos-direct.md) and [preallocates the Utf8View output](date-cast-1389-macos-collection.md). The current fixture uses ordinary Utf8. The evidence identifies repeated calendar construction; it does not separately isolate a cost for changing the output builder.

### TRY_TO_DATE

The Spark Utf8 row loop took 16.902 / 17.081 ns per input row and the native cast took 13.336. The corrected Spark parser replay was 12.395 / 12.407, compared with 10.886 / 10.888 using Arrow. Extracting the numeric fields cost 3.797 / 3.800 and the checked calendar conversion cost 7.457 / 7.466, with calendar floors of 0.044 / 0.037. No input reached the broader Spark parser. These replays have separate callers and timings.

Every valid input supplies the same year and month to the calendar conversion. Test one shared change across DATE, TO_DATE and TRY_TO_DATE: prepare a checked month anchor once in each unformatted Utf8 batch and reuse it only for an exact matching prefix and a valid day. All other rows keep their existing parser and error order. Earlier work already [parses numeric fields directly](date-cast-1389-macos-direct.md) and [preallocates the Utf8View output](date-cast-1389-macos-collection.md). The current fixture uses ordinary Utf8. The evidence identifies repeated calendar construction; it does not separately isolate a cost for changing the output builder.

## Session

Nine blocks completed from 2026-12-03T13:24:40.344551+00:00 to 2026-12-03T13:33:55.217176+00:00. The Mac stayed on mains power with its lid open. The session retained 3,888 samples from 432 processes.

The [protocol](../second_round_168/1409-group-b.md) preceded the first block. [Observed phase costs, floors and counts](second-round-1409-group-b-phases.csv), [Paired gaps](second-round-1409-group-b-gaps.csv), [Elapsed costs](second-round-1409-group-b-elapsed.csv), [Power record and binary receipts](second-round-1409-group-b-session.json.gz), [Raw samples](second-round-1409-group-b-samples.jsonl.gz).
