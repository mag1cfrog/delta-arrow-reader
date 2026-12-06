# Closing ordinary source history

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The [protocol](../second_round_168/1695-closing-ordinary-history.md) registered 7 release builds. The Mac stayed on mains with the lid open throughout nine blocks. The schedule produced 855 processes and 7,695 retained observations. The [complete comparisons](second-round-1695-closing-ordinary-history-pairs.csv) give all measured source pairs. The [proof](second-round-1695-closing-ordinary-history-proof.json.gz), [power and release receipt](second-round-1695-closing-ordinary-history-receipt.json.gz) and [raw samples](second-round-1695-closing-ordinary-history-samples.jsonl.gz) accompany this report.

## Apple Silicon, native macOS

| Cell | Original | Final | Paired change | Floor | Decision | Adjacent slower boundaries retained at the final product |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| functions/scalar.string.to_varchar/spark-off/primary | 183.364 | 185.381 | 2.165 | 1.446 | slower | pr1711 to pr1752 |
| functions/scalar.string.to_varchar/spark-on/primary | 183.937 | 185.964 | 2.420 | 5.247 | within floor | None |
| functions/scalar.variant.try_parse_json/spark-off/primary | 612.014 | 620.758 | 10.167 | 10.002 | slower | None |
| functions/scalar.variant.variant_get/spark-on/primary | 693.428 | 703.594 | 8.117 | 6.208 | slower | None |
| functions/scalar.variant.variant_to_json/spark-off/primary | 933.269 | 940.870 | 5.555 | 33.004 | within floor | None |

Function costs are ns/input row after projection subtraction.

The table above shows original-to-final endpoint comparisons. For the registered first test, from the start of #1695 to the final product, none of the five cells was slower. Decimal ANSI off improved by 1.53 ns/input row (floor 1.45), and ANSI on changed by +0.23 (floor 5.25). TRY_PARSE_JSON, VARIANT_GET and VARIANT_TO_JSON changed by +4.13, +4.00 and +2.83 ns/input row, with floors of 10.00, 6.21 and 33.00 respectively.

Across the full original-to-final comparison, decimal ANSI off, TRY_PARSE_JSON and VARIANT_GET remained slower. The decimal increase after #1711 reverses part of that release's improvement. No slower #1695 source interval passed both parts of the rule. The [seventeen-release comparison](second-round-1695-closing-function-history.md) includes every intermediate integration. Together the two histories leave the pre-existing differences open. They supply no attribution for a change to the decimal or VARIANT code under #1695.
