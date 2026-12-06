# Closing function source history

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The [protocol](../second_round_168/1695-closing-function-history.md) registered 17 release builds. The Mac stayed on mains with the lid open throughout nine blocks. The schedule produced 5,292 processes and 39,690 retained observations. The [complete comparisons](second-round-1695-closing-function-history-pairs.csv) give all measured source pairs. The [proof](second-round-1695-closing-function-history-proof.json.gz), [power and release receipt](second-round-1695-closing-function-history-receipt.json.gz) and [raw samples](second-round-1695-closing-function-history-samples.jsonl.gz) accompany this report.

## Apple Silicon, native macOS

| Cell | Original | Final | Paired change | Floor | Decision | Adjacent slower boundaries retained at the final product |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| functions/scalar.datetime.to_utc_timestamp/spark-on/primary | 0.564 | 0.577 | 0.014 | 0.007 | slower | None |
| functions/scalar.math.log2/native/primary | 3.420 | 3.407 | -0.018 | 0.048 | within floor | None |
| functions/scalar.math.log2/spark-off/primary | 3.674 | 3.673 | -0.001 | 0.128 | within floor | None |
| functions/scalar.math.log2/spark-on/primary | 3.673 | 3.677 | -0.001 | 0.051 | within floor | None |
| functions/scalar.string.find_in_set/native/primary | 30.890 | 31.010 | -0.033 | 2.299 | within floor | pr1726 to pr1728 |
| functions/scalar.string.split_part/native/primary | 14.243 | 14.471 | 0.212 | 0.113 | slower | pr1783 to pr1788 |
| functions/scalar.string.split_part/spark-on/primary | 14.589 | 14.420 | -0.169 | 0.091 | faster | pr1783 to pr1788 |
| functions/scalar.string.to_varchar/spark-off/primary | 182.679 | 185.728 | 3.061 | 2.015 | slower | original to start |
| functions/scalar.string.to_varchar/spark-on/primary | 182.808 | 184.705 | 1.684 | 5.236 | within floor | None |
| functions/scalar.variant.try_parse_json/spark-off/primary | 611.826 | 620.348 | 7.176 | 8.312 | within floor | None |
| functions/scalar.variant.variant_get/spark-on/primary | 695.599 | 702.877 | 7.171 | 17.471 | within floor | None |
| functions/scalar.variant.variant_to_json/spark-off/primary | 936.162 | 940.599 | 3.820 | 7.383 | within floor | None |

Function costs are ns/input row after projection subtraction.
