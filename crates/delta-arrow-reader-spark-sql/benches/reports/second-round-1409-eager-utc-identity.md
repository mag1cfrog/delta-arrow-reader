# Eager UTC identity comparison

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Both builds passed all 90 full-input value and executed-type checks. The nine-block session ran 45 cells and retained 14,580 observations. The Mac stayed on mains in High Power mode with its lid open.

## Apple Silicon, native macOS

| TO_UTC_TIMESTAMP | Before ns/row | After ns/row | Paired change ns/row | Floor ns/row |
| --- | ---: | ---: | ---: | ---: |
| ANSI off | 0.60533 | 0.58050 | -0.00446 | 0.04167 |
| ANSI on | 0.58258 | 0.58688 | +0.00129 | 0.05731 |

Both target changes were within their floors. The candidate fails the target rule and stays on its branch. The FROM_UNIXTIME ANSI-off control was +2.490 ns/input row against a floor of 2.250; its executable comparison is in progress. The [full table](second-round-1409-eager-utc-identity-cells.csv), [raw samples](second-round-1409-eager-utc-identity-samples.jsonl.gz), [proof](second-round-1409-eager-utc-identity-proof.json.gz) and [session receipt](second-round-1409-eager-utc-identity-session.json.gz) preserve the complete run.
