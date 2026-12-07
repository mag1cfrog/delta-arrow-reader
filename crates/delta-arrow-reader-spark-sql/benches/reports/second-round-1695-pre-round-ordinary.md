# Pre-round decimal and VARIANT attribution

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Seven native release builds matched the frozen full outputs and executed types. We timed the ordinary driver on the five configurations left open by the function histories. All nine blocks completed with mains power and the lid open. We independently recomputed 105 pair decisions from 855 processes and 7,695 observations.

## Apple Silicon, native macOS

These are ns/input row above projection. The first pair compares the original release with the start of #1695. The second pair compares the same original release with the final closing product. Each floor belongs to the later build in its own pair.

| Function and configuration | Original | Start | Paired change | Floor | Original | Final | Paired change | Floor | Persistent early boundaries |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| string.to_varchar/spark-off | 186.1409 | 188.5046 | 2.9108 | 4.1773 | 186.1409 | 187.4384 | 1.9133 | 4.5975 | None |
| string.to_varchar/spark-on | 185.6943 | 189.9080 | 3.6885 | 4.3577 | 185.6943 | 187.4075 | 1.7133 | 5.1430 | None |
| variant.try_parse_json/spark-off | 624.2172 | 625.1254 | 0.7850 | 11.0127 | 624.2172 | 625.9940 | 3.6608 | 9.8124 | None |
| variant.variant_get/spark-on | 699.6001 | 706.8410 | 7.0906 | 11.0877 | 699.6001 | 708.4266 | 8.8265 | 31.1193 | None |
| variant.variant_to_json/spark-off | 944.3440 | 944.9190 | 10.1035 | 29.0216 | 944.3440 | 947.9182 | 8.1573 | 19.2161 | None |

The five pre-round product integrations were FROM_XML (#1696), JSON_TUPLE (#1697), the map generator (#1700), MAP_ENTRIES (#1701) and native MAP (#1703). The subsequent CLI revert left the Spark product identical. None of these five query configurations calls the changed function during execution. Timing can narrow a release boundary. A source edit on the measured route is a separate requirement for a product change.

## Decimal TO_VARCHAR

The frozen expression formats a Decimal128 column with scale 2 and the constant pattern `9999.99`. The literal expansion, Decimal128 loop, integer formatting, conversion of scale and UTF8 output construction follow the same path on both measured endpoints. The parser's 48-byte dispatch table matches. Its two indexes for this pattern select the same branches. The other varying constants used by that path also match byte for byte. The error-message builders and panic cleanup paths are not taken by these inputs. The 80-byte SparkToChar receiver has identical field accesses and invoke slot. Its drop function has different linker names but identical normalized instructions. Together with the previously matched projection and input stream routines, these checks resolve both original decimal flags as build-layout shifts. The original measured costs remain in the closing table. The binary dump includes consecutive aliases of some methods. Taking only their first entries gives 72 instructions for the NULL appender, 127 for the value appender and 41 for the receiver destructor.

## TRY_PARSE_JSON, VARIANT_GET and VARIANT_TO_JSON

Every non-NULL input enters the Utf8View JSON parser. Its entry grew from 451 to 475 instructions on the final product, with a different stack allocation before the parse. The original parser calls the selected append routine at instruction positions 169 and 240, and the final parser calls it at 180 and 262. The append routine itself grew from 766 to 777 instructions. The first observed size increase between the pre-round ordinary releases is at MAP_ENTRIES. Its source is outside the path for these projections. The parser and append code really differ, so an instruction-identical layout decision would be incorrect. A source cause for a product fix is still required.

The four signed comparisons specified for a persistent pre-round increase gave these results.

- `variant.try_parse_json/spark-off` gave no persistent early boundary.
- `variant.variant_get/spark-on` gave no persistent early boundary.
- `variant.variant_to_json/spark-off` gave no persistent early boundary.

The archive covers all 21 release pairs, including pairs that reversed. No pre-round integration edited the VARIANT routines that these inputs execute. The three endpoint flags remain open.

[Preregistered protocol](../second_round_168/1695-pre-round-ordinary.md), [all pairs](second-round-1695-pre-round-ordinary-pairs.csv), [compressed raw observations](second-round-1695-pre-round-ordinary-samples.jsonl.gz), [power and release receipt](second-round-1695-pre-round-ordinary-receipt.json.gz), [ordinary proof](second-round-1695-pre-round-ordinary-ordinary-proof.json.gz), [full typed checks](1695-pre-round-row-proof.json.gz) and [endpoint instruction and data comparison](second-round-1695-pre-round-ordinary-layout.json.gz).
