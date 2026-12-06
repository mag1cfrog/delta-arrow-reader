# Second-round x86 confirmation list

Apple M2 Max, Mac14,6, native macOS 26.7.3 (25G342). The links below point to Apple Silicon measurements. The x86 cells are pending confirmation on their own machine.

## Product changes under #1695

Use the [per-configuration list](second-round-168-x86-cells.csv) for each comparison. It gives both tested commits, the staging merge, the exact case and mode, its role, the protocol and the corresponding original results. There are 15 product changes and 237 change/cell combinations, including 54 targets. Run the controls alongside the targets according to each protocol. A control can execute shared changed code. The scalar CONCAT variant excluded by #1709 has no timing entry.

| Product change | Staging merge | Target statements | Mac comparisons |
|---|---|---|---|
| [#1709](https://github.com/mag1cfrog/delta-arrow-reader/pull/1709) CONCAT output capacity | `3d2668857942f83de9fc306b94de9eefcb1064a6` | `concat_only` (both ANSI modes) | [All 9 cells](second-round-1388-capacity-comparisons.csv) |
| [#1711](https://github.com/mag1cfrog/delta-arrow-reader/pull/1711) Positive SUBSTR and SUBSTRING offsets | `9d101a55b1ba757b60ac6e34fc378d626412536e` | `scalar.string.substr` (both ANSI modes), `scalar.string.substring` (both ANSI modes) | [All 12 cells](second-round-1388-positive-comparisons.csv) |
| [#1722](https://github.com/mag1cfrog/delta-arrow-reader/pull/1722) Trailing MIN_BY and MAX_BY windows | `2e216bb5eebbf9bee138974ece64830978a05790` | `window.window.max_by` (both ANSI modes), `window.window.min_by` (both ANSI modes) | [All 18 cells](second-round-1414-trailing-cells.csv) |
| [#1726](https://github.com/mag1cfrog/delta-arrow-reader/pull/1726) SEQUENCE with valid endpoints | `7d81c5d138b900dff44cc5223b76a00074fd4b24` | `scalar.array.sequence.descending` (both ANSI modes), `scalar.array.sequence` (both ANSI modes) | [All 15 cells](second-round-1410-valid-endpoint-cells.csv) |
| [#1728](https://github.com/mag1cfrog/delta-arrow-reader/pull/1728) FLATTEN inner validity checks | `313c7b36eb1e4bd56aff56b22af459c5b1a19e09` | `scalar.array.flatten` (both ANSI modes) | [All 15 cells](second-round-1410-flatten-validity-cells.csv) |
| [#1731](https://github.com/mag1cfrog/delta-arrow-reader/pull/1731) Direct base64 conversion | `209cf653faa6b859407bfd420f76c9dce7d7a2ff` | `scalar.string.to_binary.base64_valid` (both ANSI modes), `scalar.string.try_to_binary.base64_valid` (both ANSI modes), `scalar.string.unbase64` (both ANSI modes) | [All 12 cells](second-round-1413-direct-base64-cells.csv) |
| [#1733](https://github.com/mag1cfrog/delta-arrow-reader/pull/1733) Grouping-function presence check | `f1de5f8df8cf8fee1c9e13740cfaab4bf45dede4` | `aggregate.aggregate.grouping` (both ANSI modes), `aggregate.aggregate.grouping_id` (both ANSI modes) | [All 12 cells](second-round-1413-grouping-presence-cells.csv) |
| [#1739](https://github.com/mag1cfrog/delta-arrow-reader/pull/1739) TIME clock fields | `1fe3c39dd7072a17e1eb6d5028cf981a61705a4f` | `scalar.conversion.time` (both ANSI modes), `scalar.datetime.to_time` (both ANSI modes), `scalar.datetime.try_to_time` (both ANSI modes) | [All 18 cells](second-round-1409-clock-fields-cells.csv) |
| [#1743](https://github.com/mag1cfrog/delta-arrow-reader/pull/1743) Decimal rounding factor | `e54afad52e7153e97839687c97859fb65d52c4e9` | `shape.decimal_division_round` (both ANSI modes) | [All 18 cells](second-round-1412-decimal-round-factor-cells.csv) |
| [#1749](https://github.com/mag1cfrog/delta-arrow-reader/pull/1749) BIGINT bitwise complement | `398064b3fa00bf26c0c78a79df8e3ed39d63c4a6` | `scalar.bitwise.op_7e` (both ANSI modes) | [All 9 cells](second-round-1412-bigint-complement-cells.csv) |
| [#1752](https://github.com/mag1cfrog/delta-arrow-reader/pull/1752) Sparse NULL offsets in UTF8 conversion | `3b871a14012f7ad01e9356191f86806f1e0190ff` | `scalar.string.decode` (both ANSI modes) | [All 12 cells](second-round-1411-sparse-null-offsets-cells.csv) |
| [#1769](https://github.com/mag1cfrog/delta-arrow-reader/pull/1769) Literal CONVERT_TIMEZONE rows | `87b88f6a3a0078a1ad343dff0333bccc365c7d9e` | `scalar.datetime.convert_timezone.los_angeles` (both ANSI modes), `scalar.datetime.convert_timezone.offset` (both ANSI modes) | [All 24 cells](second-round-1409-literal-timestamp-rows-cells.csv) |
| [#1771](https://github.com/mag1cfrog/delta-arrow-reader/pull/1771) Certified UTC timestamp output range | `b5e8f22b916467eddd546f49a39e331e96a5fd76` | `scalar.datetime.from_utc_timestamp.los_angeles` (both ANSI modes), `scalar.datetime.from_utc_timestamp.offset` (both ANSI modes), `scalar.datetime.to_utc_timestamp.los_angeles` (both ANSI modes), `scalar.datetime.to_utc_timestamp.offset` (both ANSI modes) | [All 45 cells](second-round-1409-certified-output-range-cells.csv) |
| [#1783](https://github.com/mag1cfrog/delta-arrow-reader/pull/1783) INLINE_OUTER empty offsets | `88908c675d4acc8c0322e5abd0156b1284807427` | `generator.generator.inline_outer` (both ANSI modes) | [All 9 cells](second-round-1411-outer-empty-offset-blocks-cells.csv) |
| [#1788](https://github.com/mag1cfrog/delta-arrow-reader/pull/1788) Repeated DATE strings within a batch | `5edfc7e18842de9b25f8f5fd9fdadf769d91b2af` | `date_fallback` (both ANSI modes) | [All 9 cells](second-round-1389-repeated-date-cells.csv) |

## Held candidates

Fourteen held branches came from group B and seventeen from groups A and C. Each link gives the admission decision, measured cells and samples for its exact branch tip. The branches remain available for review.

| Branch | Commit | Mac report |
|---|---|---|
| `perf/1390-subquery-presence` | `8940412f0d7cf7a078d5f4f18c5a0e9fcd4c56b2` | [#1714 measurements and disposition](second-round-1390-presence.md) |
| `perf/1390-literal-list-metadata` | `8c7a21a47105fc186e82498d861b3c91f0d32bec` | [#1715 measurements and disposition](second-round-1390-list-metadata.md) |
| `perf/1390-identifier-projection` | `c3e83a8933db4ccc010bb5d01f537b2c7121f979` | [#1716 measurements and disposition](second-round-1390-identifier-projection.md) |
| `perf/620-owned-double-normalization` | `be48a12cf7627bdbc2856c086eda528c62635962` | [#1718 measurements and disposition](second-round-620-owned-double-normalization.md) |
| `perf/620-literal-column-nullif` | `fb7416b7f8187ed21757b97ef16b8640c6c3357e` | [#1719 measurements and disposition](second-round-620-literal-column-nullif.md) |
| `perf/1410-int-list-scatter` | `bf8c8e76f7cee6b82a9ca80c779b8bdffe40384d` | [#1724 measurements and disposition](second-round-1410-int-scatter.md) |
| `perf/1413-split-child-capacity` | `8769fb0b29e31ef5ccf546d9fde40e8882a45a13` | [#1734 measurements and disposition](second-round-1413-split-capacity.md) |
| `perf/1413-ilike-visible-prefix` | `c9db0d073933bcce4afa239ecc4e1138861ec1db` | [#1735 measurements and disposition](second-round-1413-ilike-visible-prefix.md) |
| `perf/1413-log-batch-domain` | `6e7f40b2e9594dafdfb9d6a51ab24af9520615d8` | [#1736 measurements and disposition](second-round-1413-log-batch-domain.md) |
| `perf/1409-utf8-date-month` | `a0904f767b493d9931500e0ab6e95929315e544e` | [#1740 measurements and disposition](second-round-1409-date-month.md) |
| `perf/1412-hex-sign-prefix` | `3df07d05decca9980cc3d9790f99d4f96ca51f4c` | [#1744 measurements and disposition](second-round-1412-hex-sign-prefix.md) |
| `perf/1412-try-sum-subtotal` | `c5bdff1e3960a440c242cc8f55c1c4e08d117011` | [#1745 measurements and disposition](second-round-1412-try-sum-subtotal.md) |
| `perf/1412-integer-divisor-mask` | `a7dcbb8fd8f9125d14faa71b785c11c1ab85d026` | [#1746 measurements and disposition](second-round-1412-integer-divisor-mask.md) |
| `perf/1412-try-divide-int-mask` | `6fd2b76a9284ed31264474a7eb505ba996f6d1f3` | [#1747 measurements and disposition](second-round-1412-try-divide-int-mask.md) |
| `perf/1390-lazy-visible-columns` | `76abf812b1385009233310f1dc82adec5d7a4e9f` | [#1759 measurements and disposition](second-round-1390-lazy-visible-columns.md) |
| `perf/1390-owned-projection-expressions` | `c2fb4699fb1162df36a8d2104875bc6dc63ed9df` | [#1755 measurements and disposition](second-round-1390-owned-projection-expressions.md) |
| `perf/1390-bare-column-rewriters` | `8842229707b714bce27cead6d9803a8b7a242742` | [#1758 measurements and disposition](second-round-1390-bare-column-rewriters.md) |
| `perf/1390-case-display-name` | `92ee8fb8ec58aca1ad18e1676f55429d8eef98bf` | [#1757 measurements and disposition](second-round-1390-case-display-name.md) |
| `perf/1390-empty-projection-requirements` | `6cd2894da608e65a6fa1f8719c4efef7221d770d` | [#1760 measurements and disposition](second-round-1390-empty-projection-requirements.md) |
| `perf/1390-borrow-rename-fields` | `14185d73f66745b2d5b9577716a216174e98ffbb` | [#1754 measurements and disposition](second-round-1390-borrow-rename-fields.md) |
| `perf/1390-borrow-case-consumers` | `b03541d1aa149f3804940c754109832f9f09570c` | [#1756 measurements and disposition](second-round-1390-borrow-case-consumers.md) |
| `perf/620-zero-literal-validity` | `7d11166c34d89a620796f46d38fea6d67d458b69` | [#1763 measurements and disposition](second-round-620-zero-literal-validity.md) |
| `perf/620-owned-output-alias` | `130622ec39b36c9e2afdab942712aa92a66fc6e4` | [#1764 measurements and disposition](second-round-620-owned-output-alias.md) |
| `perf/620-double-array-temporal-checks` | `efb399671357b9a85c43a63982d11f62239f754d` | [#1765 measurements and disposition](second-round-620-double-array-temporal-checks.md) |
| `perf/1409-microsecond-input-buffer` | `9cb6623b4e85f26783882c95f49fb535e39e904c` | [#1772 measurements and disposition](second-round-1409-microsecond-input-buffer.md) |
| `perf/1409-utc-array-session-parse` | `011b49e13bff890690a54849572c9b8fa8e6eb68` | [#1773 measurements and disposition](second-round-1409-utc-array-session-parse.md) |
| `perf/1412-sparse-null-slots` | `02a135764692e634a73969cdc27c72f9f88413af` | [#1776 measurements and disposition](second-round-1412-sparse-null-slots.md) |
| `perf/1412-equal-input-validity` | `68122620947eb383f75b3deb088a1d312548418a` | [#1777 measurements and disposition](second-round-1412-equal-input-validity.md) |
| `perf/1412-checked-widening-annotation` | `6addb5271e79f3ac0380601799c9088825d9d561` | [#1778 measurements and disposition](second-round-1412-checked-widening-annotation.md) |
| `perf/1411-aligned-offset-blocks` | `9f081631003dec366f2ade4fdb34158a8cc28ef7` | [#1781 measurements and disposition](second-round-1411-aligned-offset-blocks.md) |
| `perf/1411-encode-literal-charset` | `d556edf19d7bd206b7bc89bbbcebe68601c0af1f` | [#1784 measurements and disposition](second-round-1411-encode-literal-charset.md) |
| `perf/1409-eager-utc-identity` | `1409de40091affac70f13078fe193f6ba046ad2c` | [#1795 measurements and disposition](second-round-1409-eager-utc-identity.md) |
| `perf/1409-revert-eager-output-proof` | `96d15c581d3e1abfb649ed5c6eb82c629038da0f` | [#1796 measurements and disposition](second-round-1409-revert-eager-output-proof.md) |

Two additional branches from the closing comparison bring the total held to 33. All 15 product changes and the 237 comparisons above still apply. The [closing report](second-round-1695-final.md) records the UTC trial decisions.
