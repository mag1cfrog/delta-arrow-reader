# Final Mac inventory under the third November 25 order

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The [first closing report](closing-168-macos.md) preserves the interrupted archive. The [completed sessions](closing-168-macos-recovery-02.md) began again from block 1 on mains.

## Item decisions

"Done" describes the work the order assigned on this Mac. The eleven performance issues and #168 remain open for x86 confirmation. Their recorded differences remain open.

| Part and item | State | Outcome |
| --- | --- | --- |
| A, #1557 | Done | jiter 0.16.0 resolved the locked linked workspace. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7157788221) |
| A, #1558 | Done | The linked graph went from three genawaiter packages to zero. The release notice records the linked dependency inventory. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7163266802) |
| A, #1559 | Done | The 121-name linked native replay returned rows for 113 probes, with eight errors and zero panics. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7171777914) |
| B, #1560 | Done | The baseline accounts for 633 function entries and 1,722 table rows. Its 12 adapter checks and SF1 fixture verification passed. [Baseline](macos-baseline-1560.md) |
| C, #1390 | Done | Scan ordinals improved 400-column physical planning. Integer grammar changes improved CASE and IN planning. Residual planning costs remain in the report. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7228963646) |
| C, #1389 | Done | Five changes merged. Quoted intervals and unpadded dates retain measured gaps. The borrowed-token trial is held. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7237428693) |
| C, #1516 | Done | All 29 restricted cases are accounted for. Both small percentile windows improved, while the percentile aggregate, TRY_AVG and typed DATE_FORMAT observations remain on the issue. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7241812032) |
| C, #1409 | Done | Four timezone changes merged. The calendar-projection trial is held. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7244842681) |
| C, #1410 | Done | Two isolated SLICE trials covered 18 cells. The measured target changes were within the Mac floors. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7245056846) |
| C, #1411 | Done | Generator, NANVL and UTF-8 changes merged. The report records the remaining native gaps and the archived INLINE replay. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7247554106) |
| C, #1412 | Done | Checked scan operands, batch overflow handling and widened division casts merged. Three arithmetic candidates are held. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7249765877) |
| C, #1413 | Done | The LIKE prefix change merged. GROUPING and ILIKE retain measured gaps. Five archived candidates are held. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7251376721) |
| C, #1388 | Done | The isolated CONCAT candidate stayed within its floors. Its two Spark gaps over native remain open. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7251705630) |
| C, #620 | Done | The BIGINT NULLIF change merged. The DOUBLE candidate is held after 13 affected Spark cells slowed. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7253460518) |
| C, #1414 | Done | The report lists all 113 Spark-only functions. Three merged changes cover five functions. Seven trials are held. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7266961157) |
| C, unowned #1560 cells | Done | All 290 above-floor baseline rows have an existing issue owner. There were zero unowned cases. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7266968021) |
| D, #1561 | Done | The final stripped linked build adds 45,183,312 bytes over forks-only. All bytes were attributed. One reduction merged and two are held. [Tracker decision](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7279138209) |
| E, #168 | Partly done | The 1,722-row table and all nine-block sessions are complete. Of the 20 original flags, 8 were build-layout shifts and 12 remain open. The merged timestamp fix reduced two of the 12 beyond their floors. Seven other margins were below the replay floors and the general UNNEST revert for the remaining three failed its generator controls. Native window APPROX_COUNT_DISTINCT reached its process bound. [Final table](closing-168-macos-final-before-after.csv), [all 20 judgments](closing-168-macos-recovery-02-judgments.csv), [x86 confirmation list](closing-168-x86-recovery.md). |

No additional result discrepancy was found during the resumed Part E sessions. The historical DATE_FORMAT exclusion is recorded in the [timestamp report](https://github.com/mag1cfrog/delta-arrow-reader/blob/67936c03c0e8874a0c6da32cb08feb803d35b2fe/crates/delta-arrow-reader-spark-sql/benches/reports/closing-168-macos-timestamp-suffix.md).

## Found during this order

| SQL case | Recorded observation |
| --- | --- |
| Native map with a literal key list | Four one-entry maps were expected. The linked native CLI returned a list-length error. [Statement, inputs and control](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7169373873) |
| FROM_XML with a padded schema | At 262,144 schema bytes staging exited 101 on an Arrow offset overflow. The isolated replay completed. [Statement, inputs and outcomes](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7259834943) |
| JSON_TUPLE with a long literal field | For 8,192 rows of empty objects, Spark 4.2.0 returned each ID and NULL. Staging exited 101 with a 262,144-byte field name. [Statement, inputs and outcomes](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7265578357) |

## Pull requests by item

The first 96 PRs merged before the closing run. #1685 published the first closing archive. #1686 publishes the recovery protocols, raw timings, attribution and final inventory. The [commit inventory](closing-168-macos-merged.csv) records the earlier staging commits and the Linux work for each one.

| Item | PRs |
| --- | --- |
| #1557 | [#1562](https://github.com/mag1cfrog/delta-arrow-reader/pull/1562) |
| #1558 | [#1563](https://github.com/mag1cfrog/delta-arrow-reader/pull/1563), [#1564](https://github.com/mag1cfrog/delta-arrow-reader/pull/1564) |
| #1559 | [#1565](https://github.com/mag1cfrog/delta-arrow-reader/pull/1565), [#1566](https://github.com/mag1cfrog/delta-arrow-reader/pull/1566) |
| #1560 | [#1567](https://github.com/mag1cfrog/delta-arrow-reader/pull/1567) |
| #1390 | [#1568](https://github.com/mag1cfrog/delta-arrow-reader/pull/1568), [#1570](https://github.com/mag1cfrog/delta-arrow-reader/pull/1570), [#1571](https://github.com/mag1cfrog/delta-arrow-reader/pull/1571), [#1573](https://github.com/mag1cfrog/delta-arrow-reader/pull/1573), [#1575](https://github.com/mag1cfrog/delta-arrow-reader/pull/1575), [#1577](https://github.com/mag1cfrog/delta-arrow-reader/pull/1577), [#1578](https://github.com/mag1cfrog/delta-arrow-reader/pull/1578), [#1580](https://github.com/mag1cfrog/delta-arrow-reader/pull/1580) |
| #1389 | [#1582](https://github.com/mag1cfrog/delta-arrow-reader/pull/1582), [#1583](https://github.com/mag1cfrog/delta-arrow-reader/pull/1583), [#1584](https://github.com/mag1cfrog/delta-arrow-reader/pull/1584), [#1585](https://github.com/mag1cfrog/delta-arrow-reader/pull/1585), [#1586](https://github.com/mag1cfrog/delta-arrow-reader/pull/1586), [#1587](https://github.com/mag1cfrog/delta-arrow-reader/pull/1587), [#1588](https://github.com/mag1cfrog/delta-arrow-reader/pull/1588), [#1589](https://github.com/mag1cfrog/delta-arrow-reader/pull/1589), [#1590](https://github.com/mag1cfrog/delta-arrow-reader/pull/1590), [#1591](https://github.com/mag1cfrog/delta-arrow-reader/pull/1591), [#1592](https://github.com/mag1cfrog/delta-arrow-reader/pull/1592) |
| #1516 | [#1593](https://github.com/mag1cfrog/delta-arrow-reader/pull/1593), [#1594](https://github.com/mag1cfrog/delta-arrow-reader/pull/1594), [#1595](https://github.com/mag1cfrog/delta-arrow-reader/pull/1595), [#1596](https://github.com/mag1cfrog/delta-arrow-reader/pull/1596), [#1598](https://github.com/mag1cfrog/delta-arrow-reader/pull/1598), [#1599](https://github.com/mag1cfrog/delta-arrow-reader/pull/1599), [#1600](https://github.com/mag1cfrog/delta-arrow-reader/pull/1600), [#1601](https://github.com/mag1cfrog/delta-arrow-reader/pull/1601), [#1602](https://github.com/mag1cfrog/delta-arrow-reader/pull/1602), [#1603](https://github.com/mag1cfrog/delta-arrow-reader/pull/1603), [#1604](https://github.com/mag1cfrog/delta-arrow-reader/pull/1604), [#1606](https://github.com/mag1cfrog/delta-arrow-reader/pull/1606), [#1607](https://github.com/mag1cfrog/delta-arrow-reader/pull/1607) |
| #1409 | [#1608](https://github.com/mag1cfrog/delta-arrow-reader/pull/1608), [#1609](https://github.com/mag1cfrog/delta-arrow-reader/pull/1609), [#1610](https://github.com/mag1cfrog/delta-arrow-reader/pull/1610), [#1611](https://github.com/mag1cfrog/delta-arrow-reader/pull/1611), [#1613](https://github.com/mag1cfrog/delta-arrow-reader/pull/1613), [#1614](https://github.com/mag1cfrog/delta-arrow-reader/pull/1614), [#1615](https://github.com/mag1cfrog/delta-arrow-reader/pull/1615), [#1616](https://github.com/mag1cfrog/delta-arrow-reader/pull/1616) |
| #1410 | [#1617](https://github.com/mag1cfrog/delta-arrow-reader/pull/1617) |
| #1411 | [#1618](https://github.com/mag1cfrog/delta-arrow-reader/pull/1618), [#1619](https://github.com/mag1cfrog/delta-arrow-reader/pull/1619), [#1620](https://github.com/mag1cfrog/delta-arrow-reader/pull/1620), [#1621](https://github.com/mag1cfrog/delta-arrow-reader/pull/1621), [#1622](https://github.com/mag1cfrog/delta-arrow-reader/pull/1622), [#1623](https://github.com/mag1cfrog/delta-arrow-reader/pull/1623), [#1624](https://github.com/mag1cfrog/delta-arrow-reader/pull/1624), [#1625](https://github.com/mag1cfrog/delta-arrow-reader/pull/1625), [#1626](https://github.com/mag1cfrog/delta-arrow-reader/pull/1626) |
| #1412 | [#1628](https://github.com/mag1cfrog/delta-arrow-reader/pull/1628), [#1630](https://github.com/mag1cfrog/delta-arrow-reader/pull/1630), [#1631](https://github.com/mag1cfrog/delta-arrow-reader/pull/1631), [#1632](https://github.com/mag1cfrog/delta-arrow-reader/pull/1632), [#1633](https://github.com/mag1cfrog/delta-arrow-reader/pull/1633), [#1634](https://github.com/mag1cfrog/delta-arrow-reader/pull/1634), [#1636](https://github.com/mag1cfrog/delta-arrow-reader/pull/1636), [#1637](https://github.com/mag1cfrog/delta-arrow-reader/pull/1637) |
| #1413 | [#1639](https://github.com/mag1cfrog/delta-arrow-reader/pull/1639), [#1641](https://github.com/mag1cfrog/delta-arrow-reader/pull/1641), [#1643](https://github.com/mag1cfrog/delta-arrow-reader/pull/1643), [#1645](https://github.com/mag1cfrog/delta-arrow-reader/pull/1645), [#1647](https://github.com/mag1cfrog/delta-arrow-reader/pull/1647), [#1648](https://github.com/mag1cfrog/delta-arrow-reader/pull/1648), [#1649](https://github.com/mag1cfrog/delta-arrow-reader/pull/1649), [#1650](https://github.com/mag1cfrog/delta-arrow-reader/pull/1650) |
| #1388 | [#1652](https://github.com/mag1cfrog/delta-arrow-reader/pull/1652), [#1653](https://github.com/mag1cfrog/delta-arrow-reader/pull/1653) |
| #620 | [#1654](https://github.com/mag1cfrog/delta-arrow-reader/pull/1654), [#1655](https://github.com/mag1cfrog/delta-arrow-reader/pull/1655), [#1657](https://github.com/mag1cfrog/delta-arrow-reader/pull/1657) |
| #1414 | [#1659](https://github.com/mag1cfrog/delta-arrow-reader/pull/1659), [#1661](https://github.com/mag1cfrog/delta-arrow-reader/pull/1661), [#1663](https://github.com/mag1cfrog/delta-arrow-reader/pull/1663), [#1664](https://github.com/mag1cfrog/delta-arrow-reader/pull/1664), [#1665](https://github.com/mag1cfrog/delta-arrow-reader/pull/1665), [#1667](https://github.com/mag1cfrog/delta-arrow-reader/pull/1667), [#1668](https://github.com/mag1cfrog/delta-arrow-reader/pull/1668), [#1669](https://github.com/mag1cfrog/delta-arrow-reader/pull/1669), [#1671](https://github.com/mag1cfrog/delta-arrow-reader/pull/1671), [#1673](https://github.com/mag1cfrog/delta-arrow-reader/pull/1673), [#1674](https://github.com/mag1cfrog/delta-arrow-reader/pull/1674), [#1675](https://github.com/mag1cfrog/delta-arrow-reader/pull/1675), [#1676](https://github.com/mag1cfrog/delta-arrow-reader/pull/1676) |
| #1561 | [#1677](https://github.com/mag1cfrog/delta-arrow-reader/pull/1677), [#1678](https://github.com/mag1cfrog/delta-arrow-reader/pull/1678), [#1680](https://github.com/mag1cfrog/delta-arrow-reader/pull/1680), [#1682](https://github.com/mag1cfrog/delta-arrow-reader/pull/1682), [#1683](https://github.com/mag1cfrog/delta-arrow-reader/pull/1683), [#1684](https://github.com/mag1cfrog/delta-arrow-reader/pull/1684) |
| #168 closing report | [#1685](https://github.com/mag1cfrog/delta-arrow-reader/pull/1685) |
| #168 closing recovery | [#1686](https://github.com/mag1cfrog/delta-arrow-reader/pull/1686) |
| #168 timestamp fix | [#1690](https://github.com/mag1cfrog/delta-arrow-reader/pull/1690) |

## Held branches

The [branch inventory](closing-168-macos-held.csv) records the exact retained commit of each branch.

| Branch | Trial or prior archive |
| --- | --- |
| `perf/1390-macos-physical-renames` | [#1569](https://github.com/mag1cfrog/delta-arrow-reader/pull/1569) |
| `perf/1390-macos-projection-schema` | [#1572](https://github.com/mag1cfrog/delta-arrow-reader/pull/1572) |
| `perf/1390-macos-projection-properties` | [#1574](https://github.com/mag1cfrog/delta-arrow-reader/pull/1574) |
| `perf/1390-macos-resolver-arguments` | [#1576](https://github.com/mag1cfrog/delta-arrow-reader/pull/1576) |
| `perf/1390-macos-query-factory` | [#1579](https://github.com/mag1cfrog/delta-arrow-reader/pull/1579) |
| `perf/1389-macos-borrowed-tokens` | [#1581](https://github.com/mag1cfrog/delta-arrow-reader/pull/1581) |
| `perf/1516-macos-percentile-rank-capacity` | [#1597](https://github.com/mag1cfrog/delta-arrow-reader/pull/1597) |
| `perf/1516-macos-typed-date-format-utc` | [#1605](https://github.com/mag1cfrog/delta-arrow-reader/pull/1605) |
| `perf/1409-macos-calendar-projection` | [#1612](https://github.com/mag1cfrog/delta-arrow-reader/pull/1612) |
| `perf/1412-macos-bounded-checked-bigint` | [#1627](https://github.com/mag1cfrog/delta-arrow-reader/pull/1627) |
| `perf/1412-macos-direct-zero-divisor` | [#1629](https://github.com/mag1cfrog/delta-arrow-reader/pull/1629) |
| `perf/1412-macos-block-zero-check` | [#1635](https://github.com/mag1cfrog/delta-arrow-reader/pull/1635) |
| `perf/1413-macos-grouping-presence` | [#1638](https://github.com/mag1cfrog/delta-arrow-reader/pull/1638) |
| `perf/1413-macos-min-by-required-key` | [#1640](https://github.com/mag1cfrog/delta-arrow-reader/pull/1640) |
| `perf/1413-macos-result-names` | [#1642](https://github.com/mag1cfrog/delta-arrow-reader/pull/1642) |
| `perf/1413-macos-regr-needed-moments` | [#1644](https://github.com/mag1cfrog/delta-arrow-reader/pull/1644) |
| `perf/1413-macos-rtrim-native-nullability` | [#1646](https://github.com/mag1cfrog/delta-arrow-reader/pull/1646) |
| `perf/1388-macos-summed-concat-view-lengths` | [#1651](https://github.com/mag1cfrog/delta-arrow-reader/pull/1651) |
| `perf/620-macos-float64-nullif-preparation` | [#1656](https://github.com/mag1cfrog/delta-arrow-reader/pull/1656) |
| `perf/1414-macos-from-xml-scalar-settings` | [#1658](https://github.com/mag1cfrog/delta-arrow-reader/pull/1658) |
| `perf/1414-macos-regexp-extract-all-group` | [#1660](https://github.com/mag1cfrog/delta-arrow-reader/pull/1660) |
| `perf/1414-macos-to-char-literal-format` | [#1662](https://github.com/mag1cfrog/delta-arrow-reader/pull/1662) |
| `perf/1414-macos-guarded-csv-schema` | [#1666](https://github.com/mag1cfrog/delta-arrow-reader/pull/1666) |
| `perf/1414-macos-json-tuple-literal-fields` | [#1670](https://github.com/mag1cfrog/delta-arrow-reader/pull/1670) |
| `perf/1414-macos-guarded-json-schema` | [#1672](https://github.com/mag1cfrog/delta-arrow-reader/pull/1672) |
| `perf/1561-macos-parser-finalization` | [#1679](https://github.com/mag1cfrog/delta-arrow-reader/pull/1679) |
| `perf/1561-macos-keyword-table` | [#1681](https://github.com/mag1cfrog/delta-arrow-reader/pull/1681) |
| `perf/1411-reuse-inline-int64-child-buffer` | [Earlier #1411 archive](https://github.com/mag1cfrog/delta-arrow-reader/issues/1411) |
| `perf/168-closing-unnest-general` | Held at `9ff95cf1`. [Report](closing-168-macos-final-unnest-general.md) |
