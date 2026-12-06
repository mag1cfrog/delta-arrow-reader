# Second-round closing results for #1695

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The last product merge was [#1788](https://github.com/mag1cfrog/delta-arrow-reader/pull/1788), `5edfc7e18842de9b25f8f5fd9fdadf769d91b2af`. Three closing sessions compared `67936c03c0e8874a0c6da32cb08feb803d35b2fe` with `8c9e33f1284aa73d72323f85c55f764e83d31c29` on mains with the lid open. The subsequent attribution and UTC comparisons added evidence. Both UTC product branches remain held. The [1,722-row table](second-round-1695-closing-all-1722.csv) includes the historical exclusions. The [342-row table](second-round-1695-closing-342.csv) gives both costs, the paired change, floor, decision and reference for every row of this round.

## Costs against the reference

Apple Silicon, native macOS

| Reference | Rows | No longer slower | Still slower with a merged change on the path | Still slower without a merged change on the path |
| --- | ---: | ---: | ---: | ---: |
| Equivalent native statement | 326 | 20 | 12 | 294 |
| Own projection | 16 | 0 | 16 | 0 |
| Total | 342 | 20 | 28 | 294 |

Of the 20 rows that cleared their previous gap to native, six ran faster than native and fourteen fell within the floor. Among the twelve native-reference rows still slower with a change, ten were direct targets and two exercised the shared ENCODE change in #1752. Twelve timezone configurations and four trailing MIN_BY or MAX_BY window configurations used a projection because their native statements have different semantics or are unavailable.

## Closing differences against the original product

Twenty cells were slower beyond their paired floors. The [twenty decisions](second-round-1695-closing-dispositions.csv) retain the original before and after values, change, floor, units and evidence for each. Nine were build-layout shifts. The function sweep contributed native FIND_IN_SET and both flagged SPLIT_PART configurations. The repeat contributed all three LOG2 configurations. Statements contributed native array projection during logical planning and both native timestamp parsers. Comparisons of the measured binaries cover the relevant executed paths and state layouts.

Ten differences remain open without a persistent source change isolated in this round. They comprise decimal TO_VARCHAR in both ANSI modes, three VARIANT cells, two struct-access planning phases and three Spark timestamp-parser configurations. The [17-release function series](second-round-1695-closing-function-history.md) retained 39,690 observations. The [ordinary-driver comparison](second-round-1695-closing-ordinary-history.md) retained 7,695 and used the exact endpoint binaries from the sweep. None of the five decimal or VARIANT cells became slower beyond its floor between the start and end of this round. The [planning series](second-round-1695-closing-planning-history.md) retained 1,620 observations and the [SF1 series](second-round-1695-closing-parsers-history.md) retained 7,776. No slower Spark planning phase or SF1 parser could be attributed to a change in this round.

The remaining cell is TO_UTC_TIMESTAMP with a literal UTC zone and ANSI on. The closing repeat showed +0.01396 ns/input row against a floor of 0.00965. The function history reproduced +0.01437 against 0.00667. The singleton path changed in #1771. The individual #1769 to #1771 interval did not clear its own floor. Restoring that code on the closing product sped up the UTC identity in both ANSI modes, directly confirming a cost for the #1771 eager range proof on this path.

### Apple Silicon, native macOS

Times are ns/input row above projection. Each trial had its own staging A/A floor, 90 full result and type checks, and 14,580 retained samples over 45 cells.

| Trial PR | Configuration | Before | After | Paired change | Floor | Target decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| 1795 | spark-off | 0.60533 | 0.58050 | -0.00446 | 0.04167 | within floor |
| 1795 | spark-on | 0.58258 | 0.58688 | 0.00129 | 0.05731 | within floor |
| 1796 | spark-off | 0.57825 | 0.57096 | -0.00912 | 0.00523 | faster |
| 1796 | spark-on | 0.57788 | 0.56971 | -0.00875 | 0.00623 | faster |

The [narrow UTC identity candidate](second-round-1409-eager-utc-identity.md) and the [restoration of the full pre-1771 eager path](second-round-1409-revert-eager-output-proof.md) both missed the registered merge rule. The narrow candidate stayed within the floor in both modes. Restoring the full function improved the UTC target in both modes, but it removed the output range proof for nonzero offsets. The eight fixed-offset and Los Angeles controls regressed by 0.311 to 0.396 ns/input row. Their measured eager conversion differs between the releases. The trial reports give all controls, their decisions and the compressed samples. The closing UTC difference remains open.

## Remaining work

The [FROM_UNIXTIME histories](second-round-1695-unixtime-rest.md) did not isolate a source edit for the residual default-format difference. The [sliding window report](second-round-1695-window-approx.md) includes both million-row Spark results, the cause of the native process timeout, and all three configurations at 32,768 rows. Every one of the 75 group B rows and 267 group A/C rows has a disposition. #1695 stays open for the remaining differences.

The [x86 handoff](second-round-168-x86.md) lists the 15 staging product commits, 237 product/cell pairs and all 33 held branches with exact commits. The [initial closing report](second-round-1695-closing-initial.md) links the function sweep, repeat and statement sessions with their original raw observations and power records.

## Fourth-order register

| Item | State | Result |
| --- | --- | --- |
| [#1691](https://github.com/mag1cfrog/delta-arrow-reader/issues/1691) | Partly done | FROM_XML and JSON_TUPLE are corrected. Two pre-fix ANSI-on cells and the complete registry inventory are missing. JSON_TUPLE still has an ANSI-on ordinary-path cost. |
| [#1692](https://github.com/mag1cfrog/delta-arrow-reader/issues/1692) | Done | Corrected MAP_ENTRIES field names and verified both Arrow layouts with 52 checks. |
| [#1693](https://github.com/mag1cfrog/delta-arrow-reader/issues/1693) | Done | Corrected the literal-key native MAP in a linked build. |
| [#1694](https://github.com/mag1cfrog/delta-arrow-reader/issues/1694) | Done | Restored and verified all four files named in the revert. |
| [#1695](https://github.com/mag1cfrog/delta-arrow-reader/issues/1695) | Partly done | All 342 rows have dispositions. Eleven closing differences remain open. |

The following pull requests merged under this order before the present report. The [x86 handoff](second-round-168-x86.md) lists every held branch and exact commit.

[#1696](https://github.com/mag1cfrog/delta-arrow-reader/pull/1696), [#1697](https://github.com/mag1cfrog/delta-arrow-reader/pull/1697), [#1698](https://github.com/mag1cfrog/delta-arrow-reader/pull/1698), [#1700](https://github.com/mag1cfrog/delta-arrow-reader/pull/1700), [#1701](https://github.com/mag1cfrog/delta-arrow-reader/pull/1701), [#1702](https://github.com/mag1cfrog/delta-arrow-reader/pull/1702), [#1703](https://github.com/mag1cfrog/delta-arrow-reader/pull/1703), [#1704](https://github.com/mag1cfrog/delta-arrow-reader/pull/1704), [#1705](https://github.com/mag1cfrog/delta-arrow-reader/pull/1705), [#1706](https://github.com/mag1cfrog/delta-arrow-reader/pull/1706), [#1707](https://github.com/mag1cfrog/delta-arrow-reader/pull/1707), [#1708](https://github.com/mag1cfrog/delta-arrow-reader/pull/1708).

[#1709](https://github.com/mag1cfrog/delta-arrow-reader/pull/1709), [#1710](https://github.com/mag1cfrog/delta-arrow-reader/pull/1710), [#1711](https://github.com/mag1cfrog/delta-arrow-reader/pull/1711), [#1712](https://github.com/mag1cfrog/delta-arrow-reader/pull/1712), [#1713](https://github.com/mag1cfrog/delta-arrow-reader/pull/1713), [#1714](https://github.com/mag1cfrog/delta-arrow-reader/pull/1714), [#1715](https://github.com/mag1cfrog/delta-arrow-reader/pull/1715), [#1716](https://github.com/mag1cfrog/delta-arrow-reader/pull/1716), [#1717](https://github.com/mag1cfrog/delta-arrow-reader/pull/1717), [#1718](https://github.com/mag1cfrog/delta-arrow-reader/pull/1718), [#1719](https://github.com/mag1cfrog/delta-arrow-reader/pull/1719), [#1720](https://github.com/mag1cfrog/delta-arrow-reader/pull/1720).

[#1721](https://github.com/mag1cfrog/delta-arrow-reader/pull/1721), [#1722](https://github.com/mag1cfrog/delta-arrow-reader/pull/1722), [#1723](https://github.com/mag1cfrog/delta-arrow-reader/pull/1723), [#1724](https://github.com/mag1cfrog/delta-arrow-reader/pull/1724), [#1725](https://github.com/mag1cfrog/delta-arrow-reader/pull/1725), [#1726](https://github.com/mag1cfrog/delta-arrow-reader/pull/1726), [#1727](https://github.com/mag1cfrog/delta-arrow-reader/pull/1727), [#1728](https://github.com/mag1cfrog/delta-arrow-reader/pull/1728), [#1729](https://github.com/mag1cfrog/delta-arrow-reader/pull/1729), [#1730](https://github.com/mag1cfrog/delta-arrow-reader/pull/1730), [#1731](https://github.com/mag1cfrog/delta-arrow-reader/pull/1731), [#1732](https://github.com/mag1cfrog/delta-arrow-reader/pull/1732).

[#1733](https://github.com/mag1cfrog/delta-arrow-reader/pull/1733), [#1734](https://github.com/mag1cfrog/delta-arrow-reader/pull/1734), [#1735](https://github.com/mag1cfrog/delta-arrow-reader/pull/1735), [#1736](https://github.com/mag1cfrog/delta-arrow-reader/pull/1736), [#1737](https://github.com/mag1cfrog/delta-arrow-reader/pull/1737), [#1738](https://github.com/mag1cfrog/delta-arrow-reader/pull/1738), [#1739](https://github.com/mag1cfrog/delta-arrow-reader/pull/1739), [#1740](https://github.com/mag1cfrog/delta-arrow-reader/pull/1740), [#1741](https://github.com/mag1cfrog/delta-arrow-reader/pull/1741), [#1742](https://github.com/mag1cfrog/delta-arrow-reader/pull/1742), [#1743](https://github.com/mag1cfrog/delta-arrow-reader/pull/1743), [#1744](https://github.com/mag1cfrog/delta-arrow-reader/pull/1744).

[#1745](https://github.com/mag1cfrog/delta-arrow-reader/pull/1745), [#1746](https://github.com/mag1cfrog/delta-arrow-reader/pull/1746), [#1747](https://github.com/mag1cfrog/delta-arrow-reader/pull/1747), [#1748](https://github.com/mag1cfrog/delta-arrow-reader/pull/1748), [#1749](https://github.com/mag1cfrog/delta-arrow-reader/pull/1749), [#1750](https://github.com/mag1cfrog/delta-arrow-reader/pull/1750), [#1751](https://github.com/mag1cfrog/delta-arrow-reader/pull/1751), [#1752](https://github.com/mag1cfrog/delta-arrow-reader/pull/1752), [#1753](https://github.com/mag1cfrog/delta-arrow-reader/pull/1753), [#1754](https://github.com/mag1cfrog/delta-arrow-reader/pull/1754), [#1755](https://github.com/mag1cfrog/delta-arrow-reader/pull/1755), [#1756](https://github.com/mag1cfrog/delta-arrow-reader/pull/1756).

[#1757](https://github.com/mag1cfrog/delta-arrow-reader/pull/1757), [#1758](https://github.com/mag1cfrog/delta-arrow-reader/pull/1758), [#1759](https://github.com/mag1cfrog/delta-arrow-reader/pull/1759), [#1760](https://github.com/mag1cfrog/delta-arrow-reader/pull/1760), [#1761](https://github.com/mag1cfrog/delta-arrow-reader/pull/1761), [#1762](https://github.com/mag1cfrog/delta-arrow-reader/pull/1762), [#1763](https://github.com/mag1cfrog/delta-arrow-reader/pull/1763), [#1764](https://github.com/mag1cfrog/delta-arrow-reader/pull/1764), [#1765](https://github.com/mag1cfrog/delta-arrow-reader/pull/1765), [#1766](https://github.com/mag1cfrog/delta-arrow-reader/pull/1766), [#1767](https://github.com/mag1cfrog/delta-arrow-reader/pull/1767), [#1768](https://github.com/mag1cfrog/delta-arrow-reader/pull/1768).

[#1769](https://github.com/mag1cfrog/delta-arrow-reader/pull/1769), [#1770](https://github.com/mag1cfrog/delta-arrow-reader/pull/1770), [#1771](https://github.com/mag1cfrog/delta-arrow-reader/pull/1771), [#1772](https://github.com/mag1cfrog/delta-arrow-reader/pull/1772), [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773), [#1774](https://github.com/mag1cfrog/delta-arrow-reader/pull/1774), [#1775](https://github.com/mag1cfrog/delta-arrow-reader/pull/1775), [#1776](https://github.com/mag1cfrog/delta-arrow-reader/pull/1776), [#1777](https://github.com/mag1cfrog/delta-arrow-reader/pull/1777), [#1778](https://github.com/mag1cfrog/delta-arrow-reader/pull/1778), [#1779](https://github.com/mag1cfrog/delta-arrow-reader/pull/1779), [#1780](https://github.com/mag1cfrog/delta-arrow-reader/pull/1780).

[#1781](https://github.com/mag1cfrog/delta-arrow-reader/pull/1781), [#1782](https://github.com/mag1cfrog/delta-arrow-reader/pull/1782), [#1783](https://github.com/mag1cfrog/delta-arrow-reader/pull/1783), [#1784](https://github.com/mag1cfrog/delta-arrow-reader/pull/1784), [#1785](https://github.com/mag1cfrog/delta-arrow-reader/pull/1785), [#1786](https://github.com/mag1cfrog/delta-arrow-reader/pull/1786), [#1787](https://github.com/mag1cfrog/delta-arrow-reader/pull/1787), [#1788](https://github.com/mag1cfrog/delta-arrow-reader/pull/1788), [#1789](https://github.com/mag1cfrog/delta-arrow-reader/pull/1789), [#1790](https://github.com/mag1cfrog/delta-arrow-reader/pull/1790), [#1791](https://github.com/mag1cfrog/delta-arrow-reader/pull/1791), [#1792](https://github.com/mag1cfrog/delta-arrow-reader/pull/1792).

[#1793](https://github.com/mag1cfrog/delta-arrow-reader/pull/1793), [#1794](https://github.com/mag1cfrog/delta-arrow-reader/pull/1794), [#1795](https://github.com/mag1cfrog/delta-arrow-reader/pull/1795), [#1796](https://github.com/mag1cfrog/delta-arrow-reader/pull/1796).

### Found during this order

- [Twelve nullability differences in three non-OUTER generators](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7340084021)
- [CLI default concurrency check](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7344920416)
- [xtask default check](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7345473704)
- [xtask full check](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7345976618)
