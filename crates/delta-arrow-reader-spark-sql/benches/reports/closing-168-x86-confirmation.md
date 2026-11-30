# Linux x86 confirmation checklist for #168

Mac measurements in the source reports were made on MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342). The Linux x86 confirmation is pending.

## Changes and cells through #1561

The [merged PR inventory](closing-168-macos-merged.csv) covers all 96 merges from #1562 through #1684. It gives the source commit and confirmation work for each PR. Reports, preflight changes and held-candidate evidence point back to the issue whose results they document. The [timing manifest](closing-168-macos-cells.csv) expands the 30 merged performance changes into 521 PR, statement and configuration combinations. Use the linked source manifests for SQL, generated inputs, error handling and result types. The [retained branches](closing-168-macos-held.csv) identify all 27 held PR heads and the earlier #1411 archive.

- Replay the adoption checks for #1557, #1558 and #1559. Build the locked linked workspace, verify notices and package counts, run the XML iterator differential, and repeat the native registry and MAP_ENTRIES probes. [Linked resolver](jiter-resolver-1557.md), [XML iterator checks](xot-1558-iterators.md), [release notices](linked-notices-1558.md), [native registry](native-registry-1559.md), [MAP_ENTRIES](map-entries-1559.md).
- Time post-#1551 REGEXP_REPLACE on the restricted input in ANSI off, ANSI on and native. Its post-change Linux x86 number is still missing. On the Mac, the native control's +0.625 ns per row against a 0.313 ns floor was a build-layout shift. The 10 routines and 6,177 normalized instructions matched. [Original paired report](regexp-replace-1516.md).
- Build stock, forks-only and linked from the final sources on x86. Record clean build time, original and stripped bytes, archive bytes and package counts. Attribute linked minus forks-only on that platform. Time fresh version and trivial-query startup with A/A controls, plus the 12 artifact digest cells. [Final Mac build receipts and size tables](footprint-1561-macos-final.md), [digest cells](footprint-1561-macos-cli-artifact-digest-cells.csv).

## Differences to carry to x86

**Apple Silicon, native macOS.** The [historical gap inventory](closing-168-macos-historical.csv) records the Mac outcomes and floors of the 142 comparable ANSI and control rows in #1560's historical map. Each row names the x86 source report. It retains excluded cases and flags the corrected #1513 results. The [within-floor index](closing-168-macos-within-floor.csv) locates 4,447 numerical within-floor decisions in 66 committed evidence files. Each row identifies the exact JSON field, observed change and floor. Units and compared configurations follow that file's report. Repeated observations retain their own session identities.

Carry the restricted inputs and boundaries from the issue closeouts into the x86 run. They include cases for which the million-row sweep and the restricted manifest have different native eligibility. Each issue stays open for the confirmation.

| Issue | Cases and outstanding decisions |
| --- | --- |
| #1390 | [All planning statements, three phases and 400-column query](planning-1390-macos-round.md) |
| #1389 | [SF1 parsers, quoted intervals, date formats and timestamp casts](parsers-1389-macos-round.md) |
| #1516 | [All 29 restricted cases, held candidates and prior platform gaps](functions-1516-macos-round.md) |
| #1409 | [Timezone shifts in both ANSI modes and native controls](time-conversions-1409-macos-round.md) |
| #1410 | [SLICE field and row-error adapter controls](slice-1410-macos-adapters.md) |
| #1411 | [Generators, NANVL and UTF-8 paths](generators-text-conditionals-1411-macos-round.md) |
| #1412 | [Checked arithmetic and divisor conversions](arithmetic-1412-macos-round.md) |
| #1413 | [LIKE, aggregate, window and other function gaps](functions-1413-macos-round.md) |
| #1388 | [SF1 string statements, including isolated CONCAT](strings-1388-macos-round.md) |
| #620 | [NULLIF sweep and all 72 dedicated cells](nullif-620-macos-round.md) |
| #1414 | [113 Spark-only functions, including the seven held trials](functions-1414-macos-round.md) |

## Closing evidence

[#1685](https://github.com/mag1cfrog/delta-arrow-reader/pull/1685) adds the closing adapter and evidence. It changes no measured product routine. On x86, retain all 633 function entries, the six extra timezone cases, and all 274 statement selections with their controls. Record platform-local preflight and paired results, the 25-statement planning median and matched projection differences. Check unseeded SHUFFLE for exact-output eligibility and retain any case reaching its time bound. The Mac power interruption left every original-to-final closing comparison undecided. The [1,722-row coverage table](closing-168-macos-before-after.csv) and [closing report](closing-168-macos.md) identify the outstanding work.
