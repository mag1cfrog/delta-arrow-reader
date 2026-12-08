# Final ordinary replay for #1804

Apple Silicon, native macOS. Mac14,6, Apple M2 Max, macOS 26.7.3.

The native replay at staging `2cf39213f93288529bf042e29e474a488aebedda` ran all 1,432 documented statements in both ANSI modes. Of the 90 observations that originally differed, 72 now match both rows and executed types. Of the 2,238 earlier matches, 0 lost that verdict.

**Apple Silicon, native macOS**

| #1804 cause | Original differences | Now match Spark 4.2.0 | Still differ |
| --- | ---: | ---: | ---: |
| 1. MAX_BY and MIN_BY | 8 | 8 | 0 |
| 2. Interval minute | 6 | 6 | 0 |
| 3. Interval month | 6 | 6 | 0 |
| 4. Signed CONV | 2 | 2 | 0 |
| 5. Binary LEFT | 2 | 2 | 0 |
| 6. Binary OVERLAY | 8 | 8 | 0 |
| 7. Malformed URI | 2 | 2 | 0 |
| 8. VARIANT decimal schema | 2 | 2 | 0 |
| 9. Correlation and moments | 16 | 0 | 16 |
| 10. COT | 2 | 0 | 2 |
| 11. REGR_COUNT | 20 | 20 | 0 |
| 12. Bitmap coordinate | 8 | 8 | 0 |
| 13. Regex result width | 6 | 6 | 0 |
| 14. Typed NULL date | 2 | 2 | 0 |

The [three-platform diagnostic](https://github.com/mag1cfrog/delta-arrow-reader/actions/runs/47943296746) captured all 54 staging observations for causes 9 and 10. The [per-platform result bits](fifth-1804-staging-double-bits.json) preserve every window row. The [Mac Spark capture and arithmetic trace](fifth-1804-floating-point-diagnostic.md) identify the first differing operations. The earlier Linux x86 Spark captures contain no result for these exact inputs.

The comparison checked the SQL digest for each of the 1,432 inputs and used the original Spark 4.2.0 reference (SHA-256 `a0b0f81c92ca251ba74c6ae804ef2ba533924eb095dbdd00d59fd7b1aedd6eee`). The [compressed before/after verdicts](fifth-1804-final-ordinary.json.gz) record row hashes, counts and types where comparable. The [replay comparator](../fifth_order/ordinary_replay/compare.py) uses the prior round's comparator. The figures above apply to result rows and executed types.
