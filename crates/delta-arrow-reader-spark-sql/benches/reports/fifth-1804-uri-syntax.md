# Invalid input to TRY_PARSE_URL, #1804 cause 7

Apple Silicon, native macOS. Mac14,6, Apple M2 Max, macOS 26.7.3.

For the documented scheme containing a space, TRY_PARSE_URL now returns
a STRING NULL in both ANSI modes. The previous URL parser accepted the
query component after treating the malformed input as a relative path.
On other inputs the parser could normalize an illegal character before
extracting the requested component.

**Apple Silicon, native macOS**

| Statement and ANSI mode | Before | After |
| --- | ---: | ---: |
| Invalid URI groups, matching outcomes out of 218 | 48 | 218 |
| Accepted URI groups, matching outcomes out of 72 | 34 | 34 |

Spark 4.2.0 ran all queries. Its JVM classified 85 distinct input strings
as invalid and 18 as accepted. Each class was queried for eight URL parts
and an unknown part, with and without a parameter name. The capture includes
spaces in each component, invalid percent escapes, relative and opaque
references, IPv6 authorities, Unicode, the empty reference and the
documented literal. The invalid groups returned typed NULLs throughout.
Each accepted control retained its earlier rows and executed type. The 85
individual disagreements in those controls are recorded on
[#168](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7495811727).

[Spark capture](../../tests/fixtures/try-parse-url-syntax/spark.json.gz),
[differential test](../../tests/try_parse_url_syntax.rs),
[predecessor observations](fifth-1804-uri-before.json.gz) and
[corrected observations](fifth-1804-uri-after.json.gz).
