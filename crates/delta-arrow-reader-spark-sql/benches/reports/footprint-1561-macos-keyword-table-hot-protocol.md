# Keyword table startup and SQL timing protocol (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. The candidate saved 66,048 stripped bytes,
from 161,352,688 to 161,286,640.

## Apple Silicon, native macOS

Run four bounded sessions in order. Each pairs the staging and candidate
release binaries on this Mac, on mains in High Power mode. Prevent sleep,
check user-interactive QoS on the main and worker threads, and exclude
concurrent builds and benchmarks. macOS selects the cores. Omit Linux
CPU pinning, the address-space limit and peak RSS.

1. Measure the linked CLI version and trivial BIGINT query. Run nine
   alternating blocks with three fresh processes per arm and a primary
   and two A/A arms per build. Use the larger of the two A/A floors.
   Stop the session after at most 30 minutes.
2. Measure total planning time for all 30 frozen queries in four modes.
   Save the logical and physical components and compare the original
   typed traces before timing. Keyword lookup runs in Spark SQL lexing.
3. Measure the 31 frozen SF1 parser and DATE control cells. The complete
   query includes SQL planning. The INTERVAL fallback also uses the SQL
   lexer during execution. The DATE and timestamp value parsers read
   characters directly. Compare every complete result and executed
   type on the committed SF1 fixture before timing.
4. Measure FROM_CSV and FROM_JSON. Both use the SQL lexer for DDL
   schema strings. GET_JSON_OBJECT uses a separate path parser and
   FLOOR supplies a native control. Exclude FROM_XML for its recorded
   oversized-schema difference. The value parsers for dates, timestamps
   and VARIANT paths do not look up SQL keywords. Exclude a function
   if its full result or executed type fails the paired preflight.

For SQL, alternate staging, candidate and the two staging A/A arms in
nine blocks. Retain the #1560 per-process sample counts. The change is
the median of the nine paired differences between process medians.
The A/A floor is the greatest of the absolute difference between arm
medians and each arm's half-range. Bound each SQL session at four
hours. Keep the change if an affected Spark cell improves beyond its
floor, no affected cell slows beyond its floor, startup and controls
pass, and all correctness checks pass. Compare the normalized executed
routines and state layouts for any slower untouched control. Report
every measured cell and commit every raw sample.

[Startup](../macos_footprint/keyword-table-startup.json),
[planning](../macos_footprint/keyword-table-planning.json),
[SF1](../macos_footprint/keyword-table-execution.json),
[functions](../macos_footprint/keyword-table-functions.json),
[size receipt](footprint-1561-macos-keyword-table-size.json).
