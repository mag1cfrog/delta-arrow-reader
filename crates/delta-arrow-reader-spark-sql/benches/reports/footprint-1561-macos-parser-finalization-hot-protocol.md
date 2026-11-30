# Parser finalization startup and SQL checks (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. The ordinary proof fell from 161,352,688 to
161,237,280 stripped bytes, a saving of 115,408 bytes.

## Apple Silicon, native macOS

Run four bounded sessions in order. Each compares both native-built
releases in the same session, with nine alternating blocks. Require
mains, High Power, sleep prevention, verified user-interactive QoS
and no competing local build or benchmark. macOS selects the cores.
Omit Linux CPU pinning, the address-space limit and peak RSS.

1. Pair the two linked CLI builds for version and the trivial BIGINT
   query. Each build has a primary and two A/A arms. Retain three
   fresh processes per arm per block. Record the paired median of
   block differences and the larger of the two builds' A/A floors.
   Bound the session at 30 minutes.
2. Run the frozen 30 planning statements in all four modes. Gate on
   total planning time, and retain logical and physical phases for
   diagnosis. Check the original typed traces before measuring.
3. Run all nine parser statements from #1560 and the DATE cast
   with its mixed-string control. Use native references where the
   frozen statements have one. Compare complete results and executed
   types using the verified Mac SF1 snapshot.
4. Run function execution for the parser-dependent UDFs identified
   in the #1560 physical plans. Include the UNIX timestamp spellings,
   SEQUENCE and FLOOR as controls. FROM_XML stays excluded because of
   the oversized-schema result difference already recorded on #168.
   Exclude any other function failing the full million-row result or
   executed-type preflight, and report its reason.

For SQL, run the candidate, staging and two staging A/A arms. Use
the #1560 sample counts. For each cell the change is the median of
block differences of process medians. The floor is the greatest of
the absolute A/A median difference and either arm's half-range.
Bound each SQL session at four hours. Merge only if at least one
affected Spark mode improves beyond its floor, no affected cell slows
beyond its floor, and startup and all controls pass. For an untouched
control above its floor, compare the normalized executing routines
and layouts under #1560. A changed path keeps its timing result.
Retain all samples, including those of a held trial.

[Startup schedule](../macos_footprint/parser-finalization-startup.json),
[planning](../macos_footprint/parser-finalization-planning.json),
[SF1 execution](../macos_footprint/parser-finalization-execution.json)
and [functions](../macos_footprint/parser-finalization-functions.json).

The planning preflight checks each complete build manifest against its
product revision plus the same benchmark target. The original receipt
check compared the entire Cargo.toml across releases and stopped at the
candidate's Chumsky dependency line before running any SQL or timing.
The [planning receipt check](../macos_footprint/planning_trial.py) keeps
both complete file hashes and checks that all driver overlays match.
