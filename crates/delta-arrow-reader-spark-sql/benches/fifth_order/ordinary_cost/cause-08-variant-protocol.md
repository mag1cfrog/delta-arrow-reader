# VARIANT result checks for the ordinary PARSE_JSON pair

Apple Silicon, native macOS. MacBook Pro Mac14,6, Apple M2 Max, macOS 26.7.3.

Spark can store a VARIANT's fields in typed Parquet columns. Staging
returns an Arrow struct holding the value bytes and their metadata. A hash
of the two physical encodings does not establish whether the SQL values
agree. The ordinary query returns the input ID and its parsed VARIANT, so
each result can be compared at its original row.

For PARSE_JSON and TRY_PARSE_JSON, retain both physical hashes. Use Spark
4.2.0 to read its own Parquet output and use its VARIANT decoder on each
engine's value and metadata. Check all 1,000,000 distinct IDs. Distinguish
a SQL NULL from a VARIANT containing JSON null. Preserve scalar types,
decimal scales, floating-point bits and array order. Sort object fields
by name. Hash each typed value and then hash the ordered array of row
digests. Check the executed SQL types, BIGINT and VARIANT, on both builds.
The [Spark capture](spark-variant-values.json) records 62,500 SQL NULLs
per query in each ANSI mode.

Only a complete logical match in both builds and both ANSI modes can
replace a physical row hash mismatch for these two statements. Retain
any other reason for exclusion. The [certifier](certify_variant.py)
records both comparisons in the session proof before the clock starts.
The [common protocol](protocol.md) supplies the schedule and pass rule.
