# Real Delta integration references

[`real_delta_integration.rs`](../../real_delta_integration.rs) plans queries through `configure_spark_sql`,
`plan_query` and `SparkSqlQuery::create_physical_plan`. Every query reads a real
Delta snapshot through DAR's `DeltaTableProvider`.

The table matrix uses DAR native SQL over the same snapshot. The 2026-11-17 Spark
4.2.0 capture environment had no Delta package, jars or extension class.
Spark reading these Delta tables remains unverified. The native window query
casts `ROW_NUMBER` to INT, and both GROUP BY queries use explicit `NULLS FIRST`,
so the compared queries have the same meaning and result types.

| Table kind | Fixture setup |
| --- | --- |
| STRING partitions, including NULL | Core NULL-partition fixture |
| DATE and INT partitions, including NULL | Temporary metadata and partition-value variants of that fixture |
| Deletion vectors | Core six-row fixture with two deleted rows |
| STRUCT and ARRAY | Core supported-types fixture |
| MAP | Core map-of-STRUCT fixture |
| Column mapping | Core mapped fixture with temporary statistics named by physical column |
| Added nullable column absent from older files | Core missing-column fixture |
| Pinned version | Version 1 retained after a version 2 remove action |
| Empty table | Version 0 before the data-file add actions |

Each kind covers projection, a data filter, a join with a second Delta table,
GROUP BY, ORDER BY with LIMIT, a window, and an empty-result filter. Partitioned
tables also cover equality and IS NULL. Both ANSI modes compare all rows and
executed Arrow types, including dictionary, view and nested types. Nullable
flags and field metadata are excluded.

The mapped fixture's transaction-log statistics need physical names, as required
by the [Delta column-mapping protocol](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#writer-requirements-for-column-mapping).
The test changes only its temporary log; the reusable core fixture source stays
unchanged.

Provider observations record offered filters, filters passed to `scan`, and its
requested projection. A delegating local object store records actual byte
ranges. Parquet metadata maps every overlapping range to full physical column
paths, row groups and pages. Footer probes and full-file reads remain counted.
Comparisons run per registered table, including both sides of joins, and require
concrete Direct-reader counters.

The default 64 KiB metadata prefetch can include unreferenced column chunks in
small files. The tests retain those reads as a shared core limitation. The
strict physical-byte requirement that only referenced columns are read remains
unfulfilled for those cases.

A separate wide fixture puts padding in footer metadata to keep that prefetch
outside all column chunks. Positive controls read all 24 payload pages and all
24 otherwise-unused pages. The filtered query reads one of three row groups
and one payload page, while leaving unreferenced chunks untouched. Both SQL
paths must establish those observations.

Data-column IN and retained nullable OR predicates still read both files in the
two-file control. This is the existing
[core pruning limit](https://github.com/mag1cfrog/delta-arrow-reader/issues/1313#issuecomment-6956036083).
Range and all-files-pruned controls prove actual file skipping. The required-ID
`id >= 3 OR id IS NULL` control simplifies to a range; it does not demonstrate
pruning for a retained OR expression.

## Read-only analytics on registered Delta tables

The test runs against every Spark release bundled with the
`spark-sql-conformance` dev dependency. Each release has its own queries
and answers ([Spark 4.2.0][queries42], [Spark 4.3.0][queries43]). DAR
runs each statement against the same Delta snapshots in UTC with ANSI
off and on.

| Query | Form exercised |
| --- | --- |
| `partition_input` | Project INT and STRING columns, including a nullable partition column. Sort by ID. |
| `deleted_input` | Read the surviving rows of a table with a deletion vector. |
| `active_by_region` | Use a CTE, LEFT JOIN on INT, WHERE with OR and IS NULL, GROUP BY a nullable partition, MIN, COUNT and SUM of CASE. |
| `running_totals` | Filter with IS NOT NULL. Use ROW_NUMBER and running SUM with a partition, ordered rows and an explicit frame. |
| `unmatched` | Use LEFT ANTI JOIN, a non-NULL filter, descending order and LIMIT. |
| `nullable_measure` | Join on INT inside a CTE. Aggregate a filtered count, integer values and an untyped NULL measure. |
| `regional_totals` | Use COALESCE, COUNT DISTINCT, SUM of DECIMAL(10,2), HAVING and ORDER BY an alias. |
| `monthly_totals` | Add an INT to a DATE with DATE_ADD and group by YEAR and MONTH. |
| `ranked_customers` | Filter a DENSE_RANK() result in an outer query with NULLS LAST in the window ordering. |
| `cleaned_names` | Combine IN over literal strings with IS NULL, UPPER, COALESCE and integer NULLIF. |
| `all_ids` | Combine two projections with UNION ALL and preserve duplicates in the ordered result. |
| `empty_rollup` | Aggregate an empty filtered input and distinguish zero COUNT from NULL SUM. |

The [capture script][capture] creates temporary Spark views with the logical
rows of the two fixtures. The partitioned customer table has nine rows. The
lookup table has three after a deletion vector removes ID 2. To rebuild the
reference, run `python3 fixtures/reference.py capture 4.3.0` from the
conformance repository at tag `v0.2.0`. Substitute `4.2.0` for the older release.

[queries42]: https://github.com/mag1cfrog/spark-sql-conformance/blob/v0.2.0/fixtures/references/4.2.0/registered-queries.json
[queries43]: https://github.com/mag1cfrog/spark-sql-conformance/blob/v0.2.0/fixtures/references/4.3.0/registered-queries.json
[capture]: https://github.com/mag1cfrog/spark-sql-conformance/blob/v0.2.0/fixtures/reference.py

DAR reads the actual Delta snapshots through the Spark SQL frontend. The two
input queries check the rows visible on each side. All queries check the
scanned tables, ordered rows, field names and executed SQL types. Dictionary
encoding and Arrow string storage map to the corresponding SQL types. Field
nullability and metadata have separate coverage.

These cases cover the listed combinations and operand types. They leave
Spark's direct reading of the Delta log, other overloads, CLI and Python
activation, and the final [support statement](https://github.com/mag1cfrog/delta-arrow-reader/issues/1377) open.

### Limits of this checklist

- COUNT DISTINCT is grouped. A DISTINCT window aggregate has a separate
  outcome in the [documentation replay](../../../benches/fifth_order/documented_verdicts/offline-replay.md).
- DENSE_RANK uses no function arguments and puts its ordering in OVER.
  The form with an explicit argument still fails on staging.
- The untyped measure in `nullable_measure` is one input to one SUM.
  A [projection with three differently typed NULL sums](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7634715802)
  still fails.
- Two other operations need separate corrections before inclusion.
  [REGEXP_COUNT](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7503581405)
  can return zero for NULL, and
  [VARIANT_EXPLODE_OUTER](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7508764297)
  can lose the row for an empty, scalar or SQL NULL input.
- The query list describes coverage. It does not restrict which statements the
  frontend admits. The [admission tests](../read-only-admission/README.md)
  cover that separate boundary.
