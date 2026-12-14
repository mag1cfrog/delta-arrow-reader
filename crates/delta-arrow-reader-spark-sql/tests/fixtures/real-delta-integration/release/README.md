# Registered Delta analytics

Each file contains SQL, an expected result and, when needed, a separate
ANSI-on result. The capture runs every query twice on Apache Spark 4.2.0
in UTC. It uses temporary views with the logical rows from the two
registered table fixtures. The reader uses the public planning API on
Delta snapshots. The active table has a deletion vector. The customers
table includes a NULL partition.

To refresh a reference, run `python3 capture.py 1904.sql.json` in this
directory with PySpark 4.2.0 and Java 21. Replace the file name to
capture a different group. Review any change in the expected answers.

The integration test compares column names, SQL types, NULLs and ordered
rows. For expected failures it checks the Spark error category. A
separate host test distinguishes exact table names from ambiguous
spellings that cannot coexist in a case-insensitive Spark session.

For queries that depend on the partition count, `verify_partitions` sets
both the session and the registered Delta scan to the requested count.
The 1914, 1915 and 1916 cases run with 1, 2 and 4 target partitions.
Earlier tests keep their single-partition setup.
