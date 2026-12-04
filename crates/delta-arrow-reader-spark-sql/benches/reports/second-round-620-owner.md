# Second-round NULLIF results (#620)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

## Apple Silicon, native macOS

Of 90 inventory rows, 82 were slower than native on the selected release, 8 were within the floor and 0 were faster. These observations use the staging arm of [the last paired comparison](second-round-620-double-array-temporal-checks.md). The closing run of #1695 determines the final counts.

The [90-row table](second-round-620-owner-rows.csv) records the initial and selected Spark and native times, the paired differences, the floors and the trials for each row. Every dedicated statement used 262,144 input rows. Each native floor belongs to its own timing session.

[Group B attribution](second-round-620-group-b.md) covered six rows. [Group A attribution](second-round-620-group-a.md) covered 84 rows, of which 82 reproduced their gap. The first two trials below are group B and the last three are group A.

| Trial and samples | Decision | Isolated source |
| --- | --- | --- |
| [Owned DOUBLE normalization](second-round-620-owned-double-normalization.md) (#1718) | Held on `perf/620-owned-double-normalization` | `be48a12cf7627bdbc2856c086eda528c62635962` |
| [Nonzero DOUBLE literal and column](second-round-620-literal-column-nullif.md) (#1719) | Held on `perf/620-literal-column-nullif` | `fb7416b7f8187ed21757b97ef16b8640c6c3357e` |
| [NULLIF with a right-hand DOUBLE zero](second-round-620-zero-literal-validity.md) (#1763) | Held on `perf/620-zero-literal-validity` | `7d11166c34d89a620796f46d38fea6d67d458b69` |
| [Owned one-column NULLIF output](second-round-620-owned-output-alias.md) (#1764) | Held on `perf/620-owned-output-alias` | `130622ec39b36c9e2afdab942712aa92a66fc6e4` |
| [Temporal lookups for two DOUBLE arrays](second-round-620-double-array-temporal-checks.md) (#1765) | Held on `perf/620-double-array-temporal-checks` | `efb399671357b9a85c43a63982d11f62239f754d` |
