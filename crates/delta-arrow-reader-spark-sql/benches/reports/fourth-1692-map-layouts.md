# Spark map entry field names

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

At staging `c95be339`, MAP_ENTRIES over an Arrow map with default child names returned array<struct<keys:string,values:bigint>> in both ANSI modes. The canonical layout returned array<struct<key:string,value:bigint>>. All four IDs and their values matched Spark on both layouts. The corrected kernel returns the singular names for both layouts and shares the original buffers.

The MAP_ENTRIES registry adapter creates the two-field entry struct. Map EXPLODE and POSEXPLODE, including their outer forms, consume the same adapter. The other statements below expose the entries through list, lambda, struct or cast operations. The map generator now projects the fields from the intermediate expression it actually unnests. [Spark 4.2.0 rows, SQL and executed schemas](../../tests/fixtures/map-entry-layouts/spark-reference.json).

Both ANSI modes gave the same decision for each layout in every row. A match covers both the rows and the complete executed schema.

| Statement form | Before, Arrow names | Before, canonical | After, both layouts |
| --- | --- | --- | --- |
| map_entries | schema differs | match | match |
| map_from_entries | match | match | match |
| explode | schema differs | schema differs | schema differs |
| explode_outer | match | match | match |
| posexplode | schema differs | schema differs | schema differs |
| posexplode_outer | match | match | match |
| inline | planning error | schema differs | schema differs |
| inline_outer | planning error | match | match |
| transform | planning error | match | match |
| filter | planning error | match | match |
| entry_key | planning error | match | match |
| entry_value | planning error | match | match |
| cast | match | match | match |

After both changes all 52 observations return the same rows as Spark. All 13 statement forms have the same executed type across Arrow layouts. Forty observations also match the entire Spark schema. The other 12 are the non-outer EXPLODE, POSEXPLODE and INLINE variants: the local result declares some fields nullable where Spark declares them nonnullable. This difference is independent of the input field names. [Observation on #168](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7340084021).

[All staging observations](fourth-1692-map-layouts-before.json.gz), [all corrected observations](fourth-1692-map-layouts-after.json.gz).
