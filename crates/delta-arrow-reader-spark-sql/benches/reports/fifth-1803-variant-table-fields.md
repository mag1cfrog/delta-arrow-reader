# Required position and value in the VARIANT_EXPLODE table

Apple Silicon, native macOS. MacBook Pro Mac14,6, Apple M2 Max, macOS 26.7.3.

The Spark VARIANT_EXPLODE table emits a position and a VARIANT for each object or array entry. A JSON null inside an entry is a valid VARIANT. The staging table now marks both fields required and retains their storage types. The key remains nullable. The outer form keeps all three fields nullable.

All ten plain table-function schemas now agree with Spark. Across 176 generator observations in both ANSI modes, all previously emitted rows and failures were retained. The integration test decodes emitted VARIANT values, checks their SQL validity and compares the rows with Spark. It separately verifies the known outer row-count difference on empty, scalar and SQL NULL input. [Spark reference](../../tests/fixtures/generator-fields/spark.json.gz), [staging observations](fifth-1803-variant-table-fields.json.gz), and [open row and call differences](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7508764297).
