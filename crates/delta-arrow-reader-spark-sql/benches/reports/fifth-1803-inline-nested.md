# Nested result fields of INLINE and INLINE_OUTER

Apple Silicon, native macOS. MacBook Pro Mac14,6, Apple M2 Max, macOS 26.7.3.

When an input array can contain a NULL struct, Spark widens the nested fields that INLINE emits. The staging projection widened the top-level field but retained required descendants. The correction covers arrays of structs, struct fields and map values for both direct columns and expressions. Array field selection and EXPLODE serve as controls.

Four of 176 ordinary schemas changed. Eight of 24 supplemental schemas changed. All 200 observations kept their earlier rows or failure. The supplemental statements now agree with Spark on every field's nullability in both ANSI modes. The comparison also checked the nested map key and value types. [Before and after observations](fifth-1803-inline-nested.json.gz) and [Spark reference](../../tests/fixtures/generator-fields/nested-spark.json.gz).

Sixteen supplemental observations retain an independent field-name difference. When INLINE emits a single field from these structs, Spark calls it `detail` and staging uses the generator expression as its name. The reference and observations contain the full schemas and rows.
