# Inputs to the planning rules on the third-round baseline

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The trace build captured 10,261 stage and rule visits for 30 statements in four modes. All 120 final traces passed the canonical release comparator on the same fixture. The comparator decodes Arrow IPC schemas and checks logical and physical plans, output names and Delta scan evidence. [Per-visit table](third-round-1390-planning-inputs-stages.csv.gz), [structural observations and build receipts](third-round-1390-planning-inputs.jsonl.gz).

The traces cover all 29 SQL statements with a slower planning metric, along with the paired/delta_aggregate control that contributes to the 25-statement logical median. Both binaries use the fixed product from staging af818a8681e3d3561a3b502351160c00824c5529. No durations were collected in this capture.

## Wide projection and 200-branch CASE

Apple Silicon, native macOS. Each entry describes the first visit to that stage. Width is the root schema field count. Logical expression counts include descendants of each expression and traversal of subqueries. For physical inputs the count covers projection and filter expressions. The last column gives the number of operator instances whose expressions were opaque to this observer. A zero expression subtotal cannot establish that an opaque operator does no work.

| Statement | Mode | Stage | Plan nodes | Root width | Expression roots | Expression nodes counted | Opaque operators |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| stress/wide_400 | native-configured | analyzer | 2 | 400 | 400 | 400 | 0 |
| stress/wide_400 | native-configured | logical_optimizer | 2 | 400 | 400 | 400 | 0 |
| stress/wide_400 | native-configured | default.initial_physical_plan | 1 | 400 | 0 | 0 | 0 |
| stress/wide_400 | native-configured | physical_optimizer | 1 | 400 | 0 | 0 | 1 |
| stress/wide_400 | spark-off | analyzer | 2 | 400 | 400 | 800 | 0 |
| stress/wide_400 | spark-off | logical_optimizer | 2 | 400 | 400 | 800 | 0 |
| stress/wide_400 | spark-off | default.initial_physical_plan | 2 | 400 | 400 | 800 | 0 |
| stress/wide_400 | spark-off | physical_optimizer | 2 | 400 | 400 | 400 | 1 |
| stress/wide_400 | spark-off | spark.output_rename | 2 | 400 | 400 | 400 | 1 |
| stress/wide_400 | spark-on | analyzer | 2 | 400 | 400 | 800 | 0 |
| stress/wide_400 | spark-on | logical_optimizer | 2 | 400 | 400 | 800 | 0 |
| stress/wide_400 | spark-on | default.initial_physical_plan | 2 | 400 | 400 | 800 | 0 |
| stress/wide_400 | spark-on | physical_optimizer | 2 | 400 | 400 | 400 | 1 |
| stress/wide_400 | spark-on | spark.output_rename | 2 | 400 | 400 | 400 | 1 |
| stress/case_200 | native-configured | analyzer | 2 | 1 | 1 | 804 | 0 |
| stress/case_200 | native-configured | logical_optimizer | 2 | 1 | 1 | 1004 | 0 |
| stress/case_200 | native-configured | default.initial_physical_plan | 2 | 1 | 1 | 804 | 0 |
| stress/case_200 | native-configured | physical_optimizer | 2 | 1 | 1 | 802 | 1 |
| stress/case_200 | spark-off | analyzer | 3 | 1 | 4 | 813 | 0 |
| stress/case_200 | spark-off | logical_optimizer | 2 | 1 | 1 | 806 | 0 |
| stress/case_200 | spark-off | default.initial_physical_plan | 2 | 1 | 1 | 806 | 0 |
| stress/case_200 | spark-off | physical_optimizer | 2 | 1 | 1 | 805 | 1 |
| stress/case_200 | spark-off | spark.output_rename | 2 | 1 | 1 | 805 | 1 |
| stress/case_200 | spark-on | analyzer | 3 | 1 | 4 | 813 | 0 |
| stress/case_200 | spark-on | logical_optimizer | 2 | 1 | 1 | 806 | 0 |
| stress/case_200 | spark-on | default.initial_physical_plan | 2 | 1 | 1 | 806 | 0 |
| stress/case_200 | spark-on | physical_optimizer | 2 | 1 | 1 | 805 | 1 |
| stress/case_200 | spark-on | spark.output_rename | 2 | 1 | 1 | 805 | 1 |

For wide_400 the analyzer receives two plan nodes on each path. The 400 expression roots have 800 expression nodes on Spark and 400 on native. At initial physical planning Spark still has 400 expression roots across two logical nodes. Native receives a single 400-field node with no expression roots. At the same boundary for case_200 the two paths each have two plan nodes and one expression root, with 806 expression nodes on Spark and 804 on native. Both ANSI modes have these input sizes.

## Reading the trace

Rows follow visit order within a statement and configuration. Each logical rule records the complete input before it runs. Snapshot points also cover resolver output, the merge of scan rename projections, metadata alignment, the initial physical plan and physical optimizer rules. The physical input to the Spark output rename is recorded immediately before that routine runs. A shape comparison does not give the share of elapsed time explained by a rule.

For the wide projection, the required output has 400 ordered fields named c000 through c399. For the CASE statement the output field is result and a null selector takes the ELSE branch. A rewrite must preserve the rows and complete executed Arrow schema, including field names, nested nullability and metadata. Future candidate comparisons need their own full-schema proof.

The existing [group A](second-round-1390-group-a.md) and [group B](second-round-1390-group-b.md) samples locate prior costs. Those measurements describe older products. For a current accounting, correlate the new input shapes with paired stage timings at the selected schedules. Calculate exclusive spans within each observation before aggregation so nested optimization, projection and validation costs are counted once. [Floor study](third-round-168-floor.md).
