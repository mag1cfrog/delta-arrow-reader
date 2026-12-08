# Stock CLI tests at default concurrency

Apple M2 Max MacBook Pro (Mac14,6), 32 GiB, macOS 26.7.3. Apple Silicon, native macOS.

All five default-concurrency runs failed on each revision. Staging recorded 33 failures across its five runs, and main recorded 44. All 353 tests passed on each revision with one test thread and with four. The shared resource was the Mac's capacity to start many native CLI subprocesses at once. The tests count that startup time against fixed wall-clock deadlines.

## Five default runs

Each run used the stock release package, Cargo 1.96.0, the locked dependency graph, two build jobs and default libtest scheduling on 12 logical CPUs. The two revisions had separate worktrees and release target directories. The test process check found no competing build or benchmark at the start of any run. The CLI source tree, CLI test tree, package manifest and root lockfile have the same Git object IDs on [staging](https://github.com/mag1cfrog/delta-arrow-reader/tree/2cfac794bf436abd6aa8a69a7fd3032bc2616f26) and [main](https://github.com/mag1cfrog/delta-arrow-reader/tree/e89cd6b56f0812446f68e80132cc569bdbddb898). [Command, system limits and source comparison](../fifth_order/stock_validation/cli/cli-conditions.json).

| Run | Staging passed | Staging failed | Main passed | Main failed |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 344 | 9 | 345 | 8 |
| 2 | 344 | 9 | 346 | 7 |
| 3 | 350 | 3 | 348 | 5 |
| 4 | 348 | 5 | 343 | 10 |
| 5 | 346 | 7 | 339 | 14 |

The earlier #1694 run recorded 332 passes and 21 failures at default concurrency. Its runner issued its own Cargo commands sequentially. The old receipt has no inventory of other programs on the Mac. Ten of those 21 test names failed again in the new default runs. [Original observation](https://github.com/mag1cfrog/delta-arrow-reader/issues/168#issuecomment-7344920416).

## Single-test and grouped controls

The union of the two default-run failure lists contained 34 tests. Every one passed alone on both revisions. The other 11 historical failure names were also tested separately on each revision, with 22 passes out of 22 executions.

The last column gives the age in whole seconds of the oldest live CLI child observed with at most 64 KiB of resident memory and zero CPU time at the precision of macOS ps. The observer sampled process totals every two seconds. The extra 12-thread full run on staging included a separate set of loader observations. Its test counts and samples are kept apart from the five default runs.

| Revision | Suite | Threads | Passed | Failed | Oldest sampled low-residency child (s) |
| --- | --- | ---: | ---: | ---: | ---: |
| staging | 34 cases | 1 | 34 | 0 | 1 |
| staging | 34 cases | 4 | 34 | 0 | 3 |
| staging | 34 cases | 12 | 34 | 0 | 12 |
| staging | Full suite | 1 | 353 | 0 | 1 |
| staging | Full suite | 4 | 353 | 0 | 6 |
| staging | Full suite, diagnostic run | 12 | 344 | 9 | 15 |
| main | 34 cases | 1 | 34 | 0 | 1 |
| main | 34 cases | 4 | 34 | 0 | 5 |
| main | 34 cases | 12 | 31 | 3 | 9 |
| main | Full suite | 1 | 353 | 0 | 1 |
| main | Full suite | 4 | 353 | 0 | 6 |

## Cause and proposed stock changes

The fixture gives each ordinary CLI command 15 seconds after spawning it. During the full 12-thread diagnostic run, the longest observed live CLI child in the low-residency state was 15 seconds old. In three targeted samples, each child had 32 KiB of resident memory and was five seconds old. One call graph contained only the system loader's start frame. The other two contained loader preparation frames. Both pipes are drained while the fixture waits. A test-only limit on simultaneous CLI commands could keep the startup delay within the fixture's budget. [Command deadline and pipe handling](https://github.com/mag1cfrog/delta-arrow-reader/blob/2cfac794bf436abd6aa8a69a7fd3032bc2616f26/crates/delta-arrow-reader-cli/tests/cli.rs#L565).

The Unity Catalog renewal fixtures set the first grant to expire three seconds after setup, before starting the CLI. At 12 threads, the 34-test main group produced two unexpected expired-grant diagnostics and returned `uc_credentials_expired` in a third test that expected `uc_credential_request_failed`. The same group passed at one and four threads. The mock service can start its validity window on the first grant response and synchronize expiration with the first completed read. The fixtures allocate their own temporary directories and bind the two mock listeners to OS-assigned ports. [Fixture clock](https://github.com/mag1cfrog/delta-arrow-reader/blob/2cfac794bf436abd6aa8a69a7fd3032bc2616f26/crates/delta-arrow-reader-cli/tests/unity_catalog/mod.rs#L424).

The process samples establish delayed executable startup. Attribution to a particular macOS service remains unverified. The separate diagnostic run recorded 344 passes and 9 failures. [All run records](../fifth_order/stock_validation/cli/cli-runs.json.gz), [process and loader observations](../fifth_order/stock_validation/cli/cli-process-observations.json.gz).

## Diagnostics from the five runs

The table retains failure messages or the failed assertion and its source location. Two main records for `failed_renewal_after_rows_never_finishes_the_arrow_stream` retained the name alone. In the separate full 12-thread diagnostic run, the same test returned an Arrow IPC error while expecting a stream schema. That observation belongs to the later run.

| Revision | Run | Failed test | Recorded diagnostic |
| --- | ---: | --- | --- |
| staging | 1 | `capabilities::discovered_completion_versions_match_each_command_and_query_format` | CLI fixture timed out |
| staging | 1 | `capabilities::discovery_routes_from_guides_to_selected_details_and_full_definitions` | CLI fixture timed out |
| staging | 1 | `diagnostics::argument_errors_include_safe_corrections` | CLI fixture timed out |
| staging | 1 | `executable_names_preserve_help_version_and_redacted_errors` | CLI fixture timed out |
| staging | 1 | `predicates::filtered_scans_match_native_predicates` | CLI fixture timed out |
| staging | 1 | `preview::preview_reuses_projection_predicate_options_and_pinned_versions` | CLI fixture timed out |
| staging | 1 | `unity_catalog::refresh_failures_preserve_redacted_uc_categories_and_stop_inspection` | assertion failed: left != right / The CLI terminal diagnostic differed from the expected diagnostic. / `crates/delta-arrow-reader-cli/tests/unity_catalog/mod.rs:995:9` |
| staging | 1 | `unity_catalog::scans::failed_renewal_after_rows_never_finishes_the_arrow_stream` | assertion failed: left != right / The CLI terminal diagnostic differed from the expected diagnostic. / `crates/delta-arrow-reader-cli/tests/unity_catalog/scans.rs:437:9` |
| staging | 1 | `unity_catalog::scans::renewal_during_scans_keeps_the_original_snapshot_and_emits_each_row_once` | The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/unity_catalog/scans.rs:303:13` |
| staging | 2 | `capabilities::discovered_completion_versions_match_each_command_and_query_format` | CLI fixture timed out |
| staging | 2 | `diagnostics::argument_errors_include_safe_corrections` | CLI fixture timed out |
| staging | 2 | `executable_names_preserve_help_version_and_redacted_errors` | CLI fixture timed out |
| staging | 2 | `predicates::filtered_scans_match_native_predicates` | CLI fixture timed out |
| staging | 2 | `query::explain::metadata_planning_never_fetches_data_but_execution_does` | CLI fixture timed out |
| staging | 2 | `query::resources::spill_options_and_directory_fail_before_opening_the_table` | CLI fixture timed out |
| staging | 2 | `unity_catalog::queries::concurrent_sql_reads_renew_once_and_keep_the_original_snapshot_for_every_cloud` | The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/query/mod.rs:67:5` |
| staging | 2 | `unity_catalog::refresh_failures_preserve_redacted_uc_categories_and_stop_inspection` | assertion failed: left != right / The CLI terminal diagnostic differed from the expected diagnostic. / `crates/delta-arrow-reader-cli/tests/unity_catalog/mod.rs:995:9` |
| staging | 2 | `unity_catalog::table_manifests::renewal_failure_in_the_second_uc_binding_keeps_its_diagnostic` | assertion failed: left != right / The CLI terminal diagnostic differed from the expected diagnostic. / `crates/delta-arrow-reader-cli/tests/unity_catalog/table_manifests.rs:339:5` |
| staging | 3 | `diagnostics::argument_errors_include_safe_corrections` | CLI fixture timed out |
| staging | 3 | `query::explain::sql_literals_generated_names_and_type_parameters_never_escape` | CLI fixture timed out |
| staging | 3 | `unity_catalog::queries::failed_sql_renewals_keep_uc_errors_and_never_complete_the_result` | assertion failed: left != right / The CLI terminal diagnostic differed from the expected diagnostic. / `crates/delta-arrow-reader-cli/tests/unity_catalog/queries.rs:333:5` |
| staging | 4 | `capabilities::unknown_discovery_names_are_argument_errors_without_reading_or_echoing_them` | CLI fixture timed out |
| staging | 4 | `unity_catalog::catalog_managed::catalog_log_discovery_stops_at_the_command_deadline` | CLI fixture timed out |
| staging | 4 | `unity_catalog::foreign_tables::path_grant_renewal_keeps_the_original_root_and_reports_revoked_access` | assertion failed: left != right / An equality check failed at the recorded test location. / `crates/delta-arrow-reader-cli/tests/unity_catalog/foreign_tables.rs:125:13` |
| staging | 4 | `unity_catalog::queries::failed_sql_renewals_keep_uc_errors_and_never_complete_the_result` | assertion failed: left != right / The CLI terminal diagnostic differed from the expected diagnostic. / `crates/delta-arrow-reader-cli/tests/unity_catalog/queries.rs:333:5` |
| staging | 4 | `unity_catalog::refresh_failures_preserve_redacted_uc_categories_and_stop_inspection` | assertion failed: left != right / The CLI terminal diagnostic differed from the expected diagnostic. / `crates/delta-arrow-reader-cli/tests/unity_catalog/mod.rs:995:9` |
| staging | 5 | `query::sql_column_errors_guide_repairs_in_query_and_explain` | CLI fixture timed out |
| staging | 5 | `unity_catalog::foreign_tables::path_grant_renewal_keeps_the_original_root_and_reports_revoked_access` | The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/unity_catalog/foreign_tables.rs:129:13` |
| staging | 5 | `unity_catalog::inspection_renews_expired_grants_without_resolving_the_table_name_again` | The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/unity_catalog/mod.rs:884:9` |
| staging | 5 | `unity_catalog::queries::concurrent_sql_reads_renew_once_and_keep_the_original_snapshot_for_every_cloud` | The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/query/mod.rs:67:5` |
| staging | 5 | `unity_catalog::queries::failed_sql_renewals_keep_uc_errors_and_never_complete_the_result` | assertion failed: left != right / The CLI terminal diagnostic differed from the expected diagnostic. / `crates/delta-arrow-reader-cli/tests/unity_catalog/queries.rs:333:5` |
| staging | 5 | `unity_catalog::refresh_failures_preserve_redacted_uc_categories_and_stop_inspection` | assertion failed: left != right / The observed mock fixture count differed from the expected count. / `crates/delta-arrow-reader-cli/tests/unity_catalog/mod.rs:1001:9` |
| staging | 5 | `unity_catalog::scans::renewal_during_scans_keeps_the_original_snapshot_and_emits_each_row_once` | The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/unity_catalog/scans.rs:303:13` |
| main | 1 | `capabilities::discovery_routes_from_guides_to_selected_details_and_full_definitions` | CLI fixture timed out |
| main | 1 | `direct_credentials::s3::container_credentials::all_reads_refresh_the_selected_container_reference` | CLI fixture timed out |
| main | 1 | `direct_credentials::s3::invalid_region_options_fail_before_credentials_or_storage` | CLI fixture timed out |
| main | 1 | `query::explain::missing_statistics_and_oversized_untrusted_metadata_remain_bounded` | CLI fixture timed out |
| main | 1 | `unity_catalog::pipeline_datasets::pipeline_credential_renewal_keeps_the_grant_root_without_resolving_the_name_again` | diagnostic uc_credentials_expired / `crates/delta-arrow-reader-cli/tests/query/json.rs:9:5` |
| main | 1 | `unity_catalog::queries::concurrent_sql_reads_renew_once_and_keep_the_original_snapshot_for_every_cloud` | diagnostic uc_credentials_expired / The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/query/mod.rs:67:5` |
| main | 1 | `unity_catalog::queries::failed_sql_renewals_keep_uc_errors_and_never_complete_the_result` | assertion failed: left != right / actual uc_credentials_expired / expected uc_credential_request_failed / The CLI terminal diagnostic differed from the expected diagnostic. / `crates/delta-arrow-reader-cli/tests/unity_catalog/queries.rs:333:5` |
| main | 1 | `unity_catalog::refresh_failures_preserve_redacted_uc_categories_and_stop_inspection` | assertion failed: left != right / The observed mock fixture count differed from the expected count. / `crates/delta-arrow-reader-cli/tests/unity_catalog/mod.rs:1001:9` |
| main | 2 | `capabilities::discovered_guides_support_pinned_reads_and_predicate_repair` | CLI fixture timed out |
| main | 2 | `capabilities::discovery_routes_from_guides_to_selected_details_and_full_definitions` | CLI fixture timed out |
| main | 2 | `unity_catalog::catalog_managed::catalog_snapshot_stays_fixed_when_credentials_renew` | diagnostic uc_credentials_expired / `crates/delta-arrow-reader-cli/tests/query/json.rs:9:5` |
| main | 2 | `unity_catalog::pipeline_datasets::pipeline_credential_renewal_keeps_the_grant_root_without_resolving_the_name_again` | diagnostic uc_credentials_expired / `crates/delta-arrow-reader-cli/tests/query/json.rs:9:5` |
| main | 2 | `unity_catalog::queries::concurrent_sql_reads_renew_once_and_keep_the_original_snapshot_for_every_cloud` | diagnostic uc_credentials_expired / The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/query/mod.rs:67:5` |
| main | 2 | `unity_catalog::refresh_failures_preserve_redacted_uc_categories_and_stop_inspection` | assertion failed: left != right / actual uc_credentials_expired / expected uc_credential_request_failed / The CLI terminal diagnostic differed from the expected diagnostic. / `crates/delta-arrow-reader-cli/tests/unity_catalog/mod.rs:995:9` |
| main | 2 | `unity_catalog::scans::renewal_during_scans_keeps_the_original_snapshot_and_emits_each_row_once` | diagnostic uc_credentials_expired / The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/unity_catalog/scans.rs:303:13` |
| main | 3 | `capabilities::discovery_routes_from_guides_to_selected_details_and_full_definitions` | CLI fixture timed out |
| main | 3 | `unity_catalog::queries::concurrent_sql_reads_renew_once_and_keep_the_original_snapshot_for_every_cloud` | diagnostic uc_credentials_expired / The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/query/mod.rs:67:5` |
| main | 3 | `unity_catalog::queries::failed_sql_renewals_keep_uc_errors_and_never_complete_the_result` | assertion failed: left != right / diagnostic uc_credentials_expired / `crates/delta-arrow-reader-cli/tests/unity_catalog/queries.rs:327:5` |
| main | 3 | `unity_catalog::scans::failed_renewal_after_rows_never_finishes_the_arrow_stream` | The test returned an error. The capture retained no diagnostic text. |
| main | 3 | `unity_catalog::scans::renewal_during_scans_keeps_the_original_snapshot_and_emits_each_row_once` | diagnostic uc_credentials_expired / The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/unity_catalog/scans.rs:303:13` |
| main | 4 | `capabilities::discovery_routes_from_guides_to_selected_details_and_full_definitions` | CLI fixture timed out |
| main | 4 | `diagnostics::argument_errors_include_safe_corrections` | CLI fixture timed out |
| main | 4 | `diagnostics::input_schema_corrections_omit_unknown_keys_and_values` | CLI fixture timed out |
| main | 4 | `diagnostics::success_preserves_output_and_reports_actual_counts` | CLI fixture timed out |
| main | 4 | `query::explain::metadata_planning_never_fetches_data_but_execution_does` | CLI fixture timed out |
| main | 4 | `query::json::unsupported_json_types_offer_arrow_recovery_even_for_empty_results` | CLI fixture timed out |
| main | 4 | `unity_catalog::catalog_managed::catalog_log_discovery_stops_at_the_command_deadline` | `crates/delta-arrow-reader-cli/tests/unity_catalog/catalog_managed.rs:325:5` |
| main | 4 | `unity_catalog::foreign_tables::path_grant_renewal_keeps_the_original_root_and_reports_revoked_access` | diagnostic uc_credentials_expired / The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/unity_catalog/foreign_tables.rs:129:13` |
| main | 4 | `unity_catalog::queries::concurrent_sql_reads_renew_once_and_keep_the_original_snapshot_for_every_cloud` | diagnostic uc_credentials_expired / The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/query/mod.rs:67:5` |
| main | 4 | `unity_catalog::scans::failed_renewal_after_rows_never_finishes_the_arrow_stream` | assertion failed: left != right / actual uc_credentials_expired / expected uc_credential_request_failed / The CLI terminal diagnostic differed from the expected diagnostic. / `crates/delta-arrow-reader-cli/tests/unity_catalog/scans.rs:437:9` |
| main | 5 | `capabilities::discovered_guides_support_pinned_reads_and_predicate_repair` | CLI fixture timed out |
| main | 5 | `direct_credentials::s3::web_identity::all_reads_refresh_the_fixed_role_with_rotated_assertions` | CLI fixture timed out |
| main | 5 | `direct_credentials::table_manifests::invalid_later_authorization_prevents_all_storage_reads` | CLI fixture timed out |
| main | 5 | `query::json::json_limits_accept_exact_results_and_never_return_successful_prefixes` | CLI fixture timed out |
| main | 5 | `unity_catalog::catalog_managed::catalog_snapshot_stays_fixed_when_credentials_renew` | diagnostic uc_credentials_expired / `crates/delta-arrow-reader-cli/tests/query/json.rs:9:5` |
| main | 5 | `unity_catalog::foreign_tables::path_grant_renewal_keeps_the_original_root_and_reports_revoked_access` | assertion failed: left != right / actual uc_credentials_expired / expected uc_permission_denied / An equality check failed at the recorded test location. / `crates/delta-arrow-reader-cli/tests/unity_catalog/foreign_tables.rs:125:13` |
| main | 5 | `unity_catalog::inspection_renews_expired_grants_without_resolving_the_table_name_again` | diagnostic uc_credentials_expired / The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/unity_catalog/mod.rs:884:9` |
| main | 5 | `unity_catalog::pipeline_datasets::pipeline_credential_renewal_keeps_the_grant_root_without_resolving_the_name_again` | diagnostic uc_credentials_expired / `crates/delta-arrow-reader-cli/tests/query/json.rs:9:5` |
| main | 5 | `unity_catalog::pipeline_datasets::pipeline_datasets_read_published_snapshots_with_each_credential_kind` | diagnostic uc_credentials_expired / `crates/delta-arrow-reader-cli/tests/unity_catalog/pipeline_datasets.rs:86:17` |
| main | 5 | `unity_catalog::queries::concurrent_sql_reads_renew_once_and_keep_the_original_snapshot_for_every_cloud` | diagnostic uc_credentials_expired / The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/query/mod.rs:67:5` |
| main | 5 | `unity_catalog::queries::failed_sql_renewals_keep_uc_errors_and_never_complete_the_result` | assertion failed: left != right / actual uc_credentials_expired / expected unsupported_uc_table / The CLI terminal diagnostic differed from the expected diagnostic. / `crates/delta-arrow-reader-cli/tests/unity_catalog/queries.rs:333:5` |
| main | 5 | `unity_catalog::scans::failed_renewal_after_rows_never_finishes_the_arrow_stream` | The test returned an error. The capture retained no diagnostic text. |
| main | 5 | `unity_catalog::scans::renewal_during_scans_keeps_the_original_snapshot_and_emits_each_row_once` | diagnostic uc_credentials_expired / The fixture expected the CLI subprocess to exit successfully. / `crates/delta-arrow-reader-cli/tests/unity_catalog/scans.rs:303:13` |
| main | 5 | `unity_catalog::scans::scans_preserve_values_options_and_snapshot_selection_for_every_cloud` | diagnostic uc_credentials_expired / `crates/delta-arrow-reader-cli/tests/unity_catalog/scans.rs:181:21` |
