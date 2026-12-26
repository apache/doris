# Iceberg capability and test coverage inventory

This inventory maps the [published capability matrix](https://doris.apache.org/docs/dev/lakehouse/best-practices/doris-iceberg-capability-matrix/)
and [catalog guide](https://doris.apache.org/docs/dev/lakehouse/catalogs/iceberg-catalog/)
to tests in this repository. Test presence does not imply that every backend, format, version,
scanner, and deployment combination has been executed.

## Scope

- Iceberg format V1/V2/V3, the bundled Iceberg SDK version, and Doris release versions are separate dimensions.
- Iceberg has no Doris Duplicate/Unique/Aggregate target model. Those are INSERT SELECT source
  models; see `write/test_iceberg_write_source_models.groovy`. Iceberg target dimensions include
  format version, partition/sort specs, delete mode, data format, and branch.
- A recording fake checks routing and errors; it does not validate a live catalog or filesystem.
- `Y`/`N` below transcribe the published matrix in REST/HMS/Hadoop/Glue/DLF/S3 Tables/JDBC order.
  They are documentation input, not new executable promises. Current implementation takes precedence.
- The published matrix lags code for table-property mutation and `remove_orphan_files`, which
  have implementation and tests despite all-N rows. The catalog guide's backend summary differs
  from the detailed matrix too. Documentation reconciliation remains necessary.

## Published operations

`Partial` means representative tests exist, with unvalidated combinations remaining.
`Negative gap` means the published operation is unsupported and exhaustive rejection coverage
is absent. Evidence on those rows is related routing/contract coverage, not successful execution.

| Category | Operation | Published backend support | Assessment | Unit evidence | SQL evidence |
| --- | --- | --- | --- | --- | --- |
| Namespace / Database | `LIST_NAMESPACES` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [test_iceberg_drop_db.groovy](test_iceberg_drop_db.groovy) |
| Namespace / Database | `LOAD_NAMESPACE` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [test_iceberg_drop_db.groovy](test_iceberg_drop_db.groovy) |
| Namespace / Database | `NAMESPACE_EXISTS` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [test_iceberg_drop_db.groovy](test_iceberg_drop_db.groovy) |
| Namespace / Database | `CREATE_NAMESPACE` | Y/Y/Y/Y/N/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [test_iceberg_drop_db.groovy](test_iceberg_drop_db.groovy) |
| Namespace / Database | `ALTER_NAMESPACE_PROPERTIES` | N/N/N/N/N/N/N | Negative gap | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [test_iceberg_drop_db.groovy](test_iceberg_drop_db.groovy) |
| Namespace / Database | `DROP_NAMESPACE` | Y/Y/Y/Y/N/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [test_iceberg_drop_db.groovy](test_iceberg_drop_db.groovy) |
| Namespace / Database | `DROP_NAMESPACE_CASCADE` | Y/Y/Y/Y/N/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [test_iceberg_drop_db.groovy](test_iceberg_drop_db.groovy) |
| Namespace / Database | `MULTILEVEL_NAMESPACE` | Y/N/N/N/N/N/N | Partial | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [test_iceberg_drop_db.groovy](test_iceberg_drop_db.groovy) |
| Table lifecycle | `LIST_TABLES` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsTest.java) | [write/test_iceberg_create_table.groovy](write/test_iceberg_create_table.groovy) |
| Table lifecycle | `LOAD_TABLE` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsTest.java) | [write/test_iceberg_create_table.groovy](write/test_iceberg_create_table.groovy) |
| Table lifecycle | `TABLE_EXISTS` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsTest.java) | [write/test_iceberg_create_table.groovy](write/test_iceberg_create_table.groovy) |
| Table lifecycle | `CREATE_TABLE` | Y/Y/Y/Y/N/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [write/test_iceberg_create_table.groovy](write/test_iceberg_create_table.groovy) |
| Table lifecycle | `CREATE_TABLE_WITH_LOCATION` | N/N/N/N/N/N/N | Negative gap | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [write/test_iceberg_create_table.groovy](write/test_iceberg_create_table.groovy) |
| Table lifecycle | `CTAS` | Y/Y/Y/Y/N/Y/Y | Partial | [IcebergCreateTableValidationTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergCreateTableValidationTest.java) | [write/test_iceberg_write_ctas_format_boundary.groovy](write/test_iceberg_write_ctas_format_boundary.groovy) |
| Table lifecycle | `ATOMIC_CTAS` | N/N/N/N/N/N/N | Negative gap | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [write/test_iceberg_create_table.groovy](write/test_iceberg_create_table.groovy) |
| Table lifecycle | `REGISTER_TABLE` | N/N/N/N/N/N/N | Negative gap | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [write/test_iceberg_create_table.groovy](write/test_iceberg_create_table.groovy) |
| Table lifecycle | `REPLACE_TABLE` | N/N/N/N/N/N/N | Negative gap | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [write/test_iceberg_create_table.groovy](write/test_iceberg_create_table.groovy) |
| Table lifecycle | `DROP_TABLE` | Y/Y/Y/Y/N/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [write/test_iceberg_create_table.groovy](write/test_iceberg_create_table.groovy) |
| Table lifecycle | `PURGE_TABLE` | Y/Y/Y/Y/N/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [write/test_iceberg_create_table.groovy](write/test_iceberg_create_table.groovy) |
| Table lifecycle | `RENAME_TABLE` | Y/Y/N/Y/N/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [write/test_iceberg_create_table.groovy](write/test_iceberg_create_table.groovy) |
| Table lifecycle | `SET_TABLE_LOCATION` | N/N/N/N/N/N/N | Negative gap | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [write/test_iceberg_create_table.groovy](write/test_iceberg_create_table.groovy) |
| Schema and layout evolution | `ADD_COLUMN` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java) | [test_iceberg_schema_ref_actions_matrix.groovy](test_iceberg_schema_ref_actions_matrix.groovy) |
| Schema and layout evolution | `DROP_COLUMN` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java) | [test_iceberg_schema_ref_actions_matrix.groovy](test_iceberg_schema_ref_actions_matrix.groovy) |
| Schema and layout evolution | `RENAME_COLUMN` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java) | [test_iceberg_schema_ref_actions_matrix.groovy](test_iceberg_schema_ref_actions_matrix.groovy) |
| Schema and layout evolution | `ALTER_COLUMN_TYPE` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java) | [test_iceberg_schema_ref_actions_matrix.groovy](test_iceberg_schema_ref_actions_matrix.groovy) |
| Schema and layout evolution | `ALTER_COLUMN_NULLABILITY` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java) | [test_iceberg_schema_ref_actions_matrix.groovy](test_iceberg_schema_ref_actions_matrix.groovy) |
| Schema and layout evolution | `SET_TABLE_PROPERTIES` | N/N/N/N/N/N/N | Documentation differs | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [test_iceberg_alter_properties.groovy](test_iceberg_alter_properties.groovy) |
| Schema and layout evolution | `UNSET_TABLE_PROPERTIES` | N/N/N/N/N/N/N | Negative gap | [CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java) | [test_iceberg_schema_ref_actions_matrix.groovy](test_iceberg_schema_ref_actions_matrix.groovy) |
| Schema and layout evolution | `EVOLVE_PARTITION_SPEC` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java) | [test_iceberg_schema_ref_actions_matrix.groovy](test_iceberg_schema_ref_actions_matrix.groovy) |
| Schema and layout evolution | `EVOLVE_SORT_ORDER` | N/N/N/N/N/N/N | Negative gap | [CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsColumnEvolutionTest.java) | [test_iceberg_schema_ref_actions_matrix.groovy](test_iceberg_schema_ref_actions_matrix.groovy) |
| View | `LIST_VIEWS` | Y/Y/N/N/N/N/Y | Partial | [IcebergConnectorMetadataTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorMetadataTest.java) | [test_iceberg_view_query_p0.groovy](test_iceberg_view_query_p0.groovy) |
| View | `LOAD_VIEW` | Y/Y/N/N/N/N/Y | Partial | [IcebergConnectorMetadataTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorMetadataTest.java) | [test_iceberg_view_query_p0.groovy](test_iceberg_view_query_p0.groovy) |
| View | `READ_VIEW` | Y/Y/N/N/N/N/Y | Partial | [IcebergConnectorMetadataTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorMetadataTest.java) | [test_iceberg_view_query_p0.groovy](test_iceberg_view_query_p0.groovy) |
| View | `CREATE_VIEW` | N/N/N/N/N/N/N | Negative gap | [IcebergJdbcViewProbeTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergJdbcViewProbeTest.java) | [test_iceberg_view_query_p0.groovy](test_iceberg_view_query_p0.groovy) |
| View | `REPLACE_VIEW` | N/N/N/N/N/N/N | Negative gap | [IcebergJdbcViewProbeTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergJdbcViewProbeTest.java) | [test_iceberg_view_query_p0.groovy](test_iceberg_view_query_p0.groovy) |
| View | `ALTER_VIEW` | N/N/N/N/N/N/N | Negative gap | [IcebergJdbcViewProbeTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergJdbcViewProbeTest.java) | [test_iceberg_view_query_p0.groovy](test_iceberg_view_query_p0.groovy) |
| View | `RENAME_VIEW` | N/N/N/N/N/N/N | Negative gap | [IcebergJdbcViewProbeTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergJdbcViewProbeTest.java) | [test_iceberg_view_query_p0.groovy](test_iceberg_view_query_p0.groovy) |
| View | `DROP_VIEW` | Y/Y/N/N/N/N/Y | Partial | [IcebergJdbcViewProbeTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergJdbcViewProbeTest.java) | [test_iceberg_view_query_p0.groovy](test_iceberg_view_query_p0.groovy) |
| Data write | `APPEND` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergWriteTransactionCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergWriteTransactionCoverageTest.java) | [write/test_iceberg_write_insert.groovy](write/test_iceberg_write_insert.groovy) |
| Data write | `OVERWRITE_TABLE` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergWriteTransactionCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergWriteTransactionCoverageTest.java) | [write/test_iceberg_partition_overwrite_mode.groovy](write/test_iceberg_partition_overwrite_mode.groovy) |
| Data write | `OVERWRITE_PARTITION` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergWriteTransactionCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergWriteTransactionCoverageTest.java) | [write/test_iceberg_static_partition_overwrite.groovy](write/test_iceberg_static_partition_overwrite.groovy) |
| Data write | `DYNAMIC_PARTITION_OVERWRITE` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergWriteTransactionCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergWriteTransactionCoverageTest.java) | [write/test_iceberg_write_overwrite_evolution.groovy](write/test_iceberg_write_overwrite_evolution.groovy) |
| Data write | `UPDATE` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergWriteTransactionCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergWriteTransactionCoverageTest.java) | [dml/test_iceberg_update_delete_advanced.groovy](dml/test_iceberg_update_delete_advanced.groovy) |
| Data write | `DELETE` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergMetadataDeleteTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergMetadataDeleteTest.java) | [dml/test_iceberg_update_delete_basic.groovy](dml/test_iceberg_update_delete_basic.groovy) |
| Data write | `MERGE_INTO` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergWriteTransactionCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergWriteTransactionCoverageTest.java) | [write/test_iceberg_write_merge_semantics.groovy](write/test_iceberg_write_merge_semantics.groovy) |
| Data write | `UPSERT` | N/N/N/N/N/N/N | Negative gap | [IcebergWriteTransactionCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergWriteTransactionCoverageTest.java) | [write/test_iceberg_write_dml_modes_evolution.groovy](write/test_iceberg_write_dml_modes_evolution.groovy) |
| Data write | `PARTIAL_UPDATE` | N/N/N/N/N/N/N | Negative gap | [IcebergWriteTransactionCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergWriteTransactionCoverageTest.java) | [write/test_iceberg_write_dml_modes_evolution.groovy](write/test_iceberg_write_dml_modes_evolution.groovy) |
| Data write | `WRITE_TO_BRANCH` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergWriteTransactionCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergWriteTransactionCoverageTest.java) | [write/test_iceberg_write_evolution_refs.groovy](write/test_iceberg_write_evolution_refs.groovy) |
| Data write | `SCHEMA_EVOLUTION_ON_WRITE` | N/N/N/N/N/N/N | Negative gap | [IcebergWriteTransactionCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergWriteTransactionCoverageTest.java) | [write/test_iceberg_write_dml_modes_evolution.groovy](write/test_iceberg_write_dml_modes_evolution.groovy) |
| Transactions and concurrency | `ATOMIC_SINGLE_TABLE_COMMIT` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergConnectorTransactionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorTransactionTest.java) | [write/test_iceberg_write_concurrent_merge_invariants.groovy](write/test_iceberg_write_concurrent_merge_invariants.groovy) |
| Transactions and concurrency | `MULTI_TABLE_COMMIT` | N/N/N/N/N/N/N | Negative gap | [IcebergConnectorTransactionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorTransactionTest.java) | [write/test_iceberg_write_concurrent_merge_invariants.groovy](write/test_iceberg_write_concurrent_merge_invariants.groovy) |
| Transactions and concurrency | `STAGED_CREATE` | N/N/N/N/N/N/N | Negative gap | [IcebergConnectorTransactionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorTransactionTest.java) | [write/test_iceberg_write_concurrent_merge_invariants.groovy](write/test_iceberg_write_concurrent_merge_invariants.groovy) |
| Transactions and concurrency | `OPTIMISTIC_CONCURRENCY` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergConnectorTransactionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorTransactionTest.java) | [write/test_iceberg_write_concurrent_merge_invariants.groovy](write/test_iceberg_write_concurrent_merge_invariants.groovy) |
| Transactions and concurrency | `COMMIT_CONFLICT_DETECTION` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergConnectorTransactionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorTransactionTest.java) | [write/test_iceberg_write_concurrent_merge_invariants.groovy](write/test_iceberg_write_concurrent_merge_invariants.groovy) |
| Transactions and concurrency | `COMMIT_RETRY` | N/N/N/N/N/N/N | Negative gap | [IcebergConnectorTransactionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorTransactionTest.java) | [write/test_iceberg_write_concurrent_merge_invariants.groovy](write/test_iceberg_write_concurrent_merge_invariants.groovy) |
| Transactions and concurrency | `COMMIT_IDEMPOTENCY` | N/N/N/N/N/N/N | Negative gap | [IcebergConnectorTransactionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorTransactionTest.java) | [write/test_iceberg_write_concurrent_merge_invariants.groovy](write/test_iceberg_write_concurrent_merge_invariants.groovy) |
| Transactions and concurrency | `COMMIT_STATUS_RECOVERY` | N/N/N/N/N/N/N | Negative gap | [IcebergConnectorTransactionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorTransactionTest.java) | [write/test_iceberg_write_concurrent_merge_invariants.groovy](write/test_iceberg_write_concurrent_merge_invariants.groovy) |
| Transactions and concurrency | `LOCK_REQUIRED` | N/N/N/N/N/N/N | Negative gap | [IcebergConnectorTransactionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorTransactionTest.java) | [write/test_iceberg_write_concurrent_merge_invariants.groovy](write/test_iceberg_write_concurrent_merge_invariants.groovy) |
| Transactions and concurrency | `LOCK_CONFIGURED` | N/N/N/N/N/N/N | Negative gap | [IcebergConnectorTransactionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorTransactionTest.java) | [write/test_iceberg_write_concurrent_merge_invariants.groovy](write/test_iceberg_write_concurrent_merge_invariants.groovy) |
| Transactions and concurrency | `SERIALIZABLE_ISOLATION` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergConnectorTransactionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorTransactionTest.java) | [write/test_iceberg_write_concurrent_merge_invariants.groovy](write/test_iceberg_write_concurrent_merge_invariants.groovy) |
| Transactions and concurrency | `FAILED_WRITE_CLEANUP` | N/N/N/N/N/N/N | Negative gap | [IcebergConnectorTransactionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorTransactionTest.java) | [write/test_iceberg_write_concurrent_merge_invariants.groovy](write/test_iceberg_write_concurrent_merge_invariants.groovy) |
| Branch / Tag | `BRANCH_CREATE` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [test_iceberg_schema_ref_actions_matrix.groovy](test_iceberg_schema_ref_actions_matrix.groovy) |
| Branch / Tag | `BRANCH_DROP` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [test_iceberg_schema_ref_actions_matrix.groovy](test_iceberg_schema_ref_actions_matrix.groovy) |
| Branch / Tag | `READ_BY_BRANCH` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergSnapshotSchemaCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergSnapshotSchemaCoverageTest.java) | [iceberg_query_tag_branch.groovy](iceberg_query_tag_branch.groovy) |
| Branch / Tag | `BRANCH_WRITE` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergWriteTransactionCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergWriteTransactionCoverageTest.java) | [write/test_iceberg_write_branch_dml_boundary.groovy](write/test_iceberg_write_branch_dml_boundary.groovy) |
| Branch / Tag | `BRANCH_FAST_FORWARD` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergSnapshotMaintenanceCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/action/IcebergSnapshotMaintenanceCoverageTest.java) | [branch_tag/iceberg_branch_cross_operations.groovy](branch_tag/iceberg_branch_cross_operations.groovy) |
| Branch / Tag | `TAG_CREATE` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [test_iceberg_schema_ref_actions_matrix.groovy](test_iceberg_schema_ref_actions_matrix.groovy) |
| Branch / Tag | `TAG_DROP` | Y/Y/Y/Y/Y/Y/Y | Partial | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [test_iceberg_schema_ref_actions_matrix.groovy](test_iceberg_schema_ref_actions_matrix.groovy) |
| Branch / Tag | `READ_BY_TAG` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergSnapshotSchemaCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergSnapshotSchemaCoverageTest.java) | [iceberg_query_tag_branch.groovy](iceberg_query_tag_branch.groovy) |
| Branch / Tag | `TAG_WRITE` | N/N/N/N/N/N/N | Negative gap | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [test_iceberg_schema_ref_actions_matrix.groovy](test_iceberg_schema_ref_actions_matrix.groovy) |
| Branch / Tag | `TAG_FAST_FORWARD` | N/N/N/N/N/N/N | Negative gap | [CatalogBackedIcebergCatalogOpsDdlTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/CatalogBackedIcebergCatalogOpsDdlTest.java) | [test_iceberg_schema_ref_actions_matrix.groovy](test_iceberg_schema_ref_actions_matrix.groovy) |
| Snapshot | `READ_BY_VERSION` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergSnapshotSchemaCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergSnapshotSchemaCoverageTest.java) | [test_iceberg_schema_time_travel_matrix.groovy](test_iceberg_schema_time_travel_matrix.groovy) |
| Snapshot | `READ_BY_TIME` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergTimeUtilsTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergTimeUtilsTest.java) | [test_iceberg_time_travel.groovy](test_iceberg_time_travel.groovy) |
| Snapshot | `ROLLBACK` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergSnapshotMaintenanceCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/action/IcebergSnapshotMaintenanceCoverageTest.java) | [action/test_iceberg_execute_actions.groovy](action/test_iceberg_execute_actions.groovy) |
| Snapshot | `EXPIRE` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergSnapshotMaintenanceCoverageTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/action/IcebergSnapshotMaintenanceCoverageTest.java) | [test_iceberg_ref_retention_expiration_control.groovy](test_iceberg_ref_retention_expiration_control.groovy) |
| Metadata Table | `READ_METADATA_TABLE` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergConnectorMetadataSysTableTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorMetadataSysTableTest.java) | [test_iceberg_system_table_projection.groovy](test_iceberg_system_table_projection.groovy) |
| Maintenance | `REMOVE_ORPHAN_FILES` | N/N/N/N/N/N/N | Documentation differs | [IcebergRemoveOrphanFilesActionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/action/IcebergRemoveOrphanFilesActionTest.java) | [action/test_iceberg_execute_actions.groovy](action/test_iceberg_execute_actions.groovy) |
| Maintenance | `REWRITE_DATA_FILES / COMPACT` | Y/Y/Y/Y/Y/Y/Y | Partial | [RewriteDataFilePlannerTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/rewrite/RewriteDataFilePlannerTest.java) | [action/test_iceberg_v3_row_lineage_rewrite_data_files.groovy](action/test_iceberg_v3_row_lineage_rewrite_data_files.groovy) |
| Maintenance | `REWRITE_MANIFESTS` | Y/Y/Y/Y/Y/Y/Y | Partial | [IcebergRewriteManifestsActionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/action/IcebergRewriteManifestsActionTest.java) | [action/test_iceberg_rewrite_manifests.groovy](action/test_iceberg_rewrite_manifests.groovy) |
| Maintenance | `REWRITE_DELETE_FILES` | N/N/N/N/N/N/N | Negative gap | [IcebergExpireSnapshotsActionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/action/IcebergExpireSnapshotsActionTest.java) | [action/test_iceberg_execute_actions.groovy](action/test_iceberg_execute_actions.groovy) |
| Maintenance | `EXPIRE_CHANGELOGS` | N/N/N/N/N/N/N | Negative gap | [IcebergExpireSnapshotsActionTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/action/IcebergExpireSnapshotsActionTest.java) | [action/test_iceberg_execute_actions.groovy](action/test_iceberg_execute_actions.groovy) |
| Data ingestion | `ADD_FILES` | N/N/N/N/N/N/N | Negative gap | [IcebergConnectorTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorTest.java) | [test_external_catalog_iceberg_common.groovy](test_external_catalog_iceberg_common.groovy) |
| Data ingestion | `MIGRATE_TABLE` | N/N/N/N/N/N/N | Negative gap | [IcebergConnectorTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorTest.java) | [test_external_catalog_iceberg_common.groovy](test_external_catalog_iceberg_common.groovy) |
| Data ingestion | `COMPUTE_TABLE_STATS` | N/N/N/N/N/N/N | Negative gap | [IcebergConnectorTest.java](../../../../fe/fe-connector/fe-connector-iceberg/src/test/java/org/apache/doris/connector/iceberg/IcebergConnectorTest.java) | [test_external_catalog_iceberg_common.groovy](test_external_catalog_iceberg_common.groovy) |

## Read, model, version, lineage, and data-type dimensions

| Dimension | Existing evidence | Added coverage / remaining limit |
| --- | --- | --- |
| V1/V2/V3 and delete representations | `write/test_iceberg_write_v1_void_partition.groovy`, `test_iceberg_equality_delete.groovy`, `test_iceberg_deletion_vector.groovy` | New transaction append preserves historical files in all three versions. Position/Equality/DV ordering and concurrent rewrite/failure combinations remain partial. |
| Source models and COW/MOR | `write/test_iceberg_write_source_models.groovy`, `write/test_iceberg_write_dml_modes_evolution.groovy` | Final rows alone cannot validate affected-row protocol or per-operation isolation properties. |
| Parquet, ORC, Avro | `test_iceberg_partition_evolution_equality_delete.groovy` | Nine data and equality delete format pairs, a composite NULL key and a later matching insert. |
| V4 reads | `test_iceberg_v4_read.groovy` | HMS and client-planned REST read inherited absolute paths and a relative file with a deletion vector. V4 writes remain unsupported. |
| Branch versus tag/snapshot schema | `test_iceberg_schema_dual_relation_matrix.groovy`, `test_iceberg_schema_ref_actions_matrix.groovy` | New unit puts branch and tag at the same old snapshot after schema-only evolution; tests explicit snapshot after rollback. |
| V3 row lineage | `test_iceberg_v3_row_lineage_uniqueness_stability.groovy`, `test_iceberg_v3_row_lineage_schema_evolution.groovy`, `action/test_iceberg_v3_row_lineage_rewrite_data_files.groovy` | New V2-to-V3 schema-only transition and ADD/RENAME reserved-name atomicity checks. Overflow and mixed inherited/physical lineage remain partial. |
| File metadata and TopN | `test_iceberg_file_metadata_columns.groovy` | New `test_iceberg_file_metadata_delete_history.groovy` checks physical position holes after deletes, partition predicates, historical refs and eager/TopN-setting parity. |
| Boolean/integer/long/float/double | `IcebergTypeMappingReadTest`, `test_iceberg_float_predicate_pushdown.groovy` | New evaluator oracles test integer narrowing and long limits in SCAN/CONFLICT/REWRITE modes. `PluginDrivenScanNodeIcebergCastTest` checks planned DECIMAL-to-DOUBLE predicates, row/file retention, Boolean composition and residual LIMIT handling before CAST information is lost. |
| Decimal precision/scale | `write/test_iceberg_write_decimal_bounds.groovy`, `IcebergPredicateConverterTest` | New precision 1/9/18/28/38 roundtrips and exact 38-digit comparison oracle. Manifest bound encoding needs separate reader/writer tests. |
| Dates, micro/nanoseconds, timestamp zones | `test_iceberg_timestamp_tz.groovy`, `test_iceberg_timestamp_ns.groovy`, `write/test_iceberg_write_timestamp_partitions.groovy` | New negative-epoch/leap-century partition range oracle uses SDK transforms; DST overlap/gap filtering still needs managed execution. |
| Binary/fixed/UUID | `test_iceberg_uuid_binary_compatibility.groovy`, `test_iceberg_varbinary.groovy`, `write/test_iceberg_write_binary_partitions.groovy` | New compound partition JSON covers binary values; fixed/binary serialization preserves direct/read-only buffer positions. |
| List/map/struct and nested evolution | `test_iceberg_nested_schema_evolution_spark_doris_interop.groovy`, `write/test_iceberg_write_complex_evolution.groovy` | New deep roundtrip checks field IDs, requiredness, comments and supported siblings beside unsupported leaves. |
| Initial/write defaults and Variant | `test_iceberg_initial_defaults.groovy`, `test_iceberg_variant_defaults.groovy`, `test_iceberg_variant_read.groovy` | Existing detailed reader tests do not establish all catalog, encryption and scanner combinations. |
| Identity/bucket/truncate/calendar/void partitions | `test_iceberg_transform_partitions.groovy`, `write/test_iceberg_write_v1_void_partition.groovy`, `test_iceberg_partition_evolution_query_write.groovy` | New compound wire and SDK calendar oracles; transform/type/scanner cross-product remains partial. |
| Metadata tables/auth/projections | `test_iceberg_system_table_projection.groovy`, `test_iceberg_sys_table_auth.groovy` | New unit enumerates every exposed metadata table on a real V3 base and checks absence of data-only hidden columns. |
| Cache/REFRESH/statistics/count pushdown | `test_iceberg_table_meta_cache.groovy`, `test_iceberg_statistics.groovy`, `test_iceberg_optimize_count.groovy` | Concurrent metadata generation, TTL changes and multi-FE failover require stress execution. |
| Native/JNI/streaming/Arrow/REST planning | `test_iceberg_rest_server_planning_guard.groovy`, `test_iceberg_rest_server_planning_sts.groovy`, `test_iceberg_arrow_flight_split_source.groovy`, scanner unit tests | Docker REST planning covers data-only access, tags, partition pruning, server row filters and MinIO STS rotation. System tables, writes and unavailable v3 sequence numbers are rejected. |
| Catalogs/filesystems/credentials | `IcebergAuthenticatedFileIOTest`, `IcebergProcedureOpsKerberosIoTest`, external P2 catalog/storage suites | Recording fakes do not validate live HMS/Glue/DLF/S3 Tables/JDBC/Hadoop, credential vending, HDFS or all object stores. |
| Cleanup/retry/conflicts/resources | `write/test_iceberg_failed_write_atomicity_retry.groovy`, `IcebergCatalogResourceTrackerTest`, `IcebergConnectorWorkerPoolPinTest` | New begin-failure retry and close-before-begin tests. Unknown commit status, FE restart/replay, cancellation, spill/OOM and outages remain partial. |

## REST server-side scan planning

For an Iceberg REST catalog, set the catalog property `'scan-planning-mode' = 'server'`
to request remote planning. The SDK defaults to `client`. A server table override takes
precedence. The REST service must advertise the planning endpoints it uses and have access
to manifests. In server mode the FE requests tasks through the Iceberg SDK, waits for all
batches and converts the tasks to scan ranges. A planning error or timeout fails the read.
There is no retry through local manifests.

Use `EXPLAIN` to look for `scanPlanningMode=server`. The scan profile reports planning
time, file tasks, splits, tasks with residual filters and whether the plan supplied
storage credentials. When the SDK exposes the plan ID through its scan FileIO, the profile
includes a short SHA-256 fingerprint. A residual is a per-file filter that must hold in
addition to SQL predicates. For example, a server filter `id <= 2` on rows 1 through 4
returns 1 and 2 for an unfiltered query, and only 2 for `WHERE id > 1`.

- Doris sends the snapshot and projection. SQL predicates stay in Doris. A REST service
  that resolves filter names against the current schema can drop valid files after a
  rename, even for a pinned snapshot. FE prunes the returned tasks using their
  partitions and available file metrics. The profile counter `sql_filter_pruned_tasks`
  counts tasks that FE skipped because of SQL predicates. It excludes tasks with a
  constant false server residual. Selective queries may still transfer more tasks
  from the server.
- Data-table reads support top-level scalar comparisons, null checks, IN and boolean
  combinations. All eligible backends must advertise `iceberg-scan-residual` for a
  nontrivial filter. Filtered scans also use a distinct plan node so that an older
  backend cannot ignore an optional field after a restart. Unsupported expressions
  fail the query.
- Scan credentials must cover the paths of all selected data and delete files with
  one effective configuration. Only plans with executable tasks and no scan credentials
  need the table's storage settings, including any renewal of vended credentials.
- The SDK polls and fetches batches synchronously from the caller's perspective.
  Cancellation releases the plan once the SDK returns control. File tasks are
  buffered in FE before dispatch.
- Use client mode for explicit partition enumeration, v3 file sequence numbers,
  writes and metadata tables. Remote signing and distributed
  retrieval of server tasks are outside this read path.

## Oracle gaps addressed

Existing branch/tag retention suites expire newly created snapshots with a cutoff in 2020.
Those snapshots are not expiration candidates, so preserved refs alone cannot prove protection.
`test_iceberg_ref_retention_expiration_control.groovy` adds a future cutoff, `retain_last=1`,
and an unreferenced snapshot that must disappear while protected main/branch/tag snapshots stay readable.
The equivalent unit uses real in-memory Iceberg metadata.

New transaction tests verify published file sets and historical snapshot contents, rather than
only API calls. They cover multi-partition dynamic overwrite, static overwrite on a branch,
concurrent main/branch append, and atomic publication of update data plus delete files.

Known-bug reproductions retain correct assertions and are individually disabled with a reason.
A skipped test is not passing coverage. Enable them when validating a fix by adding
`-Djunit.jupiter.conditions.deactivate=org.junit.*DisabledCondition` to the Maven test command.

## Execution boundaries

Added FE tests use actual Iceberg metadata operations and recording connector contexts.
The Groovy suites use existing REST/MinIO/Spark fixtures with metamorphic and cross-engine
comparisons, so they do not require handwritten golden results. SQL product execution needs
the managed test environment. Offline unit success and Groovy compilation do not imply SQL
execution, BE unit success, a release compatibility matrix, or full backend coverage.
Actual commands and results belong in the PR validation section.

## Running the optional read contracts

The P0 matrix needs the Iceberg Docker fixtures. Run the updated fixture service for the V4 suite.
On master both settings of `enable_file_scanner_v2` select FileScannerV2. Use batch planning,
file pruning, scan profiles and delete metadata for path coverage.

For `test_iceberg_catalog_read_contract`, set `icebergReadCatalogs` to a comma-separated subset of
`hms,hadoop,glue,dlf,jdbc,s3tables,rest,hive` or the full list. Set `icebergRead_<backend>` to
each existing non-REST catalog name and `icebergReadNamespace` to the common database. Use an HMS catalog
that delegates to Iceberg for `hive`. For REST and native S3 Tables also provide a separate catalog
with a restricted identity in `icebergDenied_<backend>` and the expected denial substring in
`icebergDeniedMessage_<backend>`. For REST supply `icebergReadRestProperties` with the endpoint and catalog authentication
properties only. The suite creates a temporary REST catalog with vending enabled. Use short-lived credentials.
Provision each `read_contract` in an isolated test namespace with an Iceberg writer as follows.

1. Create a V2 table with INT columns `rid, p, q, r, old_payload` in that order, identity partitions
   on `p, q, r` and merge-on-read deletes. Append `(1,7,13,99,71)`, `(2,8,NULL,98,82)` and
   `(3,7,13,99,93)` in one snapshot. Keep rows 1 and 3 in the same file.
2. Delete row 3 by `rid` with a position delete, retaining the original snapshot.
3. Rename `old_payload` to `payload` and set `schema.name-mapping.default` to
   `[{"field-id":2,"names":["q"]},{"field-id":3,"names":["r"]},{"field-id":4,"names":["p"]}]`.
   Use ID-bearing data files so the cyclic aliases cannot replace current field IDs.

The native S3 Tables JUnit probe requires `DORIS_TEST_S3_TABLES_WAREHOUSE`, `DORIS_TEST_S3_TABLES_REGION`,
`DORIS_TEST_S3_TABLES_NAMESPACE` and `DORIS_TEST_S3_TABLES_TABLE` with SDK credentials and a nonempty table.
The separate P2 write suites require `enableNativeS3TablesTest`, `icebergNativeS3TablesCatalogName` and
`icebergS3TablesNamespace`. Enable `enableIcebergVendedStorageTest` only with dedicated OSS, COS
and S3 test warehouses. Neither write suite is required by the read-only catalog contract.
