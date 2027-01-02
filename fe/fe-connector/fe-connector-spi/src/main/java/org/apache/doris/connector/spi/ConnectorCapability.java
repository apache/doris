// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.connector.spi;

/**
 * Enumerates optional, connector-declared capability switches consumed directly by
 * static query-planning code (pushdown/DDL/view/statistics gating, etc.).
 *
 * <p>This is an escape-hatch layer for capability checks that don't warrant a dedicated
 * provider abstraction. Write operations and sink traits (parallel write, partition-local
 * sort, full-schema write order, static-partition materialization) are NOT declared here —
 * they live on the connector's {@link org.apache.doris.connector.spi.write.ConnectorWritePlanProvider}
 * instead, surfaced via {@link Connector#getWritePlanProvider()}.</p>
 *
 * <h2>Two resolution scopes</h2>
 *
 * <p>Most of these the engine resolves once per CATALOG, from {@link Connector#getCapabilities()}.
 * Table-scoped capabilities are resolved as the union of the catalog-wide set and that table's own
 * {@link ConnectorTableSchema#getTableCapabilities()} — which is what lets a heterogeneous connector
 * (hive: orc/parquet/text/json/view/hudi in one catalog) admit only the tables that qualify. <b>Every
 * constant below states its scope.</b> Putting a catalog-scoped capability in a table's set is silently
 * ignored, so the distinction is part of the contract, not an implementation detail.</p>
 *
 * <p>The split is not arbitrary. A capability can be table-scoped only if, at the moment the engine asks,
 * (a) there IS a table, and (b) reading that table's cached schema is affordable. Three of the
 * catalog-scoped ones fail (a) — the answer picks the table subclass before the table object exists,
 * or feeds a table-valued function, or gates a CREATE TABLE clause for a table that does not exist yet.
 * Two fail (b): they are consulted from inside table initialization, or in order to decide whether to
 * load metadata at all, so reading the schema cache there would invert the order and force a remote
 * round-trip per table. The remaining ones are catalog-scoped because two call sites must agree, or
 * because no consumer needs the refinement. Widening any of them to table scope is a reviewable change,
 * not a mechanical one.</p>
 */
public enum ConnectorCapability {
    /**
     * Indicates the connector exposes a point-in-time snapshot of a table (MVCC), so its tables can serve
     * time travel and back a materialized view's freshness tracking.
     *
     * <p><b>Scope: catalog-wide only.</b> The engine reads it to choose WHICH TABLE SUBCLASS to instantiate,
     * i.e. strictly before the table object exists; a table-scoped answer would have to come from that
     * table's schema, which cannot be reached without the table.</p>
     */
    SUPPORTS_MVCC_SNAPSHOT,
    /**
     * Indicates the connector exposes per-partition statistics (record count, on-disk size,
     * file count) via {@link ConnectorPartitionListingOps#listPartitions}.
     *
     * <p>{@code SHOW PARTITIONS} renders a rich multi-column result (Partition / PartitionKey /
     * RecordCount / FileSizeInBytes / FileCount) for connectors declaring this capability, instead
     * of the single partition-name column used by connectors that only implement
     * {@code listPartitionNames}.</p>
     *
     * <p><b>Scope: table or catalog.</b> SHOW PARTITIONS resolves this once against the target table
     * and uses that same decision for both rows and column headers.</p>
     */
    SUPPORTS_PARTITION_STATS,
    /**
     * Indicates the connector's tables support background per-column auto-analyze (NDV / min / max /
     * null-count collection) through the generic {@code ExternalAnalysisTask} FULL path.
     *
     * <p>The statistics auto-collector admits a plugin-driven table into the background auto-analyze
     * framework only when its connector declares this (replacing the legacy {@code instanceof
     * IcebergExternalTable} whitelist), and then forces {@code AnalysisMethod.FULL} — sample analyze is
     * unimplemented for external SQL-driven tables ({@code ExternalAnalysisTask.doSample} throws).
     * Row/passthrough connectors that cannot serve per-column statistics (e.g. JDBC, ES) must NOT
     * declare it so they stay excluded.</p>
     *
     * <p><b>Scope: catalog-wide OR per-table.</b> hive declares it per-table for its plain-hive data tables
     * only (legacy gated on the table being plain hive, so an embedded hudi table stays out).</p>
     */
    SUPPORTS_COLUMN_AUTO_ANALYZE,
    /**
     * Indicates the connector's file-scan tables support Top-N lazy materialization: the scan first
     * reads only the ordering/filter columns to locate the Top-N row ids, then materializes the
     * remaining columns for just those rows (via the synthesized {@code GLOBAL_ROWID_COL}).
     *
     * <p>This capability admits file scans without a per-scan check. Connectors whose eligibility
     * depends on the snapshot, projection or readers must declare
     * {@link #SUPPORTS_TOPN_LAZY_MATERIALIZE_WITH_SPLIT_CHECK} instead. Row and passthrough connectors
     * such as JDBC and ES must declare neither capability.</p>
     *
     * <p><b>Scope: catalog-wide OR per-table.</b> hive declares it per-table because eligibility is
     * orc/parquet-only, which it cannot express for a catalog that also holds text/json tables.</p>
     */
    SUPPORTS_TOPN_LAZY_MATERIALIZE,
    /**
     * Enable Top-N lazy materialization only if every selected split supports row lookup.
     * The optimizer calls {@link ConnectorMetadata#canFetchTopNColumnsByRowId} once per candidate scan
     * before pruning columns. For example, a Paimon scan must decline if any split requires merging.
     * A heterogeneous catalog inherits this capability per table from its owning connector.
     */
    SUPPORTS_TOPN_LAZY_MATERIALIZE_WITH_SPLIT_CHECK,
    /**
     * Indicates the connector's table/database properties are user-facing and safe to render in
     * {@code SHOW CREATE TABLE} / {@code SHOW CREATE DATABASE}.
     *
     * <p>The SHOW CREATE TABLE plugin-driven arm renders LOCATION + PROPERTIES (and, when the
     * connector pre-renders them under the {@code show.*} reserved keys, the PARTITION BY / ORDER BY
     * clauses) only for connectors declaring this (replacing the legacy paimon-only engine-name gate).
     * Row/passthrough connectors whose {@code getTableProperties()} returns connection properties
     * <b>including credentials</b> (e.g. JDBC, ES) must NOT declare it, or SHOW CREATE TABLE would leak
     * the connection password — the security control the legacy engine-name gate provided.</p>
     *
     * <p><b>Scope: catalog, or table for delegated CREATE TABLE engines.</b> A gateway may inherit
     * this only from a plugin that declares its properties safe, never from remote table properties.
     * Database properties always require the catalog-wide declaration.</p>
     */
    SUPPORTS_SHOW_CREATE_DDL,
    /**
     * Indicates the connector exposes views as queryable objects distinct from tables.
     *
     * <p>When a connector declares this, a plugin-driven table resolves its {@code isView()} from the
     * connector ({@link ConnectorViewOps#viewExists}) instead of the {@code false} default, the catalog
     * merges the connector's {@link ConnectorViewOps#listViewNames} back into {@code SHOW TABLES} (iceberg
     * subtracts views from {@code listTableNames}), and the read/DML/SHOW CREATE arms treat the object as a
     * view. Connectors with no view concept (e.g. JDBC, ES) must NOT declare it so every table stays
     * {@code isView()==false} and no view round-trips are issued.</p>
     *
     * <p><b>Scope: catalog-wide only.</b> The engine asks this from INSIDE table initialization (resolving
     * {@code isView()} is part of initializing the table) and also while merely listing names. A table-scoped
     * answer would have to be read from that table's cached schema, so every table in every plugin catalog
     * would trigger a schema load just to learn it is not a view — an order inversion that turns a free
     * in-memory check into one remote round-trip per table.</p>
     */
    SUPPORTS_VIEW,
    /**
     * Indicates the connector's file-scan tables support nested-column pruning: a query that reads only some
     * sub-fields of a STRUCT/ARRAY/MAP column reads just those leaves from the data file instead of the whole
     * complex column (read-amplification avoidance).
     *
     * <p>The nereids nested-column-prune probe ({@code LogicalFileScan.supportPruneNestedColumn}) enables it
     * for a plugin-driven table only when its connector declares this (replacing the legacy exact-class
     * {@code IcebergExternalTable} arm). Declaring it says the connector's readers honour a pruned nested type
     * — nothing about HOW the nested access paths are addressed. A connector whose column tree also carries
     * stable field ids declares {@link #SUPPORTS_FIELD_ID_ACCESS_PATH} in addition; one that is matched by
     * NAME (paimon, fluss) declares this alone, and BE resolves its access paths by name. Row/passthrough
     * connectors (e.g. JDBC, ES) declare neither.</p>
     *
     * <p><b>Scope: catalog-wide OR per-table.</b> hive declares it per-table because eligibility is
     * orc/parquet-only; blanket-declaring it for a mixed catalog would be a correctness bug, not just an
     * over-admission — a text/json table cannot be read as a pruned nested type at all.</p>
     */
    SUPPORTS_NESTED_COLUMN_PRUNE,
    /**
     * Indicates the connector carries a stable field id down its whole column tree, so the engine may rewrite
     * a nested access path from field <em>names</em> to those ids.
     *
     * <p>{@code SlotTypeReplacer} performs that rewrite for a plugin-driven scan only when its connector
     * declares this, reading {@code Column.getUniqueId()} / {@code getChildren()} — which the connector
     * populates via {@link ConnectorColumn#withUniqueId} (top level) and
     * {@link ConnectorType#withChildrenFieldIds} (nested). Declaring it WITHOUT those ids rewrites every path
     * segment to {@code "-1"}, which BE matches neither as an id nor as a name, so the pruned leaves read
     * back NULL. It is meaningless without {@link #SUPPORTS_NESTED_COLUMN_PRUNE}, which is what generates the
     * paths in the first place.
     *
     * <p><b>Scope: catalog-wide OR per-table</b>, mirroring {@link #SUPPORTS_NESTED_COLUMN_PRUNE} — the two
     * are resolved together and a delegated (iceberg-on-HMS) table must inherit both or neither.</p>
     */
    SUPPORTS_FIELD_ID_ACCESS_PATH,
    /**
     * Indicates THIS system table is served by an ordinary data reader, so it prunes its nested columns like
     * a data table does.
     *
     * <p>A system table is normally excluded from nested-column pruning
     * ({@code PluginDrivenSysExternalTable.supportsNestedColumnPrune}) whatever its connector declares: a
     * metadata table (e.g. {@code tbl$snapshots}) is served by the JNI metadata reader, which indexes its
     * record by the Doris child position, so a pruned type makes it return a different field's value — and
     * its scan ships no field-id dictionary. But some system tables are the table's own data under another
     * name: fluss's {@code tbl$lake} is the lake half read through the paimon sibling and {@code tbl$log} the
     * log half read through the fluss scanner. Both honour a pruned type and both are as large as the front
     * door, so excluding them costs the read amplification pruning exists to avoid and makes one query answer
     * differently through {@code tbl} than through {@code tbl$lake}.
     *
     * <p><b>Scope: per-table ONLY</b>, and deliberately a capability of its own rather than a reuse of
     * {@link #SUPPORTS_NESTED_COLUMN_PRUNE}. That one answers a question about a DATA table and gets
     * reflected onto delegated schemas ({@code HiveConnectorMetadata.reflectSiblingCapabilities} copies the
     * owning sibling's connector-wide set onto every schema it forwards, system tables included) — reusing it
     * would silently admit an iceberg-on-HMS {@code tbl$snapshots}, which is exactly the reader that cannot
     * take a pruned type. A separate bit can only arrive by a connector naming it on the system table's own
     * {@link ConnectorTableSchema}.
     */
    SUPPORTS_SYS_TABLE_NESTED_COLUMN_PRUNE,
    /**
     * Indicates that this connector's table scans are backed by storage readers that can use extra
     * bare-column predicates for data skipping, such as ORC/Parquet min/max pruning. The planner may
     * then append safety-checked necessary conditions derived from monotonic-function predicates while
     * retaining the original predicate.
     *
     * <p>Row/passthrough connectors such as JDBC and ES must NOT declare this capability. Adding derived
     * predicates to those scans would broaden connector pushdown semantics instead of merely exposing ranges
     * to storage indexes.</p>
     *
     * <p><b>Scope: catalog-wide OR per-table.</b> A heterogeneous connector may declare it only for tables
     * whose scan path supports storage-level predicate pruning.</p>
     */
    SUPPORTS_STORAGE_PREDICATE_PRUNING,
    /**
     * Indicates that the connector can materialize a partitioned table's selected partition view directly from
     * a connector predicate during Nereids partition pruning. The engine defers eager full partition
     * materialization for such tables and asks the connector for the filtered view instead; when the connector
     * cannot apply a predicate it must retain its existing full-list fallback.
     *
     * <p><b>Scope: per-table only.</b> A heterogeneous connector such as Hive can support this for plain HMS
     * tables while delegating sibling table formats to connectors with different partition semantics.</p>
     */
    SUPPORTS_CONNECTOR_PARTITION_PRUNING,
    /**
     * Indicates the connector's external metadata (schema / partitions / snapshot) can be pre-warmed
     * asynchronously by the planner before it takes the internal read lock, rather than loaded lazily
     * during binding.
     *
     * <p>{@code PluginDrivenExternalTable.supportsExternalMetadataPreload} returns true for a plugin-driven
     * table only when its connector declares this (replacing the legacy engine-name {@code "jdbc"} gate), so
     * {@code StatementContext.registerExternalTableForPreload} admits the table into the async pre-load pass
     * (itself opt-in via the {@code enable_preload_external_metadata} session variable, default off). It is a
     * pure planning/lock-latency optimization with no correctness effect: connectors whose metadata reads are
     * cheap or not yet validated for concurrent pre-warming (e.g. ES) simply do not declare it and fall back
     * to synchronous load at binding time.</p>
     *
     * <p><b>Scope: catalog-wide only.</b> Its sole consumer asks it in order to decide whether to load this
     * table's metadata at all, so a table-scoped answer — which lives in that table's cached schema — would
     * mean loading the metadata to find out whether to load the metadata.</p>
     */
    SUPPORTS_METADATA_PRELOAD,
    /**
     * Indicates the connector projects the querying user's per-connection delegated credential (OIDC/JWT/SAML)
     * onto the remote metadata source, so metadata reads are authorized as that user rather than a single shared
     * catalog identity (the Iceberg REST {@code iceberg.rest.session=user} model).
     *
     * <p>This capability gates two behaviors. (a) FE credential injection: {@code ConnectorSessionBuilder.from}
     * copies the user's delegated credential onto the {@link ConnectorSession} ONLY for connectors declaring
     * this, so a JDBC/ES/hive-iceberg session never carries an OIDC token it would never use (least-privilege).
     * (b) Shared-cache bypass: {@code ExternalCatalog.shouldBypassTableNameCache} / {@code ExternalDatabase}
     * skip the catalog+name-keyed (NOT user-keyed) FE metadata caches for a credential-bearing session, so one
     * user's REST-authorized/vended view is never served to another (cross-user leakage). Connectors that
     * authenticate with a single static catalog identity (every non-REST iceberg flavor, JDBC, ES, ...) must
     * NOT declare it. Declared by the iceberg connector only when configured {@code iceberg.rest.session=user}.</p>
     *
     * <p><b>Scope: catalog-wide only.</b> It is a property of how the catalog authenticates, and it is read
     * while BUILDING the session — before any table is named, let alone loaded.</p>
     */
    SUPPORTS_USER_SESSION,
    /**
     * Indicates the connector's file-scan tables support {@code ANALYZE ... WITH SAMPLE} (scale-factor estimation
     * from raw per-file byte sizes via {@link ConnectorStatisticsOps#listFileSizes}, with fe-core doing the
     * Doris-type slot-width math).
     *
     * <p>fe-core admits sampled analyze for a plugin-driven table only when it declares this. A heterogeneous
     * connector (hive) declares it PER-TABLE in getTableSchema for its plain-hive tables only (legacy
     * gated on {@code dlaType==HIVE}), so iceberg/hudi-on-HMS are excluded. Connectors whose {@code doSample} is
     * unimplemented (native iceberg/paimon, JDBC, ES) must NOT declare it so sampled analyze stays rejected at
     * build time.</p>
     *
     * <p><b>Scope: catalog-wide OR per-table.</b></p>
     */
    SUPPORTS_SAMPLE_ANALYZE,
    /**
     * Indicates the connector accepts a create-time write sort order — the {@code CREATE TABLE ... ORDER BY (...)}
     * clause.
     *
     * <p>fe-core admits the ORDER BY write-order clause for a plugin-driven CREATE TABLE only when the target
     * connector declares this (replacing the legacy engine-name {@code iceberg} gate); a create against any target
     * that does not declare it (paimon/hive/maxcompute, and every non-plugin internal-catalog engine) is rejected
     * up front. The declaring connector (iceberg) owns the sort-column validation (existence / sortable type /
     * duplicates) inside its own {@code createTable}. This is a DDL-clause gate and is distinct from the runtime
     * sink trait {@code ConnectorWritePlanProvider.requiresFullSchemaWriteOrder()}, which governs how rows are
     * ordered on the write path, not whether the CREATE TABLE DDL accepts the clause.</p>
     *
     * <p><b>Scope: catalog-wide only.</b> It gates a clause of the statement that CREATES the table, so the
     * table it would be refined against does not exist when the question is asked.</p>
     */
    SUPPORTS_SORT_ORDER,
    /**
     * Indicates the connector accepts {@code VARBINARY} nested in complex types in {@code CREATE TABLE}.
     *
     * <p>fe-core rejects nested VARBINARY for every other target. Top-level VARBINARY is rejected only for
     * OLAP tables, which cannot store it; other connectors validate it themselves. The connector owns the
     * type mapping.</p>
     *
     * <p><b>Scope: catalog-wide only.</b> Like {@link #SUPPORTS_SORT_ORDER}, the table does not exist yet.</p>
     */
    SUPPORTS_NESTED_VARBINARY_TYPES,
    /**
     * Indicates the connector supports {@code ALTER TABLE} column schema-change DDL, including
     * dotted nested paths (e.g. {@code ADD/DROP/RENAME/MODIFY COLUMN s.b}, {@code arr.element},
     * {@code m.value}) and {@code MODIFY COLUMN ... COMMENT}.
     *
     * <p>The nereids {@code AlterTableCommand} column-operation validation admits the Iceberg-style
     * schema-change clause set (nested paths, the {@code MODIFY COLUMN COMMENT} op) for a plugin-driven
     * table only when its connector declares this (replacing the legacy exact-class {@code instanceof
     * IcebergExternalTable} gate). The actual mutation is routed through {@code PluginDrivenExternalCatalog}'s
     * {@code ColumnPath} column-DDL overrides into the connector's {@link ConnectorColumnEvolutionOps} column-evolution
     * ops. Connectors without column schema-change support (JDBC, ES, paimon/maxcompute today) must NOT
     * declare it so their tables reject nested paths at analysis and column DDL stays unsupported.</p>
     *
     * <p><b>Scope: catalog-wide OR per-table.</b> An iceberg-on-HMS table (whose catalog connector is hive)
     * inherits it through the per-table set the gateway reflects from its sibling, exactly like
     * {@link #SUPPORTS_NESTED_COLUMN_PRUNE}.</p>
     */
    SUPPORTS_NESTED_COLUMN_SCHEMA_CHANGE,
    /**
     * Indicates the connector accepts the relation-scoped {@code @options('k'='v', ...)} scan-param
     * clause, whose keys are the SOURCE's own scan-option vocabulary (e.g. paimon's
     * {@code scan.snapshot-id} / {@code scan.mode}).
     *
     * <p>{@code BindRelation} rejects {@code @options} up front for any table whose connector does not
     * declare this. That rejection is REQUIRED, not cosmetic: {@code @options} changes WHICH data a
     * relation reads, and a table type that silently ignored it would answer a historical query with
     * latest data. The declaring connector owns the whole option vocabulary — fe-core never inspects a
     * key — via {@code ConnectorMetadata.resolveTimeTravel(ConnectorTimeTravelSpec.Kind#OPTIONS)}, which
     * validates the keys and resolves them into an immutable pin.</p>
     *
     * <p><b>Scope: catalog-wide OR per-table.</b> Per-table so a connector may honor the clause on its
     * data tables while declining it on the subset of system tables whose readers cannot observe a
     * selected snapshot.</p>
     */
    SUPPORTS_SCAN_PARAM_OPTIONS,
    /**
     * Indicates the connector resolves {@code FOR VERSION AS OF} / {@code FOR TIME AS OF} inside the branch that
     * an {@code @branch('name')} on the same relation names, as in {@code t@branch('dev') FOR VERSION AS OF 2}:
     * for a source whose branches are chains of versions of their own (e.g. Lance).
     *
     * <p>fe-core rejects a relation that carries both a {@code FOR ... AS OF} clause and a scan param, unless the
     * scan param is {@code @branch} and the table's connector declares this; it then hands the connector the
     * snapshot spec qualified with the branch ({@code ConnectorTimeTravelSpec#getBranch}). The rejection is
     * REQUIRED for every other connector: one that did not read the qualifier would answer with a version of
     * its main chain.</p>
     *
     * <p><b>Scope: catalog-wide only.</b> fe-core checks it before reading anything of the table, whose latest
     * schema a relation that selects a branch may not be able to read.</p>
     */
    SUPPORTS_BRANCH_TIME_TRAVEL,
    /**
     * Admits spatial leaves inside ARRAY elements, MAP values and STRUCT fields in column DDL.
     * The connector still validates table format/version and spatial identity before mutations.
     *
     * <p><b>Scope: catalog-wide only.</b> CREATE needs this answer before the target table exists.
     * This does not admit spatial MAP keys, Variant fields, or Doris internal-table storage.</p>
     */
    SUPPORTS_NESTED_SPATIAL_TYPES,
    /**
     * Indicates the connector's column defaults apply to writes only: they are carried by the
     * request-scoped writer schema ({@code ConnectorWritePlanProvider.getWriteColumns}), not by the read
     * schema (e.g. Iceberg {@code write-default}).
     *
     * <p>fe-core then resolves {@code DEFAULT(column)} against the writer schema a statement pinned for its
     * write target: in INSERT VALUES, by name against the target in INSERT ... SELECT, and in the
     * predicates of UPDATE / MERGE on the target. Anywhere else, e.g. in a plain SELECT, {@code
     * DEFAULT(column)} on such a table is rejected instead of answering NULL from the read schema.
     * Connectors whose read schema carries the column defaults (hive) must NOT declare it.</p>
     *
     * <p><b>Scope: catalog-wide OR per-table.</b> An iceberg-on-HMS table inherits it through the per-table
     * set the gateway reflects from its sibling, exactly like {@link #SUPPORTS_NESTED_COLUMN_PRUNE}.</p>
     */
    SUPPORTS_WRITE_ONLY_DEFAULTS,
    /**
     * Indicates the engine reads this catalog's views through {@link ConnectorViewOps#getViewMetadata} and serves
     * SHOW CREATE VIEW for them. For a view read through its SQL representations it picks the representation itself,
     * binds it in the namespace saved in the view, checks the result against the declared columns, and checks the
     * caller's privileges on the relations the view reads (invoker rights). A view whose snapshot carries a stored
     * definition ({@link ConnectorViewMetadata#legacyDefinition()}), such as a traditional Hive view, is analyzed in
     * the catalog and database that hold it and keeps the view-level privilege contract, which then also covers what
     * it reads, views read through representations included. Without the capability the engine keeps the original
     * contract for every view: one {@link ConnectorViewOps#getViewDefinition} per read, analyzed in the catalog and
     * database that hold the view. Only meaningful together with {@link #SUPPORTS_VIEW}.
     *
     * <p><b>Scope: catalog-wide only.</b> It follows the catalog's configuration (Iceberg declares it for
     * {@code iceberg.view.dialect-mode=true}), and the engine needs the answer before it reads any view.</p>
     */
    SUPPORTS_VIEW_METADATA,
    /**
     * Indicates the connector serves {@code ALTER VIEW ... ADD DIALECT} and {@code ALTER VIEW ... MODIFY DIALECT}
     * through {@link ConnectorViewOps#alterViewDialect}: it writes one dialect's SQL into a new version of a view and
     * commits that version only if the view is still at the version the engine validated the SQL against. The engine
     * rejects the statement up front for any catalog that does not declare it, before it analyzes the query. Declaring
     * it says the catalog's commit compares the whole view version, not only the view's identity, so that it does not
     * overwrite a version another engine committed meanwhile; where the catalog's configuration cannot make that
     * comparison atomic, {@link ConnectorViewOps#alterViewDialect} refuses the write. Only meaningful together with
     * {@link #SUPPORTS_VIEW_METADATA}, whose snapshot names the version the engine validates against.
     *
     * <p><b>Scope: catalog-wide only.</b> It follows the catalog's configuration (Iceberg declares it for an HMS
     * catalog with {@code iceberg.view.dialect-mode=true}), and the engine needs the answer before it reads the
     * view.</p>
     */
    SUPPORTS_VIEW_DIALECT_WRITE
}
