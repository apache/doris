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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.cache.ConnectorMetadataCache;
import org.apache.doris.connector.cache.ConnectorTableKey;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.ConnectorTableStatistics;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPosition;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.scan.ConnectorPartitionValues;
import org.apache.doris.connector.spi.scan.ConnectorVectorSearch;
import org.apache.doris.connector.spi.search.ConnectorSearch;
import org.apache.doris.connector.spi.search.ConnectorSearchLazyMaterialization;
import org.apache.doris.connector.spi.search.ConnectorSearchOps;
import org.apache.doris.connector.spi.search.ConnectorSearchRequest;
import org.apache.doris.thrift.THiveTable;
import org.apache.doris.thrift.TTableDescriptor;
import org.apache.doris.thrift.TTableType;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.partition.Partition;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.system.SystemTableLoader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.utils.DateTimeUtils;
import org.apache.paimon.utils.PartitionPathUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * {@link ConnectorMetadata} implementation for Paimon.
 *
 * <p>Phase 1 (metadata-only): supports listing databases and tables,
 * getting table handles, and reading table schema. Scan planning,
 * predicate pushdown, and DML operations remain in fe-core.
 */
public class PaimonConnectorMetadata implements ConnectorMetadata, ConnectorSearchOps {

    private static final Logger LOG = LogManager.getLogger(PaimonConnectorMetadata.class);
    private static final String PAIMON_FILE_PATH_COL = "__paimon_file_path";
    private static final String PAIMON_ROW_POSITION_COL = "__paimon_row_index";

    private final PaimonCatalogOps catalogOps;
    private final PaimonTypeMapping.Options typeMappingOptions;
    private final ConnectorContext context;
    // The connector's own injected catalog property map. Retained to resolve the catalog flavor
    // for the catalog-flavor property gate in createDatabase. This is the same data as
    // session.getCatalogProperties() (the FE injects both from one source), but using the
    // directly-injected map avoids depending on the session being populated and is simpler.
    private final PaimonCatalogProperties catalogProperties;

    // FIX-B-MC2: time-travel schema-at-snapshot memo. Injected by PaimonConnector (the per-catalog,
    // long-lived owner) so the at-snapshot resolve hits across queries. The public 3-arg ctor gives each
    // metadata its OWN fresh memo (no cross-query benefit, but correct) so the ~15 existing construction
    // sites compile unchanged; production goes through the 4-arg ctor with the connector-shared memo.
    private final PaimonSchemaAtMemo schemaAtMemo;

    // FIX-4: per-catalog latest-snapshot-id cache (injected by PaimonConnector, the long-lived owner) so the
    // query-begin pin serves a STABLE snapshot id across queries within the TTL (restores the legacy table
    // cache). The 3-arg / 4-arg ctors give each metadata its OWN disabled cache (ttl=0 => always live) so the
    // existing direct-construction tests compile unchanged; production goes through the 5-arg ctor.
    private final PaimonLatestSnapshotCache latestSnapshotCache;

    // Schema and physical coordinates are one immutable statement value, including for aliases.
    private final Map<PaimonTableHandle, StatementPin> statementPins = new java.util.concurrent.ConcurrentHashMap<>();

    private static final class StatementPin {
        private final long snapshotId;
        private final Optional<PaimonCatalogOps.PaimonSchemaSnapshot> schema;
        private final Map<String, String> coordinates;

        private StatementPin(long snapshotId, Optional<PaimonCatalogOps.PaimonSchemaSnapshot> schema,
                Map<String, String> coordinates) {
            this.snapshotId = snapshotId;
            this.schema = schema;
            this.coordinates = Collections.unmodifiableMap(new HashMap<>(coordinates));
        }

        private long schemaId() {
            return schema.map(PaimonCatalogOps.PaimonSchemaSnapshot::schemaId).orElse(-1L);
        }
    }

    // PERF-06: cross-query DERIVED partition-view cache A (generic ConnectorMetadataCache), injected by the
    // owning PaimonConnector; null = no cross-query derived layer (the convenience/test ctors used by ~15
    // existing direct-construction tests pass null). Layered ABOVE the raw remote catalogOps.listPartitions
    // call: a hit skips both the derived-view BUILD (collectPartitions) and the remote round-trip, keyed by
    // (db, table, snapshotId, schemaId). Consumed by both partition-enumeration hooks (listPartitions,
    // listPartitionNames) via the shared cachedPartitions collector -- paimon does not
    // override getMvccPartitionView (see ConnectorMetadata's default), so the generic MTMV model already uses
    // listPartitions for its LIST/timestamp partition view.
    private final ConnectorMetadataCache<List<ConnectorPartitionInfo>> partitionViewCache;

    public PaimonConnectorMetadata(PaimonCatalogOps catalogOps, PaimonCatalogProperties properties,
            ConnectorContext context) {
        this(catalogOps, properties, context, new PaimonSchemaAtMemo(PaimonSchemaAtMemo.DEFAULT_MAX_SIZE));
    }

    PaimonConnectorMetadata(PaimonCatalogOps catalogOps, PaimonCatalogProperties properties,
            ConnectorContext context, PaimonSchemaAtMemo schemaAtMemo) {
        this(catalogOps, properties, context, schemaAtMemo, new PaimonLatestSnapshotCache(0L, 1));
    }

    /** Convenience ctor without the PERF-06 derived partition-view cache (null -> listPartitions always live). */
    PaimonConnectorMetadata(PaimonCatalogOps catalogOps, PaimonCatalogProperties properties,
            ConnectorContext context, PaimonSchemaAtMemo schemaAtMemo,
            PaimonLatestSnapshotCache latestSnapshotCache) {
        this(catalogOps, properties, context, schemaAtMemo, latestSnapshotCache, null);
    }

    /**
     * Full ctor used by {@link PaimonConnector#getMetadata}, adding the PERF-06 derived partition-view cache
     * (cache A): {@code partitionViewCache} memoizes {@link #listPartitions}'s built
     * {@code List<ConnectorPartitionInfo>}, keyed by {@code (db, table, snapshotId, schemaId)}. {@code null}
     * for the convenience/test ctors (no cross-query derived layer -&gt; compute directly every call).
     */
    PaimonConnectorMetadata(PaimonCatalogOps catalogOps, PaimonCatalogProperties properties,
            ConnectorContext context, PaimonSchemaAtMemo schemaAtMemo,
            PaimonLatestSnapshotCache latestSnapshotCache,
            ConnectorMetadataCache<List<ConnectorPartitionInfo>> partitionViewCache) {
        this.catalogOps = catalogOps;
        this.typeMappingOptions = buildTypeMappingOptions(properties);
        this.context = context;
        this.catalogProperties = properties;
        this.schemaAtMemo = schemaAtMemo;
        this.latestSnapshotCache = latestSnapshotCache;
        this.partitionViewCache = partitionViewCache;
    }

    @Override
    public ConnectorSearch prepareSearch(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorSearchRequest request) {
        PaimonSearchArguments arguments = new PaimonSearchArguments(request);
        ConnectorMvccSnapshot snapshot = arguments.timeTravel
                .map(spec -> resolveTimeTravel(session, handle, spec))
                .orElseGet(() -> beginQuerySnapshot(session, handle))
                .orElseThrow(() -> new DorisConnectorException("Cannot resolve vector_search snapshot"));
        PaimonTableHandle pinned = (PaimonTableHandle) applySnapshot(session, handle, snapshot);
        // A search is scanned through its opaque handle, without a source CatalogRelation carrying the pin.
        // Retain the resolved schema as well as the data fence, including for explicit time travel.
        // Keep tag selectors: the tag can outlive its original snapshot file.
        pinned = pinned.withScanOptions(PaimonScanParams.pinSearchSchema(
                pinned.getScanOptions(), snapshot.getSchemaId()));
        List<ConnectorColumn> columns = new ArrayList<>(getTableSchema(session, pinned, snapshot).getColumns());
        columns.removeIf(column -> !column.isVisible());
        if (columns.stream().anyMatch(column -> "_distance".equalsIgnoreCase(column.getName()))) {
            throw new DorisConnectorException("vector_search output column '_distance' is reserved");
        }
        columns.add(new ConnectorColumn("_distance", ConnectorType.of("FLOAT"), null, false, null));
        ConnectorVectorSearch vector = prepareVectorSearch(session, pinned,
                new ConnectorVectorSearch(arguments.request, "_distance", true, Optional.empty()));
        return new ConnectorSearch(pinned, columns, arguments.topK, arguments.offset,
                ConnectorSearchLazyMaterialization.NONE, arguments.engineFilter(), Optional.of(vector), false);
    }

    @Override
    public ConnectorSearch applyFilter(ConnectorSession session, ConnectorSearch search, ConnectorExpression filter) {
        ConnectorVectorSearch vector = search.getVectorSearch().get();
        return search.withVectorSearch(prepareVectorSearch(session, search.getScanHandle(),
                new ConnectorVectorSearch(vector.getRequest(), vector.getDistanceColumn(), true, Optional.of(filter))));
    }

    private ConnectorVectorSearch prepareVectorSearch(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorVectorSearch vector) {
        return new PaimonScanPlanProvider(catalogProperties, catalogOps, context, schemaAtMemo)
                .prepareVectorSearch(session, handle, vector, session.getBackendCapabilities())
                .orElseThrow(() -> new DorisConnectorException(
                        "vector_search is not supported for this table, metric, reader or prefilter"));
    }

    @Override
    public ConnectorTransaction beginTransaction(ConnectorSession session) {
        return new PaimonConnectorTransaction(session.allocateTransactionId(), context);
    }

    @Override
    public void validateStaticPartitionColumns(ConnectorSession session, ConnectorTableHandle handle,
            List<String> staticPartitionColumnNames) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        Set<String> partitionNames = new HashSet<>();
        for (String name : paimonHandle.getPartitionKeys()) {
            partitionNames.add(name.toLowerCase(java.util.Locale.ROOT));
        }
        for (String name : staticPartitionColumnNames) {
            if (!partitionNames.contains(name.toLowerCase(java.util.Locale.ROOT))) {
                throw new DorisConnectorException("Column '" + name
                        + "' is not a partition column of Paimon table");
            }
        }
    }

    @Override
    public void validateWritePartitionNames(ConnectorSession session, ConnectorTableHandle handle,
            List<String> partitionNames) {
        if (!partitionNames.isEmpty()) {
            throw new DorisConnectorException("Paimon tables do not support PARTITION name lists; "
                    + "use PARTITION (key = value) for static partitions or omit PARTITION "
                    + "for dynamic partition overwrite");
        }
    }

    @Override
    public List<String> listDatabaseNames(ConnectorSession session) {
        // M-11: wrap the remote read in executeAuthenticated so the FE-injected Kerberos UGI applies (legacy
        // PaimonMetadataOps.listDatabaseNames wrapped it too). On failure, rethrow with the catalog name exactly
        // as legacy PaimonMetadataOps did (R3) — swallowing to an empty list would mask a transient metastore
        // failure as "zero databases" and diverges from every other connector (all propagate). Read-vs-DDL
        // parity (D-052).
        try {
            return context.executeAuthenticated(() -> catalogOps.listDatabases());
        } catch (Exception e) {
            throw new RuntimeException(
                    "Failed to list databases names, catalog name: " + context.getCatalogName(), e);
        }
    }

    @Override
    public boolean databaseExists(ConnectorSession session, String dbName) {
        // M-11: wrap the remote read in executeAuthenticated (D-052). DatabaseNotExistException is
        // caught INSIDE the lambda: under Kerberos UGI.doAs would otherwise wrap the checked
        // exception in UndeclaredThrowableException, so an outer catch would not match.
        try {
            return context.executeAuthenticated(() -> {
                try {
                    catalogOps.getDatabase(dbName);
                    return true;
                } catch (Catalog.DatabaseNotExistException e) {
                    return false;
                }
            });
        } catch (Exception e) {
            throw new DorisConnectorException(
                    "Failed to check Paimon database existence " + dbName + ": " + e.getMessage(), e);
        }
    }

    @Override
    public List<String> listTableNames(ConnectorSession session, String dbName) {
        // M-11: wrap the remote read in executeAuthenticated (D-052). DatabaseNotExistException is
        // caught INSIDE the lambda (Kerberos UGI.doAs would wrap it otherwise); other failures fall
        // to the outer catch, preserving the original empty-list-on-error behavior.
        try {
            return context.executeAuthenticated(() -> {
                try {
                    return catalogOps.listTables(dbName);
                } catch (Catalog.DatabaseNotExistException e) {
                    LOG.warn("Database does not exist: {}", dbName);
                    return Collections.<String>emptyList();
                }
            });
        } catch (Exception e) {
            LOG.warn("Failed to list tables in database: {}", dbName, e);
            return Collections.emptyList();
        }
    }

    @Override
    public Optional<ConnectorTableHandle> getTableHandle(
            ConnectorSession session, String dbName, String tableName) {
        Identifier identifier = Identifier.create(dbName, tableName);
        // M-11: wrap the remote getTable in executeAuthenticated (D-052). TableNotExistException is
        // caught INSIDE the lambda (Kerberos UGI.doAs would wrap it otherwise) and yields an empty
        // handle, exactly as before; the trailing handle build is pure (no remote call).
        try {
            return context.executeAuthenticated(() -> {
                Table table;
                try {
                    table = catalogOps.getTable(identifier);
                } catch (Catalog.TableNotExistException e) {
                    return Optional.<ConnectorTableHandle>empty();
                }
                List<String> partitionKeys = table.partitionKeys();
                List<String> primaryKeys = table.primaryKeys();
                PaimonTableHandle handle = new PaimonTableHandle(
                        dbName, tableName,
                        partitionKeys != null ? partitionKeys : Collections.emptyList(),
                        primaryKeys != null ? primaryKeys : Collections.emptyList());
                handle.setPaimonTable(table);
                return Optional.<ConnectorTableHandle>of(handle);
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to get Paimon table handle: " + dbName + "." + tableName, e);
        }
    }

    @Override
    public ConnectorTableSchema getTableSchema(
            ConnectorSession session, ConnectorTableHandle handle) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        // resolveTable branches on isSystemTable() to pick the 4-arg sys Identifier vs the 2-arg
        // base Identifier on a transient-table-null reload, so a sys handle reads its OWN rowType.
        Table table = resolveTable(paimonHandle);
        // For a non-system data table, read the LATEST schema from the connector's schema manager, NOT the cached
        // Table's rowType(): paimon's CachingCatalog returns a Table instance whose rowType() is FROZEN at load
        // time, while an external ALTER ADD COLUMNS bumps the schema file (new schema id) WITHOUT a new snapshot —
        // so rowType() (and the latest snapshot's schemaId) stay behind while schemaManager().latest() advances.
        // The latest schema is the one pinned with the latest snapshot (latestPin), which a query binds too, so
        // DESC (served from this read through the FE schema cache) and a query agree until the pin is reloaded or
        // REFRESH invalidates it; it is read live on a miss and always when caching is off (ttl-second=0), which
        // keeps legacy PaimonExternalTable parity for a no-cache catalog. partitionKeys/primaryKeys also come from
        // that schema (parity with the at-snapshot path; the handle's keys were built from the stale cached
        // table). It is empty for a non-DataTable backend (e.g. FormatTable) or a schema-less table -> fall back
        // to rowType(). System tables (isSystemTable()) always keep their synthetic rowType() (no schema-version
        // history; some are not DataTable). Sharing buildTableSchema with the at-snapshot path keeps the two from
        // drifting.
        if (!paimonHandle.isSystemTable()) {
            Optional<PaimonCatalogOps.PaimonSchemaSnapshot> latest = latestPin(paimonHandle).schema;
            if (latest.isPresent()) {
                PaimonCatalogOps.PaimonSchemaSnapshot schema = latest.get();
                return buildTableSchema(
                        paimonHandle, table, schema.schemaId(), schema.fields(),
                        schema.partitionKeys(),
                        schema.primaryKeys(),
                        true);
            }
        }
        return buildTableSchema(
                paimonHandle, table, -1L, table.rowType().getFields(),
                paimonHandle.getPartitionKeys(),
                table.primaryKeys(),
                !paimonHandle.isSystemTable());
    }

    /**
     * Returns the schema AS OF {@code snapshot.getSchemaId()} (the pinned schema version, for
     * time-travel reads under schema evolution). Falls back to the LATEST schema
     * ({@link #getTableSchema(ConnectorSession, ConnectorTableHandle)}) when there is no pinned
     * schema id (null snapshot or {@code schemaId < 0}), which also covers system tables (their
     * synthetic rowType is their own and has no schema-version history).
     *
     * <p>When a pinned schema id IS present, the schema at that version is resolved through the
     * {@link PaimonCatalogOps#schemaAt} seam and mapped with the SAME field mapping AND the same
     * {@code partition_columns}/{@code primary_keys} property emission as the latest path (via the
     * shared {@link #buildTableSchema}). Unlike the latest path, the partition keys come from the
     * RESOLVED historical schema (not the handle), because under schema evolution the partition set
     * may itself differ at the pinned version — mirroring legacy {@code initSchema(schemaId)}, which
     * read {@code tableSchema.partitionKeys()} of the pinned schema.
     */
    @Override
    public ConnectorTableSchema getTableSchema(
            ConnectorSession session, ConnectorTableHandle handle,
            ConnectorMvccSnapshot snapshot) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        if (paimonHandle.isSystemTable()) {
            return systemTableSchemaAt(session, paimonHandle, snapshot);
        }
        if (snapshot == null || snapshot.getSchemaId() < 0) {
            return getTableSchema(session, handle);
        }
        long schemaId = snapshot.getSchemaId();
        // Resolve the table AT the snapshot's identity: applySnapshot routes a @branch read's
        // CoreOptions.BRANCH sentinel to withBranch, so schemaAt reads the branch's OWN schema dir
        // (.../branch/branch-<name>/schema/schema-<id>) rather than the base table's. Mirrors the
        // apply-before-resolve already in getTableStatistics(3-arg) / getPartitions. For a version/tag/time
        // pin (no branch sentinel) applySnapshot only threads scan options resolveTable ignores, so the
        // resolved table -- and its schemaAt read -- is byte-for-byte unchanged.
        PaimonTableHandle pinned = (PaimonTableHandle) applySnapshot(session, paimonHandle, snapshot);
        Table table = resolveTable(pinned);
        // Branch identity must be applied before consulting either statement or historical schemas.
        PaimonCatalogOps.PaimonSchemaSnapshot schema = schemaForPin(pinned, table, schemaId);
        return buildTableSchema(
                pinned, table, schemaId, schema.fields(),
                schema.partitionKeys(),
                schema.primaryKeys(),
                true);
    }

    /**
     * The schema of a SYSTEM table AS OF {@code snapshot}.
     *
     * <p>A metadata view has no schema-version history, so there is nothing for {@code schemaAt} to read —
     * its schema IS its own {@code rowType()}. But several views DERIVE that rowType from the base table
     * ({@code $audit_log} = {@code rowkind} + the base rowType, plus {@code $ro} / {@code $binlog}), so it
     * follows whichever snapshot the pin selected. Resolve the view with the pin's options applied and map
     * THAT — the same {@code Table.copy} the scan path performs in
     * {@code PaimonScanPlanProvider.resolveScanTable}. Going through {@code schemaAt} instead would return
     * the BASE table's historical fields and drop the view's own columns.
     *
     * <p>Without this arm the view's schema was bound from LATEST while the scan read the pinned snapshot:
     * a column dropped/renamed after the pin failed to bind at all
     * ({@code $audit_log@options('scan.tag-name'=...)} -> "Unknown column"), and — worse — a column whose
     * TYPE changed bound silently at the wrong type. A pin-free call ({@code snapshot == null}, or one
     * carrying no scan options) leaves {@code applySnapshot} a no-op and degrades byte-for-byte to the
     * 2-arg system-table path.
     */
    private ConnectorTableSchema systemTableSchemaAt(ConnectorSession session,
            PaimonTableHandle paimonHandle, ConnectorMvccSnapshot snapshot) {
        Table table = resolveSystemTableAt(session, paimonHandle, snapshot);
        return buildTableSchema(
                paimonHandle, table, -1L, table.rowType().getFields(),
                paimonHandle.getPartitionKeys(),
                table.primaryKeys(),
                false);
    }

    /**
     * The SYSTEM table resolved with {@code snapshot}'s scan options layered on — the metadata-side twin of
     * {@code PaimonScanPlanProvider.resolveScanTable}, so the schema the query binds and the columns the
     * scan reads come from the SAME view instance. A null snapshot, or one carrying no {@code @options} pin,
     * leaves the resolution byte-for-byte identical to the un-pinned path.
     */
    private Table resolveSystemTableAt(ConnectorSession session,
            PaimonTableHandle paimonHandle, ConnectorMvccSnapshot snapshot) {
        PaimonTableHandle pinned = snapshot == null
                ? paimonHandle
                : (PaimonTableHandle) applySnapshot(session, paimonHandle, snapshot);
        Map<String, String> scanOptions = pinned.getScanOptions();
        if (PaimonScanParams.preservesBoundSchema(scanOptions) || PaimonScanParams.isOptionsPin(scanOptions)) {
            // Schema-derived wrappers must be built over the bound source before exposing their fields.
            return new PaimonScanPlanProvider(catalogProperties, catalogOps, context).resolveScanTable(pinned);
        }
        return resolveTable(pinned);
    }

    /**
     * Maps paimon {@code fields} to Doris columns and emits the {@code partition_columns} /
     * {@code primary_keys} schema properties exactly the way the latest path always has. Factored
     * out so the latest path and the at-snapshot path ({@link #getTableSchema(ConnectorSession,
     * ConnectorTableHandle, ConnectorMvccSnapshot)}) share ONE mapping and cannot drift.
     */
    private ConnectorTableSchema buildTableSchema(PaimonTableHandle handle, Table table, long schemaId,
            List<DataField> fields, List<String> partitionKeys, List<String> primaryKeys,
            boolean appendDataFileMetadataColumns) {
        rejectMetadataColumnCollisions(fields);
        List<ConnectorColumn> columns = mapFields(fields, primaryKeys);
        if (appendDataFileMetadataColumns) {
            columns.add(new ConnectorColumn(PAIMON_FILE_PATH_COL, ConnectorType.of("STRING"),
                    "Paimon raw data file path", false, null, false).invisible());
            columns.add(new ConnectorColumn(PAIMON_ROW_POSITION_COL, ConnectorType.of("BIGINT"),
                    "Paimon physical row position", false, null, false).invisible());
        }

        // LinkedHashMap so the table-options order (used by SHOW CREATE TABLE's PROPERTIES) is
        // deterministic across runs.
        Map<String, String> schemaProps = new LinkedHashMap<>();
        // D-046: surface the paimon table options (path, file.format, write-only, ...) so SHOW
        // CREATE TABLE can render LOCATION + PROPERTIES with legacy parity. Mirrors legacy
        // PaimonExternalTable.getTableProperties() = coreOptions().toMap() (+ injected primary-key).
        // System tables are not DataTable (legacy getTableProperties returns empty for them), so
        // the coreOptions() / "path" surface is guarded the same way. "path" is already a key inside
        // coreOptions().toMap(), which the fe-core LOCATION render reads. These are plain string keys
        // (no fe-core dependency); the fe-core consumer filters out the schema-control keys below.
        if (table instanceof DataTable) {
            schemaProps.putAll(((DataTable) table).coreOptions().toMap());
            if (primaryKeys != null && !primaryKeys.isEmpty()) {
                schemaProps.put(CoreOptions.PRIMARY_KEY.key(), String.join(",", primaryKeys));
            }
        }
        if (partitionKeys != null && !partitionKeys.isEmpty()) {
            // Emit "partition_columns" (NOT "partition_keys"): the generic fe-core consumer
            // PluginDrivenExternalTable.initSchema reads "partition_columns" — keying it under
            // "partition_keys" left the FE treating paimon as non-partitioned. Mirrors MaxCompute.
            // #65094 read-path alignment: column names are case-preserved above (mapFields/getColumnHandles
            // use bare .name()), and PluginDrivenExternalTable.initSchema matches each partition_columns
            // entry against those column names via a case-sensitive byName lookup (paimon does not override
            // fromRemoteColumnName), so the entries carry the SAME case as the columns to keep the two sides
            // matchable (a mixed-case paimon partition key would otherwise be silently missed and the table
            // treated as non-partitioned).
            schemaProps.put(ConnectorTableSchema.PARTITION_COLUMNS_KEY, String.join(",", partitionKeys));
        }
        Set<ConnectorCapability> capabilities = supportsNestedPruning(handle, table, schemaId, fields)
                ? Set.of(ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE) : Collections.emptySet();
        return new ConnectorTableSchema(handle.getTableName(), columns, "PAIMON", schemaProps, capabilities);
    }

    private boolean supportsNestedPruning(PaimonTableHandle handle, Table table, long schemaId,
            List<DataField> fields) {
        // JNI adds absent ordering columns, but does not restore missing children of
        // a projected sequence or reducer input. This also matters on schema zero.
        if (table instanceof FileStoreTable source) {
            if (PaimonTableDecorators.unwrapToFallbackOrBase(source) instanceof FallbackReadFileStoreTable) {
                return false;
            }
            if (!source.primaryKeys().isEmpty()) {
                // A rename updates live sequence.field, but a pinned scan restores
                // the historical name. Do not prune its comparison inputs by live names.
                if (schemaId != source.schema().id()) {
                    return false;
                }
                CoreOptions options = source.coreOptions();
                List<String> sequence = options.sequenceField();
                boolean reduction = options.mergeEngine() == CoreOptions.MergeEngine.AGGREGATE
                        || options.mergeEngine() == CoreOptions.MergeEngine.PARTIAL_UPDATE;
                for (DataField field : fields) {
                    if (field.type().is(DataTypeFamily.CONSTRUCTED)
                            && (reduction || sequence.contains(field.name()))) {
                        return false;
                    }
                }
            }
        }
        if (schemaId == 0 || handle.isSystemTable()) {
            return true;
        }
        // When every projected child is absent from an old file, both SDKs return a NULL
        // parent, losing even array offsets and map keys. Renames preserve the original IDs.
        try {
            Set<Integer> nestedIds = new HashSet<>();
            fields.forEach(field -> field.type().collectFieldIds(nestedIds));
            if (nestedIds.isEmpty()) {
                return true;
            }
            if (schemaId < 0) {
                return false;
            }
            PaimonCatalogOps.PaimonSchemaSnapshot initial = schemaAtMemo.getOrLoad(handle, 0L,
                    () -> readMetadataAuthenticated(() -> catalogOps.schemaAt(table, 0L)));
            if (initial == null || initial.schemaId() != 0) {
                return false;
            }
            Set<Integer> originalIds = new HashSet<>();
            initial.fields().forEach(field -> field.type().collectFieldIds(originalIds));
            return originalIds.containsAll(nestedIds);
        } catch (RuntimeException e) {
            LOG.debug("Cannot verify nested field IDs for Paimon table {}", handle.getTableName(), e);
            return false;
        }
    }

    // ==================== E7: System Tables ====================

    /**
     * Lists the system-table names paimon exposes. Connector-global: legacy
     * {@code PaimonSysTable.SUPPORTED_SYS_TABLES} is built once from
     * {@code SystemTableLoader.SYSTEM_TABLES} and applies to every paimon table, so this returns
     * the same SDK list for any base handle (a defensive unmodifiable copy of the bare names,
     * no {@code "$"} prefix).
     */
    @Override
    public List<String> listSupportedSysTables(ConnectorSession session,
            ConnectorTableHandle baseTableHandle) {
        return Collections.unmodifiableList(new ArrayList<>(SystemTableLoader.SYSTEM_TABLES));
    }

    /**
     * Resolves a handle for the named system table of {@code baseTableHandle}, or empty when
     * paimon does not expose {@code sysName} (case-insensitive, per legacy
     * {@code shouldForceJniForSystemTable}'s {@code equalsIgnoreCase} use) or the base table no
     * longer exists.
     *
     * <p>The system {@link Table} is loaded through the EXISTING {@link PaimonCatalogOps#getTable}
     * seam by constructing the 4-arg sys {@link Identifier}
     * {@code new Identifier(db, table, "main", sysName)} — no new seam method is needed because
     * {@code CatalogBackedPaimonCatalogOps.getTable} passes the Identifier through to
     * {@code catalog.getTable(identifier)} unchanged, and paimon's catalog dispatches to the
     * system table when the Identifier carries a system-table name. The branch is HARDCODED
     * {@code "main"}: non-"main" branch system tables are unsupported (legacy parity, see
     * {@code PaimonSysExternalTable#getSysPaimonTable}).
     *
     * <p>{@code forceJni} mirrors legacy {@code PaimonScanNode.shouldForceJniForSystemTable}: only
     * {@code binlog} / {@code audit_log} / {@code row_tracking} are NAME-forced to the JNI reader (the
     * {@link PaimonScanParams#requiresPaimonReader} set). Other sys tables ("ro", metadata tables) are NOT
     * force-forced here; their JNI-vs-native routing is decided at scan time by split type (T19), so this
     * must not over-force.
     */
    @Override
    public Optional<ConnectorTableHandle> getSysTableHandle(ConnectorSession session,
            ConnectorTableHandle baseTableHandle, String sysName) {
        PaimonTableHandle base = (PaimonTableHandle) baseTableHandle;
        // Null-safe: a null/unknown sysName is "this connector does not expose that sys table"
        // (Optional.empty per the Javadoc contract), NOT an NPE/exception.
        if (!isSupportedSysTable(sysName)) {
            return Optional.empty();
        }
        // Normalize to lowercase for handle identity parity with legacy: SysTable renders the suffix
        // as "$" + sysTableName.toLowerCase(), so t$BINLOG and t$binlog must be the SAME handle
        // (identical equals/hashCode/toString and the same sys Identifier). The support check above
        // stays case-insensitive; only the canonical stored name is lowercased.
        String sys = sysName.toLowerCase(java.util.Locale.ROOT);
        // Build the wrapper over the base Table this handle ALREADY carries, exactly the way the
        // Paimon catalog builds it ({@code CatalogUtils#createSystemTable}), and keep that base on
        // the sys handle. Loading the wrapper from the catalog instead would give it its own schema
        // generation, independent of any base a consumer resolves later: the FE would then plan on
        // one generation while PaimonScanPlanProvider serializes to the BE a system table rebuilt
        // over the other one, and a system table whose row type follows the base schema
        // ($audit_log, $binlog, $ro) could reach the BE without the columns the FE asked for.
        //
        // Strictly the ALREADY-RESOLVED reference, never a reload: getTableHandle stashes it one
        // call earlier (PluginDrivenSysExternalTable#resolveConnectorTableHandle resolves the base
        // handle immediately before this), so the normal path needs no round-trip. Resolving it
        // here instead would enter the authenticator a second time and would turn a missing base
        // table into a thrown RuntimeException rather than this method's Optional.empty() contract.
        //
        // ReadOptimizedTable builds its two-branch FallbackReadScan only when its immediate
        // wrapped object is the fallback pair. Keep that pair directly under the system wrapper.
        Table baseTable = base.getPaimonTable();
        FileStoreTable sysBase = baseTable instanceof FileStoreTable
                ? PaimonTableDecorators.unwrapToFallbackOrBase((FileStoreTable) baseTable)
                : null;
        Table sysTable = sysBase == null ? null : SystemTableLoader.load(sys, sysBase);
        if (sysTable == null) {
            // Not a file store table (format / object table): let the catalog decide.
            // M-11: wrap the remote getTable in executeAuthenticated (D-052). TableNotExistException is
            // caught INSIDE the lambda (Kerberos UGI.doAs would wrap it otherwise) and signalled out as a
            // null Table so this method can still short-circuit to Optional.empty().
            Identifier sysId = new Identifier(
                    base.getDatabaseName(), base.getTableName(), "main", sys);
            try {
                sysTable = context.executeAuthenticated(() -> {
                    try {
                        return catalogOps.getTable(sysId);
                    } catch (Catalog.TableNotExistException e) {
                        return null;
                    }
                });
            } catch (Exception e) {
                throw new RuntimeException("Failed to load Paimon system table: " + sysId, e);
            }
            if (sysTable == null) {
                return Optional.empty();
            }
            sysBase = null;
        }
        // #65984 widened the name-forced set to include row_tracking: like binlog/audit_log its rows
        // are materialized by the paimon reader itself, so the native reader would return wrong rows.
        // Single source of truth with the sys-table capability matrix (PaimonScanParams).
        boolean forceJni = PaimonScanParams.requiresPaimonReader(sys);
        PaimonTableHandle handle = PaimonTableHandle.forSystemTable(
                base.getDatabaseName(), base.getTableName(), sys, forceJni);
        handle.setPaimonTable(sysTable);
        handle.setSysBaseTable(sysBase);
        // Validation must retain the decorated relation generation, while sysBaseTable intentionally
        // keeps the undecorated FileStoreTable used to rebuild the wrapper for the backend.
        handle.setSystemTableSource(baseTable);
        return Optional.of(handle);
    }

    private static boolean isSupportedSysTable(String sysName) {
        if (sysName == null) {
            return false;
        }
        for (String supported : SystemTableLoader.SYSTEM_TABLES) {
            if (supported.equalsIgnoreCase(sysName)) {
                return true;
            }
        }
        return false;
    }

    // ==================== E5: MVCC Snapshots / Time Travel ====================

    /**
     * Returns the query-begin MVCC pin: the table's LATEST snapshot, used as the consistent version
     * for every read of {@code handle} in this query (mirrors legacy
     * {@code PaimonExternalTable.getPaimonSnapshotCacheValue} using {@code latestSnapshot().id()}).
     *
     * <p>System tables MUST NOT expose MVCC (they are synthetic metadata views; pinning them to a
     * data snapshot is meaningless — see also the T19 scan-node fail-loud guard), so a sys handle
     * returns {@link Optional#empty()}.
     *
     * <p>An EMPTY table (no snapshot yet) returns a snapshot whose id is the legacy
     * {@code INVALID_SNAPSHOT_ID} (-1), NOT {@link Optional#empty()}: empty here means "no MVCC
     * support", but paimon DOES support MVCC, so the connector still pins (legacy seeded -1 and only
     * overwrote it when {@code latestSnapshot().isPresent()}).
     */
    @Override
    public Optional<ConnectorMvccSnapshot> beginQuerySnapshot(
            ConnectorSession session, ConnectorTableHandle handle) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        if (paimonHandle.isSystemTable()) {
            return Optional.empty();
        }
        // FIX-4: serve the latest snapshot id and schema id through the per-catalog cache so the with-cache
        // catalog pins a STABLE pair across queries (an external write or schema change made after the pin is
        // invisible until the entry is refreshed or REFRESH TABLE/CATALOG invalidates it). The live read runs only
        // on a miss; when caching is disabled (ttl-second=0, the no-cache catalog) it runs every call.
        StatementPin pin = latestStatementPin(paimonHandle);
        return Optional.of(partitionSnapshot(pin.snapshotId, pin.schemaId(), pin.coordinates));
    }

    /**
     * Pins a statement to the latest pin of its table. A cached pin can outlive the files it names: another engine
     * dropped the table and created it again, or the pinned snapshot expired. A new statement then drops everything
     * cached for the table and pins its current state, or every retry would fail on the same pin until it is
     * reloaded (with ttl-second=-1, until REFRESH). A statement that is pinned already keeps its pin, so a table
     * replaced while it runs still fails it.
     */
    private StatementPin latestStatementPin(PaimonTableHandle handle) {
        try {
            return pinLatest(handle);
        } catch (RuntimeException e) {
            if (!PaimonSchemaPin.isOutdated(e)) {
                throw e;
            }
            latestSnapshotCache.invalidate(Identifier.create(handle.getDatabaseName(), handle.getTableName()));
            // The handle can hold the replaced table object as well. Only loading by name tells a dropped table from
            // an empty one.
            handle.setPaimonTable(null);
            Table current = resolveTable(handle);
            if (!handle.getPartitionKeys().equals(current.partitionKeys())) {
                throw PaimonSchemaPin.changed(e);
            }
            handle.setPaimonTable(current);
            return pinLatest(handle);
        }
    }

    private StatementPin pinLatest(PaimonTableHandle handle) {
        PaimonLatestSnapshotCache.LatestPin latest = latestPin(handle);
        return statementPin(handle, resolveTable(handle), latest.snapshotId, () -> latest.schema);
    }

    private ConnectorMvccSnapshot partitionSnapshot(long snapshotId, long schemaId, Map<String, String> coordinates) {
        ConnectorMvccSnapshot.Builder snapshot = ConnectorMvccSnapshot.builder().snapshotId(snapshotId)
                .schemaId(schemaId).retainSchema(schemaId >= 0);
        if (!coordinates.isEmpty()) {
            snapshot.properties(coordinates)
                    .properties(PaimonScanParams.pinOptionsToSnapshot(Collections.emptyMap(), snapshotId));
            // A REST partition endpoint may list only the current partitions, independent of the pinned copy.
            if (!PaimonCatalogProperties.REST.equals(catalogProperties.getFlavor())) {
                snapshot.partitionValuesFingerprint(PaimonSchemaPin.fingerprint(coordinates));
            }
        }
        return snapshot.build();
    }

    /**
     * The latest pin of a table, served by {@link #latestSnapshotCache}: read live on a miss, and on every call when
     * caching is off (ttl-second=0).
     */
    private PaimonLatestSnapshotCache.LatestPin latestPin(PaimonTableHandle handle) {
        Identifier identifier = Identifier.create(handle.getDatabaseName(), handle.getTableName());
        return latestSnapshotCache.getOrLoad(identifier,
                () -> readMetadataAuthenticated(() -> readLatestPin(catalogOps, resolveTable(handle))));
    }

    /**
     * Reads a table's latest snapshot id, then its latest schema. The schema is read second, so it is never older
     * than the one the snapshot was written with; it can be newer (a schema change without a new snapshot), which
     * a query reads the snapshot's data files with. Shared by a query's miss and the cache's background refresh
     * ({@code PaimonConnector#loadLatestPin}).
     */
    static PaimonLatestSnapshotCache.LatestPin readLatestPin(PaimonCatalogOps catalogOps, Table table) {
        long snapshotId = catalogOps.latestSnapshotId(table).orElse(-1L);
        return new PaimonLatestSnapshotCache.LatestPin(snapshotId, catalogOps.latestSchema(table));
    }

    @Override
    public ConnectorMvccSnapshot restorePartitionValuesSnapshot(ConnectorSession session,
            ConnectorTableHandle handle, long snapshotId, long schemaId, String fingerprint) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        return readMetadataAuthenticated(() -> {
            // Read the requested files, never the current snapshot or its name-keyed cache.
            Map<String, String> coordinates = PaimonSchemaPin.capture(resolveTable(paimonHandle), schemaId, snapshotId);
            ConnectorMvccSnapshot restored = partitionSnapshot(snapshotId, schemaId, coordinates);
            if (!restored.getPartitionValuesFingerprint().filter(fingerprint::equals).isPresent()) {
                throw new DorisConnectorException("Paimon partition_values() snapshot changed; retry the query");
            }
            return restored;
        });
    }

    private <T> T readMetadataAuthenticated(Supplier<T> read) {
        // Table resolution can return before lazy schema/snapshot I/O; authenticate the actual read as well.
        try {
            return context.executeAuthenticated(read::get);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to read Paimon metadata", e);
        }
    }

    /**
     * The statement's pin of {@code handle}: {@code snapshotId} with the schema {@code schemaRead} returns, both read
     * once per statement inside the authenticated context.
     */
    private StatementPin statementPin(PaimonTableHandle handle, Table table, long snapshotId,
            Supplier<Optional<PaimonCatalogOps.PaimonSchemaSnapshot>> schemaRead) {
        return statementPins.computeIfAbsent(handle, ignored -> readMetadataAuthenticated(() -> {
            Optional<PaimonCatalogOps.PaimonSchemaSnapshot> schema = schemaRead.get();
            long schemaId = schema.map(PaimonCatalogOps.PaimonSchemaSnapshot::schemaId).orElse(-1L);
            Map<String, String> coordinates = PaimonSchemaPin.capture(table, schemaId, snapshotId);
            // Detect recreation between reading the schema and capturing its physical file coordinates.
            schema.ifPresent(value -> PaimonSchemaPin.validateSchema(value, coordinates));
            return new StatementPin(snapshotId, schema, coordinates);
        }));
    }

    private PaimonCatalogOps.PaimonSchemaSnapshot schemaForPin(PaimonTableHandle handle, Table table, long schemaId) {
        if (!PaimonScanParams.preservesBoundSchema(handle.getScanOptions())) {
            return schemaAtMemo.getOrLoad(handle, schemaId,
                    () -> readMetadataAuthenticated(() -> catalogOps.schemaAt(table, schemaId)));
        }
        return readMetadataAuthenticated(() -> {
            PaimonSchemaPin.validate(table, handle.getScanOptions());
            // INSERT replanning can replace this scope while retaining the source pin. Rehydrate
            // the exact schema in the new scope without using the catalog's historical memo.
            StatementPin pin = statementPins.computeIfAbsent(handle, ignored -> new StatementPin(
                    Long.parseLong(handle.getScanOptions().getOrDefault(CoreOptions.SCAN_SNAPSHOT_ID.key(), "-1")),
                    Optional.of(catalogOps.schemaAt(table, schemaId)),
                    PaimonSchemaPin.coordinates(handle.getScanOptions())));
            PaimonCatalogOps.PaimonSchemaSnapshot schema = pin.schema.orElseThrow(IllegalStateException::new);
            if (schema.schemaId() >= 0 && schema.schemaId() != schemaId) {
                throw new DorisConnectorException("Paimon statement schema changed; retry the statement");
            }
            PaimonSchemaPin.validateSchema(schema, handle.getScanOptions());
            return schema;
        });
    }

    @Override
    public boolean usesStatementSnapshotForOptions(
            ConnectorSession session, ConnectorTableHandle handle, Map<String, String> options) {
        // Explicit Paimon selectors own their version and must not be overwritten by a latest fence.
        return PaimonScanParams.usesStatementSnapshot(options);
    }

    /**
     * Resolves an explicit time-travel {@code spec} into a pinned {@link ConnectorMvccSnapshot},
     * owning ALL paimon-specific parsing (snapshot-id lookup, datetime parse, tag resolution). This
     * is the unified seam that supersedes the retired {@code getSnapshotById}/{@code getSnapshotAt}
     * (B5b). The returned snapshot carries (a) the resolved {@code snapshotId}, (b) the resolved
     * {@code schemaId} so schema-at-snapshot reads pick the historical schema, and (c) the
     * connector's scan-option {@code properties} (which {@link #applySnapshot} threads into the
     * scan handle).
     *
     * <p>Maps each {@link ConnectorTimeTravelSpec.Kind} to legacy
     * {@code PaimonExternalTable.getPaimonSnapshotCacheValue} (lines 124-144):
     * <ul>
     *   <li>{@code SNAPSHOT_ID} — {@code Long.parseLong(stringValue)}; if the snapshot does not
     *       exist returns {@link Optional#empty()}; pins {@code scan.snapshot-id}.</li>
     *   <li>{@code TIMESTAMP} — derives epoch-millis (digital ⇒ {@code Long.parseLong}; else paimon
     *       {@code DateTimeUtils.parseTimestampData(value, 3, sessionTZ)}, the byte-parity datetime
     *       parse), then the at-or-before snapshot; empty when none; pins {@code scan.snapshot-id}.
     *       </li>
     *   <li>{@code TAG} — resolves the tag's snapshot; empty when absent; pins {@code scan.tag-name}
     *       to the tag NAME (legacy pins the name, not the id).</li>
     *   <li>{@code INCREMENTAL} — {@code @incr(...)} read: validates the raw window params via
     *       {@link PaimonIncrementalScanParams#validate} (the ~180-line legacy validation, ported
     *       byte-faithfully) and pins at the LATEST snapshot (legacy {@code @incr} reads latest with
     *       EMPTY partition info and applies the {@code incremental-between*} options at scan time).
     *       The validated options are carried as {@code properties}; because that map is non-empty,
     *       {@link #applySnapshot} threads exactly those options and does NOT inject
     *       {@code scan.snapshot-id} (which would conflict with {@code incremental-between}).</li>
     *   <li>{@code BRANCH} — {@code @branch('name')} read: validates the branch on the BASE table via
     *       {@link PaimonCatalogOps#branchExists} (empty-if-absent, like snapshot/tag not-found), then
     *       loads the branch as its OWN table (independent schema/snapshots, via the 3-arg branch
     *       Identifier through {@link PaimonTableHandle#withBranch}) and pins its LATEST snapshot —
     *       branches have NO in-branch time-travel (legacy {@code PaimonExternalTable} reads the
     *       branch's {@code latestSnapshot()} only). The current schema id is captured independently
     *       because it can advance without a data snapshot. The branch identity is carried to
     *       {@link #applySnapshot} via an internal sentinel ({@code CoreOptions.BRANCH} key, NOT a
     *       scan-copy option), together with the resolved data fence.
     *       An empty branch also pins {@code snapshotId=-1}; both empty and non-empty branches bind
     *       against the current branch schema.</li>
     * </ul>
     *
     * <p>CONTRACT DIFFERENCE (intentional, documented): legacy {@code PaimonUtil} THREW a
     * {@code UserException} when the id/timestamp/tag was not found. The SPI contract here is
     * empty-if-none; the B5b-3 fe-core consumer translates {@link Optional#empty()} into the
     * user-facing error. Not-found is returned as empty; only a malformed spec (e.g. a non-digital
     * snapshot id) propagates as an exception, matching legacy {@code Long.parseLong}.
     *
     * <p>System tables do not expose time-travel (same guard as {@link #beginQuerySnapshot}) →
     * {@link Optional#empty()}.
     */
    @Override
    public Optional<ConnectorMvccSnapshot> resolveTimeTravel(
            ConnectorSession session, ConnectorTableHandle handle,
            ConnectorTimeTravelSpec spec) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        if (paimonHandle.isSystemTable()) {
            return Optional.empty();
        }
        return readMetadataAuthenticated(() -> resolveTimeTravelAuthenticated(session, paimonHandle, spec));
    }

    private Optional<ConnectorMvccSnapshot> resolveTimeTravelAuthenticated(
            ConnectorSession session, PaimonTableHandle paimonHandle, ConnectorTimeTravelSpec spec) {
        Table table = resolveTable(paimonHandle);
        switch (spec.getKind()) {
            case SNAPSHOT_ID: {
                long id = Long.parseLong(spec.getStringValue());
                if (!catalogOps.snapshotExists(table, id)) {
                    return Optional.empty();
                }
                long schemaId = catalogOps.snapshotSchemaId(table, id).orElse(-1L);
                return Optional.of(ConnectorMvccSnapshot.builder()
                        .snapshotId(id)
                        .schemaId(schemaId)
                        .property(CoreOptions.SCAN_SNAPSHOT_ID.key(), String.valueOf(id))
                        .build());
            }
            case TIMESTAMP: {
                long millis = parseTimestampMillis(session, spec);
                OptionalLong id = catalogOps.snapshotIdAtOrBefore(table, millis);
                if (!id.isPresent()) {
                    return Optional.empty();
                }
                long snapshotId = id.getAsLong();
                long schemaId = catalogOps.snapshotSchemaId(table, snapshotId).orElse(-1L);
                return Optional.of(ConnectorMvccSnapshot.builder()
                        .snapshotId(snapshotId)
                        .schemaId(schemaId)
                        .property(CoreOptions.SCAN_SNAPSHOT_ID.key(), String.valueOf(snapshotId))
                        .build());
            }
            // Non-numeric FOR VERSION AS OF resolves as a TAG in paimon (legacy parity:
            // PaimonExternalTable.getPaimonSnapshotCacheValue treats a non-digital FOR VERSION AS OF
            // value as a tag name). Empty fall-through to the @tag resolution — same behavior.
            case VERSION_REF:
            case TAG: {
                String tagName = spec.getStringValue();
                Optional<PaimonCatalogOps.TagSnapshot> tag =
                        catalogOps.getSnapshotByTag(table, tagName);
                if (!tag.isPresent()) {
                    return Optional.empty();
                }
                // Legacy pins the tag NAME (scan.tag-name=value), NOT the snapshot id
                // (PaimonExternalTable.java:137), so a later schema/data change to the tag is honored.
                return Optional.of(ConnectorMvccSnapshot.builder()
                        .snapshotId(tag.get().snapshotId())
                        .schemaId(tag.get().schemaId())
                        .property(CoreOptions.SCAN_TAG_NAME.key(), tagName)
                        .build());
            }
            case INCREMENTAL: {
                // Validate the raw @incr window params and produce the paimon scan options. This is
                // the ~180-line legacy validation, ported byte-faithfully into the connector
                // (PaimonIncrementalScanParams). The produced opts hold incremental-between* keys ONLY
                // — the snapshot/handle stay null-free (shared SPI contract). The legacy null-valued
                // scan.snapshot-id/scan.mode resets are NOT carried here; they are reapplied at the
                // Table.copy chokepoint via PaimonIncrementalScanParams.applyResetsIfIncremental
                // (FIX-INCR-SCAN-RESET), so a base table that persists a stale scan.snapshot-id cannot
                // hijack incremental-between.
                Map<String, String> opts = PaimonIncrementalScanParams.validate(spec.getIncrementalParams());
                // Legacy @incr reads at the LATEST snapshot and applies incremental-between at scan time:
                // PaimonExternalTable.getPaimonSnapshotCacheValue falls through (neither tag/branch nor
                // FOR VERSION/TIME AS OF) to getLatestSnapshotCacheValue (the LATEST partition view + LATEST
                // schema), and PaimonScanNode.getProcessedTable copies the incremental options onto the base
                // table. fe-core (PluginDrivenMvccExternalTable.loadSnapshot) mirrors this: the INCREMENTAL
                // kind lists the LATEST partitions and uses the LATEST schema, carrying these incremental scan
                // options on the pin. Pin latest; an empty table (no snapshot) falls back to -1.
                long snapshotId = catalogOps.latestSnapshotId(table).orElse(-1L);
                long schemaId = snapshotId < 0
                        ? -1L
                        : catalogOps.snapshotSchemaId(table, snapshotId).orElse(-1L);
                // opts is NON-EMPTY, so applySnapshot threads exactly these (incremental-between*) and
                // does NOT inject scan.snapshot-id (which would conflict with incremental-between).
                return Optional.of(ConnectorMvccSnapshot.builder()
                        .snapshotId(snapshotId)
                        .schemaId(schemaId)
                        .properties(opts)
                        .build());
            }
            case BRANCH: {
                String branchName = spec.getStringValue();
                // Validate on the BASE table (legacy resolvePaimonBranch validates the branch against
                // the base table's branchManager). Graceful empty-if-absent (fe-core B5b-3 translates
                // to the "can't find branch" UserException), consistent with snapshot/tag not-found.
                if (!catalogOps.branchExists(table, branchName)) {
                    return Optional.empty();
                }
                // Load the branch as its OWN table (independent schema/snapshots) and pin its LATEST
                // snapshot — branches do not support in-branch time-travel (legacy reads
                // latestSnapshot() only).
                Table branchTable = resolveTable(paimonHandle.withBranch(branchName));
                long snapshotId = catalogOps.latestSnapshotId(branchTable).orElse(-1L);
                // A schema-only ALTER advances the branch schema without creating a data snapshot.
                // Bind the branch's exact current schema independently of its latest data snapshot.
                StatementPin pin = statementPin(paimonHandle.withBranch(branchName), branchTable, snapshotId,
                        () -> catalogOps.latestSchema(branchTable));
                long schemaId = pin.schemaId();
                // Carry the branch identity to applySnapshot via an internal sentinel
                // (CoreOptions.BRANCH key). Branch is a handle-IDENTITY change, not a scan-copy
                // option: applySnapshot reads this sentinel and routes it to handle.withBranch (it is
                // never threaded into Table.copy). The data fence is applied after changing identity.
                Map<String, String> coordinates = pin.coordinates;
                return Optional.of(ConnectorMvccSnapshot.builder()
                        .snapshotId(pin.snapshotId).schemaId(schemaId).properties(coordinates)
                        .property(CoreOptions.BRANCH.key(), branchName).build());
            }
            case OPTIONS: {
                // @options carries paimon's OWN scan-option vocabulary. Validate the keys, then RESOLVE
                // the startup selector down to an immutable pin (scan.snapshot-id / scan.tag-name) right
                // here, at bind time: a mutable selector (scan.mode=latest, a tag, a wall-clock timestamp)
                // must not be re-evaluated later, or split planning would read a different version than
                // the one whose schema was bound. Resolution runs against the LATEST table, because the
                // options themselves are what selects the version.
                boolean usesStatementFence = spec.getLatestSnapshotFence().isPresent()
                        && PaimonScanParams.usesStatementSnapshot(spec.getOptions());
                Map<String, String> resolved;
                if (usesStatementFence) {
                    // Planning-only aliases own different table projections, not different
                    // versions. Reuse the statement fence even if latest advances between binds.
                    resolved = PaimonScanParams.pinOptionsToSnapshot(
                            spec.getOptions(), spec.getLatestSnapshotFence().getAsLong());
                } else {
                    resolved = PaimonScanParams.resolveOptions(table, spec.getOptions(),
                            PaimonTableOptions.extractCompatible(catalogProperties.getRaw()));
                }
                String pinnedTag = resolved.get(CoreOptions.SCAN_TAG_NAME.key());
                if (pinnedTag != null) {
                    // A tag selector (scan.tag-name, or a tag-valued scan.version that resolveOptions
                    // canonicalized into one) pins the TAG, never a snapshot file: paimon keeps the tag's
                    // own retained Snapshot copy under tag/ after snapshot/snapshot-<id> is expired. Read
                    // BOTH ids off that copy — exactly what the TAG case above does — because
                    // snapshotSchemaId() goes through snapshotManager().snapshot(id) and throws
                    // "Snapshot file ... does not exist" for an expired-but-tagged version.
                    Optional<PaimonCatalogOps.TagSnapshot> tag =
                            catalogOps.getSnapshotByTag(table, pinnedTag);
                    return Optional.of(ConnectorMvccSnapshot.builder()
                            .snapshotId(tag.map(PaimonCatalogOps.TagSnapshot::snapshotId).orElse(-1L))
                            .schemaId(tag.map(PaimonCatalogOps.TagSnapshot::schemaId).orElse(-1L))
                            .properties(PaimonScanParams.markAsOptions(resolved))
                            .build());
                }
                long pinnedId = usesStatementFence
                        ? spec.getLatestSnapshotFence().getAsLong()
                        : pinnedSnapshotId(table, resolved);
                // The statement fence pins data visibility, not schema time travel. Planning-only
                // aliases must retain the latest-schema projection used by the plain relation.
                StatementPin pin = usesStatementFence ? statementPin(paimonHandle, table, pinnedId,
                        () -> latestPin(paimonHandle).schema) : null;
                long schemaId = pin != null ? pin.schemaId()
                        : pinnedId < 0 ? -1L : catalogOps.snapshotSchemaId(table, pinnedId).orElse(-1L);
                if (pin != null) {
                    if (pin.snapshotId != pinnedId) {
                        throw new DorisConnectorException("Paimon statement snapshot changed; retry the statement");
                    }
                    resolved.putAll(pin.coordinates);
                }
                // resolved is never empty for a startup selector; for a selector-free @options (e.g. only
                // scan.manifest-parallelism) it is the user map verbatim, which applySnapshot still
                // threads -- those keys tune HOW the scan runs, not WHICH version it reads.
                return Optional.of(ConnectorMvccSnapshot.builder()
                        .snapshotId(pinnedId)
                        .schemaId(schemaId)
                        .properties(PaimonScanParams.markAsOptions(resolved))
                        .build());
            }
            default:
                throw new UnsupportedOperationException(
                        "unsupported time-travel kind: " + spec.getKind());
        }
    }

    /**
     * The snapshot id a resolved {@code @options} map pins, or {@code -1} when it pins none (a
     * selector-free option set or an empty table). Only used to stamp the
     * {@link ConnectorMvccSnapshot}'s identity — the authoritative selector is the resolved option map
     * itself, which {@link #applySnapshot} threads verbatim.
     *
     * <p>A TAG-pinning map never reaches here: {@link #resolveTimeTravel}'s {@code OPTIONS} case returns
     * before this call, because a tag's ids must come from the tag's own retained copy rather than from a
     * snapshot file that may already be expired.
     */
    private long pinnedSnapshotId(Table table, Map<String, String> resolved) {
        String snapshotId = resolved.get(CoreOptions.SCAN_SNAPSHOT_ID.key());
        if (snapshotId != null) {
            return Long.parseLong(snapshotId);
        }
        return catalogOps.latestSnapshotId(table).orElse(-1L);
    }

    /**
     * Doris session time-zone alias map, replicated from fe-core
     * {@code TimeUtils.timeZoneAliasMap} (TimeUtils.java:106-117). The connector cannot import
     * fe-core, so the map is rebuilt here byte-for-byte: {@link java.time.ZoneId#SHORT_IDS} (the
     * JDK-provided short ids, which is where "PST"/"EST" resolve) overlaid with the four Doris
     * overrides (CST/PRC -&gt; Asia/Shanghai, UTC/GMT -&gt; UTC). Case-insensitive, exactly like
     * legacy, because {@code SET time_zone} stores the alias verbatim in any case.
     *
     * <p>NOTE (FIX-TZ-ALIAS): the full {@code SHORT_IDS} map is required, NOT just the 4 explicit
     * overrides — PST and EST resolve via {@code SHORT_IDS}, so a 4-entry-only map would still
     * reject them (verified by JDK harness).
     */
    private static final Map<String, String> SESSION_TIME_ZONE_ALIASES;

    static {
        Map<String, String> m = new java.util.TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        m.putAll(java.time.ZoneId.SHORT_IDS);
        m.put("CST", "Asia/Shanghai");
        m.put("PRC", "Asia/Shanghai");
        m.put("UTC", "UTC");
        m.put("GMT", "UTC");
        SESSION_TIME_ZONE_ALIASES = Collections.unmodifiableMap(m);
    }

    /**
     * Derives epoch-millis from a {@code TIMESTAMP} spec, byte-faithful to legacy
     * {@code PaimonUtil.getPaimonSnapshotByTimestamp}: a digital value is {@code Long.parseLong};
     * a non-digital value is parsed by paimon {@code DateTimeUtils.parseTimestampData(value, 3, TZ)}
     * where TZ is the SESSION time zone.
     *
     * <p>BYTE-PARITY TZ DECISION: legacy passed {@code TimeUtils.getTimeZone()} =
     * {@code TimeZone.getTimeZone(ZoneId.of(sessionTz, dorisAliasMap))}. The connector cannot import
     * the fe-core Doris alias map, so it replicates it as {@link #SESSION_TIME_ZONE_ALIASES} and
     * resolves the zone via {@code ZoneId.of(tz, SESSION_TIME_ZONE_ALIASES)} — byte-identical to
     * legacy {@code TimeUtils.getTimeZone()} for every id legacy accepted (standard IANA ids,
     * offsets, the {@code SHORT_IDS} aliases like "PST"/"EST", and the Doris overrides
     * CST/PRC/UTC/GMT).
     *
     * <p>FAIL-LOUD on genuinely-unknown id (NOT silent degrade): an id absent from BOTH
     * {@code ZoneId.of}'s native set AND the alias map (e.g. "XYZ", "NOPE/ZZZ") is rejected with a
     * clear, actionable {@link DorisConnectorException}, never silently degraded to a wrong zone (a
     * wrong zone resolves the WRONG snapshot -> silently wrong rows). (This deliberately does NOT
     * follow the MaxComputePredicateConverter pattern of degrading to NO_PREDICATE on a bad alias:
     * that is safe only because BE re-applies the predicate, whereas a mis-resolved time-travel zone
     * has no such safety net.) The legacy {@code millis < 0} guard is preserved.
     */
    private long parseTimestampMillis(ConnectorSession session, ConnectorTimeTravelSpec spec) {
        String value = spec.getStringValue();
        if (spec.isDigital()) {
            return Long.parseLong(value);
        }
        // Resolve the session zone ONLY inside this catch so a legitimate
        // DateTimeUtils.parseTimestampData("can't parse time") below is NOT swallowed: a genuinely
        // unknown zone id (absent from ZoneId.of's native set AND the replicated alias map) must
        // fail loud with actionable guidance, never silently degrade to a wrong zone (a wrong zone
        // selects the WRONG snapshot -> silently wrong rows). The alias map resolves every id legacy
        // accepted (CST/PST/EST/... via SHORT_IDS + the 4 Doris overrides).
        java.time.ZoneId zoneId;
        try {
            zoneId = java.time.ZoneId.of(session.getTimeZone(), SESSION_TIME_ZONE_ALIASES);
        } catch (java.time.DateTimeException e) {
            throw new DorisConnectorException(
                    "session time zone '" + session.getTimeZone() + "' is not a standard zone id and "
                            + "cannot be used for FOR TIME AS OF with a datetime string; use a standard "
                            + "IANA zone id (e.g. 'Asia/Shanghai', 'UTC'), or specify epoch "
                            + "milliseconds, or use FOR VERSION AS OF <snapshot-id|tag>.", e);
        }
        java.util.TimeZone tz = java.util.TimeZone.getTimeZone(zoneId);
        long millis = DateTimeUtils.parseTimestampData(value, 3, tz).getMillisecond();
        if (millis < 0) {
            throw new java.time.DateTimeException("can't parse time: " + value);
        }
        return millis;
    }

    /**
     * Threads a pinned MVCC / time-travel {@code snapshot} into the handle BEFORE planScan: returns
     * a copy of {@code handle} carrying the connector's resolved scan options so the scan path reads
     * at that snapshot/tag (the scan provider applies them via {@code Table.copy}).
     *
     * <p>Threads the FULL {@code snapshot.getProperties()} map: this may be
     * {@code scan.snapshot-id=<id>} (snapshot-id / timestamp time-travel) OR
     * {@code scan.tag-name=<name>} (tag time-travel), whichever {@link #resolveTimeTravel} pinned.
     * Latest pins also carry immutable schema/snapshot file coordinates for generation validation.
     * Empty properties retain the legacy latest-pin interpretation, including its bound schema.
     *
     * <p>BRANCH is special: when the snapshot carries the {@code CoreOptions.BRANCH} sentinel (set by
     * {@link #resolveTimeTravel}'s BRANCH case), it is a handle-IDENTITY change, not a scan option —
     * it is detected FIRST and routed to {@link PaimonTableHandle#withBranch} (which clears the
     * transient base Table so the branch reloads), never threaded into {@code Table.copy}.
     *
     * <p>System tables have no MVCC (they are synthetic metadata views — same guard as
     * {@link #beginQuerySnapshot}), so a sys handle is returned unchanged.
     */
    @Override
    public ConnectorTableHandle applySnapshot(ConnectorSession session,
            ConnectorTableHandle handle, ConnectorMvccSnapshot snapshot) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        if (paimonHandle.isSystemTable()) {
            // A system table has no MVCC identity of its own, so a latest-pin (empty properties) leaves it
            // untouched as before. It CAN however be handed an explicit @options selector resolved against
            // its SOURCE table (fe-core's PluginDrivenScanNode.resolveSysTableSnapshotPin) -- thread those
            // options so the metadata view is materialized at the selected snapshot instead of latest.
            // Only the OPTIONS-shaped selector reaches here: which system table accepts it is gated by
            // PaimonScanPlanProvider.supportsSystemTableOptions, and @branch/@tag are refused connector-wide
            // by supportsSystemTableTimeTravel()==false.
            if (snapshot == null || snapshot.getProperties().isEmpty()) {
                return paimonHandle;
            }
            PaimonScanParams.validateSystemTableOptions(snapshot.getProperties());
            return paimonHandle.withScanOptions(PaimonScanParams.withBoundSchema(
                    snapshot.getProperties(), snapshot.getSchemaId()));
        }
        if (snapshot != null) {
            String branch = snapshot.getProperties().get(CoreOptions.BRANCH.key());
            if (branch != null) {
                // Branch identity and data visibility are independent: switching tables must not
                // discard the resolved positive or empty fence when a branch commits during planning.
                Map<String, String> options = new HashMap<>(snapshot.getProperties());
                options.remove(CoreOptions.BRANCH.key());
                options.putAll(PaimonScanParams.pinOptionsToSnapshot(Collections.emptyMap(), snapshot.getSnapshotId()));
                return paimonHandle.withBranch(branch).withScanOptions(
                        PaimonScanParams.withBoundSchema(options, snapshot.getSchemaId()));
            }
            if (!snapshot.getProperties().isEmpty()) {
                // Both latest and time-travel pins already carry their resolved scan options.
                // Preserve the generation coordinates alongside those selectors.
                return paimonHandle.withScanOptions(PaimonScanParams.withBoundSchema(
                        snapshot.getProperties(), snapshot.getSchemaId()));
            }
        }
        if (snapshot == null) {
            return paimonHandle;
        }
        // The latest statement fence owns both axes, even if no data snapshot exists yet.
        return paimonHandle.withScanOptions(PaimonScanParams.withBoundSchema(
                PaimonScanParams.pinOptionsToSnapshot(Collections.emptyMap(), snapshot.getSnapshotId()),
                snapshot.getSchemaId()));
    }

    /**
     * Builds the read-path Thrift descriptor for a paimon plugin table as a {@code HIVE_TABLE}
     * carrying a {@link THiveTable}, mirroring legacy paimon ({@code PaimonExternalTable.toThrift}
     * and {@code PaimonSysExternalTable.toThrift}, both of which send {@code TTableType.HIVE_TABLE}
     * with a {@code THiveTable}) and the MaxCompute pattern
     * ({@code MaxComputeConnectorMetadata.buildTableDescriptor}).
     *
     * <p>Without this override the SPI default returns {@code null}, so fe-core falls back to
     * {@code TTableType.SCHEMA_TABLE}; BE's {@code DescriptorTbl::create} then builds a
     * {@code SchemaTableDescriptor} instead of the {@code HiveTableDescriptor} it builds for
     * {@code HIVE_TABLE}, a descriptor-parity bug. This fix covers BOTH normal paimon plugin tables
     * (closing the latent B2 descriptor gap) AND system tables, which inherit it through
     * {@code PluginDrivenExternalTable.toThrift}.
     */
    @Override
    public TTableDescriptor buildTableDescriptor(
            ConnectorSession session,
            long tableId, String tableName, String dbName,
            String remoteName, int numCols, long catalogId) {
        THiveTable tHiveTable = new THiveTable(dbName, tableName, new HashMap<>());
        TTableDescriptor desc = new TTableDescriptor(
                tableId, TTableType.HIVE_TABLE, numCols, 0, tableName, dbName);
        desc.setHiveTable(tHiveTable);
        return desc;
    }

    // ==================== DDL: Create/Drop Table ====================

    /**
     * Creates a Paimon table from the full {@link ConnectorCreateTableRequest}.
     *
     * <p>fe-core already pre-probes existence (via {@code getTableHandle}) and short-circuits the
     * {@code IF NOT EXISTS} case, so this body has no redundant existence check. The remote create is
     * therefore issued with {@code ignoreIfExists = false} <em>regardless</em> of
     * {@link ConnectorCreateTableRequest#isIfNotExists()} (upstream #66112 made the legacy
     * {@code PaimonMetadataOps.performCreateTable} do the same): the only way to reach an existing table
     * here is a creator that won the race after fe-core's probe, and paimon must REPORT that instead of
     * silently no-opping. Swallowing it would make this statement look like the creator, so a
     * {@code CREATE TABLE IF NOT EXISTS ... AS SELECT} would INSERT into — and on failure roll back — a
     * table the winner owns. {@code TableAlreadyExistException} is wrapped as a
     * {@link DorisConnectorException}, which fe-core's bridge turns back into an IF NOT EXISTS no-op.
     *
     * <p>Per D7=B (legacy parity) the remote call is wrapped in
     * {@link ConnectorContext#executeAuthenticated} so the FE-injected auth context (e.g. Kerberos
     * UGI) applies, exactly as legacy {@code PaimonMetadataOps} wrapped every remote DDL call.
     */
    @Override
    public void createTable(ConnectorSession session, ConnectorCreateTableRequest request) {
        // Reject a DISTRIBUTE BY clause up front (before the executeAuthenticated try, whose catch would rewrap
        // the message). Moved off fe-core CreateTableInfo.validate — the connector owns the paimon DDL rule.
        rejectDistribution(request);
        rejectReservedMetadataColumns(request);
        Identifier id = Identifier.create(request.getDbName(), request.getTableName());
        Schema schema = PaimonSchemaBuilder.build(request);
        try {
            context.executeAuthenticated(() -> {
                catalogOps.createTable(id, schema, false);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException(
                    "Failed to create Paimon table " + id + ": " + e.getMessage(), e);
        }
        LOG.info("created Paimon table {}", id);
    }

    /**
     * Rejects a {@code DISTRIBUTE BY} clause: paimon has no hash/random distribution, buckets are expressed via
     * {@code bucket(num, column)} in {@code PARTITIONED BY}. {@code request.getBucketSpec() != null} iff the user
     * wrote {@code DISTRIBUTE BY}, and {@code PaimonSchemaBuilder} deliberately ignores {@code bucketSpec}, so
     * without this reject the clause would silently succeed. Message kept byte-identical to the former fe-core
     * wording. Package-private for unit test; reached only via {@link #createTable} in production.
     */
    void rejectDistribution(ConnectorCreateTableRequest request) {
        if (request.getBucketSpec() != null) {
            throw new DorisConnectorException("Paimon doesn't support 'DISTRIBUTE BY', "
                    + "and you can use 'bucket(num, column)' in 'PARTITIONED BY'.");
        }
    }

    void rejectReservedMetadataColumns(ConnectorCreateTableRequest request) {
        for (ConnectorColumn column : request.getColumns()) {
            rejectReservedMetadataColumnName(column.getName(), "create");
        }
    }

    private static void rejectReservedMetadataColumnName(String name, String operation) {
        if (PAIMON_FILE_PATH_COL.equalsIgnoreCase(name)
                || PAIMON_ROW_POSITION_COL.equalsIgnoreCase(name)) {
            throw new DorisConnectorException("Cannot " + operation
                    + " Paimon table with reserved metadata column: " + name);
        }
    }

    /**
     * Drops the Paimon table behind {@code handle}.
     *
     * <p>The SPI {@code dropTable} carries no {@code ifExists} flag and is handle-based: fe-core
     * pre-resolves the handle (absent => this is never reached), so the remote drop is issued
     * idempotently with {@code ignoreIfNotExists = true}, mirroring
     * {@code MaxComputeConnectorMetadata.dropTable}. The remote call is wrapped in
     * {@link ConnectorContext#executeAuthenticated} (D7=B legacy parity).
     */
    @Override
    public void dropTable(ConnectorSession session, ConnectorTableHandle handle) {
        PaimonTableHandle h = (PaimonTableHandle) handle;
        Identifier id = Identifier.create(h.getDatabaseName(), h.getTableName());
        try {
            context.executeAuthenticated(() -> {
                catalogOps.dropTable(id, true);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException(
                    "Failed to drop Paimon table " + id + ": " + e.getMessage(), e);
        }
        LOG.info("dropped Paimon table {}", id);
    }

    /**
     * Sets table options for {@code ALTER TABLE ... SET (...)}. Every entry becomes a
     * {@link SchemaChange#setOption} in ONE {@code alterTable} call: paimon validates the whole list against
     * the new schema before committing it, so a rejected entry keeps the valid ones from being written too,
     * and the table gets one new schema version rather than one per option.
     *
     * <p>{@code path} is rejected before the remote alter: paimon would commit it as an ordinary option, but
     * changing it does not relocate the table. Paimon leaves that check to the engine
     * ({@link SchemaManager#checkAlterTablePath}).
     */
    @Override
    public void setTableProperties(ConnectorSession session, ConnectorTableHandle handle,
            Map<String, String> properties) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        try {
            properties.keySet().forEach(SchemaManager::checkAlterTablePath);
        } catch (UnsupportedOperationException e) {
            throw new DorisConnectorException("Failed to set properties for Paimon table "
                    + Identifier.create(paimonHandle.getDatabaseName(), paimonHandle.getTableName())
                    + ": " + e.getMessage(), e);
        }
        List<SchemaChange> changes = new ArrayList<>(properties.size());
        properties.forEach((key, value) -> changes.add(SchemaChange.setOption(key, value)));
        alterTable(paimonHandle, changes, "set properties");
    }

    // ==================== DDL: Column evolution ====================

    @Override
    public void addColumn(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorColumn column, ConnectorColumnPosition position) {
        rejectReservedMetadataColumnName(column.getName(), "alter");
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        List<DataField> fields = loadRemoteFields(paimonHandle);
        Map<String, DataField> fieldsByName = indexFieldsByName(fields);
        rejectDuplicateColumn(fieldsByName.keySet(), column.getName());
        validateEvolvedColumn(column);

        SchemaChange.Move move = null;
        if (position != null) {
            move = position.isFirst()
                    ? SchemaChange.Move.first(column.getName())
                    : SchemaChange.Move.after(column.getName(),
                            resolveRemoteField(fieldsByName, position.getAfterColumn()).name());
        }
        List<SchemaChange> changes = new ArrayList<>();
        appendAddColumnChanges(changes, column, move);
        alterTable(paimonHandle, changes, "add column " + column.getName());
    }

    @Override
    public void addColumns(ConnectorSession session, ConnectorTableHandle handle,
            List<ConnectorColumn> columns) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        Set<String> columnNames = new HashSet<>(indexFieldsByName(loadRemoteFields(paimonHandle)).keySet());
        List<SchemaChange> changes = new ArrayList<>();
        for (ConnectorColumn column : columns) {
            rejectReservedMetadataColumnName(column.getName(), "alter");
            rejectDuplicateColumn(columnNames, column.getName());
            columnNames.add(column.getName().toLowerCase(java.util.Locale.ROOT));
            validateEvolvedColumn(column);
            appendAddColumnChanges(changes, column, null);
        }
        alterTable(paimonHandle, changes, "add columns");
    }

    @Override
    public void dropColumn(ConnectorSession session, ConnectorTableHandle handle, String columnName) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        DataField field = resolveRemoteField(indexFieldsByName(loadRemoteFields(paimonHandle)), columnName);
        alterTable(paimonHandle, Collections.singletonList(SchemaChange.dropColumn(field.name())),
                "drop column " + field.name());
    }

    @Override
    public void renameColumn(ConnectorSession session, ConnectorTableHandle handle,
            String oldName, String newName) {
        rejectReservedMetadataColumnName(newName, "alter");
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        Map<String, DataField> fieldsByName = indexFieldsByName(loadRemoteFields(paimonHandle));
        DataField oldField = resolveRemoteField(fieldsByName, oldName);
        DataField conflicting = fieldsByName.get(newName.toLowerCase(java.util.Locale.ROOT));
        if (conflicting != null && conflicting != oldField) {
            throw new DorisConnectorException(
                    "Column " + newName + " conflicts with an existing Paimon column (case-insensitive)");
        }
        if (oldField.name().equals(newName)) {
            return;
        }
        alterTable(paimonHandle,
                Collections.singletonList(SchemaChange.renameColumn(oldField.name(), newName)),
                "rename column " + oldField.name() + " to " + newName);
    }

    @Override
    public void modifyColumn(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorColumn column, ConnectorColumnPosition position) {
        validateEvolvedColumn(column);
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        Map<String, DataField> fieldsByName = indexFieldsByName(loadRemoteFields(paimonHandle));
        DataField current = resolveRemoteField(fieldsByName, column.getName());
        DataType requested = requestedColumnType(column, current);
        List<SchemaChange> changes = new ArrayList<>();

        DataType requestedWithCurrentNullability = requested.copy(current.type().isNullable());
        if (!current.type().equalsIgnoreFieldId(requestedWithCurrentNullability)) {
            changes.add(SchemaChange.updateColumnType(current.name(), requestedWithCurrentNullability, true));
        }
        if (current.type().isNullable() != requested.isNullable()) {
            changes.add(SchemaChange.updateColumnNullability(current.name(), requested.isNullable()));
        }
        if (!Objects.equals(current.description(), column.getComment())) {
            changes.add(SchemaChange.updateColumnComment(current.name(), column.getComment()));
        }
        if (!Objects.equals(current.defaultValue(), column.getDefaultValue())) {
            changes.add(SchemaChange.updateColumnDefaultValue(
                    new String[] {current.name()}, column.getDefaultValue()));
        }
        if (position != null) {
            SchemaChange.Move move = position.isFirst()
                    ? SchemaChange.Move.first(current.name())
                    : SchemaChange.Move.after(current.name(),
                            resolveRemoteField(fieldsByName, position.getAfterColumn()).name());
            changes.add(SchemaChange.updateColumnPosition(move));
        }
        alterTable(paimonHandle, changes, "modify column " + current.name());
    }

    @Override
    public void reorderColumns(ConnectorSession session, ConnectorTableHandle handle,
            List<String> newOrder) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        List<DataField> fields = loadRemoteFields(paimonHandle);
        Map<String, DataField> fieldsByName = indexFieldsByName(fields);
        if (newOrder.size() != fields.size()) {
            throw new DorisConnectorException("Reorder columns must contain every Paimon column exactly once");
        }

        List<String> remoteOrder = new ArrayList<>(newOrder.size());
        Set<String> seen = new HashSet<>();
        for (String columnName : newOrder) {
            DataField field = resolveRemoteField(fieldsByName, columnName);
            if (!seen.add(field.name().toLowerCase(java.util.Locale.ROOT))) {
                throw new DorisConnectorException("Duplicate column in reorder columns: " + columnName);
            }
            remoteOrder.add(field.name());
        }
        List<String> currentOrder = fields.stream().map(DataField::name).collect(Collectors.toList());
        if (currentOrder.equals(remoteOrder)) {
            return;
        }

        List<SchemaChange> changes = new ArrayList<>();
        changes.add(SchemaChange.updateColumnPosition(SchemaChange.Move.first(remoteOrder.get(0))));
        for (int i = 1; i < remoteOrder.size(); i++) {
            changes.add(SchemaChange.updateColumnPosition(
                    SchemaChange.Move.after(remoteOrder.get(i), remoteOrder.get(i - 1))));
        }
        alterTable(paimonHandle, changes, "reorder columns");
    }

    private List<DataField> loadRemoteFields(PaimonTableHandle handle) {
        try {
            return context.executeAuthenticated(() -> {
                Table table = PaimonTableResolver.resolve(catalogOps, handle);
                return catalogOps.latestSchema(table)
                        .map(PaimonCatalogOps.PaimonSchemaSnapshot::fields)
                        .orElseGet(() -> table.rowType().getFields());
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to load schema for Paimon table " + handle, e);
        }
    }

    private static Map<String, DataField> indexFieldsByName(List<DataField> fields) {
        Map<String, DataField> fieldsByName = new HashMap<>();
        for (DataField field : fields) {
            DataField previous = fieldsByName.put(field.name().toLowerCase(java.util.Locale.ROOT), field);
            if (previous != null) {
                throw new DorisConnectorException("Paimon table contains columns which differ only by case: "
                        + previous.name() + " and " + field.name());
            }
        }
        return fieldsByName;
    }

    private static DataField resolveRemoteField(Map<String, DataField> fieldsByName, String columnName) {
        DataField field = fieldsByName.get(columnName.toLowerCase(java.util.Locale.ROOT));
        if (field == null) {
            throw new DorisConnectorException("Column " + columnName + " does not exist in Paimon table");
        }
        return field;
    }

    private static void rejectDuplicateColumn(Set<String> lowerCaseNames, String columnName) {
        if (lowerCaseNames.contains(columnName.toLowerCase(java.util.Locale.ROOT))) {
            throw new DorisConnectorException(
                    "Column " + columnName + " conflicts with an existing Paimon column (case-insensitive)");
        }
    }

    private static void validateEvolvedColumn(ConnectorColumn column) {
        if (column.isAggregated()) {
            throw new DorisConnectorException(
                    "Paimon column does not support aggregation method: " + column.getName());
        }
        if (column.isAutoInc()) {
            throw new DorisConnectorException(
                    "Paimon column does not support AUTO_INCREMENT: " + column.getName());
        }
    }

    private static void appendAddColumnChanges(List<SchemaChange> changes, ConnectorColumn column,
            SchemaChange.Move move) {
        changes.add(SchemaChange.addColumn(column.getName(),
                PaimonTypeMapping.toPaimonType(column.getType()).copy(column.isNullable()),
                column.getComment(), move));
        if (column.getDefaultValue() != null) {
            changes.add(SchemaChange.updateColumnDefaultValue(
                    new String[] {column.getName()}, column.getDefaultValue()));
        }
    }

    private DataType requestedColumnType(ConnectorColumn column, DataField current) {
        ConnectorType currentConnectorType = PaimonTypeMapping.toConnectorType(current.type(), typeMappingOptions);
        return currentConnectorType.equals(column.getType())
                ? current.type().copy(column.isNullable())
                : PaimonTypeMapping.toPaimonType(column.getType()).copy(column.isNullable());
    }

    private void alterTable(PaimonTableHandle handle, List<SchemaChange> changes, String operation) {
        if (changes.isEmpty()) {
            return;
        }
        Identifier identifier = Identifier.create(handle.getDatabaseName(), handle.getTableName());
        try {
            context.executeAuthenticated(() -> {
                catalogOps.alterTable(identifier, changes);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to " + operation + " for Paimon table "
                    + identifier + ": " + e.getMessage(), e);
        }
    }

    // ==================== DDL: Create/Drop Database ====================

    /**
     * Creates a Paimon database.
     *
     * <p>fe-core already does the {@code IF NOT EXISTS} short-circuit before reaching here:
     * {@code PluginDrivenExternalCatalog.createDb}
     * consults BOTH the FE db-name cache AND the remote {@code databaseExists} and no-ops when the
     * db already exists, so this body passes {@code ignoreIfExists = false} to the seam (mirrors
     * {@code MaxComputeConnectorMetadata.createDatabase}). If the db somehow exists, paimon throws
     * {@code DatabaseAlreadyExistException}, wrapped here as {@link DorisConnectorException}.
     *
     * <p>The catalog-flavor property gate is a pure local arg check (no remote call), so it runs BEFORE the
     * authenticator — mirroring legacy {@code PaimonMetadataOps.performCreateDb}. HMS, JDBC, REST and DLF
     * accept database properties; only HMS and DLF accept {@code location}. The remote create then runs inside
     * {@link ConnectorContext#executeAuthenticated} (D7=B legacy parity).
     */
    @Override
    public void createDatabase(ConnectorSession session, String dbName,
            Map<String, String> properties) {
        String flavor = catalogProperties.getFlavor();
        if (!properties.isEmpty() && !supportsDatabaseProperties(flavor)) {
            throw new DorisConnectorException(
                    "Not supported: create database with properties for paimon catalog type: " + flavor);
        }
        if (properties.containsKey("location") && !supportsDatabaseLocation(flavor)) {
            throw new DorisConnectorException("Not supported: database property 'location' for paimon catalog type: "
                    + flavor + " because it does not determine the default table location");
        }
        try {
            context.executeAuthenticated(() -> {
                catalogOps.createDatabase(dbName, /*ignoreIfExists*/ false, properties);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException(
                    "Failed to create Paimon database " + dbName + ": " + e.getMessage(), e);
        }
        LOG.info("created Paimon database {}", dbName);
    }

    private static boolean supportsDatabaseProperties(String flavor) {
        return PaimonCatalogProperties.HMS.equals(flavor)
                || PaimonCatalogProperties.JDBC.equals(flavor)
                || PaimonCatalogProperties.REST.equals(flavor)
                || PaimonCatalogProperties.DLF.equals(flavor);
    }

    private static boolean supportsDatabaseLocation(String flavor) {
        return PaimonCatalogProperties.HMS.equals(flavor)
                || PaimonCatalogProperties.DLF.equals(flavor);
    }

    /**
     * Drops a Paimon database, cascading to its tables when {@code force} is true.
     *
     * <p>Mirrors legacy {@code PaimonMetadataOps.performDropDb}: when {@code force}, it enumerates
     * the db's tables and drops each (idempotently) BEFORE dropping the db, AND passes {@code force}
     * as paimon's native cascade flag — belt-and-suspenders, exactly like legacy (NOT enumerate-only
     * like MaxCompute, whose ODPS schema delete does not cascade). When {@code !force} and the db is
     * non-empty, paimon's {@code dropDatabase(dbName, ifExists, cascade=false)} throws
     * {@code DatabaseNotEmptyException}, wrapped here as {@link DorisConnectorException}.
     *
     * <p>The whole op (enumerate + per-table drops + db drop) is a single logical DDL op, so it runs
     * under ONE {@link ConnectorContext#executeAuthenticated} scope (D7=B legacy parity). fe-core
     * already short-circuits the {@code IF EXISTS} no-op when the db is absent from its cache.
     */
    @Override
    public void dropDatabase(ConnectorSession session, String dbName,
            boolean ifExists, boolean force) {
        try {
            context.executeAuthenticated(() -> {
                if (force) {
                    for (String table : catalogOps.listTables(dbName)) {
                        catalogOps.dropTable(Identifier.create(dbName, table), /*ignoreIfNotExists*/ true);
                    }
                }
                catalogOps.dropDatabase(dbName, ifExists, /*cascade*/ force);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException(
                    "Failed to drop Paimon database " + dbName + ": " + e.getMessage(), e);
        }
        LOG.info("dropped Paimon database {} (force={})", dbName, force);
    }

    /**
     * Disables pushing predicates that contain implicit CAST expressions down to Paimon.
     *
     * <p>The shared {@code ExprToConnectorExpressionConverter} unwraps CAST shells, so without this
     * a predicate like {@code CAST(str_col AS INT) = 5} would be pushed to the Paimon read as the
     * source-side filter {@code str_col = "5"}, which Paimon evaluates as exact equality and uses
     * for file/partition pruning — dropping rows like {@code "05"}/{@code " 5"} <b>at the source</b>,
     * which BE re-evaluation can never recover. Returning {@code false} makes
     * {@code PluginDrivenScanNode.buildRemainingFilter} keep CAST-bearing conjuncts BE-only.
     * Mirrors {@code MaxComputeConnectorMetadata} / {@code JdbcConnectorMetadata}.
     */
    @Override
    public boolean supportsCastPredicatePushdown(ConnectorSession session) {
        return false;
    }

    @Override
    public Map<String, ConnectorColumnHandle> getColumnHandles(
            ConnectorSession session, ConnectorTableHandle handle) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        Table table = resolveTable(paimonHandle);
        Optional<Long> boundSchema = PaimonScanParams.boundSchemaId(paimonHandle.getScanOptions());
        if (boundSchema.isPresent()) {
            return buildColumnHandles(schemaForPin(paimonHandle, table, boundSchema.get()).fields(),
                    !paimonHandle.isSystemTable());
        }
        // Mirror getTableSchema(session, handle): for a non-system data table read the LATEST schema, the one
        // pinned with the latest snapshot (latestPin), NOT the cached Table's rowType(). paimon's CachingCatalog
        // freezes rowType() at load time, while an external ALTER (e.g. RENAME COLUMN) bumps the schema file WITHOUT
        // a new snapshot — so a stale rowType() keeps the OLD column names. The handle map would then be
        // keyed by the old names, the renamed scan slot would miss the map and be silently dropped from the
        // scan's `columns`, and the schema-evolution dict's current(-1) entry would omit it -> the BE
        // StructNode built by field id lacks that column and children.contains(table_column_name) DCHECKs
        // (aborts the BE). latestSchema() is empty for a non-DataTable/schema-less backend -> fall back to
        // rowType(). System tables keep their synthetic rowType() (no schema-version history).
        if (!paimonHandle.isSystemTable()) {
            Optional<PaimonCatalogOps.PaimonSchemaSnapshot> latest = latestPin(paimonHandle).schema;
            if (latest.isPresent()) {
                return buildColumnHandles(latest.get().fields(), true);
            }
        }
        return buildColumnHandles(table.rowType().getFields(), !paimonHandle.isSystemTable());
    }

    /**
     * Returns column handles AT {@code snapshot.getSchemaId()} (the pinned schema version, for
     * time-travel reads under schema evolution). Falls back to the LATEST columns
     * ({@link #getColumnHandles(ConnectorSession, ConnectorTableHandle)}) when there is no pinned
     * schema id (null snapshot or {@code schemaId < 0}).
     *
     * <p>Keys handles by the same captured latest schema or memoized historical schema used by
     * {@link #getTableSchema(ConnectorSession, ConnectorTableHandle, ConnectorMvccSnapshot)},
     * so the handle names equal the pinned Doris schema the query slots
     * were bound to. Without this, a time-travel read across a RENAME would key the handles by the
     * latest names, the renamed column's pinned-name slot would miss the map and be silently dropped,
     * and the paimon field-id dict would omit that BE scan slot -&gt; BE StructNode out_of_range crash.</p>
     */
    @Override
    public Map<String, ConnectorColumnHandle> getColumnHandles(
            ConnectorSession session, ConnectorTableHandle handle,
            ConnectorMvccSnapshot snapshot) {
        PaimonTableHandle sysCandidate = (PaimonTableHandle) handle;
        if (sysCandidate.isSystemTable()) {
            // A metadata view has no schema-version history for schemaAt to read, and going through it would
            // return the BASE table's historical fields -- dropping the view's own columns (e.g. $audit_log's
            // leading `rowkind`). Build the handles from the pinned view's own rowType, the same source
            // systemTableSchemaAt binds the slots from, so the two cannot disagree.
            return buildColumnHandles(
                    resolveSystemTableAt(session, sysCandidate, snapshot).rowType().getFields(), false);
        }
        if (snapshot == null || snapshot.getSchemaId() < 0) {
            return getColumnHandles(session, handle);
        }
        PaimonTableHandle paimonHandle = sysCandidate;
        long schemaId = snapshot.getSchemaId();
        // Resolve the table AT the snapshot's identity BEFORE reading the pinned schema. buildColumnHandles
        // (PluginDrivenScanNode) calls this with the BASE handle -- the branch/MVCC pin is threaded onto
        // the scan node's currentHandle only later, in pinMvccSnapshot -- so a @branch read would otherwise
        // resolve the branch's schemaId against the BASE table's schema dir -> "No such file
        // .../schema/schema-<id>". applySnapshot routes the CoreOptions.BRANCH sentinel to withBranch so
        // schemaAt reads the branch's own schema dir; mirrors getTableStatistics(3-arg) / getPartitions. A
        // version/tag/time pin only threads scan options resolveTable ignores -> table unchanged.
        PaimonTableHandle pinned = (PaimonTableHandle) applySnapshot(session, paimonHandle, snapshot);
        Table table = resolveTable(pinned);
        // Use the same captured schema as slot binding, including its branch identity.
        PaimonCatalogOps.PaimonSchemaSnapshot schema = schemaForPin(pinned, table, schemaId);
        return buildColumnHandles(schema.fields(), true);
    }

    /**
     * Whether {@link #getColumnHandles(ConnectorSession, ConnectorTableHandle, ConnectorMvccSnapshot)}
     * resolves handles at the pinned schema (it does &mdash; via {@code schemaAt}). Enables the generic
     * node's fail-loud check that no pinned-schema column is silently dropped.
     */
    @Override
    public boolean supportsColumnHandleSnapshotPin(ConnectorSession session) {
        return true;
    }

    private static Map<String, ConnectorColumnHandle> buildColumnHandles(List<DataField> fields,
            boolean appendDataFileMetadataColumns) {
        rejectMetadataColumnCollisions(fields);
        Map<String, ConnectorColumnHandle> handles = new LinkedHashMap<>(fields.size() + 2);
        for (int i = 0; i < fields.size(); i++) {
            String name = fields.get(i).name();
            handles.put(name, new PaimonColumnHandle(name, i));
        }
        if (appendDataFileMetadataColumns) {
            handles.put(PAIMON_FILE_PATH_COL, new PaimonColumnHandle(PAIMON_FILE_PATH_COL, -1));
            handles.put(PAIMON_ROW_POSITION_COL,
                    new PaimonColumnHandle(PAIMON_ROW_POSITION_COL, -1));
        }
        return handles;
    }

    /**
     * Paimon does not reserve the metadata column names. An externally-created table can therefore
     * contain a real physical column with one of these names. Appending a synthetic handle in that
     * case would overwrite the physical handle and make a query return file metadata instead of the
     * stored value. System tables may inherit a base table's fields (for example {@code $ro}), and
     * {@link PaimonScanPlanProvider#classifyColumn(String)} also recognizes these names before a
     * reader exists. Fail while exposing any schema/handles so an inherited physical field cannot
     * reach the scan planner as a virtual metadata column.
     */
    private static void rejectMetadataColumnCollisions(List<DataField> fields) {
        for (DataField field : fields) {
            String name = field.name();
            if (PAIMON_FILE_PATH_COL.equalsIgnoreCase(name)
                    || PAIMON_ROW_POSITION_COL.equalsIgnoreCase(name)) {
                throw new DorisConnectorException(
                        "Paimon physical column '" + name
                                + "' conflicts with a reserved metadata column name");
            }
        }
    }

    @Override
    public List<String> listPartitionNames(ConnectorSession session, ConnectorTableHandle handle) {
        List<ConnectorPartitionInfo> partitions = cachedPartitions((PaimonTableHandle) handle);
        List<String> names = new ArrayList<>(partitions.size());
        for (ConnectorPartitionInfo partition : partitions) {
            names.add(partition.getPartitionName());
        }
        return names;
    }

    /**
     * Lists all partitions with metadata. The {@code filter} is intentionally ignored: legacy
     * {@code PaimonExternalCatalog.getPaimonPartitions} returns the full partition set without
     * pushing predicates into the Paimon catalog, and this preserves that behavior (mirrors
     * {@code MaxComputeConnectorMetadata}).
     *
     * <p>A present {@code filter} BYPASSES the derived cache (computes directly, never populates) — it is
     * not the pruning path and not keyed by filter. Every other case routes through {@link #cachedPartitions},
     * the shared cache-aware collector this hook shares with {@link #listPartitionNames}.
     */
    @Override
    public List<ConnectorPartitionInfo> listPartitions(ConnectorSession session,
            ConnectorTableHandle handle, Optional<ConnectorExpression> filter) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        if (filter.isPresent()) {
            return collectPartitions(paimonHandle);
        }
        return cachedPartitions(paimonHandle);
    }

    /**
     * Shared cache-aware partition collector backing the no-filter path of {@link #listPartitions} plus
     * {@link #listPartitionNames}. Returns the BUILT
     * {@code List<ConnectorPartitionInfo>} from {@link #partitionViewCache} (PERF-06 cache A), keyed by
     * {@code (db, table, snapshotId, schemaId)} (see {@link #partitionViewCacheKey}) — a hit skips both
     * {@link #collectPartitions} and the remote {@code catalogOps.listPartitions} round-trip, so repeated
     * SHOW PARTITIONS / {@code partition_values()} / pruning over the same {@code (db, table, snapshotId)}
     * render the list once.
     *
     * <p>The cache is BYPASSED (compute directly via {@link #collectPartitions}, never populated) when
     * {@code partitionViewCache} is {@code null} (the convenience/test ctors) or the handle is unpartitioned
     * (mirrors {@link #collectPartitions}'s own empty-partitionKeys short-circuit, so an unpartitioned table
     * never touches {@link #latestSnapshotCache} either — preserving the "no seam call" contract the
     * unpartitioned path already guarantees).
     */
    private List<ConnectorPartitionInfo> cachedPartitions(PaimonTableHandle paimonHandle) {
        List<String> partitionKeys = paimonHandle.getPartitionKeys();
        Map<String, String> scanOptions = paimonHandle.getScanOptions();
        if (partitionViewCache == null || partitionKeys == null || partitionKeys.isEmpty()
                || (!scanOptions.isEmpty() && !PaimonScanParams.hasOnlyReaderOptions(scanOptions))) {
            return collectPartitions(paimonHandle);
        }
        ConnectorTableKey key = partitionViewCacheKey(paimonHandle);
        return partitionViewCache.get(key, () -> {
            List<ConnectorPartitionInfo> partitions = collectPartitions(paimonHandle);
            return partitionViewCache.isEnabled() && partitionViewCache.isWeightBounded()
                    ? new PaimonPartitionView(key, partitions)
                    : partitions;
        });
    }

    /**
     * Builds cache A's key for {@code paimonHandle}: {@code (db, table, snapshotId, schemaId)}.
     *
     * <p><b>snapshotId</b>: cached calls have no startup-changing scan options (those bypass this cache), so
     * {@link #collectPartitions} enumerates the current resolved table copy. The key therefore reads the SAME
     * per-catalog
     * {@link #latestSnapshotCache} that {@link #beginQuerySnapshot} pins queries to (a cheap in-memory hit within
     * the query — {@code beginQuerySnapshot} already warmed it), so a repeat query within the TTL hits this cache,
     * and a new snapshot (data change, once the entry expires or REFRESH invalidates it) naturally mints a new key.
     *
     * <p><b>schemaId</b>: pinned {@code -1} ("unversioned" for that axis, matching
     * {@link ConnectorTableKey}'s documented convention). Statement-fenced handles bypass this cache.
     * Unversioned partition views do not need a schema generation: {@link #collectPartitions} derives
     * its output from {@code partitionKeys}
     * (fixed at handle-build time) and paimon's raw partition specs, and paimon partition columns are immutable
     * post-creation, so schema evolution (e.g. ADD COLUMN) does not change what this method computes.
     */
    private ConnectorTableKey partitionViewCacheKey(PaimonTableHandle paimonHandle) {
        long snapshotId = latestPin(paimonHandle).snapshotId;
        return new ConnectorTableKey(
                paimonHandle.getDatabaseName(), paimonHandle.getTableName(), snapshotId, -1L);
    }

    /**
     * Shared (uncached) partition collector behind {@link #cachedPartitions} — the underlying compute for
     * {@link #listPartitionNames} and {@link #listPartitions}, also reached directly on the filter /
     * unpartitioned / null-cache bypass. Replicates the fe-core display-name logic
     * ({@code PaimonUtil.generatePartitionInfo} + {@code isLegacyPartitionName}) so the rendered
     * partition names stay byte-identical to fe-core — including #65904, which drives value order from
     * the partition columns and escapes path-special characters in the name via the Paimon SDK.
     */
    private List<ConnectorPartitionInfo> collectPartitions(PaimonTableHandle paimonHandle) {
        if (paimonHandle.getScanOptions().isEmpty()) {
            return collectPartitionsAuthenticated(paimonHandle);
        }
        return readMetadataAuthenticated(() -> collectPartitionsAuthenticated(paimonHandle));
    }

    private List<ConnectorPartitionInfo> collectPartitionsAuthenticated(PaimonTableHandle paimonHandle) {
        if (PaimonScanParams.isPinnedEmptyScan(paimonHandle.getScanOptions())) {
            // Do not reopen latest metadata after the statement fenced an empty table.
            return Collections.emptyList();
        }
        List<String> partitionKeys = paimonHandle.getPartitionKeys();
        // Legacy never lists partitions for unpartitioned tables: PaimonPartitionInfoLoader.load
        // returns EMPTY when partitionColumns is empty, so guard before touching the seam.
        if (partitionKeys == null || partitionKeys.isEmpty()) {
            return Collections.emptyList();
        }

        Table resolvedTable = resolveTable(paimonHandle);
        Map<String, String> scanOptions = PaimonScanParams.withCatalogOptions(
                paimonHandle.getScanOptions(), PaimonTableOptions.extractCompatible(catalogProperties.getRaw()));
        boolean optionsPin = PaimonScanParams.isOptionsPin(scanOptions);
        Table table;
        if (optionsPin) {
            table = PaimonScanParams.applyOptions(resolvedTable, scanOptions);
        } else {
            String snapshotId = scanOptions.get(CoreOptions.SCAN_SNAPSHOT_ID.key());
            // Fence hydration receives an ordinary positive snapshot pin. Apply it before listing
            // partitions so EXPLAIN and block-rule accounting describe the same version as the scan.
            Table partitionTable = snapshotId == null
                    ? resolvedTable
                    : PaimonScanParams.copyWithHistoricalSchema(resolvedTable, PaimonScanParams.withCatalogOptions(
                            Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), snapshotId),
                            PaimonTableOptions.extractCompatible(catalogProperties.getRaw())));
            // Partition projection never opens a data reader, so reader-only settings must not
            // invalidate metadata that a later relation-scoped override can make safe.
            // Metadata planning can also touch Paimon's global manifest executor, so apply the
            // CPU-local cap to a disposable projection rather than the cached catalog handle.
            table = PaimonReaderOptions.runtimeSafeTable(partitionTable);
            PaimonReaderOptions.validateEffectivePlanningTable(table);
        }
        Identifier identifier = Identifier.create(
                paimonHandle.getDatabaseName(), paimonHandle.getTableName());
        List<Partition> paimonPartitions;
        try {
            paimonPartitions = context.executeAuthenticated(() -> {
                try {
                    // Always enumerate the exact resolved copy: both relation and catalog policies are
                    // query semantics and must survive this metadata-planning boundary.
                    return catalogOps.listPartitions(identifier, table);
                } catch (Catalog.TableNotExistException e) {
                    LOG.warn("Paimon table not found while listing partitions: {}", identifier, e);
                    return Collections.<Partition>emptyList();
                }
            });
        } catch (Exception e) {
            throw new RuntimeException("Failed to list Paimon partitions: " + identifier, e);
        }

        boolean legacyName = Boolean.parseBoolean(
                table.options().getOrDefault("partition.legacy-name", "true"));

        // Paimon renders a genuine NULL partition value as its partition.default-name sentinel
        // (CoreOptions.PARTITION_DEFAULT_NAME, default "__DEFAULT_PARTITION__"). Read it the same way
        // as partition.legacy-name above so a table that overrides it is still honored.
        String defaultPartitionName = table.options()
                .getOrDefault("partition.default-name", "__DEFAULT_PARTITION__");

        // Connector cannot import Doris Type: detect DATE partition columns straight from the
        // Paimon RowType (DataTypeRoot.DATE) instead of the legacy columnNameToType.isDateV2().
        Set<String> partitionKeyNames = new HashSet<>(partitionKeys);
        Set<String> dateColumns = new HashSet<>();
        for (DataField field : table.rowType().getFields()) {
            if (partitionKeyNames.contains(field.name())
                    && field.type().getTypeRoot() == DataTypeRoot.DATE) {
                dateColumns.add(field.name());
            }
        }

        List<ConnectorPartitionInfo> result = new ArrayList<>(paimonPartitions.size());
        // Two distinct specs whose values contain path-special characters could still render to the same
        // escaped name only if they are genuinely-duplicate remote metadata; fail loud rather than let a
        // later map-put silently drop one. Parity with fe-core #65904.
        Set<String> seenPartitionNames = new HashSet<>();
        for (Partition partition : paimonPartitions) {
            Map<String, String> spec = partition.spec();
            // Both lists are driven by partitionKeys (the partition-COLUMN order), NOT Paimon's spec
            // iteration order, so index i aligns with the partition-column type i that fe-core
            // (PluginDrivenExternalTable.toListPartitionItem) zips them against.
            // Per-value SQL-NULL flags:
            List<Boolean> nullFlags = new ArrayList<>(partitionKeys.size());
            // Ordered rendered values, supplied so fe-core never parses values back out of the name:
            List<String> orderedValues = new ArrayList<>(partitionKeys.size());
            // Rendered spec fed to PartitionPathUtils.generatePartitionPath so the partition NAME escapes
            // path-special characters (/ = [ ] * ...) exactly like the Paimon SDK. Without escaping, two
            // distinct specs whose values contain '/' or '=' would concat to the same Hive-style name and
            // collide (one partition item silently lost). Parity with fe-core #65904. This same rendered map
            // is also handed to ConnectorPartitionInfo as the partition VALUE map (below), so the active
            // partition_values() TVF feeder (PluginDrivenExternalTable.getNameToPartitionValues) reads the
            // Hive-canonical rendered form (DATE formatted, genuine-null → NULL_PARTITION_NAME) instead of
            // paimon's raw spec (DATE=epoch-day, null=__DEFAULT_PARTITION__), which would fail the TVF
            // (convertStringToDateV2 throws) and mis-render null. Mirrors hive/iceberg, whose value maps
            // already hold decoded canonical strings.
            LinkedHashMap<String, String> renderedSpec = new LinkedHashMap<>();
            for (String partitionColumnName : partitionKeys) {
                String value = spec.get(partitionColumnName);
                boolean isNull = defaultPartitionName.equals(value);
                nullFlags.add(isNull);
                String rendered;
                if (isNull) {
                    // Genuine NULL partition value. Supply isNull=true so the FE bridge
                    // (PluginDrivenExternalTable.toListPartitionItem) builds a typed NullLiteral and
                    // `col IS NULL` selects it (MTMV refresh materializes the null rows) — aligning prune with
                    // the native scan path, which already materializes it as SQL NULL from the typed Java-null.
                    // The name is still normalized to the Doris-canonical sentinel (partition-name identity is
                    // preserved; the value string is ignored once the flag marks it null). Handled before the
                    // DATE branch so a null DATE partition does not crash on Integer.parseInt("__DEFAULT_PARTITION__").
                    rendered = ConnectorPartitionValues.NULL_PARTITION_NAME;
                } else if (legacyName && dateColumns.contains(partitionColumnName)) {
                    // When partition.legacy-name = true (default), Paimon stores DATE as days since
                    // 1970-01-01 (epoch integer), so render it via the Paimon SDK formatDate; when
                    // false the value is already a human-readable date string.
                    rendered = DateTimeUtils.formatDate(Integer.parseInt(value));
                } else {
                    rendered = value;
                }
                orderedValues.add(rendered);
                renderedSpec.put(partitionColumnName, rendered);
            }
            // generatePartitionPath returns "k1=v1/k2=v2/" (escaped values, trailing separator); drop it.
            String partitionPath = PartitionPathUtils.generatePartitionPath(renderedSpec);
            String partitionName = partitionPath.substring(0, partitionPath.length() - 1);
            if (!seenPartitionNames.add(partitionName)) {
                // Paimon may render distinct typed values, notably NULL and an empty string, to the
                // same physical partition name. The path-oriented Catalog Partition API has already
                // lost that typed identity, so returning either entry would make Doris prune rows
                // incorrectly. Match the branch-4.1 behavior and disable Doris-side partition
                // pruning for the table; Paimon's scan planning remains authoritative.
                LOG.warn("Ambiguous Paimon partition name {}; disable Doris partition pruning",
                        partitionName);
                return Collections.emptyList();
            }
            // partitionValues = renderedSpec (rendered/normalized), keyed by the remote column name:
            // downstream indexes by raw remote keys but reads the Hive-canonical rendered value (see the
            // renderedSpec comment above for why the raw spec would break the partition_values() TVF).
            result.add(new ConnectorPartitionInfo(
                    partitionName,
                    renderedSpec,
                    Collections.emptyMap(),
                    partition.recordCount(),
                    partition.fileSizeInBytes(),
                    partition.lastFileCreationTime(),
                    partition.fileCount(),
                    orderedValues,
                    nullFlags));
        }
        return result;
    }

    /**
     * Returns the base-table optimizer estimate from snapshot metadata without planning splits.
     * System tables and scan modes without a whole-snapshot estimate report UNKNOWN.
     * Returns {@code Optional.empty()} (→ fe-core -1 / UNKNOWN) when the count is 0 (legacy parity)
     * or metadata loading fails (best-effort, like the other connector read paths — stats run in background
     * analysis / SHOW and must not surface a transient remote error as a query-killing exception).
     * {@code dataSize} is left UNKNOWN (-1): legacy computed no base-table dataSize here.
     */
    @Override
    public Optional<ConnectorTableStatistics> getTableStatistics(
            ConnectorSession session, ConnectorTableHandle handle) {
        PaimonTableHandle paimonHandle = (PaimonTableHandle) handle;
        long rowCount;
        try {
            if (PaimonScanParams.getPinnedFileCreationTime(paimonHandle.getScanOptions()).isPresent()) {
                return Optional.empty();
            }
            Table table = PaimonReaderOptions.runtimeSafeTable(resolveTable(paimonHandle));
            table = runtimeSafeSystemTable(paimonHandle, table, Collections.emptyMap());
            PaimonReaderOptions.validateEffectiveTable(table);
            rowCount = catalogOps.rowCount(table);
        } catch (Exception e) {
            LOG.warn("Failed to compute Paimon row count for {}", paimonHandle, e);
            return Optional.empty();
        }
        if (rowCount > 0) {
            return Optional.of(new ConnectorTableStatistics(rowCount, -1));
        }
        return Optional.empty();   // 0 rows -> UNKNOWN, legacy parity
    }

    /**
     * Row count AS OF the pinned snapshot, for a time-travel read. Applies the snapshot to the handle (the
     * SAME {@link #applySnapshot} the scan path uses) and copies its scan options onto the resolved table,
     * so the estimate reflects the pinned snapshot / branch / tag instead of the latest count.
     * Any failure degrades to empty, and the caller then falls
     * back to the latest cached estimate (estimate-only, never a correctness concern).
     */
    @Override
    public Optional<ConnectorTableStatistics> getTableStatistics(
            ConnectorSession session, ConnectorTableHandle handle, ConnectorMvccSnapshot snapshot) {
        if (snapshot == null) {
            return getTableStatistics(session, handle);
        }
        return readMetadataAuthenticated(() -> getTableStatisticsAtSnapshot(session, handle, snapshot));
    }

    private Optional<ConnectorTableStatistics> getTableStatisticsAtSnapshot(
            ConnectorSession session, ConnectorTableHandle handle, ConnectorMvccSnapshot snapshot) {
        long rowCount;
        try {
            PaimonTableHandle pinned = (PaimonTableHandle) applySnapshot(session, handle, snapshot);
            if (PaimonScanParams.isPinnedEmptyScan(pinned.getScanOptions())) {
                // Empty is a real statement fence; reopening latest here could count a concurrent
                // first commit even though execution is still required to scan zero rows.
                return Optional.empty();
            }
            Map<String, String> scanOptions = PaimonScanParams.withCatalogOptions(
                    pinned.getScanOptions(), PaimonTableOptions.extractCompatible(catalogProperties.getRaw()));
            // applyOptions removes this Doris-only marker, but execution still filters files by it.
            // This also covers scan.creation-time-millis when it resolves to a file-creation scan.
            if (PaimonScanParams.getPinnedFileCreationTime(scanOptions).isPresent()) {
                return Optional.empty();
            }
            Table table = resolveTable(pinned);
            if (scanOptions != null && !scanOptions.isEmpty() && !pinned.isSystemTable()) {
                table = PaimonScanParams.isOptionsPin(scanOptions)
                        ? PaimonScanParams.applyOptions(table, scanOptions)
                        : PaimonScanParams.copyWithHistoricalSchema(table, scanOptions);
            }
            table = PaimonReaderOptions.runtimeSafeTable(table);
            table = runtimeSafeSystemTable(pinned, table, scanOptions);
            PaimonReaderOptions.validateEffectiveTable(table);
            rowCount = catalogOps.rowCount(table);
        } catch (Exception e) {
            LOG.warn("Failed to compute Paimon row count at snapshot {} for {}",
                    snapshot.getSnapshotId(), handle, e);
            return Optional.empty();
        }
        if (rowCount > 0) {
            return Optional.of(new ConnectorTableStatistics(rowCount, -1));
        }
        return Optional.empty();
    }

    private Table runtimeSafeSystemTable(
            PaimonTableHandle handle, Table systemTable, Map<String, String> scanOptions)
            throws Exception {
        if (!handle.isSystemTable()) {
            return systemTable;
        }
        Table dataTable = PaimonTableResolver.resolveSystemSource(catalogOps, handle, context);
        if (PaimonScanParams.preservesBoundSchema(scanOptions)) {
            return readMetadataAuthenticated(() -> PaimonReaderOptions.runtimeSafeSystemTable(
                    handle.getSysTableName(), systemTable, dataTable, scanOptions));
        }
        return PaimonReaderOptions.runtimeSafeSystemTable(
                handle.getSysTableName(), systemTable, dataTable, scanOptions);
    }

    /**
     * Resolves the live {@link Table} for a handle: prefer the transient reference, else re-load
     * from the catalog seam. Delegates to the single sys-aware {@link PaimonTableResolver} shared
     * with the scan path so there is exactly ONE reload rule (a sys handle reloads via the 4-arg
     * sys {@link Identifier}; see {@link PaimonTableResolver#resolve}). This keeps every metadata
     * read path ({@link #getTableSchema}, {@link #getColumnHandles}, {@link #collectPartitions})
     * sys-aware.
     *
     * <p>Preserves this site's original wrapping of a reload failure as a {@link RuntimeException}.
     */
    private Table resolveTable(PaimonTableHandle paimonHandle) {
        // M-11: wrap the (possibly remote) reload in executeAuthenticated (D-052) so every metadata
        // read path that resolves a table runs under the FE-injected Kerberos UGI. The transient-table
        // fast path inside resolve issues no RPC, so the wrap is a no-op there. The existing catch-all
        // absorbs the (under Kerberos, UGI.doAs-wrapped) reload failure exactly as before.
        try {
            return context.executeAuthenticated(() -> PaimonTableResolver.resolve(catalogOps, paimonHandle));
        } catch (Exception e) {
            throw new RuntimeException("Failed to load Paimon table: " + paimonHandle, e);
        }
    }

    private List<ConnectorColumn> mapFields(List<DataField> fields, List<String> primaryKeys) {
        List<ConnectorColumn> columns = new ArrayList<>(fields.size());
        for (DataField field : fields) {
            ConnectorType connectorType = PaimonTypeMapping.toConnectorType(
                    field.type(), typeMappingOptions);
            String comment = field.description();
            // Legacy parity (FIX-READ-NOTNULL): PaimonExternalTable / PaimonSysExternalTable always
            // built each Doris column with isAllowNull=true regardless of the paimon field's NOT NULL
            // flag. Paimon PK columns are always NOT NULL, so propagating that would flip nullability
            // metadata for almost every PK table and let nereids fold null-rejecting predicates the
            // legacy path never permitted (rows can still read as NULL under schema-evolution
            // default-fill). Keep columns nullable; do not propagate the paimon NOT NULL constraint
            // on the read path.
            boolean nullable = true;
            // Legacy DESC parity: PaimonExternalTable/PaimonSysExternalTable built every column (base AND
            // system table) with isKey=true (3rd positional Column arg), so DESC shows Key=true for all
            // paimon columns. The 5-arg ConnectorColumn ctor defaults isKey=false; pass true explicitly.
            ConnectorColumn column = new ConnectorColumn(
                    field.name(),
                    connectorType,
                    comment,
                    nullable,
                    field.defaultValue(),
                    true);
            // Legacy DESC parity (PaimonExternalTable.initSchema:356 / PaimonSysExternalTable:270): a
            // TIMESTAMP_WITH_LOCAL_TIME_ZONE column carries the WITH_TIMEZONE "Extra" marker via
            // Column.setWithTZExtraInfo(). Mark it here so fe-core's ConnectorColumnConverter re-applies it.
            // The mark is driven by the SOURCE paimon type root, not the mapped Doris type, so it survives
            // whether enable.mapping.timestamp_tz maps the column to TIMESTAMPTZ (on) or DATETIMEV2 (off).
            if (field.type().getTypeRoot() == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
                column = column.withTimeZone();
            }
            columns.add(column);
        }
        return columns;
    }

    private static PaimonTypeMapping.Options buildTypeMappingOptions(PaimonCatalogProperties props) {
        return new PaimonTypeMapping.Options(
                props.isEnableMappingVarbinary(), props.isEnableMappingTimestampTz());
    }
}
