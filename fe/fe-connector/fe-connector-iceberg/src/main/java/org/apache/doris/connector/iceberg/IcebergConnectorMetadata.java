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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.cache.ConnectorMetadataCache;
import org.apache.doris.connector.cache.ConnectorTableKey;
import org.apache.doris.connector.hms.HmsTableInfo;
import org.apache.doris.connector.hms.HmsTableInfo.RelationKind;
import org.apache.doris.connector.hms.HmsViewText;
import org.apache.doris.connector.metastore.iceberg.rest.IcebergRestMetaStoreProperties;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorDatabaseMetadata;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.ConnectorStatementScopes;
import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.ConnectorTableNotFoundException;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.ConnectorTableStatistics;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.connector.spi.ConnectorViewDialectChange;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.BranchChange;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPosition;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;
import org.apache.doris.connector.spi.ddl.ConnectorSortField;
import org.apache.doris.connector.spi.ddl.DropRefChange;
import org.apache.doris.connector.spi.ddl.PartitionFieldChange;
import org.apache.doris.connector.spi.ddl.TagChange;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorSqlCacheVersion;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.pushdown.ConnectorAnd;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorComparison;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorIn;
import org.apache.doris.connector.spi.pushdown.ConnectorIsNull;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.pushdown.ConnectorNot;
import org.apache.doris.kerberos.HadoopAuthenticator;
import org.apache.doris.thrift.THiveTable;
import org.apache.doris.thrift.TIcebergTable;
import org.apache.doris.thrift.TTableDescriptor;
import org.apache.doris.thrift.TTableType;

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowLevelOperationMode;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.And;
import org.apache.iceberg.expressions.Binder;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.ExpressionUtil;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Or;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.expressions.StrictMetricsEvaluator;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.hadoop.ConfigProperties;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.iceberg.view.BaseView;
import org.apache.iceberg.view.SQLViewRepresentation;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewMetadata;
import org.apache.iceberg.view.ViewRepresentation;
import org.apache.iceberg.view.ViewVersion;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

/**
 * {@link ConnectorMetadata} implementation for Iceberg catalogs.
 *
 * <p>Phase 1 provides read-only metadata operations:
 * <ul>
 *   <li>List databases (namespaces) and tables</li>
 *   <li>Get table schema from Iceberg's native Schema</li>
 *   <li>Partition spec info in table properties</li>
 * </ul>
 *
 * <p>Depends on the {@link IcebergCatalogOps} seam rather than a raw Iceberg {@code Catalog}, so it is
 * unit-testable offline with a recording fake (no live REST/HMS/Glue/... catalog). All catalog
 * backends are transparent behind the seam — the Iceberg {@code Catalog} interface abstracts them.
 */
public class IcebergConnectorMetadata implements ConnectorMetadata {

    private static final Logger LOG = LogManager.getLogger(IcebergConnectorMetadata.class);

    // Internal sentinel property carrying a tag/branch ref name from resolveTimeTravel to applySnapshot (the
    // typed ConnectorMvccSnapshot has snapshotId/schemaId carriers but no ref field). NOT a BE scan option.
    static final String REF_PROPERTY = "iceberg.scan.ref";
    private static final String EMPTY_PARTITION_STYLE_PROPERTY = "iceberg.empty.partition.style";

    // Iceberg v3 row-lineage hidden columns. Local literal copies of the Doris-side constants — the
    // connector cannot import fe-core. Column names mirror IcebergUtils.ICEBERG_ROW_ID_COL /
    // ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_COL; the reserved field ids and the min format version mirror
    // IcebergUtils.appendRowLineageColumnsForV3 / ICEBERG_ROW_LINEAGE_MIN_VERSION. A fe-core contract test
    // (IcebergUtilsTest / PluginDrivenScanNodeClassifyColumnTest) pins these values so a change there fails
    // loud, flagging that these duplicates must change too.
    private static final String ICEBERG_ROW_ID_COL = "_row_id";
    private static final String ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_COL = "_last_updated_sequence_number";
    private static final String ICEBERG_FILE_PATH_COL = "_file";
    private static final String ICEBERG_ROW_POSITION_COL = "_pos";
    // The hidden DML row-id column, fe-core Column.ICEBERG_ROWID_COL (pinned by
    // IcebergScanPlanProviderClassifyColumnTest through the scan provider's copy).
    private static final String DORIS_ICEBERG_ROWID_COL = "__DORIS_ICEBERG_ROWID_COL__";
    private static final int ICEBERG_ROW_ID_FIELD_ID = 2147483540;
    private static final int ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID = 2147483539;
    private static final int ICEBERG_ROW_LINEAGE_MIN_VERSION = 3;

    // Snapshot-summary keys for table-level row count (getTableStatistics). Local literal copies of the
    // spec-stable iceberg strings — byte-identical to legacy IcebergUtils.TOTAL_*. These remain optimizer
    // estimates only; exact COUNT(*) pushdown deliberately derives its result from live manifest-list counters.
    // All THREE keys are read: legacy getIcebergRowCount (via
    // getCountFromSummary, upstream 32a2651f66b / #64648) nets out position deletes AND gates the count to
    // UNKNOWN on any equality delete — see computeRowCount.
    private static final String TOTAL_RECORDS = "total-records";
    private static final String TOTAL_POSITION_DELETES = "total-position-deletes";
    private static final String TOTAL_EQUALITY_DELETES = "total-equality-deletes";

    // Doris-level table property carrying a user comment. Local literal copy of the fe-core constant
    // IcebergExternalTable.TABLE_COMMENT_PROP ("comment") — the connector cannot import fe-core. Read by
    // getTableComment (F9/F12) so the flipped iceberg table's COMMENT clause is non-empty, and written by
    // createTable (see applyCreateTableComment) so a CREATE TABLE ... COMMENT clause has something to read.
    private static final String TABLE_COMMENT_PROP = "comment";

    private final IcebergCatalogOps catalogOps;
    private final IcebergCatalogProperties catalogProps;
    private final Map<String, String> properties;
    // Every remote metadata READ is wrapped in executeAuthenticated(...) so the FE-injected
    // Kerberos UGI applies — legacy IcebergMetadataOps wrapped each call in executionAuthenticator.execute,
    // and the paimon mirror (PaimonConnectorMetadata) wraps the equivalent reads. The default
    // executeAuthenticated is a pass-through, so simple-auth catalogs are unaffected.
    private final ConnectorContext context;
    // T08: per-catalog latest-snapshot cache, owned by the long-lived IcebergConnector and injected here so
    // beginQuerySnapshot pins a STABLE (possibly stale) snapshot across queries within the TTL (legacy
    // IcebergExternalMetaCache parity, mirrors paimon). The 3-arg ctor (direct-construction tests) passes a
    // DISABLED cache so those reads stay always-live.
    private final IcebergLatestSnapshotCache latestSnapshotCache;
    // PERF-01: cross-query RAW-table cache (null = no cross-query layer). The 3-arg direct-construction tests
    // and the credential-gated catalogs pass null; the query-scoped fat handle (IcebergTableHandle) works
    // regardless. Consumed only by resolveTableForRead.
    private final IcebergTableCache tableCache;
    // PERF-02: cross-query partition-view cache (null = no cross-query layer; the convenience ctors used by
    // direct-construction tests pass null). Consumed by getMvccPartitionView / listPartitions / listPartitionNames.
    private final IcebergPartitionCache partitionCache;
    // PERF-05: cross-query table-comment cache (null = no cross-query layer). Non-null only when the owning
    // connector is a REST vended-credentials, non-session catalog (see IcebergConnector); the convenience ctors
    // used by direct-construction tests pass null. Consumed only by getTableComment.
    private final IcebergCommentCache commentCache;
    // PERF-06: cross-query DERIVED partition-view cache A (generic ConnectorMetadataCache), injected by the
    // owning IcebergConnector; null = no cross-query derived layer (the convenience ctors used by
    // direct-construction tests pass null; a session=user catalog also passes null). Layered ABOVE partitionCache
    // (raw rows): a hit skips the derived-view BUILD, keyed by (db, table, snapshotId, schemaId). Two typed fields
    // because getMvccPartitionView and listPartitions return different derived types. Consumed by
    // getMvccPartitionView / listPartitions respectively.
    private final ConnectorMetadataCache<ConnectorMvccPartitionView> mvccPartitionViewCache;
    private final ConnectorMetadataCache<List<ConnectorPartitionInfo>> listPartitionsViewCache;
    private final IcebergCatalogResourceTracker resourceTracker;

    public IcebergConnectorMetadata(IcebergCatalogOps catalogOps, IcebergCatalogProperties catalogProps,
            ConnectorContext context) {
        this(catalogOps, catalogProps, context, new IcebergLatestSnapshotCache(0L, 1), null, null);
    }

    /** Convenience ctor without a cross-query table cache (tableCache null); used by MVCC/statistics tests. */
    public IcebergConnectorMetadata(IcebergCatalogOps catalogOps, IcebergCatalogProperties catalogProps,
            ConnectorContext context, IcebergLatestSnapshotCache latestSnapshotCache) {
        this(catalogOps, catalogProps, context, latestSnapshotCache, null, null);
    }

    /** Convenience ctor without a partition-view cache (partitionCache null). */
    public IcebergConnectorMetadata(IcebergCatalogOps catalogOps, IcebergCatalogProperties catalogProps,
            ConnectorContext context, IcebergLatestSnapshotCache latestSnapshotCache,
            IcebergTableCache tableCache) {
        this(catalogOps, catalogProps, context, latestSnapshotCache, tableCache, null);
    }

    public IcebergConnectorMetadata(IcebergCatalogOps catalogOps, IcebergCatalogProperties catalogProps,
            ConnectorContext context, IcebergLatestSnapshotCache latestSnapshotCache,
            IcebergTableCache tableCache, IcebergPartitionCache partitionCache) {
        this(catalogOps, catalogProps, context, latestSnapshotCache, tableCache, partitionCache, null);
    }

    /** Convenience ctor without the PERF-06 derived partition-view caches (both null). */
    public IcebergConnectorMetadata(IcebergCatalogOps catalogOps, IcebergCatalogProperties catalogProps,
            ConnectorContext context, IcebergLatestSnapshotCache latestSnapshotCache,
            IcebergTableCache tableCache, IcebergPartitionCache partitionCache,
            IcebergCommentCache commentCache) {
        this(catalogOps, catalogProps, context, latestSnapshotCache, tableCache, partitionCache, commentCache,
                null, null);
    }

    /**
     * Full ctor used by {@link IcebergConnector#getMetadata}, adding the PERF-06 derived partition-view caches
     * (cache A): {@code mvccPartitionViewCache} memoizes {@link #getMvccPartitionView}'s built RANGE view and
     * {@code listPartitionsViewCache} memoizes {@link #listPartitions}'s built partition-info list, each keyed by
     * {@code (db, table, snapshotId, schemaId)}. Both {@code null} for a session=user catalog / the convenience
     * ctors (no cross-query derived layer -> compute directly every call).
     */
    public IcebergConnectorMetadata(IcebergCatalogOps catalogOps, IcebergCatalogProperties catalogProps,
            ConnectorContext context, IcebergLatestSnapshotCache latestSnapshotCache,
            IcebergTableCache tableCache, IcebergPartitionCache partitionCache,
            IcebergCommentCache commentCache,
            ConnectorMetadataCache<ConnectorMvccPartitionView> mvccPartitionViewCache,
            ConnectorMetadataCache<List<ConnectorPartitionInfo>> listPartitionsViewCache) {
        this(catalogOps, catalogProps, context, latestSnapshotCache, tableCache, partitionCache, commentCache,
                mvccPartitionViewCache, listPartitionsViewCache, null);
    }

    IcebergConnectorMetadata(IcebergCatalogOps catalogOps, IcebergCatalogProperties catalogProps,
            ConnectorContext context, IcebergLatestSnapshotCache latestSnapshotCache,
            IcebergTableCache tableCache, IcebergPartitionCache partitionCache,
            IcebergCommentCache commentCache,
            ConnectorMetadataCache<ConnectorMvccPartitionView> mvccPartitionViewCache,
            ConnectorMetadataCache<List<ConnectorPartitionInfo>> listPartitionsViewCache,
            IcebergCatalogResourceTracker resourceTracker) {
        this.catalogOps = catalogOps;
        this.catalogProps = catalogProps;
        this.properties = catalogProps.getRaw();
        this.context = context;
        this.latestSnapshotCache = latestSnapshotCache;
        this.tableCache = tableCache;
        this.partitionCache = partitionCache;
        this.commentCache = commentCache;
        this.mvccPartitionViewCache = mvccPartitionViewCache;
        this.listPartitionsViewCache = listPartitionsViewCache;
        this.resourceTracker = resourceTracker;
    }

    // ========== ConnectorSchemaOps ==========

    @Override
    public List<String> listDatabaseNames(ConnectorSession session) {
        // Mirror legacy IcebergMetadataOps.listDatabaseNames: wrap in the auth context, warn + rethrow as
        // RuntimeException on failure (never swallow to an empty list — that would mask a transient
        // metastore failure as "zero databases").
        try {
            return executeAuthenticated(catalogOps::listDatabaseNames);
        } catch (Exception e) {
            LOG.warn("failed to list database names in catalog {}", context.getCatalogName(), e);
            throw new RuntimeException("Failed to list database names, error message is:" + e.getMessage(), e);
        }
    }

    @Override
    public boolean databaseExists(ConnectorSession session, String dbName) {
        // Mirror legacy IcebergMetadataOps.databaseExist: wrap in the auth context, rethrow on failure.
        try {
            return executeAuthenticated(() -> catalogOps.databaseExists(dbName));
        } catch (Exception e) {
            throw new RuntimeException("Failed to check database exist, error message is:" + e.getMessage(), e);
        }
    }

    @Override
    public ConnectorDatabaseMetadata getDatabase(ConnectorSession session, String dbName) {
        // Surface the namespace base location for SHOW CREATE DATABASE under the neutral "location"
        // property key (Trino-aligned properties-map model). Mirrors legacy IcebergExternalDatabase
        // .getLocation (SupportsNamespaces.loadNamespaceMetadata -> "location"), wrapped in the auth
        // context like the sibling reads. The location key is omitted when blank, so SHOW CREATE
        // DATABASE renders no LOCATION clause rather than LOCATION '' for a location-less namespace.
        try {
            Optional<String> location =
                    executeAuthenticated(() -> catalogOps.loadNamespaceLocation(dbName));
            Map<String, String> props = new HashMap<>();
            location.ifPresent(loc -> props.put(ConnectorDatabaseMetadata.LOCATION_PROPERTY, loc));
            return new ConnectorDatabaseMetadata(dbName, props);
        } catch (Exception e) {
            throw new RuntimeException("Failed to get database metadata, error message is:" + e.getMessage(), e);
        }
    }

    // ========== ConnectorTableOps ==========

    @Override
    public List<String> listTableNames(ConnectorSession session, String dbName) {
        // Mirror legacy IcebergMetadataOps.listTableNames: wrap in the auth context; a RuntimeException
        // (e.g. NoSuchNamespaceException — iceberg's exceptions are unchecked, so UGI.doAs does NOT wrap
        // them) is rethrown verbatim, other failures are wrapped.
        try {
            return executeAuthenticated(() -> catalogOps.listTableNames(dbName));
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to list table names, error message is: " + e.getMessage(), e);
        }
    }

    @Override
    public List<String> listRelationNames(ConnectorSession session, String dbName) {
        try {
            return executeAuthenticated(() -> listsHiveViews()
                    ? catalogOps.hmsRelationNames(dbName) : catalogOps.listRelationNames(dbName));
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to list relation names, error message is: " + e.getMessage(), e);
        }
    }

    @Override
    public List<String> listViewNames(ConnectorSession session, String dbName) {
        // Mirror legacy IcebergMetadataOps.listViewNames: wrap in the auth context; a RuntimeException
        // (e.g. NoSuchNamespaceException) is rethrown verbatim, other failures are wrapped.
        try {
            return executeAuthenticated(() -> listsHiveViews()
                    ? catalogOps.hmsViewNames(dbName) : catalogOps.listViewNames(dbName));
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to list view names, error message is: " + e.getMessage(), e);
        }
    }

    @Override
    public boolean viewExists(ConnectorSession session, String dbName, String viewName) {
        // Mirror legacy IcebergMetadataOps.viewExists (an existence check, like databaseExists / the
        // getTableHandle tableExists wrapper): wrap the remote check in the auth context and normalize EVERY
        // failure into a RuntimeException — unlike the listing methods (listTableNames / listViewNames), which
        // rethrow a RuntimeException verbatim so NoSuchNamespaceException surfaces unwrapped.
        try {
            return executeAuthenticated(() -> {
                if (!classifiesHmsRelations()) {
                    return catalogOps.viewExists(dbName, viewName);
                }
                Optional<HmsTableInfo> relation = hmsViewRelation(session, dbName, viewName);
                return relation.isPresent() && viewKind(relation.get()) != RelationKind.TABLE;
            });
        } catch (Exception e) {
            throw new RuntimeException("Failed to check view exist, error message is: " + e.getMessage(), e);
        }
    }

    @Override
    public ConnectorViewDefinition getViewDefinition(ConnectorSession session, String dbName, String viewName) {
        // Resolve SQL and columns in one authenticated view load. Column conversion belongs here because
        // it uses this catalog's type-mapping flags. A view has no partition or row-lineage columns.
        try {
            return executeAuthenticated(() -> {
                View icebergView;
                try {
                    icebergView = catalogOps.loadView(dbName, viewName);
                } catch (NoSuchViewException e) {
                    if (!listsHiveViews()) {
                        throw e;
                    }
                    return readHiveView(session, dbName, viewName, e);
                }
                ViewVersion viewVersion = icebergView.currentVersion();
                if (viewVersion == null) {
                    throw new DorisConnectorException(
                            String.format("Cannot get view version for view '%s'", icebergView));
                }
                Map<String, String> summary = viewVersion.summary();
                if (summary == null) {
                    throw new DorisConnectorException(String.format("Cannot get summary for view '%s'", icebergView));
                }
                String engineName = summary.get("engine-name");
                // Preserve engine-based SQL selection for existing views. Only a missing/empty engine-name
                // uses Doris as the preference; Iceberg falls back to the first SQL if it has no match.
                String preferredDialect = engineName == null || engineName.isEmpty()
                        ? "doris" : engineName.toLowerCase(Locale.ROOT);
                SQLViewRepresentation sqlViewRepresentation = selectViewSql(viewVersion, preferredDialect);
                if (sqlViewRepresentation == null) {
                    throw new DorisConnectorException(String.format(
                            "Cannot get SQL representation for Iceberg view '%s.%s'", dbName, viewName));
                }
                String dialect = sqlViewRepresentation.dialect().toLowerCase(Locale.ROOT);
                Schema schema = icebergView.schemas().get(viewVersion.schemaId());
                if (schema == null) {
                    throw new DorisConnectorException("Cannot get schema for view '" + dbName + "." + viewName + "'");
                }
                List<ConnectorColumn> columns = parseSchema(schema);
                return new ConnectorViewDefinition(sqlViewRepresentation.sql(), dialect, columns,
                        savedViewDatabase(viewVersion));
            });
        } catch (Exception e) {
            if (ExceptionUtils.getThrowableList(e).stream().anyMatch(NoSuchViewException.class::isInstance)) {
                throw new ConnectorTableNotFoundException(dbName, viewName, e);
            }
            throw new RuntimeException("Failed to load view definition, error message is: " + e.getMessage(), e);
        }
    }

    private String savedViewDatabase(ViewVersion version) {
        String savedCatalog = version.defaultCatalog();
        if (savedCatalog != null && !savedCatalog.equals(context.getCatalogName())) {
            return null;
        }
        List<String> levels = Arrays.asList(version.defaultNamespace().levels());
        int dbLevels = levels.size() - (catalogProps.getExternalCatalogName().isPresent() ? 1 : 0);
        if (dbLevels <= 0) {
            return "";
        }
        // A literal dot, whitespace or a different catalog root must not redirect the lookup.
        String database = String.join(".", levels.subList(0, dbLevels));
        return levels.equals(catalogOps.viewNamespace(database)) ? database : "";
    }

    private static SQLViewRepresentation selectViewSql(ViewVersion version, String preferredDialect) {
        SQLViewRepresentation firstSql = null;
        for (ViewRepresentation representation : version.representations()) {
            if (representation instanceof SQLViewRepresentation sql) {
                if (sql.dialect().equalsIgnoreCase(preferredDialect)) {
                    return sql;
                }
                if (firstSql == null) {
                    firstSql = sql;
                }
            }
        }
        return firstSql;
    }

    @Override
    public void checkViewLookupMiss(ConnectorSession session, String dbName, String viewName) {
        if (catalogOps.supportsHmsRelations() && catalogProps.viewDialectModeEnabled()
                && !catalogProps.hiveViewsEnabled()) {
            try {
                executeAuthenticated(() -> hmsViewRelation(session, dbName, viewName).map(this::viewKind));
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new DorisConnectorException("Failed to check HMS view " + dbName + "." + viewName, e);
            }
        }
    }

    @Override
    public ConnectorViewMetadata getViewMetadata(ConnectorSession session, String dbName, String viewName) {
        if (!catalogProps.viewDialectModeEnabled()) {
            return ConnectorMetadata.super.getViewMetadata(session, dbName, viewName);
        }
        try {
            return readViewMetadata(session, dbName, viewName);
        } catch (RuntimeException e) {
            if (ExceptionUtils.indexOfType(e, NoSuchViewException.class) >= 0) {
                throw new ConnectorTableNotFoundException(dbName, viewName, e);
            }
            throw e;
        }
    }

    /**
     * Whether view lookups classify the HMS object first. Either view switch needs it: dialect mode reads an
     * Iceberg view only through its HMS marker, and the Hive-view switch has to tell Hive views from Iceberg
     * views. With both off, an HMS catalog asks Iceberg's view API as it always did.
     */
    private boolean classifiesHmsRelations() {
        return catalogOps.supportsHmsRelations()
                && (catalogProps.viewDialectModeEnabled() || catalogProps.hiveViewsEnabled());
    }

    /** Whether this catalog lists and reads traditional Hive views: an Iceberg HMS catalog with the switch on. */
    private boolean listsHiveViews() {
        return catalogOps.supportsHmsRelations() && catalogProps.hiveViewsEnabled();
    }

    /**
     * Reads a view Iceberg refused to load: only now is its HMS entry classified, so that reading an Iceberg view,
     * the common case, costs one metastore read. A traditional Hive view is read from its stored text when this
     * catalog lists Hive views, and explained otherwise; anything else keeps Iceberg's error.
     */
    private ConnectorViewDefinition readHiveView(ConnectorSession session, String dbName, String viewName,
            NoSuchViewException failure) {
        HmsTableInfo relation = hmsViewRelation(session, dbName, viewName).orElseThrow(() -> failure);
        RelationKind kind = viewKind(relation);
        if (kind == RelationKind.HIVE_VIEW) {
            return HmsViewText.toViewDefinition(relation, "hive", relation.getColumns());
        }
        if (kind == RelationKind.TABLE) {
            throw new DorisConnectorException(dbName + "." + viewName + " is not a view");
        }
        throw failure;
    }

    private Optional<HmsTableInfo> hmsViewRelation(ConnectorSession session, String dbName, String viewName) {
        return ConnectorStatementScopes.resolveInStatement(session, IcebergStatementScope.HMS_VIEW_RELATION_NAMESPACE,
                dbName, viewName, () -> catalogOps.hmsRelation(dbName, viewName));
    }

    /**
     * Classifies an HMS entry for a view path. A traditional Hive view this catalog does not list is explained by
     * the switch that lists it; another object carrying view text but not marked VIRTUAL_VIEW, such as a Hive
     * materialized view, is not listed with the switch either, so it is sent to a Hive catalog.
     */
    private RelationKind viewKind(HmsTableInfo relation) {
        RelationKind kind = relation.getRelationKind();
        if (kind == RelationKind.HIVE_VIEW && !relation.isMarkedHiveView()) {
            throw new DorisConnectorException("Hive object " + relation.getDbName() + "." + relation.getTableName()
                    + " of type " + relation.getTableType() + " can only be read through a Hive catalog");
        }
        if (kind == RelationKind.HIVE_VIEW && !catalogProps.hiveViewsEnabled()) {
            throw new DorisConnectorException("Traditional Hive view " + relation.getDbName() + "."
                    + relation.getTableName() + " requires iceberg.hms.hive-view.enabled=true or a Hive catalog");
        }
        return kind;
    }

    private ConnectorViewMetadata readViewMetadata(ConnectorSession session, String dbName, String viewName) {
        try {
            return executeAuthenticated(() -> {
                View view;
                try {
                    view = catalogOps.loadView(dbName, viewName);
                } catch (NoSuchViewException e) {
                    if (!catalogOps.supportsHmsRelations()) {
                        throw e;
                    }
                    // Only an HMS entry Iceberg refuses is classified: a Hive view, or the reason it cannot be read.
                    return ConnectorViewMetadata.unversioned(ConnectorViewMetadata.Kind.HIVE_VIEW,
                            dbName, viewName, readHiveView(session, dbName, viewName, e));
                }
                ViewMetadata snapshot = ((BaseView) view).operations().current();
                ViewVersion version = snapshot.currentVersion();
                List<ConnectorColumn> columns = parseSchema(snapshot.schema());
                List<ConnectorViewMetadata.Representation> representations = version.representations().stream()
                        .map(rep -> rep instanceof SQLViewRepresentation sql
                                ? new ConnectorViewMetadata.Representation(rep.type(), sql.dialect(), sql.sql())
                                : new ConnectorViewMetadata.Representation(rep.type(), null, null))
                        .toList();
                String security = snapshot.properties().get("security");
                return new ConnectorViewMetadata(ConnectorViewMetadata.Kind.ICEBERG_VIEW, viewName,
                        catalogOps.viewNamespace(dbName), columns, representations,
                        new ConnectorViewMetadata.Version(snapshot.uuid(), version.versionId(), version.schemaId(),
                                snapshot.metadataFileLocation(), version.summary()),
                        version.defaultCatalog(), Arrays.asList(version.defaultNamespace().levels()),
                        catalogOps.viewBackendCatalog(), catalogProps.viewCatalogMapping(),
                        catalogProps.compatibleViewDialects(), null, "definer".equalsIgnoreCase(security));
            });
        } catch (DorisConnectorException e) {
            // Already names the object, such as why a Hive view or a table in the metastore cannot be read here.
            throw e;
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to load Iceberg view " + dbName + "." + viewName
                    + ": " + e.getMessage(), e);
        }
    }

    @Override
    public void dropView(ConnectorSession session, String dbName, String viewName) {
        // Mirror legacy IcebergMetadataOps.performDropView (routed from dropTableImpl): drop the view inside
        // the auth context. Like the other write ops (dropTable / dropDatabase), normalize EVERY failure into a
        // DorisConnectorException so PluginDrivenExternalCatalog.dropTable rewraps it as a DdlException.
        try {
            executeAuthenticated(() -> {
                if (classifiesHmsRelations()) {
                    HmsTableInfo relation = hmsViewRelation(session, dbName, viewName)
                            .orElseThrow(() -> new NoSuchViewException("View does not exist: %s.%s", dbName, viewName));
                    if (viewKind(relation) != RelationKind.ICEBERG_VIEW) {
                        throw new DorisConnectorException("DROP VIEW from an Iceberg catalog requires a standard "
                                + "Iceberg view. Use a Hive catalog for traditional Hive views.");
                    }
                }
                catalogOps.dropView(dbName, viewName);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to drop Iceberg view "
                    + dbName + "." + viewName + ": " + e.getMessage(), e);
        }
    }

    /**
     * Writes Doris SQL into an Iceberg view for ALTER VIEW ... ADD/MODIFY DIALECT ({@link IcebergViewDialectWriter}).
     * Only an HMS catalog in dialect mode writes, and the engine calls this only for one, which declares
     * SUPPORTS_VIEW_DIALECT_WRITE. The check stays here too, because the commit is what protects a REST view from an
     * overwrite: its commit asserts only the view's UUID, so a statement that reached a REST catalog would replace a
     * version another engine committed meanwhile.
     *
     * <p>The write also requires Iceberg's metastore lock. With {@code iceberg.engine.hive.lock-enabled=false},
     * Iceberg leaves the comparison of the metadata location to the metastore: Hive 3 ignores it, so a version another
     * engine committed meanwhile is overwritten, and when a metastore that compares it (HIVE-26882) loses its reply
     * to the update and the client sends the update again, the metastore refuses the second attempt and Iceberg
     * 1.12.0's view commit treats that as a lost race and deletes the metadata file that the first attempt made
     * current, so no engine can read the view (apache/iceberg#17074; the fix, apache/iceberg#18692, is in no
     * release yet).</p>
     */
    @Override
    public void alterViewDialect(ConnectorSession session, String dbName, String viewName,
            ConnectorViewDialectChange change) {
        String name = dbName + "." + viewName;
        if (!catalogProps.viewDialectWritesEnabled()) {
            throw new DorisConnectorException("ALTER VIEW ... DIALECT on " + name + " requires an Iceberg catalog with "
                    + "iceberg.catalog.type=hms and iceberg.view.dialect-mode=true");
        }
        if (!catalogOps.hmsLockEnabled()) {
            throw new DorisConnectorException("ALTER VIEW ... DIALECT on " + name + " requires Iceberg's metastore "
                    + "lock, which the catalog's Hive configuration disables with "
                    + ConfigProperties.LOCK_HIVE_ENABLED + "=false");
        }
        try {
            executeAuthenticated(() -> {
                IcebergViewDialectWriter.write(catalogOps.loadView(dbName, viewName), name, change);
                return null;
            });
        } catch (DorisConnectorException e) {
            throw e;
        } catch (Exception e) {
            if (ExceptionUtils.indexOfType(e, NoSuchViewException.class) >= 0) {
                throw new DorisConnectorException("View " + name + " changed after the query was validated: it is no "
                        + "longer an Iceberg view. Run the statement again", e);
            }
            throw new DorisConnectorException("Failed to change Iceberg view " + name + ": " + e.getMessage(), e);
        }
    }

    @Override
    public String getTableComment(ConnectorSession session, String dbName, String tableName) {
        // Mirror legacy IcebergExternalTable.getComment: return the native iceberg table's "comment"
        // property (default ""). Wrap the remote load in the auth context like the other metadata reads.
        // Without this override the SPI default (ConnectorTableOps.getTableComment) returns "", so a flipped
        // iceberg table's COMMENT clause, information_schema.tables.TABLE_COMMENT, and SHOW TABLE STATUS
        // Comment column would all be blank even though the raw comment key still appears in the SHOW CREATE
        // PROPERTIES(...) block (F9/F12). Views render their comment through getViewDefinition / the view
        // SHOW CREATE arm, so a view handle here (loadTable throws) falls back to "" via the caller's catch.
        // PERF-05: on a vended-credentials (non-session) catalog, memoize the comment per table across queries so
        // the per-table loadTable that information_schema.tables / SHOW TABLE STATUS pays for EVERY table collapses
        // on repeats. commentCache is null for every other flavor (plain catalogs reuse tableCache via loadTable;
        // session=user must stay live to preserve per-user authorization) -> resolve directly. A thrown load (view
        // handle) is not cached and propagates to the caller's catch (still ""), so behavior is unchanged.
        if (commentCache != null) {
            return commentCache.getOrLoad(TableIdentifier.of(dbName, tableName),
                    () -> loadTableComment(session, dbName, tableName));
        }
        return loadTableComment(session, dbName, tableName);
    }

    private String loadTableComment(ConnectorSession session, String dbName, String tableName) {
        return tableComment(loadTable(session, new IcebergTableHandle(dbName, tableName)));
    }

    /** A table's COMMENT; shared with the comment cache's background refresh ({@code IcebergConnector}). */
    static String tableComment(Table table) {
        return table.properties().getOrDefault(TABLE_COMMENT_PROP, "");
    }

    @Override
    public Optional<ConnectorTableHandle> getTableHandle(
            ConnectorSession session, String dbName, String tableName) {
        IcebergTableHandle handle = new IcebergTableHandle(dbName, tableName);
        if (IcebergStatementScope.hasReadTable(session, dbName, tableName)
                || (tableCache != null && tableCache.contains(TableIdentifier.of(dbName, tableName)))) {
            return Optional.of(handle);
        }
        // Offline callers cannot retain a cache lease. Pure existence checks use tableExists instead.
        if (session == null || session.getStatementScope() == ConnectorStatementScope.NONE) {
            return tableExists(session, dbName, tableName) ? Optional.of(handle) : Optional.empty();
        }
        try {
            // Loading proves existence and pins the same metadata used by schema/snapshot/scan planning.
            // Borrow through the existing generation-aware cache so concurrent cold readers share one load.
            executeAuthenticated(() -> resolveTableForRead(session, handle));
            return Optional.of(handle);
        } catch (Exception e) {
            if (ExceptionUtils.getThrowableList(e).stream().anyMatch(NoSuchTableException.class::isInstance)) {
                return Optional.empty();
            }
            throw IcebergExceptionUtils.wrapTableLoadFailure(handle, e,
                    "Failed to load table, error message is:");
        }
    }

    @Override
    public Optional<ConnectorTableHandle> getTableHandleForDdl(
            ConnectorSession session, String dbName, String tableName) {
        return tableExists(session, dbName, tableName)
                ? Optional.of(new IcebergTableHandle(dbName, tableName)) : Optional.empty();
    }

    @Override
    public boolean tableExists(
            ConnectorSession session, String dbName, String tableName) {
        // Existence checks are used by DDL and must observe out-of-band drops even while a
        // read-table cache entry or an in-flight reader still owns the previous metadata.
        // Query planning reuses pinned/cached metadata through getTableHandle instead.
        // Mirror legacy IcebergMetadataOps.tableExist: wrap the remote existence check in the auth context
        // without loading and pinning a table merely to answer a DDL existence check.
        boolean exists;
        try {
            exists = executeAuthenticated(() -> catalogOps.tableExists(dbName, tableName));
        } catch (Exception e) {
            // Preserve Optional.empty even when an auth/catalog layer wraps NoSuchTableException.
            if (ExceptionUtils.getThrowableList(e).stream()
                    .anyMatch(NoSuchTableException.class::isInstance)) {
                return false;
            }
            // Existence checks in several catalogs load metadata internally, so normalize them at the shared
            // handle boundary just like explicit table loads.
            throw IcebergExceptionUtils.wrapTableLoadFailure(new IcebergTableHandle(dbName, tableName), e,
                    "Failed to check table exist, error message is:");
        }
        return exists;
    }

    @Override
    public ConnectorTableSchema getTableSchema(
            ConnectorSession session, ConnectorTableHandle handle) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        if (iceHandle.isSystemTable()) {
            // System (metadata) table: load the base table and build the iceberg metadata-table, then
            // parse ITS schema (e.g. t$snapshots -> committed_at/snapshot_id/...). Mirrors legacy
            // IcebergSysExternalTable.getSysIcebergTable + getOrCreateSchemaCacheValue; the enable.mapping.*
            // flags are threaded by the shared buildTableSchema -> parseSchema (deviation 5).
            if (IcebergLabelsSysTable.isLabels(iceHandle)) {
                // $labels is not an iceberg metadata table: its schema is fixed and needs no table load (the
                // base table's existence was already checked by getTableHandle).
                return new ConnectorTableSchema(iceHandle.getTableName(),
                        parseSchema(IcebergLabelsSysTable.SCHEMA), "ICEBERG", Collections.emptyMap());
            }
            Table sysTable = loadSysTable(session, iceHandle);
            return buildTableSchema(iceHandle.getTableName(), sysTable, sysTable.schema(), false);
        }
        // Mirror legacy IcebergMetadataOps.loadTable: wrap the remote load in the auth context. The schema
        // + table-property assembly is pure (operates on the already-loaded Table).
        Table table = loadTable(session, iceHandle);
        return buildTableSchema(iceHandle.getTableName(), table, table.schema(), true);
    }

    /**
     * Returns the schema AS OF {@code snapshot.getSchemaId()} (the pinned schema version, for time-travel reads
     * under schema evolution), or the LATEST schema when there is no pinned schema id (null snapshot or
     * {@code schemaId < 0}). Mirrors legacy {@code IcebergUtils.getSchema}: {@code table.schemas().get(schemaId)}
     * when the id is set and a current snapshot exists, else {@code table.schema()}. Shares
     * {@link #buildTableSchema} with the latest path so the two cannot drift.
     */
    @Override
    public ConnectorTableSchema getTableSchema(
            ConnectorSession session, ConnectorTableHandle handle, ConnectorMvccSnapshot snapshot) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        if (iceHandle.isSystemTable()) {
            // A metadata table has a FIXED schema, independent of snapshot/schema-version (t$snapshots
            // always exposes committed_at/snapshot_id/...; legacy has no schema-at-snapshot for sys
            // tables). The time-travel pin (deviation 1) selects which rows the SCAN reads (T05), not the
            // schema, so delegate to the latest path, which builds the metadata-table schema.
            return getTableSchema(session, handle);
        }
        if (snapshot == null || snapshot.getSchemaId() < 0) {
            return getTableSchema(session, handle);
        }
        Table table = loadTable(session, iceHandle);
        Schema schema;
        if (table.currentSnapshot() == null) {
            // Empty table: legacy getSchema falls back to the latest schema (NEWEST_SCHEMA_ID path).
            schema = table.schema();
        } else {
            schema = table.schemas().get((int) snapshot.getSchemaId());
            if (schema == null) {
                // Defensive: a pinned id absent from table.schemas() (legacy would NPE) -> latest.
                // INVARIANT: this SLOT-schema fallback MUST stay identical to the DICT-schema fallback in
                // IcebergScanPlanProvider.pinnedSchema (same getSchemaId() lookup + same silent -> table.schema()).
                // If the two diverge, the field-id dict names and the BE scan-slot names resolve DIFFERENT
                // schemas -> BE children.at() std::out_of_range-SIGABRT on a schema-evolved time-travel read
                // (reverify #65185 L16). Do not harden ONE side to throw without the other.
                schema = table.schema();
            }
        }
        return buildTableSchema(iceHandle.getTableName(), table, schema, true);
    }

    /**
     * Assembles the {@link ConnectorTableSchema} for {@code table} from {@code schema} (the latest schema, or a
     * historical schema for a time-travel read). The {@code iceberg.format-version} / {@code location} /
     * {@code iceberg.partition-spec} properties are table-level (not schema-versioned). Factored out so the
     * latest and at-snapshot paths share ONE assembly.
     */
    private ConnectorTableSchema buildTableSchema(String tableName, Table table, Schema schema,
            boolean appendDataFileMetadataColumns) {
        List<ConnectorColumn> columns = parseSchema(schema);

        // Iceberg file metadata columns are always available for data tables, but are hidden from
        // SELECT * / DESCRIBE unless explicitly requested. They are synthesized by the native BE
        // reader and are not part of the Iceberg schema or physical file projection.
        if (appendDataFileMetadataColumns) {
            rejectReservedMetadataColumns(table, schema);
            columns.add(new ConnectorColumn(ICEBERG_FILE_PATH_COL, ConnectorType.of("STRING"),
                    "Iceberg data file path", false, null, false).invisible());
            columns.add(new ConnectorColumn(ICEBERG_ROW_POSITION_COL, ConnectorType.of("BIGINT"),
                    "Iceberg physical row position", false, null, false).invisible());
        }

        // Append the iceberg v3 row-lineage hidden columns (_row_id / _last_updated_sequence_number) for
        // format-version >= 3 tables, mirroring legacy IcebergUtils.appendRowLineageColumnsForV3 — invoked
        // unconditionally (format-gated) from IcebergExternalTable.getFullSchema. They are BIGINT, nullable,
        // non-key, hidden, and carry a reserved Doris field id (matched BE-side); convertColumn re-applies
        // setIsVisible(false)/setUniqueId. Appended AFTER the data columns (legacy append order). Metadata
        // (system) tables report format-version 2 (BaseMetadataTable.properties() is empty), so the gate
        // naturally excludes them — matching legacy, which injects lineage only for data tables.
        if (getFormatVersion(table) >= ICEBERG_ROW_LINEAGE_MIN_VERSION) {
            // reservedPassthrough() marks these as engine-recognized passthrough columns so fe-core MERGE/UPDATE
            // and sink binding pass them through generically (via Column.isReservedPassthrough()) instead of
            // string-matching the iceberg names — the engine no longer knows _row_id / _last_updated_sequence_number.
            columns.add(new ConnectorColumn(ICEBERG_ROW_ID_COL, ConnectorType.of("BIGINT"),
                    "", true, null, false).invisible().withUniqueId(ICEBERG_ROW_ID_FIELD_ID).reservedPassthrough());
            columns.add(new ConnectorColumn(ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_COL, ConnectorType.of("BIGINT"),
                    "", true, null, false).invisible().withUniqueId(ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_FIELD_ID)
                    .reservedPassthrough());
        }

        Map<String, String> tableProps = new HashMap<>();
        tableProps.putAll(table.properties());
        // SHOW CREATE TABLE render hints under neutral reserved keys (fe-core strips them from the
        // rendered PROPERTIES and emits them as LOCATION / PARTITION BY / ORDER BY). They replace the
        // previously-injected location / iceberg.format-version / iceberg.partition-spec keys: those were
        // never read by fe-core and would leak into the rendered PROPERTIES(...) (legacy iceberg SHOW
        // CREATE dumped only the raw table.properties()). format-version stays available via the
        // getFormatVersion(table) gate above for the row-lineage columns; it is not a user property.
        if (table.location() != null) {
            tableProps.put(ConnectorTableSchema.SHOW_LOCATION_KEY, table.location());
        }
        String partitionClause = buildShowPartitionClause(table);
        if (!partitionClause.isEmpty()) {
            tableProps.put(ConnectorTableSchema.SHOW_PARTITION_CLAUSE_KEY, partitionClause);
        }
        String sortClause = buildShowSortClause(table);
        if (!sortClause.isEmpty()) {
            tableProps.put(ConnectorTableSchema.SHOW_SORT_CLAUSE_KEY, sortClause);
        }
        if (!table.spec().isUnpartitioned()) {
            // Generic FE partition-column contract: post-cutover, PluginDrivenExternalTable derives the
            // table's partition columns SOLELY from a "partition_columns" CSV property (toSchemaCacheValue),
            // the same key MaxCompute/paimon emit. Mirror legacy IcebergUtils.loadTableSchemaCacheValue:
            // walk the CURRENT spec, resolve each partition field's SOURCE column name (NO identity filter),
            // case-preserved to match parseSchema's case-preserved column names (#65094 read-path
            // alignment; fromRemoteColumnName is identity for iceberg, so the FE consumer looks the names up
            // case-sensitively).
            // DEDUPED per source column (LinkedHashSet, first-occurrence order): this CSV becomes a SET of
            // partition COLUMNS on the FE side, not a list of spec FIELDS. fe-core maps each name to one scan
            // Slot (PruneFileScanPartition) and OneListPartitionEvaluator collects Slot -> literal into an
            // ImmutableMap, so a source column feeding two fields (e.g. bucket(8, c) + truncate(10, c), or
            // ADD PARTITION KEY year(ts) then month(ts)) would raise "Multiple entries with same key" and fail
            // the query at plan time. listPartitions() emits its per-partition value tuple over the SAME
            // deduped column sequence, so the two stay index-aligned (the arity checkState in
            // PluginDrivenExternalTable.toListPartitionItem).
            Set<String> partitionColumns = new LinkedHashSet<>();
            for (PartitionField field : table.spec().fields()) {
                Types.NestedField source = table.schema().findField(field.sourceId());
                if (source != null) {
                    partitionColumns.add(source.name());
                }
            }
            if (!partitionColumns.isEmpty()) {
                tableProps.put(ConnectorTableSchema.PARTITION_COLUMNS_KEY, String.join(",", partitionColumns));
            }
        }

        // Capture the write identity from this exact Table object so the schema-cache generation and the
        // later beginWrite fence cannot straddle a drop/recreate or metadata commit.
        return new ConnectorTableSchema(tableName, columns, "ICEBERG", tableProps,
                Collections.emptySet(), IcebergWritePlanProvider.writeMetadataIdentity(table));
    }

    /**
     * Pre-renders the Doris {@code PARTITION BY LIST (...) ()} clause from the iceberg {@link PartitionSpec}
     * for SHOW CREATE TABLE (the FE plugin-driven path has no live iceberg API). Mirrors legacy
     * {@code IcebergExternalTable.getPartitionSpecSql}: void -> skipped, identity -> bare column,
     * {@code bucket[N]}/{@code truncate[W]}/{@code year}/{@code month}/{@code day}/{@code hour} -> the
     * matching Doris partition function. Returns "" for an unpartitioned table or no renderable field.
     */
    private String buildShowPartitionClause(Table table) {
        PartitionSpec spec = table.spec();
        if (spec == null || spec.isUnpartitioned()) {
            return "";
        }
        List<String> fields = new ArrayList<>();
        for (PartitionField field : spec.fields()) {
            String colName = table.schema().findColumnName(field.sourceId());
            if (colName == null) {
                continue;
            }
            org.apache.iceberg.transforms.Transform<?, ?> t = field.transform();
            if (t.isVoid()) {
                continue;
            }
            String quotedCol = "`" + colName + "`";
            if (t.isIdentity()) {
                fields.add(quotedCol);
            } else {
                String transformStr = t.toString();
                if (transformStr.startsWith("bucket[")) {
                    int n = Integer.parseInt(transformStr.substring(7, transformStr.length() - 1));
                    fields.add("BUCKET(" + n + ", " + quotedCol + ")");
                } else if (transformStr.startsWith("truncate[")) {
                    int w = Integer.parseInt(transformStr.substring(9, transformStr.length() - 1));
                    fields.add("TRUNCATE(" + w + ", " + quotedCol + ")");
                } else if ("year".equals(transformStr)) {
                    fields.add("YEAR(" + quotedCol + ")");
                } else if ("month".equals(transformStr)) {
                    fields.add("MONTH(" + quotedCol + ")");
                } else if ("day".equals(transformStr)) {
                    fields.add("DAY(" + quotedCol + ")");
                } else if ("hour".equals(transformStr)) {
                    fields.add("HOUR(" + quotedCol + ")");
                } else {
                    LOG.warn("Unsupported Iceberg partition transform '{}' on column '{}', "
                            + "skipped in SHOW CREATE TABLE.", transformStr, colName);
                }
            }
        }
        if (fields.isEmpty()) {
            return "";
        }
        return "PARTITION BY LIST (" + String.join(", ", fields) + ") ()";
    }

    /**
     * Pre-renders the Doris {@code ORDER BY (...)} clause from the iceberg {@link SortOrder} for SHOW
     * CREATE TABLE. Mirrors legacy {@code IcebergExternalTable.getSortOrderSql} + {@code SortFieldInfo.toSql}
     * ({@code `col` ASC|DESC NULLS FIRST|LAST}). Returns "" when the table is unsorted.
     */
    static String buildShowSortClause(Table table) {
        SortOrder sortOrder = table.sortOrder();
        if (sortOrder == null || sortOrder.isUnsorted() || sortOrder.fields().isEmpty()) {
            return "";
        }
        List<String> sortItems = new ArrayList<>();
        for (org.apache.iceberg.SortField sortField : sortOrder.fields()) {
            String columnName = table.schema().findColumnName(sortField.sourceId());
            if (columnName != null) {
                boolean isAscending = sortField.direction() != org.apache.iceberg.SortDirection.DESC;
                boolean isNullFirst = sortField.nullOrder() == org.apache.iceberg.NullOrder.NULLS_FIRST;
                sortItems.add("`" + columnName + "`"
                        + (isAscending ? " ASC" : " DESC")
                        + " NULLS " + (isNullFirst ? "FIRST" : "LAST"));
            }
        }
        return "ORDER BY (" + String.join(", ", sortItems) + ")";
    }

    /**
     * Loads the iceberg {@link Table} for {@code handle}, wrapped in the FE-injected auth context (Kerberos
     * UGI). Resolution goes through {@link #resolveTableForRead} (fat handle -&gt; cross-query cache -&gt;
     * remote), so the many reads sharing one handle in a planning/analysis pass collapse onto a single remote
     * {@code loadTable} (PERF-01); a fat-handle hit returns without any remote call.
     */
    private Table loadTable(ConnectorSession session, IcebergTableHandle handle) {
        try {
            return executeAuthenticated(() -> resolveTableForRead(session, handle));
        } catch (Exception e) {
            throw IcebergExceptionUtils.wrapTableLoadFailure(
                    handle, e, "Failed to load table, error message is:");
        }
    }

    private Table loadTableForWriteValidation(ConnectorSession session, IcebergTableHandle handle) {
        try {
            return executeAuthenticated(() -> {
                Table table = resolveStatementTable(session, handle);
                // Refused DML must not re-enter read admission and initialize a read-side KMS.
                IcebergEncryptionRead.checkWrite(table);
                IcebergEncryptionRead.checkRestWrite(table, catalogProps.getFlavor(), context);
                return table;
            });
        } catch (Exception e) {
            throw IcebergExceptionUtils.wrapTableLoadFailure(
                    handle, e, "Failed to validate Iceberg write target:");
        }
    }

    /**
     * Resolves the statement-frozen iceberg {@link Table} for {@code handle}, WITHOUT opening an auth scope or wrapping
     * exceptions — callers own both. The per-statement scope ({@link IcebergStatementScope#sharedTable}) comes
     * first, so the statement's read metadata and scan planning resolve the same metadata generation;
     * on a scope miss the loader consults the cross-query {@link IcebergTableCache} when enabled (else a direct
     * remote load). The remote loader's exception propagates verbatim (the cache re-throws it unwrapped), so a
     * caller can preserve confirmed table absence for guarded engine cleanup. Callers
     * needing the auth scope wrap the call in {@code executeAuthenticated} (see {@link #loadTable}). The
     * sys-table path ({@link #loadSysTable}) builds its metadata view from this same scoped base.
     */
    private Table resolveTableForRead(ConnectorSession session, IcebergTableHandle handle) {
        Table table = resolveStatementTable(session, handle);
        IcebergEncryptionRead.check(table, catalogProps, context);
        return IcebergSnapshotTableOperations.v4ReadTable(table);
    }

    /** Shares metadata generation and ownership without assuming the caller will execute a read. */
    private Table resolveStatementTable(ConnectorSession session, IcebergTableHandle handle) {
        Table table;
        if (tableCache != null) {
            table = IcebergStatementScope.sharedBorrowedTable(session, handle.getDbName(), handle.getTableName(),
                    () -> tableCache.borrow(TableIdentifier.of(handle.getDbName(), handle.getTableName()),
                            () -> catalogOps.loadTable(handle.getDbName(), handle.getTableName())),
                    () -> catalogOps.loadTable(handle.getDbName(), handle.getTableName()));
        } else {
            table = resourceTracker == null
                    ? IcebergStatementScope.sharedTable(session, handle.getDbName(), handle.getTableName(),
                            () -> catalogOps.loadTable(handle.getDbName(), handle.getTableName()))
                    : IcebergStatementScope.sharedTrackedTable(session, handle.getDbName(), handle.getTableName(),
                            resourceTracker, () -> catalogOps.loadTable(handle.getDbName(), handle.getTableName()),
                            value -> IcebergConnector.cachedTableCleanup(value, catalogProps.getFlavor()));
        }
        return table;
    }

    /**
     * Loads the iceberg metadata (system) table for {@code handle} through the seam, wrapped in the
     * FE-injected auth context (Kerberos UGI). Mirrors legacy
     * {@code IcebergSysExternalTable.getSysIcebergTable}: load the base table by its BASE coordinates,
     * then build the metadata table via {@code MetadataTableUtils.createMetadataTableInstance}. Both the
     * base load and the (in-memory) metadata-table build run inside ONE {@code executeAuthenticated} so
     * the auth scope covers the remote base load. {@code handle.getSysTableName()} is the lower-cased name
     * already validated by {@code getSysTableHandle}, so {@code MetadataTableType.from} (case-insensitive)
     * never returns null.
     */
    private Table loadSysTable(ConnectorSession session, IcebergTableHandle handle) {
        try {
            return executeAuthenticated(() -> {
                // Schema binding, column handles and split planning must all see one base generation; an
                // independently refreshed session catalog can otherwise pair old tuple slots with new rows.
                Table base = resolveTableForRead(session, handle);
                return MetadataTableUtils.createMetadataTableInstance(
                        base, MetadataTableType.from(handle.getSysTableName()));
            });
        } catch (Exception e) {
            throw IcebergExceptionUtils.wrapTableLoadFailure(
                    handle, e, "Failed to load table, error message is:");
        }
    }

    /**
     * Column handles keyed by (case-preserved) column name, mirroring {@code PaimonConnectorMetadata}. The generic
     * {@code PluginDrivenScanNode.buildColumnHandles} looks each query slot up here by name, so the provider
     * receives the PRUNED set of requested columns — which the T06 field-id schema dictionary keys its
     * {@code current_schema_id = -1} entry off (the CI #969249 fix: the dict's top-level names == the BE
     * scan-slot names BY CONSTRUCTION). The field id is the iceberg {@code NestedField.fieldId()} (a permanent
     * invariant). The name is case-preserved (byte-matching {@link #parseSchema}) so the handle key == the
     * Doris slot name (#65094 read-path alignment: top-level names keep their remote case).
     */
    @Override
    public Map<String, ConnectorColumnHandle> getColumnHandles(
            ConnectorSession session, ConnectorTableHandle handle) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        // Mirror getTableSchema: wrap the remote load in the auth context. A sys handle resolves the
        // metadata-table columns (t$snapshots -> committed_at/...) so the generic scan node can look up
        // its pruned sys-table slots by name; a data handle resolves the base table's columns.
        if (IcebergLabelsSysTable.isLabels(iceHandle)) {
            return buildColumnHandles(IcebergLabelsSysTable.SCHEMA, null);
        }
        Table table = iceHandle.isSystemTable() ? loadSysTable(session, iceHandle) : loadTable(session, iceHandle);
        return buildColumnHandles(table.schema(), iceHandle.isSystemTable() ? null : table);
    }

    @Override
    public Map<String, ConnectorColumnHandle> getColumnHandles(
            ConnectorSession session, ConnectorTableHandle handle,
            ConnectorMvccSnapshot snapshot) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        if (iceHandle.isSystemTable() || snapshot == null || snapshot.getSchemaId() < 0) {
            return getColumnHandles(session, handle);
        }
        Table table = loadTable(session, iceHandle);
        Schema schema = table.currentSnapshot() == null
                ? table.schema() : table.schemas().get((int) snapshot.getSchemaId());
        // Keep the handle-schema fallback identical to getTableSchema so slots and handles cannot diverge.
        return buildColumnHandles(schema == null ? table.schema() : schema, table);
    }

    @Override
    public boolean supportsColumnHandleSnapshotPin(ConnectorSession session) {
        return true;
    }

    private static Map<String, ConnectorColumnHandle> buildColumnHandles(
            Schema schema, Table dataTable) {
        boolean appendDataFileMetadataColumns = dataTable != null;
        List<Types.NestedField> fields = schema.columns();
        if (appendDataFileMetadataColumns) {
            rejectReservedMetadataColumns(dataTable, schema);
        }
        Map<String, ConnectorColumnHandle> handles = new LinkedHashMap<>(
                fields.size() + (appendDataFileMetadataColumns ? 3 : 0));
        for (Types.NestedField field : fields) {
            String name = field.name();
            handles.put(name, new IcebergColumnHandle(name, field.fieldId()));
        }
        if (appendDataFileMetadataColumns) {
            handles.put(ICEBERG_FILE_PATH_COL, new IcebergColumnHandle(ICEBERG_FILE_PATH_COL, -1));
            handles.put(ICEBERG_ROW_POSITION_COL, new IcebergColumnHandle(ICEBERG_ROW_POSITION_COL, -1));
            // Synthesized by the reader for DML and never in the schema. Its handle tells the scan provider that a
            // scan produces row IDs (IcebergScanPlanProvider#rejectRowIdScanWithoutPartitionData).
            handles.put(DORIS_ICEBERG_ROWID_COL, new IcebergColumnHandle(DORIS_ICEBERG_ROWID_COL, -1));
        }
        return handles;
    }

    /**
     * Table-level row count, surfaced to the FE optimizer via {@code PluginDrivenExternalTable.fetchRowCount}
     * (without this override the connector inherits {@code ConnectorStatisticsOps}'s {@code Optional.empty()},
     * so every iceberg table reports rowCount -1 -> CBO collapses cardinality to 1 and disables join reorder).
     * Mirrors {@code PaimonConnectorMetadata.getTableStatistics} in STRUCTURE, but uses the legacy iceberg
     * FORMULA ({@code IcebergUtils.getIcebergRowCount} -> {@code getCountFromSummary(summary, true)}:
     * {@code total-records - total-position-deletes}, gated to UNKNOWN when equality deletes are present).
     * Parity decisions:
     * <ul>
     *   <li>System tables -> empty: legacy {@code IcebergSysExternalTable.fetchRowCount} is unconditionally
     *       UNKNOWN; a sys handle would otherwise load the BASE table and misreport its data row count for a
     *       metadata table. (This is a deliberate divergence from paimon, which reports sys-table counts.)</li>
     *   <li>{@code rowCount > 0} gate: legacy data-table consumer is {@code rowCount > 0 ? rowCount : UNKNOWN},
     *       but the NEW consumer takes the value whenever {@code >= 0}, so a 0-row table would wrongly report 0.
     *       Collapsing {@code <= 0} to empty pins the "0 -> UNKNOWN" semantics here (matches paimon).</li>
     *   <li>Ordinary failures degrade to empty; confirmed table absence propagates for guarded engine cleanup.</li>
     * </ul>
     */
    @Override
    public Optional<ConnectorTableStatistics> getTableStatistics(
            ConnectorSession session, ConnectorTableHandle handle) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        if (iceHandle.isSystemTable()) {
            return Optional.empty();
        }
        long rowCount;
        try {
            rowCount = computeRowCount(loadTable(session, iceHandle));
        } catch (ConnectorTableNotFoundException missing) {
            throw missing;
        } catch (Exception e) {
            LOG.warn("Failed to compute Iceberg row count for {}.{}",
                    iceHandle.getDbName(), iceHandle.getTableName(), e);
            return Optional.empty();
        }
        if (rowCount > 0) {
            return Optional.of(new ConnectorTableStatistics(rowCount, -1));
        }
        return Optional.empty();
    }

    /**
     * Table-level row count AS OF the pinned snapshot, for a time-travel read. Same formula as the latest
     * path but reads the pinned snapshot's summary (via {@code table.snapshot(snapshotId)}) instead of
     * {@code currentSnapshot()}, so the CBO estimate matches the rows the scan actually reads. Falls back
     * to the latest path for a system table or a missing/negative snapshot id.
     */
    @Override
    public Optional<ConnectorTableStatistics> getTableStatistics(
            ConnectorSession session, ConnectorTableHandle handle, ConnectorMvccSnapshot snapshot) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        if (iceHandle.isSystemTable() || snapshot == null || snapshot.getSnapshotId() < 0) {
            return getTableStatistics(session, handle);
        }
        long rowCount;
        try {
            rowCount = computeRowCount(loadTable(session, iceHandle).snapshot(snapshot.getSnapshotId()));
        } catch (ConnectorTableNotFoundException missing) {
            throw missing;
        } catch (Exception e) {
            LOG.warn("Failed to compute Iceberg row count at snapshot {} for {}.{}",
                    snapshot.getSnapshotId(), iceHandle.getDbName(), iceHandle.getTableName(), e);
            return Optional.empty();
        }
        if (rowCount > 0) {
            return Optional.of(new ConnectorTableStatistics(rowCount, -1));
        }
        return Optional.empty();
    }

    /**
     * Row count from the current snapshot summary, a faithful port of legacy {@code IcebergUtils
     * .getIcebergRowCount} (which calls {@code getCountFromSummary(summary, true)}, upstream 32a2651f66b /
     * #64648): any equality delete ({@code total-equality-deletes} absent or {@code != "0"}) -> -1 (UNKNOWN),
     * since equality deletes re-project at read time and the summary cannot net them out; otherwise
     * {@code total-records - total-position-deletes}. This best-effort optimizer estimate is not used as an
     * exact query result; COUNT(*) pushdown independently sums live-row counters from the manifest list.
     * Empty table (no current snapshot) -> -1, which the caller maps to UNKNOWN.
     */
    private static long computeRowCount(Table table) {
        return computeRowCount(table.currentSnapshot());
    }

    /** Row count from a specific snapshot's summary (shared by the latest and at-snapshot paths). */
    static long computeRowCount(Snapshot snapshot) {
        if (snapshot == null) {
            return -1;
        }
        Map<String, String> summary = snapshot.summary();
        // Equality-delete gate + null-guard, a faithful port of legacy IcebergUtils.getCountFromSummary(
        // summary, true) (upstream 32a2651f66b, #64648): an absent total-* counter (compaction / replace /
        // overwrite snapshots may omit one — the pre-fix Long.parseLong(null) NPE-d), or any equality delete
        // (total-equality-deletes != "0"), makes the summary row count unsafe -> -1 (caller maps to UNKNOWN),
        // because equality deletes re-project at read time and the summary cannot net them out.
        String equalityDeletes = summary.get(TOTAL_EQUALITY_DELETES);
        String totalRecords = summary.get(TOTAL_RECORDS);
        String positionDeletes = summary.get(TOTAL_POSITION_DELETES);
        if (equalityDeletes == null || totalRecords == null || positionDeletes == null) {
            return -1;
        }
        if (!equalityDeletes.equals("0")) {
            return -1;
        }
        return Long.parseLong(totalRecords) - Long.parseLong(positionDeletes);
    }

    /**
     * Builds the read-path Thrift descriptor for an iceberg plugin table, forking on the catalog type
     * exactly as legacy {@code IcebergExternalTable.toThrift} / {@code IcebergSysExternalTable.toThrift}:
     * an {@code hms}-backed catalog sends {@code TTableType.HIVE_TABLE} carrying a {@link THiveTable}, every
     * other flavor sends {@code TTableType.ICEBERG_TABLE} carrying a {@link TIcebergTable}. The {@code hms}
     * predicate is CASE-INSENSITIVE to match legacy: legacy compares the FIXED constant
     * {@code getIcebergCatalogType()} (= {@code "hms"}) while the raw user value is lower-cased for factory
     * dispatch, so {@code iceberg.catalog.type="HMS"}/{@code "Hms"} still bound a HiveCatalog and emitted
     * {@code HIVE_TABLE}; matching that here keeps descriptor parity (P6.5-T07). Null-safe: an absent
     * {@code iceberg.catalog.type} -&gt; the ICEBERG_TABLE branch.
     *
     * <p>Without this override the SPI default returns {@code null}, so fe-core
     * ({@code PluginDrivenExternalTable.toThrift}) falls back to {@code TTableType.SCHEMA_TABLE} and BE's
     * {@code DescriptorTbl::create} builds a {@code SchemaTableDescriptor} instead of the
     * {@code Hive/IcebergTableDescriptor} legacy produced. BE never consults the descriptor table type for an
     * iceberg sys (JNI) scan, so this is FE-side parity (EXPLAIN/profile) + closes the latent base-table
     * descriptor gap. The SPI signature carries no handle, so this single override covers BOTH base and system
     * tables (legacy uses an identical fork for both), mirroring paimon's connector-level override.
     */
    @Override
    public TTableDescriptor buildTableDescriptor(
            ConnectorSession session,
            long tableId, String tableName, String dbName,
            String remoteName, int numCols, long catalogId) {
        if (IcebergCatalogProperties.TYPE_HMS.equalsIgnoreCase(
                properties.get(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE))) {
            THiveTable tHiveTable = new THiveTable(dbName, tableName, new HashMap<>());
            TTableDescriptor desc = new TTableDescriptor(
                    tableId, TTableType.HIVE_TABLE, numCols, 0, tableName, dbName);
            desc.setHiveTable(tHiveTable);
            return desc;
        }
        TIcebergTable tIcebergTable = new TIcebergTable(dbName, tableName, new HashMap<>());
        TTableDescriptor desc = new TTableDescriptor(
                tableId, TTableType.ICEBERG_TABLE, numCols, 0, tableName, dbName);
        desc.setIcebergTable(tIcebergTable);
        return desc;
    }

    // ========== DDL writes (B1): create/drop database + table ==========

    /**
     * Creates an iceberg namespace, mirroring legacy {@code IcebergMetadataOps.performCreateDb}. HMS, JDBC
     * and Glue catalogs store namespace properties; only HMS and Glue place new tables under a namespace
     * {@code location}. Hadoop, REST, DLF and S3 Tables catalogs reject a non-empty property map (a REST
     * server may ignore namespace properties). The gate is a pure local check run BEFORE the auth context,
     * like paimon. Existence / IF NOT EXISTS is resolved upstream by {@code PluginDrivenExternalCatalog.createDb}.
     */
    @Override
    public void createDatabase(ConnectorSession session, String dbName, Map<String, String> properties) {
        String catalogType = catalogType();
        if (!properties.isEmpty() && !supportsDatabaseProperties(catalogType)) {
            throw new DorisConnectorException(
                    "Not supported: create database with properties for iceberg catalog type: " + catalogType);
        }
        if (properties.containsKey("location") && !supportsDatabaseLocation(catalogType)) {
            throw new DorisConnectorException("Not supported: database property 'location' for iceberg catalog type: "
                    + catalogType + " because it does not determine the default table location");
        }
        try {
            executeAuthenticated(() -> {
                catalogOps.createDatabase(dbName, properties);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException(
                    "Failed to create Iceberg database " + dbName + ": " + e.getMessage(), e);
        }
    }

    private static boolean supportsDatabaseProperties(String catalogType) {
        return IcebergCatalogProperties.TYPE_HMS.equals(catalogType)
                || IcebergCatalogProperties.TYPE_JDBC.equals(catalogType)
                || IcebergCatalogProperties.TYPE_GLUE.equals(catalogType);
    }

    private static boolean supportsDatabaseLocation(String catalogType) {
        return IcebergCatalogProperties.TYPE_HMS.equals(catalogType)
                || IcebergCatalogProperties.TYPE_GLUE.equals(catalogType);
    }

    /**
     * Drops an iceberg namespace, mirroring legacy {@code IcebergMetadataOps.performDropDb}. With
     * {@code force} the contained tables are dropped first, respecting the REST catalog's purge option;
     * the namespace location is captured BEFORE the drop and its empty directory shell pruned afterwards
     * (HMS only). Existence / IF EXISTS is resolved upstream by {@code PluginDrivenExternalCatalog.dropDb}, so
     * {@code ifExists} is accepted for SPI parity but not re-checked here.
     *
     * <p>A {@code force} drop cascades the contained iceberg VIEWS as well (they live in their own namespace,
     * so the table cascade alone would leave them behind and {@code dropNamespace} would fail "not empty").
     */
    @Override
    public void dropDatabase(ConnectorSession session, String dbName, boolean ifExists, boolean force) {
        Optional<String> namespaceLocation;
        try {
            namespaceLocation = executeAuthenticated(() -> {
                Optional<String> location;
                try {
                    location = isHmsCatalog()
                            ? catalogOps.loadNamespaceLocation(dbName) : Optional.empty();
                    if (force) {
                        boolean purge = shouldPurgeOnDrop();
                        for (String table : catalogOps.listTableNames(dbName)) {
                            catalogOps.dropTable(dbName, table, purge);
                        }
                        // Cascade the views too, mirroring legacy IcebergMetadataOps.performDropDb: iceberg
                        // VIEWS live in their own namespace (listTableNames subtracts them), so without this the
                        // dropDatabase below would fail loud ("namespace not empty") when the db still has views.
                        for (String view : catalogOps.listViewNames(dbName)) {
                            catalogOps.dropView(dbName, view);
                        }
                    }
                } catch (NoSuchNamespaceException e) {
                    // FORCE drop of a namespace whose remote side is already gone: tolerate it as a silent
                    // success, mirroring legacy IcebergMetadataOps.performDropDb (which swallowed
                    // NoSuchNamespaceException during the force cascade). The FE cache still holds the db but
                    // the remote namespace vanished (e.g. dropped out-of-band) -> nothing left to drop or
                    // clean up. The location probe (HMS only) runs before the cascade, so the tolerant region
                    // covers it too. A non-force drop keeps failing loud (legacy parity: only FORCE tolerates
                    // a missing namespace).
                    if (!force) {
                        throw e;
                    }
                    LOG.info("drop database[{}] force which does not exist", dbName);
                    return Optional.<String>empty();
                }
                catalogOps.dropDatabase(dbName);
                return location;
            });
        } catch (Exception e) {
            throw new DorisConnectorException(
                    "Failed to drop Iceberg database " + dbName + ": " + e.getMessage(), e);
        }
        // Cleanup runs OUTSIDE the iceberg auth scope: it is engine-side (its own storage creds) and
        // best-effort (failures are swallowed by the engine), so it must never fail the completed drop.
        namespaceLocation.ifPresent(location ->
                storage().cleanupEmptyManagedLocation(location, Collections.emptyList()));
    }

    /**
     * Creates an iceberg table, mirroring legacy {@code IcebergMetadataOps.performCreateTable}: the neutral
     * request is turned into an iceberg Schema / PartitionSpec / SortOrder / properties (with the Doris
     * merge-on-read defaults) by {@link IcebergSchemaBuilder}, then created through the seam. The artifact
     * build is pure (no remote call) and runs outside the auth context. Existence / IF NOT EXISTS is resolved
     * upstream by {@code PluginDrivenExternalCatalog.createTable}.
     */
    @Override
    public void createTable(ConnectorSession session, ConnectorCreateTableRequest request) {
        // Reject DLF before any namespace lookup: the DLF adapter is read-only and a remote lookup could
        // otherwise hide that invariant behind an unrelated missing-namespace or connectivity failure.
        if (IcebergCatalogProperties.TYPE_DLF.equals(catalogProps.getFlavor())) {
            throw new DorisConnectorException("CREATE TABLE is not supported for Iceberg DLF catalogs");
        }
        rejectDistribution(request);
        rejectReservedRowLineageColumns(request);
        validateSortOrder(request);
        Schema schema = IcebergSchemaBuilder.buildSchema(request.getColumns());
        boolean spatial = false;
        for (Types.NestedField field : schema.columns()) {
            spatial |= IcebergSpatialSchemaValidator.containsSpatial(field.type());
        }
        if (spatial) {
            IcebergSpatialSchemaValidator.validateTable(schema,
                    IcebergSchemaBuilder.getEffectiveFormatVersion(request.getProperties(), properties),
                    IcebergSchemaBuilder.getEffectiveFileFormatName(request.getProperties(), properties));
        }
        PartitionSpec partitionSpec = IcebergSchemaBuilder.buildPartitionSpec(request.getPartitionSpec(), schema);
        SortOrder sortOrder = IcebergSchemaBuilder.buildSortOrder(request.getSortOrder(), schema);
        // Pass the catalog properties so a catalog-level table-default/override.format-version is respected
        // instead of being forced to v2 (upstream 25f291673f1, #63825). `properties` holds the raw catalog
        // CREATE properties (ConnectorFactory.createConnector(catalogProperty.getProperties())).
        Map<String, String> tableProperties =
                IcebergSchemaBuilder.buildTableProperties(request.getProperties(), properties);
        if (request.getColumns().stream().anyMatch(column -> IcebergSchemaBuilder.isVariant(column.getType()))) {
            IcebergWriterHelper.validateVariantWriteFormat(
                    IcebergSchemaBuilder.getEffectiveFormatVersion(tableProperties, properties),
                    IcebergSchemaBuilder.getEffectiveFileFormat(tableProperties, properties));
        }
        applyCreateTableComment(tableProperties, request.getComment());
        try {
            executeAuthenticated(() -> {
                catalogOps.createTable(request.getDbName(), request.getTableName(),
                        schema, partitionSpec, sortOrder, tableProperties);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to create Iceberg table "
                    + request.getDbName() + "." + request.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /**
     * Folds a {@code CREATE TABLE ... COMMENT '...'} clause into the iceberg table property the rest of the
     * stack reads the comment from ({@link #TABLE_COMMENT_PROP}).
     *
     * <p>The SPI converter ({@code CreateTableInfoToConnectorRequestConverter.convert}) fills two DISTINCT
     * nereids fields: {@code request.getComment()} from the {@code COMMENT} clause and
     * {@code request.getProperties()} from the {@code PROPERTIES(...)} map. Legacy
     * {@code IcebergMetadataOps.performCreateTable} passed only the latter to iceberg, so a user's
     * {@code COMMENT} clause was silently dropped at create time and every reader downstream —
     * {@link #getTableComment}, the {@code COMMENT} clause of SHOW CREATE TABLE,
     * {@code information_schema.tables.TABLE_COMMENT}, SHOW TABLE STATUS — reported a table with no comment,
     * through a dedicated iceberg catalog and through an HMS gateway alike.</p>
     *
     * <p>Resolution mirrors the same fix already shipped for paimon ({@code PaimonSchemaBuilder.build}):
     * an explicit {@code properties["comment"]} WINS (preserving the legacy persisted-comment behavior,
     * including a deliberate empty one), else the {@code COMMENT} clause is used. A blank clause is not
     * written at all: nereids defaults {@code CreateTableInfo.comment} to {@code ""} when the clause is
     * omitted, so stamping it unconditionally would add a noise {@code "comment" = ""} to the PROPERTIES of
     * every iceberg table Doris creates.</p>
     */
    // package-private for unit test; reached only via createTable() in production.
    static void applyCreateTableComment(Map<String, String> tableProperties, String createComment) {
        if (tableProperties.containsKey(TABLE_COMMENT_PROP)) {
            return;
        }
        if (createComment == null || createComment.isEmpty()) {
            return;
        }
        tableProperties.put(TABLE_COMMENT_PROP, createComment);
    }

    /**
     * Rejects a user-defined column whose name collides with an Iceberg reserved metadata column. The file path
     * and row position columns are reserved for every table version; v3 row-lineage names are reserved only on
     * format-version &ge; 3 tables. Moved off
     * fe-core {@code CreateTableInfo.validateIcebergRowLineageColumns} — the connector owns the iceberg
     * column-name convention. Uses the full effective-format-version precedence (catalog
     * {@code table-override} &gt; table request &gt; catalog {@code table-default}). Behavior differs from the
     * former fe-core analysis-time check: it runs during {@code createTable} (later, and NOT reached when an
     * {@code IF NOT EXISTS} hits an existing table — accepted relaxation) and throws
     * {@link DorisConnectorException} rather than an engine {@code AnalysisException}; the message is unchanged.
     */
    private void rejectReservedRowLineageColumns(ConnectorCreateTableRequest request) {
        int formatVersion = IcebergSchemaBuilder.getEffectiveFormatVersion(request.getProperties(), properties);
        for (ConnectorColumn column : request.getColumns()) {
            String name = column.getName();
            rejectReservedMetadataColumn(name);
            if (formatVersion >= ICEBERG_ROW_LINEAGE_MIN_VERSION
                    && (ICEBERG_ROW_ID_COL.equalsIgnoreCase(name)
                    || ICEBERG_LAST_UPDATED_SEQUENCE_NUMBER_COL.equalsIgnoreCase(name))) {
                throw new DorisConnectorException("Cannot create Iceberg v" + formatVersion
                        + " table with reserved row lineage column: " + name);
            }
        }
    }

    private static void rejectReservedMetadataColumn(String name) {
        if (ICEBERG_FILE_PATH_COL.equalsIgnoreCase(name)
                || ICEBERG_ROW_POSITION_COL.equalsIgnoreCase(name)) {
            throw new DorisConnectorException("Cannot create Iceberg table with reserved metadata column: " + name);
        }
    }

    private static void rejectReservedMetadataColumns(Table table, Schema schema) {
        // External upgrades bypass Doris DDL. The selected snapshot can still contain a pre-rename field.
        IcebergWriterHelper.validateRowLineageSchema(schema, getFormatVersion(table), "read");
        for (Types.NestedField field : schema.columns()) {
            rejectReservedMetadataColumn(field.name());
        }
    }

    /**
     * Rejects a {@code DISTRIBUTE BY} clause: iceberg has no hash/random distribution, buckets are expressed via
     * {@code bucket(num, column)} inside {@code PARTITIONED BY}. Moved off fe-core {@code CreateTableInfo.validate}
     * — the connector owns the iceberg DDL rule. {@code request.getBucketSpec() != null} iff the user wrote
     * {@code DISTRIBUTE BY}. Message kept byte-identical to the former fe-core wording.
     */
    // package-private for unit test; reached only via createTable() in production.
    void rejectDistribution(ConnectorCreateTableRequest request) {
        if (request.getBucketSpec() != null) {
            throw new DorisConnectorException("Iceberg doesn't support 'DISTRIBUTE BY', "
                    + "and you can use 'bucket(num, column)' in 'PARTITIONED BY'.");
        }
    }

    /**
     * Validates the create-time write sort order ({@code CREATE TABLE ... ORDER BY (...)}) against the request
     * columns: every sort column must exist, be a sortable (non metric-only) type, and appear at most once. Moved
     * off fe-core {@code CreateTableInfo.validateIcebergSortOrder} — the iceberg connector owns this now that it is
     * the sole {@code SUPPORTS_SORT_ORDER} declarer (fe-core rejects a sort order on any non-declaring engine up
     * front). Runs BEFORE {@link IcebergSchemaBuilder#buildSchema} so a bad sort column surfaces this message
     * rather than a downstream schema-build error. Existence + duplicate checks are case-insensitive, mirroring the
     * former fe-core {@code CASE_INSENSITIVE_ORDER} maps.
     */
    // package-private for unit test; reached only via createTable() in production.
    void validateSortOrder(ConnectorCreateTableRequest request) {
        List<ConnectorSortField> sortOrder = request.getSortOrder();
        if (sortOrder == null || sortOrder.isEmpty()) {
            return;
        }
        Map<String, ConnectorColumn> columnMap = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (ConnectorColumn column : request.getColumns()) {
            columnMap.put(column.getName(), column);
        }
        for (ConnectorSortField field : sortOrder) {
            String sortCol = field.getColumnName();
            ConnectorColumn column = columnMap.get(sortCol);
            if (column == null) {
                throw new DorisConnectorException("Sort order column '" + sortCol + "' does not exist in table");
            }
            String typeName = column.getType().getTypeName();
            if (isMetricOnlyType(typeName)) {
                throw new DorisConnectorException("Sort order column '" + sortCol
                        + "' has unsupported type: " + typeName);
            }
        }
        Set<String> sortColSet = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (ConnectorSortField field : sortOrder) {
            if (!sortColSet.add(field.getColumnName())) {
                throw new DorisConnectorException("Duplicate sort order column: " + field.getColumnName());
            }
        }
    }

    // Mirrors fe-core DataType.isOnlyMetricType(): HLL / BITMAP / QUANTILE_STATE cannot be sorted. These types are
    // not representable in an iceberg table, so this is a defensive parity check reached only if such a column ever
    // reaches createTable ahead of the schema builder.
    private static boolean isMetricOnlyType(String typeName) {
        return "HLL".equalsIgnoreCase(typeName)
                || "BITMAP".equalsIgnoreCase(typeName)
                || "QUANTILE_STATE".equalsIgnoreCase(typeName);
    }

    /**
     * Drops an iceberg table, mirroring legacy {@code IcebergMetadataOps.performDropTable}: the table location
     * is captured BEFORE the drop (HMS only), then the table is dropped and the empty directory shell pruned.
     * REST catalogs can opt out of purging the data and metadata files. {@code PluginDrivenExternalCatalog}
     * has already resolved the handle / IF EXISTS upstream.
     *
     * <p>This handles TABLES only: a DROP on an iceberg view is routed to {@link #dropView} by
     * {@code PluginDrivenExternalCatalog.dropTable} (via {@link #viewExists}) BEFORE the handle is resolved,
     * mirroring legacy {@code IcebergMetadataOps.dropTableImpl}'s viewExists -> performDropView dispatch.
     */
    @Override
    public void dropTable(ConnectorSession session, ConnectorTableHandle handle) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        Optional<String> tableLocation;
        try {
            tableLocation = executeAuthenticated(() -> {
                Optional<String> location = isHmsCatalog()
                        ? catalogOps.loadTableLocation(iceHandle.getDbName(), iceHandle.getTableName())
                        : Optional.empty();
                catalogOps.dropTable(iceHandle.getDbName(), iceHandle.getTableName(), shouldPurgeOnDrop());
                return location;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to drop Iceberg table "
                    + iceHandle.getDbName() + "." + iceHandle.getTableName() + ": " + e.getMessage(), e);
        }
        tableLocation.ifPresent(location ->
                storage().cleanupEmptyManagedLocation(location, IcebergSchemaBuilder.tableLocationChildDirs()));
    }

    private boolean shouldPurgeOnDrop() {
        // REST can unregister without deleting files; HadoopCatalog may delete its directory even with purge=false.
        return !IcebergCatalogProperties.TYPE_REST.equals(catalogType())
                || IcebergRestMetaStoreProperties.of(properties).isDropWithPurgeEnabled();
    }

    /**
     * Renames a table, mirroring legacy {@code IcebergMetadataOps.renameTableImpl}: a thin seam delegation
     * ({@code catalog.renameTable}) inside the auth context. {@code newName} is the rename target's name in
     * the same (remote) database — kept as-is as the new remote name, mirroring how {@code createTable} names
     * a new table (iceberg has no separate remote-name mapping).
     */
    @Override
    public void renameTable(ConnectorSession session, ConnectorTableHandle handle, String newName) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            executeAuthenticated(() -> {
                catalogOps.renameTable(iceHandle.getDbName(), iceHandle.getTableName(), newName);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to rename Iceberg table "
                    + iceHandle.getDbName() + "." + iceHandle.getTableName() + " to " + newName
                    + ": " + e.getMessage(), e);
        }
    }

    /**
     * Sets table properties for {@code ALTER TABLE ... SET (...)}: a thin seam delegation inside the auth
     * context. The seam puts every entry into one {@code UpdateProperties} commit, so a map iceberg rejects
     * (a format-version downgrade, say) leaves the table exactly as it was, valid entries included.
     */
    @Override
    public void setTableProperties(ConnectorSession session, ConnectorTableHandle handle,
            Map<String, String> properties) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            executeAuthenticated(() -> {
                if (IcebergSpatialSchemaValidator.containsFormatProperty(properties)) {
                    // The preflight owns its load even when spatial format validation rejects it.
                    catalogOps.withTable(iceHandle.getDbName(), iceHandle.getTableName(), table -> {
                        int version = getEffectiveFormatVersion(table, properties);
                        if (properties.containsKey(TableProperties.FORMAT_VERSION)) {
                            // Reject the whole property update before a V2 user field becomes ambiguous.
                            IcebergWriterHelper.validateRowLineageSchema(table.schema(), version, "upgrade to");
                        }
                        if (IcebergSpatialSchemaValidator.containsSpatial(table.schema())) {
                            IcebergSpatialSchemaValidator.validateTable(
                                    version,
                                    getEffectiveFileFormat(table, properties));
                        }
                        return null;
                    });
                }
                catalogOps.setTableProperties(iceHandle.getDbName(), iceHandle.getTableName(), properties);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to set properties for Iceberg table "
                    + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    private static int getEffectiveFormatVersion(Table table, Map<String, String> properties) {
        String version = properties.get(TableProperties.FORMAT_VERSION);
        if (version == null) {
            return getFormatVersion(table);
        }
        try {
            return Integer.parseInt(version);
        } catch (NumberFormatException ignored) {
            return getFormatVersion(table);
        }
    }

    private static String getEffectiveFileFormat(Table table, Map<String, String> properties) {
        Map<String, String> effective = new HashMap<>(table.properties());
        effective.putAll(properties);
        String format = effective.get("write-format");
        if (format == null) {
            format = effective.get(TableProperties.DEFAULT_FILE_FORMAT);
        }
        return format == null ? IcebergWriterHelper.getFileFormat(table).name() : format;
    }

    // ========== Column evolution (B2) — mirror legacy IcebergMetadataOps add/drop/rename/modify/reorder ==========

    /**
     * Adds a column, mirroring legacy {@code IcebergMetadataOps.addColumn}/{@code addOneColumn}: the neutral
     * column is turned into an iceberg type + parsed DEFAULT literal PURELY (outside auth), then committed
     * through the seam at {@code position} ({@code null} = append at the end). A non-nullable column cannot be
     * added to an existing iceberg table (legacy parity).
     */
    @Override
    public void addColumn(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorColumn column, ConnectorColumnPosition position) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        rejectReservedMetadataColumn(column.getName());
        IcebergColumnChange change = toAddColumnChange(column);
        try {
            executeAuthenticated(() -> {
                validateSpatialColumnChanges(iceHandle, Collections.singletonList(change));
                catalogOps.addColumn(iceHandle.getDbName(), iceHandle.getTableName(), change, position);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to add column " + column.getName() + " to Iceberg table "
                    + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /** Adds columns in one schema update, mirroring legacy {@code IcebergMetadataOps.addColumns}. */
    @Override
    public void addColumns(ConnectorSession session, ConnectorTableHandle handle, List<ConnectorColumn> columns) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        List<IcebergColumnChange> changes = new ArrayList<>(columns.size());
        for (ConnectorColumn column : columns) {
            rejectReservedMetadataColumn(column.getName());
            changes.add(toAddColumnChange(column));
        }
        try {
            executeAuthenticated(() -> {
                validateSpatialColumnChanges(iceHandle, changes);
                catalogOps.addColumns(iceHandle.getDbName(), iceHandle.getTableName(), changes);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to add columns to Iceberg table "
                    + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /** Drops a column, mirroring legacy {@code IcebergMetadataOps.dropColumn}. */
    @Override
    public void dropColumn(ConnectorSession session, ConnectorTableHandle handle, String columnName) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            executeAuthenticated(() -> {
                catalogOps.dropColumn(iceHandle.getDbName(), iceHandle.getTableName(), columnName);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to drop column " + columnName + " from Iceberg table "
                    + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /** Renames a column, mirroring legacy {@code IcebergMetadataOps.renameColumn}. */
    @Override
    public void renameColumn(ConnectorSession session, ConnectorTableHandle handle, String oldName,
            String newName) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        rejectReservedMetadataColumn(newName);
        try {
            executeAuthenticated(() -> {
                catalogOps.renameColumn(iceHandle.getDbName(), iceHandle.getTableName(), oldName, newName);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to rename column " + oldName + " to " + newName
                    + " in Iceberg table " + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /**
     * Modifies a column, mirroring legacy {@code IcebergMetadataOps.modifyColumn}: the neutral column is turned
     * into the full iceberg type PURELY (scalar leaf or the whole {@code STRUCT}/{@code ARRAY}/{@code MAP} tree,
     * carrying nested nullability + per-field comments), then the seam validates the current column
     * (exists / not optional&rarr;required) and either commits a scalar {@code updateColumn} or diffs the new
     * complex type against the current one field-by-field ({@link IcebergComplexTypeDiff}), plus make-optional +
     * reposition.
     *
     * <p>A complex-type modify may only carry a {@code NULL} default (legacy
     * {@code validateForModifyComplexColumn} parity), checked here before the remote call.</p>
     */
    @Override
    public void modifyColumn(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorColumn column, ConnectorColumnPosition position) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        validateCommonColumnInfo(column);
        if (isComplexType(column.getType()) && column.getDefaultValue() != null) {
            throw new DorisConnectorException("Complex type default value only supports NULL: " + column.getName());
        }
        Type icebergType;
        try {
            icebergType = IcebergSchemaBuilder.buildColumnType(column.getType());
        } catch (DorisConnectorException buildError) {
            // VARBINARY, how iceberg BINARY / FIXED is read, has no iceberg type of its own, and a nested narrowing
            // to an iceberg-unrepresentable type (e.g. ARRAY<INT> -> ARRAY<SMALLINT>) throws a generic
            // "Unsupported type for Iceberg: SMALLINT" here. Both are resolved against the CURRENT type.
            icebergType = keepRestatedBinaryType(iceHandle, ConnectorColumnPath.of(column.getName()), column,
                    buildError);
        }
        // Carry the neutral source type so a complex-type diff can read each STRUCT field's commentSpecified.
        IcebergColumnChange change = new IcebergColumnChange(column.getName(), icebergType,
                column.getComment(), null, column.isNullable(), column.getType());
        boolean nullableSpecified = column.isNullableSpecified();
        boolean commentSpecified = column.isCommentSpecified();
        try {
            executeAuthenticated(() -> {
                validateSpatialColumnChanges(iceHandle, Collections.singletonList(change));
                catalogOps.modifyColumn(iceHandle.getDbName(), iceHandle.getTableName(), change,
                        nullableSpecified, commentSpecified, position);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to modify column " + column.getName()
                    + " in Iceberg table " + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /**
     * Keeps the CURRENT iceberg type of a {@code MODIFY COLUMN} target that the requested VARBINARY restates. Doris
     * reads iceberg BINARY and FIXED(n) as VARBINARY and VARBINARY(n), which have no iceberg type of their own, so
     * restating how such a column or field is read is the only way to change its nullability, comment or
     * position (branch-4.x {@code IcebergMetadataOps.resolvePrimitiveTypeForModify} keeps the iceberg type the same
     * way). Any other requested type that did not build gets {@link #upgradeNestedModifyError}.
     */
    private Type keepRestatedBinaryType(IcebergTableHandle handle, ConnectorColumnPath path,
            ConnectorColumn column, DorisConnectorException buildError) {
        if ("VARBINARY".equals(column.getType().getTypeName().toUpperCase(Locale.ROOT))) {
            Types.NestedField current = loadModifyTarget(handle, path);
            if (current != null && current.type().isPrimitiveType()
                    && IcebergTypeMapping.isReadAs(current.type().asPrimitiveType(), column.getType())) {
                return current.type();
            }
        }
        throw upgradeNestedModifyError(handle, path, column, buildError);
    }

    /**
     * Upgrades the generic "Unsupported type for Iceberg" error from a failed complex-type build into the legacy
     * "Cannot change &lt;old&gt; to &lt;new&gt; in nested types" message, by walking the requested nested type
     * against the CURRENT column type. Best-effort: a scalar modify, a load failure, or no offending nested leaf
     * keeps the original build error — so no other modify path changes.
     */
    private DorisConnectorException upgradeNestedModifyError(IcebergTableHandle handle, ConnectorColumnPath path,
            ConnectorColumn column, DorisConnectorException buildError) {
        if (!isComplexType(column.getType())) {
            return buildError;
        }
        Types.NestedField current = loadModifyTarget(handle, path);
        if (current != null && !current.type().isPrimitiveType()) {
            try {
                IcebergComplexTypeDiff.validateNestedModifyRepresentable(current.type(), column.getType());
            } catch (DorisConnectorException parityError) {
                return parityError;
            }
        }
        return buildError;
    }

    /**
     * The current field at {@code path}, read only to resolve a requested type that did not build: null when the
     * table does not load or has no such field, which keeps the original build error.
     */
    private Types.NestedField loadModifyTarget(IcebergTableHandle handle, ConnectorColumnPath path) {
        try {
            return executeAuthenticated(() -> catalogOps.withTable(handle.getDbName(), handle.getTableName(),
                    table -> IcebergNestedColumnEvolution.findModifyTarget(table.schema(), path)));
        } catch (Exception ignored) {
            // load failed -> keep the original build error
            return null;
        }
    }

    /** Reorders columns, mirroring legacy {@code IcebergMetadataOps.reorderColumns}. */
    @Override
    public void reorderColumns(ConnectorSession session, ConnectorTableHandle handle, List<String> newOrder) {
        if (newOrder == null || newOrder.isEmpty()) {
            throw new DorisConnectorException("Reorder columns failed: the new order is empty");
        }
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            executeAuthenticated(() -> {
                catalogOps.reorderColumns(iceHandle.getDbName(), iceHandle.getTableName(), newOrder);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to reorder columns in Iceberg table "
                    + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    // ===== Nested (dotted-path) column evolution (#65329) — mirror legacy IcebergMetadataOps ColumnPath ops =====
    // The fe-core bridge routes ONLY nested paths to add/drop/rename/modify (top-level still flows through the
    // flat ops above); modifyColumnComment is the sole entrypoint for MODIFY COLUMN ... COMMENT and receives both
    // flat and nested paths. The neutral column is turned into an iceberg type PURELY (outside auth), then the
    // whole resolve + UpdateSchema commit runs through the seam inside ONE auth context (no partial commit).
    // A nested field does not conflict with top-level row lineage. Flat ADD and RENAME check the loaded table.

    /**
     * Adds a nested field at {@code path}, mirroring legacy {@code IcebergMetadataOps.addColumn(ColumnPath,...)}:
     * a new nested field must be nullable; the parent must resolve to a struct and the leaf must not collide with
     * an existing sibling (checked in the seam against the loaded schema). A single-part path degrades to the flat
     * {@link #addColumn(ConnectorSession, ConnectorTableHandle, ConnectorColumn, ConnectorColumnPosition)}.
     */
    @Override
    public void addNestedColumn(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorColumnPath path, ConnectorColumn column, ConnectorColumnPosition position) {
        if (!path.isNested()) {
            addColumn(session, handle, column, position);
            return;
        }
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        validateCommonColumnInfo(column);
        if (column.getDefaultValue() != null) {
            throw new DorisConnectorException(
                    "DEFAULT and ON UPDATE are not supported for Iceberg nested ADD COLUMN: " + path.getFullPath());
        }
        if (!column.isNullable()) {
            throw new DorisConnectorException("New nested field '" + path.getFullPath() + "' must be nullable");
        }
        Type icebergType = IcebergSchemaBuilder.buildNestedFieldType(column.getType());
        IcebergColumnChange change = new IcebergColumnChange(path.getLeafName(), icebergType,
                column.getComment(), null, column.isNullable());
        try {
            executeAuthenticated(() -> {
                validateSpatialColumnChanges(iceHandle, Collections.singletonList(change));
                catalogOps.addNestedColumn(iceHandle.getDbName(), iceHandle.getTableName(), path, change, position);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to add nested column " + path.getFullPath()
                    + " to Iceberg table " + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /**
     * Drops the nested field at {@code path}, mirroring legacy {@code IcebergMetadataOps.dropColumn(ColumnPath,...)}.
     */
    @Override
    public void dropNestedColumn(ConnectorSession session, ConnectorTableHandle handle, ConnectorColumnPath path) {
        if (!path.isNested()) {
            dropColumn(session, handle, path.getTopLevelName());
            return;
        }
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            executeAuthenticated(() -> {
                catalogOps.dropNestedColumn(iceHandle.getDbName(), iceHandle.getTableName(), path);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to drop nested column " + path.getFullPath()
                    + " from Iceberg table " + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /**
     * Renames the nested field at {@code path} to {@code newName}, mirroring legacy
     * {@code IcebergMetadataOps.renameColumn(ColumnPath,...)} (with the iceberg identifier-field path fixup).
     */
    @Override
    public void renameNestedColumn(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorColumnPath path, String newName) {
        if (!path.isNested()) {
            renameColumn(session, handle, path.getTopLevelName(), newName);
            return;
        }
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            executeAuthenticated(() -> {
                catalogOps.renameNestedColumn(iceHandle.getDbName(), iceHandle.getTableName(), path, newName);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to rename nested column " + path.getFullPath()
                    + " to " + newName + " in Iceberg table " + iceHandle.getDbName() + "."
                    + iceHandle.getTableName() + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /**
     * Modifies the nested field at {@code path}, mirroring legacy {@code IcebergMetadataOps.modifyColumn(
     * ColumnPath,...)}: a primitive change is an iceberg promotion, a complex change is diffed field-by-field
     * ({@link IcebergComplexTypeDiff}); a complex modify may only carry a NULL default. The
     * {@code nullableSpecified}/{@code commentSpecified} #65329 flags (threaded from the fe-catalog Column via
     * {@code ConnectorColumnConverter.toConnectorColumn}) drive the omit-preserves-metadata behavior in the seam.
     */
    @Override
    public void modifyNestedColumn(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorColumnPath path, ConnectorColumn column, ConnectorColumnPosition position) {
        if (!path.isNested()) {
            modifyColumn(session, handle, column, position);
            return;
        }
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        validateCommonColumnInfo(column);
        if (column.getDefaultValue() != null) {
            if (isComplexType(column.getType())) {
                throw new DorisConnectorException(
                        "Complex type default value only supports NULL: " + path.getFullPath());
            }
            throw new DorisConnectorException(
                    "Modifying default values is not supported for Iceberg columns: " + path.getFullPath());
        }
        Type icebergType;
        try {
            icebergType = IcebergSchemaBuilder.buildNestedFieldType(column.getType());
        } catch (DorisConnectorException buildError) {
            // Preserve the complete target identity so the current type cannot be read from a same-named
            // top-level field.
            icebergType = keepRestatedBinaryType(iceHandle, path, column, buildError);
        }
        // Carry the neutral source type so the nested complex-type diff can read each STRUCT field's
        // commentSpecified (an omitted COMMENT on a sub-field must keep its current doc, not clear it).
        IcebergColumnChange change = new IcebergColumnChange(path.getLeafName(), icebergType,
                column.getComment(), null, column.isNullable(), column.getType());
        boolean nullableSpecified = column.isNullableSpecified();
        boolean commentSpecified = column.isCommentSpecified();
        try {
            executeAuthenticated(() -> {
                validateSpatialColumnChanges(iceHandle, Collections.singletonList(change));
                catalogOps.modifyNestedColumn(iceHandle.getDbName(), iceHandle.getTableName(), path, change,
                        nullableSpecified, commentSpecified, position);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to modify nested column " + path.getFullPath()
                    + " in Iceberg table " + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /**
     * Sets (or clears) the comment/doc of the field at {@code path}, mirroring legacy
     * {@code IcebergMetadataOps.modifyColumnComment}. This is the sole entrypoint for {@code MODIFY COLUMN ...
     * COMMENT} (no flat SPI equivalent) and handles BOTH a single-part (flat column) and a nested path; a comment
     * on a list-element / map-value pseudo-field is rejected in the seam.
     */
    @Override
    public void modifyColumnComment(ConnectorSession session, ConnectorTableHandle handle,
            ConnectorColumnPath path, String comment) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            executeAuthenticated(() -> {
                catalogOps.modifyColumnComment(iceHandle.getDbName(), iceHandle.getTableName(), path, comment);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to modify comment for column " + path.getFullPath()
                    + " in Iceberg table " + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    // ========== Branch / tag refs (B4) — mirror legacy IcebergMetadataOps createOrReplace/drop Branch/Tag ==========

    /**
     * Creates or replaces a branch, mirroring legacy {@code IcebergMetadataOps.createOrReplaceBranchImpl}: the
     * whole {@code ManageSnapshots} build + commit (which reads the live table's current snapshot / refs) runs
     * through the seam inside the auth context. The neutral {@link BranchChange} carries the SQL options; the
     * iceberg {@code ManageSnapshots} logic stays in the seam.
     */
    @Override
    public void createOrReplaceBranch(ConnectorSession session, ConnectorTableHandle handle, BranchChange branch) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            executeAuthenticated(() -> {
                catalogOps.createOrReplaceBranch(iceHandle.getDbName(), iceHandle.getTableName(), branch);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to create or replace branch " + branch.getName()
                    + " on Iceberg table " + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /** Creates or replaces a tag, mirroring legacy {@code IcebergMetadataOps.createOrReplaceTagImpl}. */
    @Override
    public void createOrReplaceTag(ConnectorSession session, ConnectorTableHandle handle, TagChange tag) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            executeAuthenticated(() -> {
                catalogOps.createOrReplaceTag(iceHandle.getDbName(), iceHandle.getTableName(), tag);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to create or replace tag " + tag.getName()
                    + " on Iceberg table " + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /** Drops a branch, mirroring legacy {@code IcebergMetadataOps.dropBranchImpl}. */
    @Override
    public void dropBranch(ConnectorSession session, ConnectorTableHandle handle, DropRefChange branch) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            executeAuthenticated(() -> {
                catalogOps.dropBranch(iceHandle.getDbName(), iceHandle.getTableName(), branch);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to drop branch " + branch.getName()
                    + " from Iceberg table " + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /** Drops a tag, mirroring legacy {@code IcebergMetadataOps.dropTagImpl}. */
    @Override
    public void dropTag(ConnectorSession session, ConnectorTableHandle handle, DropRefChange tag) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            executeAuthenticated(() -> {
                catalogOps.dropTag(iceHandle.getDbName(), iceHandle.getTableName(), tag);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to drop tag " + tag.getName()
                    + " from Iceberg table " + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    // ===== Partition evolution (B5) — mirror legacy IcebergMetadataOps add/drop/replace PartitionField =====

    /**
     * Adds a partition field, mirroring legacy {@code IcebergMetadataOps.addPartitionField}: the whole
     * {@code UpdatePartitionSpec} build + commit (which reads the live table) runs through the seam inside the
     * auth context. The neutral {@link PartitionFieldChange} carries the SQL transform; the iceberg
     * {@code Term}/{@code UpdatePartitionSpec} logic stays in the seam.
     */
    @Override
    public void addPartitionField(ConnectorSession session, ConnectorTableHandle handle,
            PartitionFieldChange change) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            executeAuthenticated(() -> {
                catalogOps.addPartitionField(iceHandle.getDbName(), iceHandle.getTableName(), change);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to add partition field to Iceberg table "
                    + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /** Drops a partition field, mirroring legacy {@code IcebergMetadataOps.dropPartitionField}. */
    @Override
    public void dropPartitionField(ConnectorSession session, ConnectorTableHandle handle,
            PartitionFieldChange change) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            executeAuthenticated(() -> {
                catalogOps.dropPartitionField(iceHandle.getDbName(), iceHandle.getTableName(), change);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to drop partition field from Iceberg table "
                    + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /** Replaces a partition field, mirroring legacy {@code IcebergMetadataOps.replacePartitionField}. */
    @Override
    public void replacePartitionField(ConnectorSession session, ConnectorTableHandle handle,
            PartitionFieldChange change) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            executeAuthenticated(() -> {
                catalogOps.replacePartitionField(iceHandle.getDbName(), iceHandle.getTableName(), change);
                return null;
            });
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to replace partition field in Iceberg table "
                    + iceHandle.getDbName() + "." + iceHandle.getTableName()
                    + ": " + ExceptionUtils.getRootCauseMessage(e), e);
        }
    }

    /**
     * Builds the iceberg {@code ADD COLUMN} artifacts from a neutral column, mirroring legacy
     * {@code addOneColumn}: reject aggregated / auto-inc columns and a non-nullable add, build the iceberg
     * type, parse the DEFAULT literal. Pure (no remote call); runs outside the auth context.
     */
    private IcebergColumnChange toAddColumnChange(ConnectorColumn column) {
        validateCommonColumnInfo(column);
        if (!column.isNullable()) {
            throw new DorisConnectorException("can't add a non-nullable column to an Iceberg table: "
                    + column.getName());
        }
        Type icebergType = IcebergSchemaBuilder.buildColumnType(column.getType());
        return new IcebergColumnChange(column.getName(), icebergType, column.getComment(),
                IcebergSchemaBuilder.parseDefaultLiteral(column.getDefaultValue(), icebergType),
                column.isNullable());
    }

    /** Runs inside the caller's authentication scope; ordinary columns do not require an extra load. */
    private void validateSpatialColumnChanges(IcebergTableHandle handle, List<IcebergColumnChange> changes) {
        boolean spatial = false;
        for (IcebergColumnChange change : changes) {
            spatial |= IcebergSpatialSchemaValidator.containsSpatial(change.getType());
            IcebergSpatialSchemaValidator.validateSpatialCrs(change.getType());
        }
        if (spatial) {
            catalogOps.withTable(handle.getDbName(), handle.getTableName(), table -> {
                IcebergSpatialSchemaValidator.validateTable(getFormatVersion(table),
                        IcebergWriterHelper.getFileFormat(table).name());
                return null;
            });
        }
    }

    /** Rejects aggregated / auto-increment columns on iceberg, mirroring legacy {@code validateCommonColumnInfo}. */
    private static void validateCommonColumnInfo(ConnectorColumn column) {
        if (column.isAggregated()) {
            throw new DorisConnectorException("Can not specify aggregation method for iceberg table column: "
                    + column.getName());
        }
        if (column.isAutoInc()) {
            throw new DorisConnectorException("Can not specify auto incremental iceberg table column: "
                    + column.getName());
        }
    }

    /** Whether a neutral type is a complex (STRUCT / ARRAY / MAP) type, by its type name. */
    private static boolean isComplexType(ConnectorType type) {
        String name = type.getTypeName().toUpperCase(Locale.ROOT);
        return "ARRAY".equals(name) || "MAP".equals(name) || "STRUCT".equals(name);
    }

    /** The configured metastore backend, lower-cased, or {@code null} when the catalog names none. */
    private String catalogType() {
        return catalogProps.getFlavor();
    }

    /** Whether this is an HMS-backed iceberg catalog (matching the read-path fork). */
    private boolean isHmsCatalog() {
        return IcebergCatalogProperties.TYPE_HMS.equals(catalogType());
    }

    // ========== E7: System Tables (P6.5) ==========

    /**
     * Lists the system-table names iceberg exposes. Connector-global: {@code IcebergSysTable.SUPPORTED_SYS_TABLES}
     * is built once from {@code MetadataTableType.values()} and applies to every iceberg table, so this returns
     * the same lower-cased names for any base handle — a defensive unmodifiable copy.
     *
     * <p>{@code POSITION_DELETES} IS exposed. The former Q2 exclusion mirrored legacy, which rejected it with
     * "SysTable position_deletes is not supported yet"; upstream #65135 then implemented it natively, so
     * excluding it here would be a capability regression vs master. Unlike every other entry, its scan takes
     * BE's native reader rather than the JNI serialized-split path (see
     * {@code IcebergScanPlanProvider.doPlanPositionDeletesSystemTableScan}).
     *
     * <p>A REST catalog additionally exposes {@code labels} ({@link IcebergLabelsSysTable}), which is not a
     * {@code MetadataTableType}: its rows are the catalog labels returned with the table load.
     */
    @Override
    public List<String> listSupportedSysTables(ConnectorSession session,
            ConnectorTableHandle baseTableHandle) {
        List<String> names = new ArrayList<>();
        for (MetadataTableType type : MetadataTableType.values()) {
            names.add(type.name().toLowerCase(Locale.ROOT));
        }
        if (supportsLabels()) {
            names.add(IcebergLabelsSysTable.NAME);
        }
        return Collections.unmodifiableList(names);
    }

    /**
     * Resolves a handle for the named system table of {@code baseTableHandle}, or empty when iceberg does
     * not expose {@code sysName} (case-insensitive; a {@code null} name and an unknown name).
     *
     * <p>Resolution is LAZY and pure — no catalog round-trip. Unlike paimon (whose handle stashes a
     * transient SDK {@code Table}, so {@code getSysTableHandle} eagerly loads it), the iceberg handle
     * carries no SDK {@code Table}; the metadata-table is built on demand in {@code getTableSchema}/scan
     * via {@code MetadataTableUtils} (mirroring legacy {@code IcebergSysExternalTable.getSysIcebergTable},
     * which builds it lazily). Eager-loading here would be wasted work — the result cannot be stashed on
     * the handle, so it would be rebuilt downstream — and a remote round-trip not present in legacy. The
     * base table's existence has already been verified by {@code getTableHandle} (the generic
     * {@code PluginDrivenSysExternalTable.resolveConnectorTableHandle} acquires the base handle first).
     *
     * <p>Deviation 1 (time travel): the base handle's snapshot/ref/schema pin is RETAINED on the sys
     * handle (the OPPOSITE of paimon's pin-clearing {@code forSystemTable}) — iceberg system tables
     * legally time-travel ({@code t$snapshots FOR VERSION/TIME AS OF ...}), so a pinned sys read must
     * honor the pin.
     */
    @Override
    public Optional<ConnectorTableHandle> getSysTableHandle(ConnectorSession session,
            ConnectorTableHandle baseTableHandle, String sysName) {
        // Null-safe: a null / unknown sysName is "this connector does not expose that sys table"
        // (Optional.empty per the contract), NOT an NPE/exception.
        if (!isSupportedSysTable(sysName)) {
            return Optional.empty();
        }
        // Normalize to lower case for handle-identity parity with legacy (SysTable renders the suffix as
        // "$" + name.toLowerCase()), so t$SNAPSHOTS and t$snapshots are the SAME handle. The support check
        // above is case-insensitive; only the canonical stored name is lower-cased.
        String sys = sysName.toLowerCase(Locale.ROOT);
        IcebergTableHandle base = (IcebergTableHandle) baseTableHandle;
        return Optional.of(IcebergTableHandle.forSystemTable(
                base.getDbName(), base.getTableName(), sys,
                base.getSnapshotId(), base.getRef(), base.getSchemaId(), base.isSnapshotResolved()));
    }

    /**
     * Whether iceberg exposes a system table named {@code sysName} (case-insensitive). Mirrors
     * {@code IcebergSysTable.SUPPORTED_SYS_TABLES}: every {@code MetadataTableType}, {@code POSITION_DELETES}
     * included (see {@link #listSupportedSysTables}), plus {@code labels} for a REST catalog. A {@code null}
     * name is simply not exposed (returns false, not NPE).
     */
    private boolean isSupportedSysTable(String sysName) {
        if (sysName == null) {
            return false;
        }
        if (IcebergLabelsSysTable.NAME.equalsIgnoreCase(sysName)) {
            return supportsLabels();
        }
        for (MetadataTableType type : MetadataTableType.values()) {
            if (type.name().equalsIgnoreCase(sysName)) {
                return true;
            }
        }
        return false;
    }

    /** Only a REST catalog returns catalog labels with the table load, so only it exposes {@code $labels}. */
    private boolean supportsLabels() {
        return IcebergCatalogProperties.TYPE_REST.equals(catalogProps.getFlavor());
    }

    // ========== Write / Transaction (P6.3) ==========

    /**
     * Opens a connector transaction for an iceberg write statement. The transaction id is the
     * engine-side id allocated through the session, so it matches the id registered in the engine
     * transaction registry (by the generic {@code PluginDrivenTransactionManager}, in both the
     * per-manager map and {@code GlobalExternalTransactionInfoMgr}) and stamped into the data sink —
     * the BE&rarr;FE report path finds the txn by this id to feed it commit fragments.
     *
     * <p>Live since the iceberg SPI cutover: plugin-driven iceberg writes route through this path. The
     * single SDK {@code org.apache.iceberg.Transaction} that backs commit is opened lazily by the write
     * plan via {@link IcebergConnectorTransaction#beginWrite}; op selection, the commit-validation suite,
     * the sink, and the {@code supportsInsert/Delete/Merge} capability declarations are all in place.</p>
     */
    @Override
    public ConnectorTransaction beginTransaction(ConnectorSession session) {
        return new IcebergConnectorTransaction(
                session.allocateTransactionId(), catalogOps, context, resourceTracker, catalogProps.getFlavor());
    }

    /**
     * Rejects row-level DML on iceberg copy-on-write tables (Doris only supports merge-on-read deletes /
     * deletion vectors). Reads the per-operation write-mode property ({@code write.delete.mode} /
     * {@code write.update.mode} / {@code write.merge.mode}, using the SDK's {@code copy-on-write} defaults)
     * and throws if it resolves to {@code copy-on-write}. Outside Hadoop catalogs, DELETE on a v1 table with
     * a UUID can still remove whole files through metadata. Partial-file predicates cannot trigger v1 row writes.
     * Mirrors the legacy fe-resident {@code IcebergDmlCommandUtils.checkNotCopyOnWrite}, but the message and
     * iceberg property knowledge now live in the connector. {@code op} values other than
     * DELETE/UPDATE/MERGE return without loading the table.
     */
    @Override
    public void validateRowLevelDmlMode(ConnectorSession session, ConnectorTableHandle handle, WriteOperation op) {
        String modeProperty;
        String defaultMode;
        String operationLabel;
        switch (op) {
            case DELETE:
                modeProperty = TableProperties.DELETE_MODE;
                defaultMode = TableProperties.DELETE_MODE_DEFAULT;
                operationLabel = "DELETE";
                break;
            case UPDATE:
                modeProperty = TableProperties.UPDATE_MODE;
                defaultMode = TableProperties.UPDATE_MODE_DEFAULT;
                operationLabel = "UPDATE";
                break;
            case MERGE:
                modeProperty = TableProperties.MERGE_MODE;
                defaultMode = TableProperties.MERGE_MODE_DEFAULT;
                operationLabel = "MERGE INTO";
                break;
            default:
                return;
        }
        // The engine plans the read side before beginWrite or metadata DELETE; refuse before manifest planning.
        Table table = loadTableForWriteValidation(session, (IcebergTableHandle) handle);
        IcebergWriterHelper.validateWriteFormat(table);
        String mode = table.properties().getOrDefault(modeProperty, defaultMode);
        // v1 can remove whole files through metadata even when its default mode is copy-on-write.
        boolean v1Delete = op == WriteOperation.DELETE && table instanceof BaseTable
                && ((BaseTable) table).operations().current().formatVersion() == 1;
        if (v1Delete) {
            validateV1DeleteTarget((BaseTable) table);
        }
        if (RowLevelOperationMode.COPY_ON_WRITE.modeName().equalsIgnoreCase(mode) && !v1Delete) {
            throw new DorisConnectorException(String.format(
                    "Doris does not support %s on Iceberg copy-on-write tables. "
                            + "Set table property '%s' to 'merge-on-read'.",
                    operationLabel, modeProperty));
        }
    }

    private void validateV1DeleteTarget(BaseTable table) {
        // Without a UUID, a same-name replacement cannot be detected before metadata deletion.
        if (table.operations().current().uuid() == null) {
            throw new DorisConnectorException(
                    "Iceberg format v1 DELETE requires a table UUID for whole-file metadata deletion");
        }
        // HadoopCatalog can reuse numbered metadata paths after DROP/CREATE. Its final rename cannot check the UUID.
        if (IcebergCatalogProperties.TYPE_HADOOP.equals(catalogProps.getFlavor())) {
            throw new DorisConnectorException("Iceberg format v1 DELETE is not supported on Hadoop catalogs");
        }
    }

    /**
     * Whole-file metadata delete for {@code DELETE} (the engine's fast path): commit the delete as one atomic
     * metadata operation that removes every matching data file, instead of scanning rows and writing position
     * delete files / deletion vectors. This is what Spark, StarRocks and Trino do for whole-partition and
     * whole-file predicates, and it is the only way to get rid of a data file whose rows are all gone: a
     * row-level Doris DELETE keeps the file (plus a redundant deletion vector) in the snapshot, and every later
     * scan still opens and reads it.
     *
     * <p>The predicate is lowered with {@link IcebergPredicateConverter.Mode#REWRITE} — the strictly
     * all-or-nothing matrix, because a dropped conjunct would widen the delete — and then every candidate data
     * file must be proven matched <i>in full</i> (strict partition projection or file metrics), exactly the
     * check Spark's {@code SparkTable.canDeleteUsingMetadata} and StarRocks's
     * {@code IcebergMetadata.canDeleteUsingMetadata} perform. Only then is the delete committed: without that
     * proof iceberg's {@code deleteFromRowFilter} would fail the statement with "Cannot delete file where some,
     * but not all, rows match filter".</p>
     *
     * <p>Anything that cannot be proven returns empty and the engine runs the ordinary row-level delete; a
     * {@link ValidationException} raised at commit (the table moved between the check and the commit, so a
     * candidate file is no longer fully matched) does the same for v2 and later. V1 reports a retryable snapshot
     * conflict because it has no row-level fallback.</p>
     *
     * <p>The returned row count is iceberg's {@code deleted-records} summary minus the rows that the delete
     * files removed with those data files had already hidden (mirroring Trino's {@code executeDelete}), i.e. the
     * rows this statement deleted. As in the engines above, the commit applies the predicate to the table's
     * current state for v2 and later: rows concurrently appended into a deleted partition can be deleted as
     * well, whereas a row-level Doris DELETE would only delete the rows it scanned. V1 requires its proved
     * snapshot to remain current.</p>
     */
    @Override
    public OptionalLong deleteUsingMetadata(ConnectorSession session, ConnectorTableHandle handle,
            Optional<ConnectorExpression> predicate, String boundWriteMetadataIdentity,
            BooleanSupplier isCancelled) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        String qualifiedName = iceHandle.getDbName() + "." + iceHandle.getTableName();
        try {
            // withTable runs the configured cached-table cleanup in finally: the fresh load below owns its
            // FileIO on Glue / S3Tables / vended-credential REST catalogs, so it must not outlive this call.
            return executeAuthenticated(() -> catalogOps.withTable(
                    iceHandle.getDbName(), iceHandle.getTableName(),
                    table -> deleteUsingMetadata(table, session, predicate,
                            boundWriteMetadataIdentity, isCancelled)));
        } catch (IcebergConnectorTransaction.MetadataDeleteSnapshotChangedException e) {
            throw new DorisConnectorException(e.getMessage(), e);
        } catch (IcebergConnectorTransaction.PrecommitWriteValidationException e) {
            throw e;
        } catch (ValidationException e) {
            // A racing writer turned a candidate file into a partial match (or another writer already removed
            // it): nothing was committed, so the row-level path still produces the right result.
            LOG.info("Metadata delete of {} is no longer whole-file ({}); falling back to the row-level delete.",
                    qualifiedName, e.getMessage());
            return OptionalLong.empty();
        } catch (Exception e) {
            throw new DorisConnectorException("Failed to metadata-delete Iceberg table " + qualifiedName
                    + ": " + e.getMessage(), e);
        }
    }

    /** Body of the whole-file delete, run against a fresh table load inside {@code withTable}. */
    private OptionalLong deleteUsingMetadata(Table table, ConnectorSession session,
            Optional<ConnectorExpression> predicate, String boundWriteMetadataIdentity,
            BooleanSupplier isCancelled) {
        if (isCancelled.getAsBoolean()) {
            return OptionalLong.empty();
        }
        if (!(table instanceof BaseTable)) {
            return OptionalLong.empty();
        }
        boolean formatV1 = ((BaseTable) table).operations().current().formatVersion() == 1;
        if (formatV1) {
            validateV1DeleteTarget((BaseTable) table);
        }
        // Iceberg v1 can remove complete files but cannot write position deletes for partial files.
        // This fast path bypasses beginWrite; reject encrypted targets before planning IO or the REST policy.
        IcebergEncryptionRead.checkWrite(table);
        IcebergWriterHelper.validateWriteFormat(table);
        IcebergEncryptionRead.checkRestWrite(table, catalogProps.getFlavor(), context);
        validateBoundWriteGeneration(table, boundWriteMetadataIdentity);
        IcebergSchemaUtils.validateNoUnknownForWrite(table.schema());
        Expression deleteExpr = predicate.isPresent()
                ? wholeFileDeleteExpression(table, session, predicate.get())
                : Expressions.alwaysTrue();
        if (deleteExpr == null) {
            return OptionalLong.empty();
        }
        Snapshot base = table.currentSnapshot();
        if (base == null) {
            // Validation may have taken time; cancellation must still win over an empty-table success.
            return formatV1 && !isCancelled.getAsBoolean() ? OptionalLong.of(0L) : OptionalLong.empty();
        }
        // Doris can decode out-of-range dates and timestamps as NULL despite zero physical nulls.
        // Inspect the original predicate because Iceberg can fold IS NOT NULL on a required field to true.
        if (formatV1 && predicate.isPresent() && referencesTemporalColumn(table.schema(), predicate.get())) {
            return OptionalLong.empty();
        }
        // Candidate planning and delete-manifest reads fan out onto Iceberg's shared worker pool, which needs the
        // plugin Kerberos FileIO; the caller-thread executeAuthenticated scope does not cover those workers.
        Table scanTable = wrapTableForScan(table);
        if (hasLiveDeleteFiles(scanTable, base)) {
            // The affected-row count is only exact when nothing was hidden before: legacy position deletes,
            // equality deletes (a key is not a row) and stale-delete cleanup all break the summary arithmetic.
            LOG.info("Skipping metadata delete of {}: the table already carries delete files.", table.name());
            return OptionalLong.empty();
        }
        if (formatV1) {
            deleteExpr = guardV1RangeNulls(deleteExpr);
        }
        if (!matchesWholeFilesOnly(scanTable, deleteExpr, formatV1) || isCancelled.getAsBoolean()) {
            return OptionalLong.empty();
        }
        // The load above is a metadata snapshot; re-read it immediately before committing so a drop/recreate or
        // schema rebind between planning and commit aborts instead of hitting the new table, and so a
        // concurrently added delete file cannot slip into the affected-row summary.
        table.refresh();
        validateBoundWriteGeneration(table, boundWriteMetadataIdentity);
        Snapshot refreshed = table.currentSnapshot();
        // A v1 row-level fallback cannot safely recover when proof was made against an earlier snapshot.
        if (formatV1 && (refreshed == null || refreshed.snapshotId() != base.snapshotId())) {
            throw new IcebergConnectorTransaction.MetadataDeleteSnapshotChangedException(table.name());
        }
        if (refreshed == null || hasLiveDeleteFiles(scanTable, refreshed)) {
            return OptionalLong.empty();
        }
        long refreshedSnapshotId = refreshed.snapshotId();

        // Use a transaction rather than table.newDelete(): its ops carry the plugin Kerberos FileIO for Iceberg's
        // worker-pool manifest work, and its table view keeps the metadata it committed, so currentSnapshot()
        // below is this delete's own snapshot even if another writer committed meanwhile. The bound identity
        // and required snapshot fence the final CAS and every retry replay: a concurrent commit aborts the
        // metadata delete (v1 reports a retryable conflict; later versions can use row-level fallback).
        Transaction transaction = IcebergConnectorTransaction.openTransaction(
                table, context, null, false, boundWriteMetadataIdentity, refreshedSnapshotId);
        IcebergSchemaUtils.validateNoUnknownForWrite(transaction.table().schema());
        DeleteFiles deleteFiles = transaction.newDelete().deleteFromRowFilter(deleteExpr);
        if (isCancelled.getAsBoolean()) {
            return OptionalLong.empty();
        }
        deleteFiles.commit();
        if (isCancelled.getAsBoolean()) {
            // The snapshot is staged on the transaction only, so dropping it leaves the table unchanged (the
            // staged metadata files are unreferenced and are reclaimed by the existing orphan-file cleanup).
            LOG.info("Metadata delete of {} was cancelled before the remote commit.", table.name());
            return OptionalLong.empty();
        }
        transaction.commitTransaction();
        Snapshot committed = transaction.table().currentSnapshot();
        if (committed == null || committed.snapshotId() == refreshedSnapshotId) {
            // The predicate matched nothing; DeleteFiles does not create an empty snapshot.
            return OptionalLong.of(0L);
        }
        return OptionalLong.of(deletedRowCount(committed));
    }

    /**
     * Authenticated view of {@code table} for candidate-scan manifest IO — the metadata-delete mirror of
     * {@code IcebergScanPlanProvider.wrapTableForScan}. Non-Kerberos catalogs and offline fakes get the table
     * unchanged; the wrapper delegates reads to the same underlying operations.
     */
    private Table wrapTableForScan(Table table) {
        if (!(context instanceof TcclPinningConnectorContext) || !(table instanceof BaseTable)) {
            return table;
        }
        HadoopAuthenticator auth = ((TcclPinningConnectorContext) context).getPluginAuthenticator();
        if (auth == null) {
            return table;
        }
        BaseTable baseTable = (BaseTable) table;
        TableOperations rawOps = baseTable.operations();
        return new BaseTable(new IcebergAuthenticatedTableOperations(
                rawOps, new IcebergAuthenticatedFileIO(rawOps.io(), auth)),
                table.name(), baseTable.reporter());
    }

    /** Aborts a stale statement when the table was dropped/recreated (or rebound) after it was planned. */
    private static void validateBoundWriteGeneration(Table table, String boundWriteMetadataIdentity) {
        if (boundWriteMetadataIdentity != null
                && !boundWriteMetadataIdentity.equals(IcebergWritePlanProvider.writeMetadataIdentity(table))) {
            throw new DorisConnectorException(
                    "Iceberg write metadata changed after the write was bound; retry the statement");
        }
    }

    /**
     * Lowers the statement predicate to an iceberg expression with the strictly all-or-nothing
     * {@link IcebergPredicateConverter.Mode#REWRITE} matrix, or {@code null} when it is not fully representable
     * (the caller then falls back to the row-level delete). A bare {@code true} — an unfiltered
     * {@code DELETE FROM t} — is {@link Expressions#alwaysTrue()}; the rewrite matrix rejects bare literals, so
     * that case is handled here.
     *
     * <p>{@code forTable} also carries the schema/type history: a DATE field promoted to TIMESTAMP_NS makes old
     * four-byte bounds unreadable, and such predicates must fall back instead of pruning on mis-decoded metrics.</p>
     */
    private Expression wholeFileDeleteExpression(Table table, ConnectorSession session,
            ConnectorExpression predicate) {
        if (!isExactDeletePredicate(predicate)) {
            // Negation other than IS NOT NULL (or a negated IN) changes NULL semantics: iceberg's notEqual/notIn
            // match NULL rows while SQL's NOT(UNKNOWN) does not, so such a predicate must not drive this path.
            return null;
        }
        if (predicate instanceof ConnectorLiteral) {
            return Boolean.TRUE.equals(((ConnectorLiteral) predicate).getValue())
                    ? Expressions.alwaysTrue() : null;
        }
        ZoneId zone = IcebergTimeUtils.resolveSessionZone(session);
        List<Expression> predicates = IcebergPredicateConverter.forTable(
                table, table.schema(), zone, IcebergPredicateConverter.Mode.REWRITE).convert(predicate);
        // Same guard as RewriteDataFilePlanner: that matrix drops an unconvertible top-level conjunct instead of
        // failing, and a dropped conjunct would widen the delete here.
        if (predicates.isEmpty() || predicates.size() < countTopLevelConjuncts(predicate)) {
            return null;
        }
        Expression combined = null;
        for (Expression converted : predicates) {
            combined = combined == null ? converted : Expressions.and(combined, converted);
        }
        return combined;
    }

    private static Expression guardV1RangeNulls(Expression expression) {
        // Iceberg orders NULL identity partitions before a range bound. Guard the comparison itself
        // so it cannot match NULL, while a separate OR ... IS NULL branch can still select that file.
        if (expression instanceof And) {
            And and = (And) expression;
            return Expressions.and(guardV1RangeNulls(and.left()), guardV1RangeNulls(and.right()));
        }
        if (expression instanceof Or) {
            Or or = (Or) expression;
            return Expressions.or(guardV1RangeNulls(or.left()), guardV1RangeNulls(or.right()));
        }
        switch (expression.op()) {
            case LT:
            case LT_EQ:
            case GT:
            case GT_EQ:
                return Expressions.and(Expressions.notNull(((UnboundPredicate<?>) expression).ref()), expression);
            default:
                return expression;
        }
    }

    private static boolean referencesTemporalColumn(Schema schema, ConnectorExpression expression) {
        if (expression instanceof ConnectorColumnRef) {
            String name = ((ConnectorColumnRef) expression).getColumnName();
            Types.NestedField field = schema.caseInsensitiveFindField(name);
            return field != null && (field.type().typeId() == Type.TypeID.DATE
                    || field.type().typeId() == Type.TypeID.TIMESTAMP);
        }
        return expression.getChildren().stream().anyMatch(child -> referencesTemporalColumn(schema, child));
    }

    /** Null-safe lowering guard for the destructive path; see {@link #wholeFileDeleteExpression}. */
    private static boolean isExactDeletePredicate(ConnectorExpression expression) {
        if (expression instanceof ConnectorNot) {
            return ((ConnectorNot) expression).getOperand() instanceof ConnectorIsNull;
        }
        if (expression instanceof ConnectorIn && ((ConnectorIn) expression).isNegated()) {
            return false;
        }
        if (expression instanceof ConnectorComparison
                && ((ConnectorComparison) expression).getOperator() == ConnectorComparison.Operator.NE) {
            return false;
        }
        for (ConnectorExpression child : expression.getChildren()) {
            if (!isExactDeletePredicate(child)) {
                return false;
            }
        }
        return true;
    }

    /** Number of top-level conjuncts of a neutral predicate (a top-level AND's arity, else 1). */
    private static int countTopLevelConjuncts(ConnectorExpression predicate) {
        return predicate instanceof ConnectorAnd
                ? ((ConnectorAnd) predicate).getConjuncts().size() : 1;
    }

    /**
     * Whether every candidate data file of {@code deleteExpr} is matched in full, so that iceberg's
     * {@link DeleteFiles#deleteFromRowFilter} drops files instead of rejecting a partially matched one. Whole
     * partitions short-circuit ({@link ExpressionUtil#selectsPartitions} holds for every spec, so partition
     * evolution is covered); otherwise each candidate file — as enumerated by the very scan the engine would
     * run — must satisfy its own spec's strict partition projection or the strict metrics evaluator.
     *
     */
    private static boolean matchesWholeFilesOnly(Table table, Expression deleteExpr, boolean formatV1) {
        boolean caseSensitive = false;
        Set<Integer> referenced = formatV1
                ? Binder.boundReferences(table.schema().asStruct(), deleteExpr, caseSensitive)
                : Collections.emptySet();
        if (formatV1) {
            // Iceberg strict projections can overstate whole-file coverage for transformed values at boundaries.
            if (table.specs().values().stream().flatMap(spec -> spec.fields().stream())
                    .anyMatch(field -> referenced.contains(field.sourceId()) && !field.transform().isIdentity())) {
                return false;
            }
        }
        if (ExpressionUtil.selectsPartitions(deleteExpr, table, caseSensitive)) {
            return true;
        }
        TableScan scan = table.newScan()
                .filter(deleteExpr)
                .caseSensitive(caseSensitive)
                .includeColumnStats()
                .ignoreResiduals();
        try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
            Map<Integer, Evaluator> evaluators = new HashMap<>();
            StrictMetricsEvaluator metricsEvaluator =
                    new StrictMetricsEvaluator(table.schema(), deleteExpr, caseSensitive);
            for (FileScanTask task : tasks) {
                DataFile file = task.file();
                PartitionSpec spec = task.spec();
                Evaluator evaluator = evaluators.computeIfAbsent(spec.specId(), specId -> new Evaluator(
                        spec.partitionType(), Projections.strict(spec, caseSensitive).project(deleteExpr)));
                if (!evaluator.eval(file.partition())) {
                    // Missing null counts cannot prove a nullable field has no hidden rows in a v1 file.
                    if (formatV1 && referenced.stream().anyMatch(id -> table.schema().findField(id).isOptional()
                            && (file.nullValueCounts() == null || file.nullValueCounts().get(id) == null))) {
                        return false;
                    }
                    if (!metricsEvaluator.eval(file)) {
                        return false;
                    }
                }
            }
            return true;
        } catch (IOException e) {
            LOG.warn("Failed to evaluate whole-file delete candidates for {}: {}",
                    table.name(), e.getMessage());
            return false;
        }
    }

    /**
     * Whether the snapshot has any live delete file. Both callers only need presence, so stop at the first live
     * entry instead of materializing every delete file of every unrelated partition.
     */
    private static boolean hasLiveDeleteFiles(Table table, Snapshot snapshot) {
        try {
            for (ManifestFile manifest : snapshot.deleteManifests(table.io())) {
                try (ManifestReader<DeleteFile> reader =
                        ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
                    if (reader.iterator().hasNext()) {
                        return true;
                    }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return false;
    }

    /**
     * Rows deleted by a metadata delete, derived from this delete's own committed snapshot. The pre-commit gate
     * requires that no delete file existed on the table (checked again after the refresh), so no hidden rows need
     * subtracting; a deletion vector added by a concurrent row-level delete between that check and our commit is
     * still exact because its record count is its cardinality. Equality-delete records are keys, never rows, so
     * they are not subtracted (a concurrent equality delete only logs a warning).
     */
    private static long deletedRowCount(Snapshot committed) {
        if (committed == null || committed.summary() == null) {
            return 0L;
        }
        Map<String, String> summary = committed.summary();
        long deletedRecords = Long.parseLong(summary.getOrDefault(SnapshotSummary.DELETED_RECORDS_PROP, "0"));
        long removedPosDeletes =
                Long.parseLong(summary.getOrDefault(SnapshotSummary.REMOVED_POS_DELETES_PROP, "0"));
        long removedEqDeletes =
                Long.parseLong(summary.getOrDefault(SnapshotSummary.REMOVED_EQ_DELETES_PROP, "0"));
        if (removedEqDeletes > 0) {
            // A concurrent writer removed an equality delete between the gate and the commit: its records are
            // keys, so the exact live-row count is no longer derivable.
            LOG.warn("Metadata delete {} removed equality deletes; affected-row count may be approximate: {}.",
                    committed.snapshotId(), committed.summary());
        }
        return Math.max(0L, deletedRecords - removedPosDeletes);
    }

    /**
     * Rejects an illegal static-partition column on {@code INSERT [OVERWRITE] ... PARTITION (col=val)}: the name
     * must be the SOURCE column of an <em>identity</em> partition field of this (partitioned) table.
     *
     * <p>That is the identifier Spark resolves for a static partition clause
     * ({@code Analyzer.partitionColumnNames} takes the identity transform's field reference), the one
     * {@code SHOW CREATE TABLE} renders ({@code PARTITION BY LIST (`id`)}), and the only one the engine can
     * materialize: an identity partition value IS the column value, so the binder fills that column from the
     * PARTITION literal ({@code PluginDrivenExternalTable#materializeStaticPartitionValues}).</p>
     *
     * <p>Consequently a partition FIELD name that was renamed away from its source column
     * ({@code ADD PARTITION KEY id AS id_identity}) is rejected with the source name to use instead. The field
     * name is not a table column, so no value could be written for it — accepting it is exactly the
     * "PARTITION names a column the binder then cannot find" contradiction this replaces. Non-identity
     * transforms stay rejected, and an unknown name lists the source columns that a static write can use.</p>
     */
    @Override
    public void validateStaticPartitionColumns(ConnectorSession session, ConnectorTableHandle handle,
            List<String> staticPartitionColumnNames) {
        if (staticPartitionColumnNames == null || staticPartitionColumnNames.isEmpty()) {
            return;
        }
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        String tableName = iceHandle.getTableName();
        // Validate against the schema/spec this statement actually writes with. A branch-targeted write pins the
        // BRANCH's writer schema before analysis is complete (getWriteColumns -> IcebergStatementScope.writeSchema)
        // and binding, planning and the BE sink all consume that pinned copy, so after a main-only column rename
        // the current metadata can disagree with the schema the branch statement binds to.
        Optional<IcebergWriteSchemaContext> pinned = IcebergStatementScope.activeWriteSchema(
                session, iceHandle.getDbName(), tableName);
        Schema schema;
        PartitionSpec spec;
        if (pinned.isPresent()) {
            schema = pinned.get().getSchema();
            spec = pinned.get().getPartitionSpec();
        } else {
            Table table = loadTable(session, iceHandle);
            schema = table.schema();
            spec = table.spec();
        }
        if (!spec.isPartitioned()) {
            throw new DorisConnectorException(String.format(
                    "Table %s is not partitioned, cannot use static partition syntax", tableName));
        }
        for (String colName : staticPartitionColumnNames) {
            validateStaticPartitionColumn(schema, spec, colName, tableName);
        }
    }

    /** The single-name rule of {@link #validateStaticPartitionColumns}. */
    private static void validateStaticPartitionColumn(Schema schema, PartitionSpec spec, String colName,
            String tableName) {
        // The identity partition over this top-level column is the target. Searching by SOURCE first (across all
        // fields, not the first source match) keeps a spec that carries a non-identity field on the same column
        // legal - e.g. bucket(8, id) declared before identity(id) - and never lets a nested leaf or a case-folded
        // field alias stand in for the column the binder will materialize.
        if (IcebergPartitionUtils.identityPartitionBySourceColumn(schema, spec, colName) != null) {
            return;
        }
        PartitionField bySource = IcebergPartitionUtils.partitionFieldBySourceColumn(schema, spec, colName);
        if (bySource != null) {
            throw nonIdentityStaticPartition(colName, bySource);
        }
        PartitionField byName = partitionFieldByName(spec, colName);
        if (byName != null) {
            if (byName.transform().isIdentity()) {
                // Renamed identity field (ADD PARTITION KEY ... AS ...): point at the source column the engine can
                // materialize, instead of accepting a name that no row column carries.
                String source = IcebergPartitionUtils.topLevelSourceColumnName(schema, byName.sourceId());
                if (source == null) {
                    throw new DorisConnectorException(String.format(
                            "Static partition column '%s' in table '%s' cannot be written by value: its source is"
                                    + " a nested field, and the engine can only materialize the literal into a"
                                    + " top-level column.", byName.name(), tableName));
                }
                throw new DorisConnectorException(String.format(
                        "Static partition column '%s' in table '%s' is a partition field name, not a table"
                                + " column; write the identity partition by its source column '%s' instead.",
                        byName.name(), tableName, source));
            }
            throw nonIdentityStaticPartition(colName, byName);
        }
        throw new DorisConnectorException(String.format(
                "Unknown partition column '%s' in table '%s'. Available partition columns: %s",
                colName, tableName, IcebergPartitionUtils.identityPartitionSourceColumns(schema, spec)));
    }

    private static DorisConnectorException nonIdentityStaticPartition(String colName, PartitionField field) {
        return new DorisConnectorException(String.format(
                "Cannot use static partition syntax for non-identity partition field '%s'"
                        + " (transform: %s).", colName, field.transform().toString()));
    }

    private static PartitionField partitionFieldByName(PartitionSpec spec, String name) {
        for (PartitionField field : spec.fields()) {
            if (field.name().equalsIgnoreCase(name)) {
                return field;
            }
        }
        return null;
    }

    // ========== Predicate pushdown ==========

    /**
     * Keep CAST predicates in Doris: the neutral converter unwraps CASTs, so source-side pruning
     * would compare the original column values instead of the cast results. For example, adjacent
     * DECIMAL values can become equal after conversion to DOUBLE; comparing the uncast values can
     * discard a file containing matching rows. Independent predicates without CAST remain pushable.
     */
    @Override
    public boolean supportsCastPredicatePushdown(ConnectorSession session) {
        return false;
    }

    @Override
    public Optional<ConnectorSqlCacheVersion> getSqlCacheVersion(
            ConnectorSession session, ConnectorTableHandle handle) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            return executeAuthenticated(() -> {
                Table table = resolveTableForRead(session, iceHandle);
                // Stable metadata does not attest current KMS authorization. Throwing rejects both result-cache
                // admission and replay; an empty token would instead fall back to legacy freshness caching.
                if (IcebergEncryptionRead.isEncrypted(table)) {
                    throw new UnsupportedOperationException("Iceberg encryption [SQL_CACHE_UNAVAILABLE]");
                }
                String version = metadataVersion(table, iceHandle).orElseThrow(
                        () -> new UnsupportedOperationException("Iceberg SQL cache requires published table metadata"));
                long updateMillis = iceHandle.getSnapshotId() < 0 ? 0
                        : table.snapshot(iceHandle.getSnapshotId()).timestampMillis();
                return Optional.of(new ConnectorSqlCacheVersion(version, updateMillis));
            });
        } catch (Exception e) {
            throw IcebergExceptionUtils.wrapTableLoadFailure(iceHandle, e,
                    "Failed to get iceberg SQL cache version, error message is:");
        }
    }

    @Override
    public boolean supportsNativePartitionPlanning(ConnectorSession session, ConnectorTableHandle handle) {
        return !((IcebergTableHandle) handle).isSystemTable()
                && (session == null || !Boolean.parseBoolean(session.getSessionProperties()
                        .getOrDefault("enable_iceberg_internal_partition_pruning", "false")));
    }

    // ========== B-2: partition enumeration (MTMV RANGE view + SHOW PARTITIONS) ==========

    /**
     * The connector-supplied RANGE partition view for an iceberg table acting as an MTMV related (base) table.
     * Overrides the SPI default (empty) so the generic {@code PluginDrivenMvccExternalTable} never degrades to
     * the LIST/timestamp path: iceberg time-partitioned tables are intrinsically RANGE with snapshot-id
     * freshness. All connector-specific math (eligibility gate, transform-to-range, partition-evolution overlap
     * merge, snapshot-id resolution) happens in {@link IcebergPartitionUtils#buildMvccPartitionView}; the
     * remote PARTITIONS scan runs inside the FE-injected auth context.
     *
     * <p>The partition set + freshness are enumerated at the handle's pinned snapshot when present
     * ({@code iceHandle.getSnapshotId() >= 0}), remain empty for an explicitly resolved-empty handle, or else
     * use the table's latest snapshot. The generic model (3/3) must
     * thread the query's pin onto the handle (via {@code applySnapshot} with {@code beginQuerySnapshot}'s
     * snapshot) before calling this, so the MTMV partition/freshness view stays consistent with the data-scan
     * pin — mirroring master, which routes enumeration, freshness and the scan through ONE snapshot cache value.</p>
     *
     * <p>Fail-loud parity (NOT a degrade): a {@code NoSuchTableException} is allowed to propagate. The common
     * dropped-table case is already absorbed by the generic model at handle resolution (no handle -&gt; empty
     * pin); a not-found HERE is the narrow post-resolution concurrent-drop race, where master fails the refresh
     * rather than masking a vanished base table as "unpartitioned/fresh".</p>
     */
    @Override
    public Optional<ConnectorMvccPartitionView> getMvccPartitionView(
            ConnectorSession session, ConnectorTableHandle handle) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            // PERF-06 cache A: memoize the BUILT derived view keyed by snapshot/schema/spec generation.
            // The lookup sits INSIDE executeAuthenticated: every lookup resolves the live spec generation, while
            // a miss additionally runs the remote PARTITIONS build under the FE-injected auth scope. A null cache
            // (session=user / no-cache catalog) computes directly every call. A resolved-empty -1
            // bypasses cache A because its numeric key is otherwise indistinguishable from an unresolved latest
            // read, even though only the former is a query-begin MVCC boundary.
            return executeAuthenticated(() -> {
                if (mvccPartitionViewCache == null || iceHandle.isResolvedEmptySnapshot()) {
                    return Optional.of(buildMvccPartitionViewUncached(session, iceHandle));
                }
                Table table = resolveTableForRead(session, iceHandle);
                // A partition-spec commit does not create a snapshot or schema, so the spec id is a separate
                // cache generation; omitting it can retain a stale derived view for the full cache TTL.
                ConnectorTableKey key = new ConnectorTableKey(iceHandle.getDbName(),
                        iceHandle.getTableName(), iceHandle.getSnapshotId(), iceHandle.getSchemaId(),
                        table.spec().specId());
                return Optional.of(mvccPartitionViewCache.get(key,
                        () -> buildMvccPartitionView(table, iceHandle)));
            });
        } catch (Exception e) {
            throw IcebergExceptionUtils.wrapTableLoadFailure(iceHandle, e,
                    "Failed to build iceberg MVCC partition view, error message is:");
        }
    }

    /**
     * Builds the derived MVCC partition view live (no cache-A layer): the same resolveTableForRead + remote
     * PARTITIONS build the pre-cache code ran. Extracted so it can serve as cache A's per-miss loader. MUST run
     * inside {@code context.executeAuthenticated} (the caller wraps it). A {@code NoSuchTableException} propagates
     * (fail-loud parity) and, running through the framework loader, is never cached.
     */
    private ConnectorMvccPartitionView buildMvccPartitionViewUncached(
            ConnectorSession session, IcebergTableHandle iceHandle) {
        if (iceHandle.isResolvedEmptySnapshot()) {
            // Data rows, partition style and freshness must describe one query-begin generation; neither a first
            // append nor metadata-only spec evolution may be observed through the live table after this pin.
            return IcebergPartitionUtils.buildResolvedEmptyMvccPartitionView(
                    iceHandle.getResolvedEmptyPartitionStyle());
        }
        Table table = resolveTableForRead(session, iceHandle);
        return buildMvccPartitionView(table, iceHandle);
    }

    private ConnectorMvccPartitionView buildMvccPartitionView(Table table, IcebergTableHandle iceHandle) {
        return IcebergPartitionUtils.buildMvccPartitionView(table, iceHandle.getSnapshotId(),
                TableIdentifier.of(iceHandle.getDbName(), iceHandle.getTableName()), partitionCache);
    }

    /**
     * The physical iceberg partition display names ({@code "f1=v1/f2=v2"}) for SHOW PARTITIONS (single-column
     * form — iceberg does not declare {@code SUPPORTS_PARTITION_STATS}). Post-cutover this restores real rows
     * for partitioned tables (master rejected iceberg SHOW PARTITIONS outright, so the SPI default empty list
     * would otherwise return silently zero rows). The remote PARTITIONS scan runs inside the auth context; a
     * concurrent drop preserves confirmed table absence for guarded FE lookup repair.
     */
    @Override
    public List<String> listPartitionNames(ConnectorSession session, ConnectorTableHandle handle) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        try {
            return executeAuthenticated(() -> {
                Table table = resolveTableForRead(session, iceHandle);
                return IcebergPartitionUtils.listPartitionNames(table,
                        TableIdentifier.of(iceHandle.getDbName(), iceHandle.getTableName()), partitionCache);
            });
        } catch (Exception e) {
            throw IcebergExceptionUtils.wrapTableLoadFailure(iceHandle, e,
                    "Failed to list iceberg partition names, error message is:");
        }
    }

    private static Optional<String> metadataVersion(Table table, IcebergTableHandle handle) {
        // Custom catalog tables and unpublished metadata cannot supply a stable metadata generation.
        if (!(table instanceof BaseTable)) {
            return Optional.empty();
        }
        TableMetadata metadata = ((BaseTable) table).operations().current();
        String location = metadata.metadataFileLocation();
        if (location == null) {
            return Optional.empty();
        }
        return Optional.of(metadata.uuid() + ":" + handle.getSnapshotId() + ":"
                + handle.getSchemaId() + ":" + location);
    }

    @Override
    public Optional<String> getPartitionViewVersion(ConnectorSession session, ConnectorTableHandle handle) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        if (!iceHandle.hasSnapshotPin() || session == null
                || session.getStatementScope() == ConnectorStatementScope.NONE) {
            // Without a statement-frozen table, metadata could change between version lookup and listing.
            return Optional.empty();
        }
        try {
            return executeAuthenticated(() -> {
                Table table = resolveTableForRead(session, iceHandle);
                return metadataVersion(table, iceHandle);
            });
        } catch (Exception e) {
            throw IcebergExceptionUtils.wrapTableLoadFailure(iceHandle, e,
                    "Failed to resolve iceberg partition view version, error message is:");
        }
    }

    /**
     * The physical iceberg partitions of {@code handle} with per-partition value maps, so the generic
     * {@code PluginDrivenExternalTable.getNameToPartitionItems} can populate {@code selectedPartitionNum}
     * (EXPLAIN {@code partition=N/M} + SQL-block-rule {@code partition_num} enforcement). Mirrors
     * {@link #listPartitionNames}: the remote PARTITIONS scan runs inside the auth context; a concurrent drop
     * propagates as typed table absence for guarded engine cleanup. The {@code filter} is ignored
     * (iceberg planScan is predicate-driven; the reported
     * partition count is display/enforcement metadata only, never the read set). Unpartitioned tables map to
     * the SPI default empty list via {@link IcebergPartitionUtils#listPartitions}.
     */
    @Override
    public List<ConnectorPartitionInfo> listPartitions(ConnectorSession session,
            ConnectorTableHandle handle, Optional<ConnectorExpression> filter) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        if (iceHandle.isResolvedEmptySnapshot()) {
            // LIST metadata must preserve the same empty generation as the scan even for non-RANGE specs.
            return Collections.emptyList();
        }
        try {
            // PERF-06 cache A: memoize the BUILT partition-info list keyed by snapshot/schema/spec generation.
            // The lookup sits INSIDE executeAuthenticated (each lookup resolves the current spec, and a miss runs
            // the remote build under the auth scope). BYPASS the cache when the filter is present -- that is not the
            // pruning path (which always passes Optional.empty()) and is not keyed by (snapshot, schema) alone -- or
            // when the cache is null (session=user / no-cache catalog): compute directly every call.
            return executeAuthenticated(() -> {
                if (listPartitionsViewCache == null || filter.isPresent()) {
                    return listPartitionsUncached(session, iceHandle);
                }
                Table table = resolveTableForRead(session, iceHandle);
                ConnectorTableKey key = new ConnectorTableKey(iceHandle.getDbName(),
                        iceHandle.getTableName(), iceHandle.getSnapshotId(), iceHandle.getSchemaId(),
                        table.spec().specId());
                // A partition-spec commit does not create a snapshot or schema, so the spec id is a separate
                // cache generation; omitting it can retain a stale derived view for the full cache TTL.
                return listPartitionsViewCache.get(key, () -> listPartitions(table, iceHandle));
            });
        } catch (Exception e) {
            throw IcebergExceptionUtils.wrapTableLoadFailure(iceHandle, e,
                    "Failed to list iceberg partitions, error message is:");
        }
    }

    /**
     * Builds the derived partition-info list live (no cache-A layer): the same resolveTableForRead + remote
     * PARTITIONS build the pre-cache code ran. Confirmed table absence must reach the caller's guarded cleanup.
     * Extracted so it can serve as cache A's per-miss loader. MUST run inside
     * {@code context.executeAuthenticated} (the caller wraps it).
     */
    private List<ConnectorPartitionInfo> listPartitionsUncached(
            ConnectorSession session, IcebergTableHandle iceHandle) {
        Table table = resolveTableForRead(session, iceHandle);
        return listPartitions(table, iceHandle);
    }

    private List<ConnectorPartitionInfo> listPartitions(Table table, IcebergTableHandle iceHandle) {
        return IcebergPartitionUtils.listPartitions(table, iceHandle.getSnapshotId(),
                TableIdentifier.of(iceHandle.getDbName(), iceHandle.getTableName()), partitionCache);
    }

    // ========== E5: MVCC snapshots / time travel ==========

    /**
     * The query-begin MVCC pin: the table's LATEST snapshot, used as the consistent version for every read of
     * {@code handle} in this query. Mirrors legacy {@code IcebergUtils.getLatestIcebergSnapshot}: the current
     * snapshot id (or {@code -1} for an empty table — iceberg DOES support MVCC, so it still pins, mirroring
     * paimon), and the LATEST schema id (NOT {@code currentSnapshot().schemaId()} — a schema-only change without
     * a new snapshot advances the schema while the snapshot's id lags; legacy reads {@code table.schema()
     * .schemaId()}). An already frozen statement read takes precedence. With a raw table cache, the pin comes
     * from that same table generation: its eviction and the separate latest-snapshot cache can occur at
     * different times, so consulting both could pair a current table with an older snapshot. Catalogs without
     * a raw table cache use the per-catalog {@link IcebergLatestSnapshotCache}, which keeps a stable pin within
     * its TTL. The pin carries BOTH ids atomically so a schema-only ALTER cannot skew snapshotId vs schemaId.
     * A disabled cache ({@code meta.cache.iceberg.table.enable=false}, {@code ttl-second = 0} or
     * {@code capacity=0}, and {@code ttl-second = -1} for want of a raw table cache) reads live every call (the
     * legacy no-cache catalog).
     */
    @Override
    public Optional<ConnectorMvccSnapshot> beginQuerySnapshot(
            ConnectorSession session, ConnectorTableHandle handle) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        TableIdentifier id = TableIdentifier.of(iceHandle.getDbName(), iceHandle.getTableName());
        // A null latestSnapshotCache (iceberg.rest.session=user, where a shared table-keyed hit would bypass the
        // per-user loadTable authorization) reads live per-user every call, so authorization runs every time (no
        // stale-authz window); mirrors resolveTableForRead's tableCache null-fallback. A disabled cache (the table
        // entry turned off) is a non-null cache that reads live internally.
        IcebergLatestSnapshotCache.CachedSnapshot pin;
        if (IcebergStatementScope.hasReadTable(session, iceHandle.getDbName(), iceHandle.getTableName())) {
            // Handle/schema resolution may have frozen an older generation before another query's REFRESH.
            // A newer shared pin must not point outside that frozen metadata, nor may this reader publish its
            // old pin over the refreshed cache entry.
            pin = latestSnapshotPin(loadTable(session, iceHandle));
        } else if (tableCache != null) {
            // The table cache owns this generation. Its capacity eviction must evict the latest pin as well;
            // the independently sized latestSnapshotCache cannot establish that relationship.
            pin = loadLatestSnapshotPin(session, iceHandle);
        } else {
            pin = latestSnapshotCache != null
                    ? latestSnapshotCache.getOrLoad(id, () -> loadLatestSnapshotPin(session, iceHandle))
                    : loadLatestSnapshotPin(session, iceHandle);
        }
        // SQL result-cache identity and column binding must describe the same read generation. The engine
        // must not combine this snapshot/schema pin with an independently expiring name-keyed schema cache.
        ConnectorMvccSnapshot.Builder snapshot = ConnectorMvccSnapshot.builder()
                .snapshotId(pin.snapshotId).schemaId(pin.schemaId).retainSchema(true)
                .statistics(pin.statistics);
        if (pin.snapshotId < 0) {
            snapshot.property(EMPTY_PARTITION_STYLE_PROPERTY, pin.emptyPartitionStyle.name());
        }
        return Optional.of(snapshot.build());
    }

    /**
     * Loads the table live and pins its latest snapshot id (or {@code -1} for an empty table) plus its LATEST
     * schema id — the {@link #beginQuerySnapshot} loader, extracted so the per-user (null-cache) path can reuse
     * the exact same pin logic without a cache round-trip.
     */
    private IcebergLatestSnapshotCache.CachedSnapshot loadLatestSnapshotPin(
            ConnectorSession session, IcebergTableHandle iceHandle) {
        try {
            return executeAuthenticated(() -> {
                if (tableCache != null) {
                    return IcebergStatementScope.withBorrowedTable(
                            session, iceHandle.getDbName(), iceHandle.getTableName(),
                            () -> tableCache.borrow(
                                    TableIdentifier.of(iceHandle.getDbName(), iceHandle.getTableName()),
                                    () -> catalogOps.loadTable(iceHandle.getDbName(), iceHandle.getTableName())),
                            () -> catalogOps.loadTable(iceHandle.getDbName(), iceHandle.getTableName()),
                            this::latestSnapshotPin);
                }
                if (resourceTracker != null) {
                    return IcebergStatementScope.withTrackedTable(
                            session, iceHandle.getDbName(), iceHandle.getTableName(), resourceTracker,
                            () -> catalogOps.loadTable(iceHandle.getDbName(), iceHandle.getTableName()),
                            table -> IcebergConnector.cachedTableCleanup(table, catalogProps.getFlavor()),
                            this::latestSnapshotPin);
                }
                return catalogOps.withTable(iceHandle.getDbName(), iceHandle.getTableName(),
                        this::latestSnapshotPin);
            });
        } catch (Exception e) {
            throw IcebergExceptionUtils.wrapTableLoadFailure(
                    iceHandle, e, "Failed to load table, error message is:");
        }
    }

    private IcebergLatestSnapshotCache.CachedSnapshot latestSnapshotPin(Table table) {
        return latestSnapshotPin(table, catalogProps, context);
    }

    /** The latest-snapshot pin of a table; also computed by the pin cache's background refresh. */
    static IcebergLatestSnapshotCache.CachedSnapshot latestSnapshotPin(
            Table table, IcebergCatalogProperties catalogProps, ConnectorContext context) {
        IcebergEncryptionRead.check(table, catalogProps, context);
        Snapshot current = table.currentSnapshot();
        ConnectorMvccPartitionView.Style emptyPartitionStyle = IcebergPartitionUtils.isValidRelatedTable(table)
                ? ConnectorMvccPartitionView.Style.RANGE
                : ConnectorMvccPartitionView.Style.UNPARTITIONED;
        return new IcebergLatestSnapshotCache.CachedSnapshot(
                current == null ? -1L : current.snapshotId(), table.schema().schemaId(), emptyPartitionStyle,
                IcebergPuffinStatistics.read(table, current));
    }

    /**
     * Resolves an explicit time-travel {@code spec} into a pinned {@link ConnectorMvccSnapshot}, owning ALL
     * iceberg-specific parsing. Mirrors legacy {@code IcebergUtils.getQuerySpecSnapshot}, returning
     * {@link Optional#empty()} when the target is not found (the fe-core consumer renders the user-facing
     * "can't find …" error); only a MALFORMED spec (an unparseable snapshot id / datetime) throws.
     *
     * <ul>
     *   <li>{@code SNAPSHOT_ID} — {@code table.snapshot(Long.parseLong(v))}; absent ⇒ empty.</li>
     *   <li>{@code TIMESTAMP} — millis (digital ⇒ {@code parseLong}, else {@link IcebergTimeUtils#datetimeToMillis}
     *       in the session zone) ⇒ {@code SnapshotUtil.snapshotIdAsOfTime} (throws when none ⇒ caught → empty).</li>
     *   <li>{@code TAG}/{@code BRANCH} — {@code table.refs().get(name)}, validated as a tag/branch; pins by REF
     *       (carried in {@code properties[iceberg.scan.ref]}) so a later commit to the ref is honored (legacy
     *       {@code createTableScan} uses {@code scan.useRef(name)}). Schema id from
     *       {@code SnapshotUtil.schemaFor(table, name)}.</li>
     *   <li>{@code VERSION_REF} — non-numeric {@code FOR VERSION AS OF '<name>'}: resolves ANY ref (branch OR
     *       tag), mirroring legacy {@code IcebergUtils.getQuerySpecSnapshot}'s {@code table.refs().containsKey}.
     *       Unlike {@code TAG} ({@code @tag}, tag-only) it does not require the ref to be a tag.</li>
     *   <li>{@code INCREMENTAL} — unsupported for iceberg (legacy {@code getQuerySpecSnapshot} never dispatches
     *       {@code @incr}); fail loud rather than silently read latest.</li>
     * </ul>
     */
    @Override
    public Optional<ConnectorMvccSnapshot> resolveTimeTravel(
            ConnectorSession session, ConnectorTableHandle handle, ConnectorTimeTravelSpec spec) {
        Table table = loadTable(session, (IcebergTableHandle) handle);
        switch (spec.getKind()) {
            case SNAPSHOT_ID: {
                long id = Long.parseLong(spec.getStringValue());
                Snapshot snapshot = table.snapshot(id);
                if (snapshot == null) {
                    return Optional.empty();
                }
                return Optional.of(ConnectorMvccSnapshot.builder()
                        .snapshotId(id)
                        .statistics(IcebergPuffinStatistics.read(table, snapshot))
                        .schemaId(snapshot.schemaId())
                        .build());
            }
            case TIMESTAMP: {
                long millis = parseTimestampMillis(session, spec);
                long snapshotId;
                try {
                    snapshotId = SnapshotUtil.snapshotIdAsOfTime(table, millis);
                } catch (IllegalArgumentException e) {
                    // No snapshot at or before the timestamp (legacy threw a UserException; the SPI contract is
                    // empty-if-none, and fe-core renders "can't find snapshot earlier than or equal to time").
                    return Optional.empty();
                }
                Snapshot snapshot = table.snapshot(snapshotId);
                return Optional.of(ConnectorMvccSnapshot.builder()
                        .snapshotId(snapshotId)
                        .statistics(IcebergPuffinStatistics.read(table, snapshot))
                        .schemaId(snapshot.schemaId())
                        .build());
            }
            case TAG:
                return resolveRef(table, spec.getStringValue(), SnapshotRef::isTag);
            case BRANCH:
                return resolveRef(table, spec.getStringValue(), SnapshotRef::isBranch);
            case VERSION_REF:
                // Non-numeric FOR VERSION AS OF: accept ANY ref (branch or tag), matching legacy
                // getQuerySpecSnapshot's table.refs().containsKey(value). Unlike @tag/@branch it does
                // not constrain the ref kind.
                return resolveRef(table, spec.getStringValue(), ref -> true);
            case INCREMENTAL:
            default:
                throw new DorisConnectorException(
                        "incremental read (@incr) is not supported for Iceberg tables");
        }
    }

    /**
     * Resolves a named ref to a pinned snapshot, accepting it only when {@code accept} passes
     * ({@code SnapshotRef::isTag} for {@code @tag}, {@code SnapshotRef::isBranch} for {@code @branch},
     * {@code ref -> true} for non-numeric {@code FOR VERSION AS OF}, which takes any ref). Empty when the
     * ref is absent or rejected (legacy threw "Table X does not have branch/tag named Y"; the SPI returns
     * empty so fe-core renders the user-facing message). Pins the ref NAME, not its current snapshot id —
     * {@code applySnapshot} routes it to {@code scan.useRef(name)} (legacy parity).
     */
    private Optional<ConnectorMvccSnapshot> resolveRef(Table table, String refName, Predicate<SnapshotRef> accept) {
        SnapshotRef ref = table.refs().get(refName);
        if (ref == null || !accept.test(ref)) {
            return Optional.empty();
        }
        long schemaId = SnapshotUtil.schemaFor(table, refName).schemaId();
        return Optional.of(ConnectorMvccSnapshot.builder()
                .snapshotId(ref.snapshotId())
                .statistics(IcebergPuffinStatistics.read(table, table.snapshot(ref.snapshotId())))
                .schemaId(schemaId)
                .property(REF_PROPERTY, refName)
                .build());
    }

    /**
     * Derives epoch-millis from a {@code TIMESTAMP} spec: a digital value is {@code Long.parseLong} (epoch
     * millis), a datetime string is parsed in the session zone, byte-faithful to legacy
     * {@code TimeUtils.timeStringToLong}. (Honoring the digital form is a benign superset — legacy iceberg always
     * parsed the value as a datetime string, where a digital value would have failed.)
     */
    private long parseTimestampMillis(ConnectorSession session, ConnectorTimeTravelSpec spec) {
        if (spec.isDigital()) {
            return Long.parseLong(spec.getStringValue());
        }
        return IcebergTimeUtils.datetimeToMillis(
                spec.getStringValue(), IcebergTimeUtils.resolveSessionZone(session));
    }

    /**
     * Threads a resolved MVCC / time-travel pin onto the handle BEFORE the scan reads it (the generic
     * {@code PluginDrivenScanNode} calls this via {@code applyMvccSnapshotPin}). Reads the typed
     * {@code snapshotId}/{@code schemaId} and the {@code iceberg.scan.ref} property; an empty-table / query-begin
     * latest pin ({@code snapshotId<0} and no ref) remains unpinned for scanning because
     * {@code useSnapshot(-1)} would be invalid, but is recorded as an explicitly resolved empty snapshot.
     */
    @Override
    public ConnectorTableHandle applySnapshot(ConnectorSession session,
            ConnectorTableHandle handle, ConnectorMvccSnapshot snapshot) {
        IcebergTableHandle iceHandle = (IcebergTableHandle) handle;
        if (snapshot == null) {
            return iceHandle;
        }
        String ref = snapshot.getProperties().get(REF_PROPERTY);
        long snapshotId = snapshot.getSnapshotId();
        ConnectorMvccPartitionView.Style emptyPartitionStyle = ConnectorMvccPartitionView.Style.valueOf(
                snapshot.getProperties().getOrDefault(EMPTY_PARTITION_STYLE_PROPERTY,
                        ConnectorMvccPartitionView.Style.UNPARTITIONED.name()));
        return iceHandle.withSnapshot(snapshotId, ref, snapshot.getSchemaId(), emptyPartitionStyle);
    }

    /**
     * Scopes a per-group rewrite scan to {@code rawDataFilePaths} by threading them onto an immutable handle
     * copy ({@link IcebergTableHandle#withRewriteFileScope}); the scan provider ({@code
     * IcebergScanPlanProvider.planScanInternal}) keeps only the re-enumerated tasks whose RAW {@code
     * dataFile.path().toString()} is in the scope, matching the SAME raw paths {@code planRewrite} emitted. A
     * {@code null}/empty set is a no-op (read the full table) — never scope to an empty set (that would scan
     * nothing); {@link IcebergTableHandle#withRewriteFileScope} also rejects null elements via {@code
     * ImmutableSet.copyOf}, so the empty/null guard here keeps it from being reached with a bad set.
     */
    @Override
    public ConnectorTableHandle applyRewriteFileScope(ConnectorSession session,
            ConnectorTableHandle handle, Set<String> rawDataFilePaths) {
        if (rawDataFilePaths == null || rawDataFilePaths.isEmpty()) {
            return handle;
        }
        return ((IcebergTableHandle) handle).withRewriteFileScope(rawDataFilePaths);
    }

    /**
     * Marks the handle as a Top-N lazy-materialization scan so {@code IcebergScanPlanProvider} builds the
     * field-id schema dictionary over the FULL schema (BE re-fetches non-projected columns by row-id). The
     * generic {@code PluginDrivenScanNode} calls this when the scan carries the synthesized
     * {@code __DORIS_GLOBAL_ROWID_COL__} column — legacy {@code IcebergScanNode.createScanRangeLocations} →
     * {@code initSchemaInfoForAllColumn} parity. Threads the flag onto an immutable handle copy, mirroring
     * {@link #applySnapshot} / {@link #applyRewriteFileScope}.
     */
    @Override
    public ConnectorTableHandle applyTopnLazyMaterialization(ConnectorSession session,
            ConnectorTableHandle handle) {
        return ((IcebergTableHandle) handle).withTopnLazyMaterialize(true);
    }

    // ========== Internal helpers ==========

    /**
     * Convert an Iceberg Schema to a list of ConnectorColumn.
     */
    private List<ConnectorColumn> parseSchema(Schema schema) {
        List<Types.NestedField> fields = schema.columns();
        List<ConnectorColumn> columns = new ArrayList<>(fields.size());
        boolean enableVarbinary = catalogProps.isEnableMappingVarbinary();
        boolean enableTimestampTz = catalogProps.isEnableMappingTimestampTz();

        for (Types.NestedField field : fields) {
            // Legacy IcebergUtils.parseSchema parity (mirrors PaimonConnectorMetadata): the column name is
            // case-preserved (#65094 read-path alignment; top-level slot names keep their remote case),
            // isKey is always true (external-table semantics: DESC shows Key=true),
            // and isAllowNull is always true regardless of the Iceberg required/optional flag (rows can
            // still read NULL under schema-evolution default-fill; do NOT propagate the NOT NULL constraint).
            // The required/optional flag travels separately as the SOURCE nullability, which is what DESC /
            // SHOW CREATE TABLE / SHOW COLUMNS / information_schema display instead of the read nullability.
            // Iceberg write defaults are statement-scoped writer metadata, not catalog display metadata.
            // IcebergWritePlanProvider pins them before write analysis; keeping the cached default null prevents
            // DESCRIBE/SHOW CREATE from exposing them and avoids using a stale default after schema evolution.
            ConnectorColumn column = new ConnectorColumn(
                    field.name(),
                    IcebergTypeMapping.fromIcebergType(
                            field.type(), enableVarbinary, enableTimestampTz),
                    field.doc() != null ? field.doc() : "",
                    true,
                    null,
                    true).withSourceNullable(field.isOptional());
            // Carry the stable iceberg field-id as the column's uniqueId (legacy
            // IcebergUtils.updateIcebergColumnUniqueId set the top-level Column.uniqueId = field.fieldId()).
            // fe-core's ConnectorColumnConverter re-applies it (>= 0); the BE field-id scan path keys the
            // read projection / nested matching off it, so without it a renamed-or-evolved column would
            // mis-match. Nested children carry their ids via the ConnectorType (IcebergTypeMapping).
            column = column.withUniqueId(field.fieldId());
            // Legacy parity: a TIMESTAMP-with-zone source field carries the WITH_TIMEZONE "Extra" marker via
            // Column.setWithTZExtraInfo(), keyed on the SOURCE iceberg type root and INDEPENDENT of the
            // enable.mapping.timestamp_tz flag. fe-core's ConnectorColumnConverter re-applies it.
            if (isTimestampWithZone(field.type())) {
                column = column.withTimeZone();
            }
            columns.add(column);
        }
        return columns;
    }

    /** A TIMESTAMP whose values are stored in UTC ({@code shouldAdjustToUTC()}); carries the WITH_TIMEZONE marker. */
    private static boolean isTimestampWithZone(Type type) {
        return type.isPrimitiveType()
                && type.typeId() == Type.TypeID.TIMESTAMP
                && ((Types.TimestampType) type).shouldAdjustToUTC();
    }

    /**
     * Reads the real table format version, mirroring legacy {@code IcebergUtils.getFormatVersion}: from a
     * {@link BaseTable}'s current metadata when available, else from the {@code format-version} table
     * property, defaulting to 2. NOT derived from the partition spec id (the old skeleton stamped
     * {@code spec().specId() >= 0 ? 2 : 1}, which is always 2 since every spec — including unpartitioned —
     * has specId >= 0).
     */
    private static int getFormatVersion(Table table) {
        int formatVersion = 2;
        if (table instanceof BaseTable) {
            formatVersion = ((BaseTable) table).operations().current().formatVersion();
        } else if (table != null && table.properties() != null) {
            String version = table.properties().get(TableProperties.FORMAT_VERSION);
            if (version != null) {
                try {
                    formatVersion = Integer.parseInt(version);
                } catch (NumberFormatException ignored) {
                    // keep the default
                }
            }
        }
        return formatVersion;
    }

    private <T> T executeAuthenticated(Callable<T> operation) throws Exception {
        if (resourceTracker == null) {
            return context.executeAuthenticated(operation);
        }
        return resourceTracker.call(() -> context.executeAuthenticated(operation));
    }

    /** This catalog's engine-owned storage services (see {@link ConnectorContext#getStorageContext()}). */
    private ConnectorStorageContext storage() {
        return context.getStorageContext();
    }
}
