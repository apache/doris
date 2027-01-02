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

package org.apache.doris.datasource.plugin;

import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.Util;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorColumnStatistics;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorTableNotFoundException;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.ConnectorTableStatistics;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.ConnectorFilterConstraint;
import org.apache.doris.connector.spi.pushdown.FilterApplicationResult;
import org.apache.doris.connector.spi.scan.ConnectorTopNScan;
import org.apache.doris.connector.spi.write.ConnectorChangelogMode;
import org.apache.doris.connector.spi.write.ConnectorRowChangeStyle;
import org.apache.doris.connector.spi.write.ConnectorRowLevelDmlRequest;
import org.apache.doris.connector.spi.write.ConnectorWritePlanProvider;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.TablePartitionValues;
import org.apache.doris.datasource.connector.converter.ConnectorColumnConverter;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccSnapshot;
import org.apache.doris.datasource.scan.PluginDrivenScanNode;
import org.apache.doris.datasource.systable.PartitionsSysTable;
import org.apache.doris.datasource.systable.PluginDrivenSysTable;
import org.apache.doris.datasource.systable.SysTable;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan.SelectedPartitions;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.statistics.analysis.AnalysisInfo;
import org.apache.doris.statistics.analysis.BaseAnalysisTask;
import org.apache.doris.statistics.analysis.ExternalAnalysisTask;
import org.apache.doris.statistics.analysis.PluginDrivenSampleAnalysisTask;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.ColumnStatisticBuilder;
import org.apache.doris.thrift.TPartitionValuesSnapshot;
import org.apache.doris.thrift.TTableDescriptor;
import org.apache.doris.thrift.TTableType;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Generic {@link ExternalTable} for plugin-driven catalogs.
 *
 * <p>Provides table implementation that fetches schema from the connector SPI.
 * Connector-specific behavior is accessed through the parent catalog's
 * {@link org.apache.doris.connector.spi.Connector} using opaque handles.</p>
 */
public class PluginDrivenExternalTable extends ExternalTable {

    private static final Logger LOG = LogManager.getLogger(PluginDrivenExternalTable.class);

    /**
     * Whether this table is actually a view, resolved once from the connector in
     * {@link #makeSureInitialized()} (gated on {@link #supportsView()}) and recomputed after GSON replay
     * (the {@code objectCreated} reset). Mirrors legacy {@code IcebergExternalTable.isView}; derived
     * metadata, not persisted.
     */
    private boolean isView;

    /** No-arg constructor for GSON deserialization. */
    public PluginDrivenExternalTable() {
    }

    public PluginDrivenExternalTable(long id, String name, String remoteName,
            ExternalCatalog catalog, ExternalDatabase db) {
        super(id, name, remoteName, catalog, db, TableType.PLUGIN_EXTERNAL_TABLE);
    }

    /**
     * Single seam for acquiring this table's {@link ConnectorTableHandle}. The base class resolves
     * the handle for its own remote name; {@link PluginDrivenSysExternalTable} overrides this to
     * thread a system-table handle through {@code initSchema}/{@code getNameToPartitionItems}/
     * {@code fetchRowCount} without duplicating the metadata round-trip in each site.
     */
    public Optional<ConnectorTableHandle> resolveConnectorTableHandle(
            ConnectorSession session, ConnectorMetadata metadata) {
        Connector connector = ((PluginDrivenExternalCatalog) catalog).getConnector();
        Optional<Runnable> observation = observeConnectorTableLookup(connector);
        String dbName = db != null ? db.getRemoteName() : "";
        // Some catalogs reject table requests for views with non-404 errors. Classify views before
        // probing the table endpoint so snapshot loading can continue to view expansion.
        Optional<ConnectorTableHandle> handle = readConnectorMetadata(observation, session, metadata,
                () -> supportsView() && isView()
                        ? Optional.empty() : metadata.getTableHandle(session, dbName, getRemoteName()));
        // A view has no table handle. Check live view existence before treating an empty handle as a
        // dropped table; the cached isView flag can outlive a remote view deletion.
        if (!handle.isPresent() && !metadata.viewExists(session, dbName, getRemoteName())) {
            observation.ifPresent(Runnable::run);
        }
        return handle;
    }

    private Optional<Runnable> observeConnectorTableLookup(Connector connector) {
        PluginDrivenExternalCatalog owner = (PluginDrivenExternalCatalog) catalog;
        ExternalDatabase<?> database = getDb();
        boolean invalidateDatabase = owner.getLowerCaseTableNames() != 0;
        return database.observeTableLookup(this, () -> {
            try {
                if (invalidateDatabase) {
                    connector.invalidateDb(db.getRemoteName());
                } else {
                    connector.invalidateTable(db.getRemoteName(), getRemoteName());
                }
            } finally {
                if (invalidateDatabase) {
                    Env.getCurrentEnv().getExtMetaCacheMgr().invalidateDb(
                            owner.getId(), database.getId(), database.getFullName());
                } else {
                    Env.getCurrentEnv().getExtMetaCacheMgr().invalidateTable(this);
                }
            }
        });
    }

    /** A synthetic system relation repairs the shared source identity rather than its transient name. */
    protected PluginDrivenExternalTable lookupRepairSource() {
        return this;
    }

    /** Capture before resolving a handle, then retain through every provider read made with that handle. */
    public MetadataRead observeConnectorMetadata(ConnectorSession session, ConnectorMetadata metadata) {
        PluginDrivenExternalTable source = lookupRepairSource();
        Connector connector = ((PluginDrivenExternalCatalog) source.catalog).getConnector();
        return new MetadataRead(source, source.observeConnectorTableLookup(connector), session, metadata);
    }

    /** Query-local observation; it owns no cache or remote resource and may also guard deferred reads. */
    public static final class MetadataRead {
        private final PluginDrivenExternalTable source;
        private final Optional<Runnable> observation;
        private final ConnectorSession session;
        private final ConnectorMetadata metadata;

        private MetadataRead(PluginDrivenExternalTable source, Optional<Runnable> observation,
                ConnectorSession session, ConnectorMetadata metadata) {
            this.source = source;
            this.observation = observation;
            this.session = session;
            this.metadata = metadata;
        }

        public <T> T execute(Supplier<T> read) {
            return source.readConnectorMetadata(observation, session, metadata, read);
        }
    }

    /** Keep provider IO outside the existing identity guards, including failures after handle resolution. */
    private <T> T readConnectorMetadata(Optional<Runnable> observation, ConnectorSession session,
            ConnectorMetadata metadata, Supplier<T> read) {
        try {
            return read.get();
        } catch (RuntimeException failure) {
            Optional<ConnectorTableNotFoundException> missing = ExceptionUtils.getThrowableList(failure).stream()
                    .filter(ConnectorTableNotFoundException.class::isInstance)
                    .map(ConnectorTableNotFoundException.class::cast).findFirst();
            if (observation.isPresent() && missing.isPresent()
                    && db.getRemoteName().equals(missing.get().getDatabaseName())
                    && getRemoteName().equals(missing.get().getTableName())) {
                try {
                    // Iceberg table loads also report absence for live views. That is not a dropped relation.
                    if (!metadata.viewExists(session, db.getRemoteName(), getRemoteName())) {
                        observation.get().run();
                    }
                } catch (RuntimeException cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
            }
            throw failure;
        }
    }

    /**
     * Resolves this table's write-target {@link ConnectorTableHandle} for the plugin-driven insert executor's
     * per-handle transaction selection, failing loud if it cannot be resolved. A heterogeneous gateway needs
     * the handle to open the SIBLING connector's transaction for a foreign (iceberg-on-HMS) table; a
     * single-format connector ignores it (its {@code beginTransaction} defaults to the connector-level one), so
     * this is byte-identical for it. Fails loud rather than returning null: a null handle is not an
     * {@code instanceof} the gateway's own handle type and would misroute a plain write to the sibling.
     */
    public ConnectorTableHandle resolveWriteTargetHandle() {
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        return resolveConnectorTableHandle(session, PluginDrivenMetadata.get(session, pluginCatalog.getConnector()))
                .orElseThrow(() -> new DorisConnectorException(
                        "Cannot resolve the connector table handle for write target " + getName()));
    }

    /**
     * Returns the connector's synthetic scan predicates for this table at the given resolved MVCC
     * {@code snapshot} — a connector "residual predicate" the read cannot enforce by file selection alone
     * (e.g. a hudi incremental {@code _hoodie_commit_time} commit-time window), expressed in the neutral
     * {@link ConnectorExpression} grammar. The analysis-time synthetic-predicate rule reverse-converts these
     * into a {@code LogicalFilter} over this table's scan.
     *
     * <p>The {@code snapshot} is the one {@link org.apache.doris.datasource.mvcc.MvccTable#loadSnapshot}
     * resolved at analysis time (retrieved from {@code StatementContext}), so the row-filter window is the
     * SAME single resolution the scan-time {@code applySnapshot} threads onto the handle — file selection and
     * the row filter can never diverge. Returns empty when the snapshot is not a plugin MVCC snapshot, the
     * handle cannot be resolved, or the connector has no residual predicate (iceberg/paimon/... and every
     * non-incremental read inherit the empty SPI default) — so the plan stays byte-identical.</p>
     */
    public List<ConnectorExpression> getSyntheticScanPredicates(MvccSnapshot snapshot) {
        if (!(snapshot instanceof PluginDrivenMvccSnapshot) || !(catalog instanceof PluginDrivenExternalCatalog)) {
            return Collections.emptyList();
        }
        ConnectorMvccSnapshot connectorSnapshot = ((PluginDrivenMvccSnapshot) snapshot).getConnectorSnapshot();
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, pluginCatalog.getConnector());
        Optional<ConnectorTableHandle> handleOpt = resolveConnectorTableHandle(session, metadata);
        if (!handleOpt.isPresent()) {
            return Collections.emptyList();
        }
        return metadata.getSyntheticScanPredicates(session, handleOpt.get(), connectorSnapshot);
    }

    /**
     * Returns whether the underlying connector supports multiple concurrent writers.
     * Used by the planner to decide GATHER (single writer) vs parallel distribution.
     */
    public boolean supportsParallelWrite() {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return false;
        }
        ConnectorWritePlanProvider provider = writePlanProvider();
        // requiresParallelWrite is byte-inert for a heterogeneous gateway (hive and iceberg both true), so the
        // connector-level answer needs no per-handle resolution here.
        return provider != null && withPluginContextClassLoader(provider, provider::requiresParallelWrite);
    }

    /**
     * The CONNECTOR-LEVEL write plan provider, or null when this catalog's connector is absent or declares no
     * write support. Callers must have already checked that the catalog is plugin-driven. Used by the write
     * traits whose answer is the same for every table of a heterogeneous gateway, so paying for a per-handle
     * resolution would buy nothing; the per-table ones go through
     * {@link #resolveWriteCapabilityHandle(Connector)} and {@code getWritePlanProvider(handle)} instead.
     */
    private ConnectorWritePlanProvider writePlanProvider() {
        Connector connector = ((PluginDrivenExternalCatalog) catalog).getConnector();
        return connector == null ? null
                : withPluginContextClassLoader(connector, connector::getWritePlanProvider);
    }

    private Optional<ConnectorTableHandle> resolveWriteCapabilityHandle(Connector connector) {
        return withPluginContextClassLoader(connector, () -> {
            ConnectorSession session = ((PluginDrivenExternalCatalog) catalog).buildConnectorSession();
            return resolveConnectorTableHandle(session, PluginDrivenMetadata.get(session, connector));
        });
    }

    private ConnectorWritePlanProvider writePlanProvider(
            Connector connector, ConnectorTableHandle handle) {
        return withPluginContextClassLoader(connector, () -> connector.getWritePlanProvider(handle));
    }

    private Optional<ConnectorWritePlanProvider> resolveWritePlanProvider(Connector connector) {
        return resolveWriteCapabilityHandle(connector)
                .map(handle -> writePlanProvider(connector, handle));
    }

    static <T> T withPluginContextClassLoader(Object plugin, Supplier<T> callback) {
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        try {
            Thread.currentThread().setContextClassLoader(plugin.getClass().getClassLoader());
            return callback.get();
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }

    /**
     * The write operations the connector admits for THIS table, resolved per-handle so a heterogeneous gateway
     * admits DELETE/MERGE/OVERWRITE for its iceberg tables but only INSERT/OVERWRITE for its hive tables.
     * Degrades to the empty set (all writes rejected) on any miss, mirroring {@link #fetchSyntheticWriteColumns()}.
     */
    public Set<WriteOperation> connectorSupportedWriteOperations() {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return EnumSet.noneOf(WriteOperation.class);
        }
        Connector connector = ((PluginDrivenExternalCatalog) catalog).getConnector();
        if (connector == null) {
            return EnumSet.noneOf(WriteOperation.class);
        }
        return resolveWritePlanProvider(connector)
                .map(provider -> withPluginContextClassLoader(provider, provider::supportedOperations))
                .orElseGet(() -> EnumSet.noneOf(WriteOperation.class));
    }

    /** Returns the row-change representation declared for this table's write provider. */
    public ConnectorRowChangeStyle getConnectorRowChangeStyle() {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return ConnectorRowChangeStyle.NONE;
        }
        Connector connector = ((PluginDrivenExternalCatalog) catalog).getConnector();
        if (connector == null) {
            return ConnectorRowChangeStyle.NONE;
        }
        return resolveWritePlanProvider(connector)
                .map(provider -> withPluginContextClassLoader(provider, provider::getRowChangeStyle))
                .orElse(ConnectorRowChangeStyle.NONE);
    }

    /** Returns the operation-column encoding declared for this table's changelog writes. */
    public Optional<ConnectorChangelogMode> getConnectorChangelogMode() {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return Optional.empty();
        }
        Connector connector = ((PluginDrivenExternalCatalog) catalog).getConnector();
        if (connector == null) {
            return Optional.empty();
        }
        return resolveWritePlanProvider(connector)
                .flatMap(provider -> withPluginContextClassLoader(provider, provider::getChangelogMode));
    }

    /** Returns the primary-key columns used by this table's changelog row-level plan. */
    public List<String> getConnectorRowLevelPrimaryKeyColumns() {
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        return withPluginContextClassLoader(connector, () -> {
            ConnectorSession session = pluginCatalog.buildConnectorSession();
            ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
            ConnectorTableHandle handle = resolveConnectorTableHandle(session, metadata)
                    .orElseThrow(() -> new DorisConnectorException(
                            "Cannot resolve row-level DML target " + getName()));
            ConnectorWritePlanProvider provider = writePlanProvider(connector, handle);
            return withPluginContextClassLoader(provider,
                    () -> provider.getRowLevelPrimaryKeyColumns(session, handle));
        });
    }

    /** Runs the engine-neutral mode check and connector-specific row-level validation. */
    public void validateConnectorRowLevelDml(ConnectorRowLevelDmlRequest request) {
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        withPluginContextClassLoader(connector, () -> {
            ConnectorSession session = pluginCatalog.buildConnectorSession();
            ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
            MetadataRead read = observeConnectorMetadata(session, metadata);
            ConnectorTableHandle handle = resolveConnectorTableHandle(session, metadata)
                    .orElseThrow(() -> new DorisConnectorException(
                            "Cannot resolve row-level DML target " + getName()));
            return read.execute(() -> {
                metadata.validateRowLevelDmlMode(session, handle, request.getOperation());
                ConnectorWritePlanProvider provider = writePlanProvider(connector, handle);
                withPluginContextClassLoader(provider, () -> {
                    provider.validateRowLevelDml(session, handle, request);
                    return null;
                });
                return null;
            });
        });
    }

    /** Returns connector-declared synthetic columns excluded from row-level write constraints. */
    public Set<String> getConnectorRowLevelWriteConstraintExcludedColumns() {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return Collections.emptySet();
        }
        Connector connector = ((PluginDrivenExternalCatalog) catalog).getConnector();
        if (connector == null) {
            return Collections.emptySet();
        }
        return resolveWritePlanProvider(connector)
                .map(provider -> withPluginContextClassLoader(provider,
                        provider::getRowLevelWriteConstraintExcludedColumns))
                .orElseGet(Collections::emptySet);
    }

    /** Returns the connector-owned transaction-label prefix for one row-level operation. */
    public String getConnectorRowLevelDmlLabelPrefix(WriteOperation operation) {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            throw new DorisConnectorException("Row-level DML requires a plugin-driven catalog");
        }
        Connector connector = ((PluginDrivenExternalCatalog) catalog).getConnector();
        if (connector == null) {
            throw new DorisConnectorException("Connector is unavailable for row-level DML");
        }
        return resolveWritePlanProvider(connector)
                .map(provider -> withPluginContextClassLoader(provider,
                        () -> provider.getRowLevelDmlLabelPrefix(operation)))
                .orElseThrow(() -> new DorisConnectorException(
                        "Cannot resolve the connector write provider for row-level DML"));
    }

    /**
     * Whether the connector admits branch writes for THIS table, resolved per-handle (iceberg supports
     * write-to-branch, hive does not). Degrades to false on any miss.
     */
    public boolean connectorSupportsWriteBranch() {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return false;
        }
        Connector connector = ((PluginDrivenExternalCatalog) catalog).getConnector();
        if (connector == null) {
            return false;
        }
        return resolveWritePlanProvider(connector)
                .map(provider -> withPluginContextClassLoader(provider, provider::supportsWriteBranch))
                .orElse(false);
    }

    /**
     * Returns whether THIS table supports background per-column auto-analyze. The statistics auto-collector
     * consults this (in place of the legacy {@code instanceof IcebergExternalTable} whitelist) to admit a flipped
     * plugin table into the auto-analyze framework. Resolved per-table via {@link #hasCapability} (not the
     * connector-wide set alone) so a heterogeneous hive catalog can express the legacy
     * {@code StatisticsUtil.supportAutoAnalyze} gate of {@code dlaType HIVE || ICEBERG} but NOT {@code HUDI}: a
     * uniform-format connector (native iceberg/paimon) still declares it connector-wide, while hive emits it
     * per-table for its plain-hive tables and reflects the iceberg sibling's connector-wide set onto an
     * iceberg-on-HMS table's delegated schema — so hudi-on-HMS, whose connector declares neither, is correctly
     * withheld. Mirrors {@link #supportsTopNLazyMaterialize} / {@link #supportsNestedColumnPrune}.
     */
    public boolean supportsColumnAutoAnalyze() {
        return hasCapability(ConnectorCapability.SUPPORTS_COLUMN_AUTO_ANALYZE);
    }

    /** Scan-specific inputs available before the optimizer removes deferred columns. */
    public record TopNLazyMaterializationContext(Optional<MvccSnapshot> snapshot, List<String> projectedColumns,
            Optional<ConnectorExpression> filter) {
        public TopNLazyMaterializationContext {
            projectedColumns = List.copyOf(projectedColumns);
        }
    }

    /** Only a split check needs the snapshot, referenced columns and filter before pruning. */
    public boolean supportsTopNLazyMaterialize(Supplier<TopNLazyMaterializationContext> scan) {
        if (!(catalog instanceof PluginDrivenExternalCatalog pluginCatalog)) {
            return false;
        }
        Connector connector = pluginCatalog.getConnector();
        if (connector == null) {
            return false;
        }
        return switch (resolveTopNLazySupport(connector)) {
            case NONE -> false;
            case ALWAYS -> true;
            case CHECK_ALL_SPLITS -> canFetchTopNColumnsByRowId(pluginCatalog, connector, scan.get());
        };
    }

    private enum TopNLazySupport {
        /** Hive Text files cannot fetch rows by ID, so the scan reads all requested columns up front. */
        NONE,

        /** Iceberg and Hive ORC/Parquet tables support row lookup without checking individual splits. */
        ALWAYS,

        /**
         * Ask the connector once whether every selected split supports row lookup.
         * For example, a Paimon primary-key scan can fetch rows directly from raw Parquet or ORC files.
         * A single split that needs a merge disables lazy materialization for the entire scan.
         */
        CHECK_ALL_SPLITS;

        static TopNLazySupport from(Set<ConnectorCapability> capabilities) {
            if (capabilities.contains(ConnectorCapability.SUPPORTS_TOPN_LAZY_MATERIALIZE_WITH_SPLIT_CHECK)) {
                return CHECK_ALL_SPLITS;
            }
            if (capabilities.contains(ConnectorCapability.SUPPORTS_TOPN_LAZY_MATERIALIZE)) {
                return ALWAYS;
            }
            return NONE;
        }
    }

    private TopNLazySupport resolveTopNLazySupport(Connector connector) {
        // Iceberg and Paimon declare their mode catalog-wide. Hive declares it per table, including delegated tables.
        TopNLazySupport catalogSupport = TopNLazySupport.from(connector.getCapabilities());
        return catalogSupport == TopNLazySupport.NONE ? TopNLazySupport.from(tableCapabilities()) : catalogSupport;
    }

    private boolean canFetchTopNColumnsByRowId(PluginDrivenExternalCatalog pluginCatalog, Connector connector,
            TopNLazyMaterializationContext context) {
        return withPluginContextClassLoader(connector, () -> {
            ConnectorSession session = pluginCatalog.buildConnectorSession();
            ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
            return resolveConnectorTableHandle(session, metadata)
                    .map(handle -> PluginDrivenScanNode.applyMvccSnapshotPin(
                            metadata, session, handle, context.snapshot()))
                    .map(handle -> metadata.canFetchTopNColumnsByRowId(session,
                            new ConnectorTopNScan(handle, context.projectedColumns(), context.filter())))
                    .orElse(false);
        });
    }

    /**
     * Returns whether THIS table supports nested-column pruning (reading only the accessed STRUCT/ARRAY/MAP
     * sub-fields). The nereids nested-column-prune probe ({@code LogicalFileScan.supportPruneNestedColumn})
     * consults this (in place of the legacy exact-class {@code IcebergExternalTable} arm) to enable pruning for a
     * flipped plugin table, and the {@code SlotTypeReplacer} name-to-field-id rewrite is gated on the same
     * answer. Resolved per-table via {@link #hasCapability} for the same reason as Top-N: legacy gated it on
     * the per-table file format (parquet/orc only), which a connector-wide capability cannot express for a
     * heterogeneous hive catalog.
     */
    public boolean supportsNestedColumnPrune() {
        return hasCapability(ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE);
    }

    /** Whether this table's storage reader can use inferred bare-column predicates for data skipping. */
    public boolean supportsStoragePredicatePruning() {
        return hasCapability(ConnectorCapability.SUPPORTS_STORAGE_PREDICATE_PRUNING);
    }

    /**
     * Returns whether THIS table's connector carries stable field ids down its column tree, so
     * {@code SlotTypeReplacer} may rewrite nested access paths from names to those ids. Separate from
     * {@link #supportsNestedColumnPrune()} because the two answers differ: paimon and fluss honour a pruned
     * nested type but have no field ids, and rewriting their paths would produce {@code "-1"} segments BE
     * matches against nothing.
     */
    public boolean usesFieldIdAccessPath() {
        return hasCapability(ConnectorCapability.SUPPORTS_FIELD_ID_ACCESS_PATH);
    }

    /**
     * Returns whether THIS table supports {@code ALTER TABLE} column schema-change DDL (including dotted
     * nested paths and {@code MODIFY COLUMN ... COMMENT}). The nereids {@code AlterTableCommand} column-op
     * validation consults this (in place of the legacy exact-class {@code IcebergExternalTable} gate) to admit
     * the Iceberg-style clause set and to allow nested {@code ColumnPath} targets. Resolved per-table via
     * {@link #hasCapability} so an iceberg-on-HMS table inherits it through the reflected per-table
     * capability set, mirroring {@link #supportsNestedColumnPrune}.
     */
    public boolean supportsNestedColumnSchemaChange() {
        return hasCapability(ConnectorCapability.SUPPORTS_NESTED_COLUMN_SCHEMA_CHANGE);
    }

    /**
     * Returns whether THIS table accepts the relation-scoped {@code @options(...)} scan-param clause.
     * {@code BindRelation} consults this (in place of the legacy exact-class {@code instanceof
     * PaimonExternalTable} gate) BEFORE any connector round-trip, so a table type that cannot honor the
     * clause fails loudly instead of silently answering a historical query with latest data. Resolved
     * per-table via {@link #hasCapability} because a connector may honor the clause on its data tables
     * while declining it on the system tables whose readers cannot observe a selected snapshot (see
     * {@code PaimonConnectorMetadata}'s per-sys-table capability refinement). Mirrors
     * {@link #supportsNestedColumnPrune}.
     */
    public boolean supportsScanParamOptions() {
        return hasCapability(ConnectorCapability.SUPPORTS_SCAN_PARAM_OPTIONS);
    }

    /**
     * Returns whether THIS table supports {@code ANALYZE ... WITH SAMPLE}. Consulted by
     * {@code AnalysisManager.canSample}, {@code AnalyzeTableCommand.isSamplingPartition}, {@link
     * #createAnalysisTask} (to return a sample-capable task) and the background auto-analyze method choice.
     * Resolved per-table via {@link #hasCapability}: hive emits it for its plain-hive tables only (legacy
     * {@code dlaType==HIVE}), so iceberg/hudi-on-HMS are excluded; native iceberg/paimon never declare it (their
     * {@code doSample} is unimplemented), keeping their current build-time reject. Mirrors
     * {@link #supportsTopNLazyMaterialize}.
     */
    public boolean supportsSampleAnalyze() {
        return hasCapability(ConnectorCapability.SUPPORTS_SAMPLE_ANALYZE);
    }

    /**
     * Returns whether THIS table's column defaults apply to writes only, i.e. only the request-scoped writer
     * schema ({@link #resolveWriteColumns}) carries them. {@code InsertUtils} and {@code RewriteDefaultExpression}
     * then resolve {@code DEFAULT(column)} against the writer schema a write statement pinned, and reject it
     * anywhere else instead of answering NULL from the read schema. Resolved per-table via {@link #hasCapability}
     * so an iceberg-on-HMS table inherits it, mirroring {@link #supportsNestedColumnSchemaChange}.
     */
    public boolean hasWriteOnlyDefaults() {
        return hasCapability(ConnectorCapability.SUPPORTS_WRITE_ONLY_DEFAULTS);
    }

    /**
     * Whether this table supports a table-scoped capability, resolved connector-wide OR per-table. A
     * uniform-format connector (iceberg — every table orc/parquet) declares the capability for all its tables
     * via {@link Connector#getCapabilities()}; a heterogeneous connector (hive) whose eligibility is per-table
     * file-format gated instead declares it per-table in {@link ConnectorTableSchema#getTableCapabilities()},
     * read here from the already-cached schema (no remote round-trip). The two sources are additive, so
     * single-format connectors declare nothing per-table and behave exactly as before. fe-core never inspects
     * the file format — the connector decides which of its tables qualify.
     *
     * <p>Only the capabilities {@link ConnectorCapability} documents as table-scoped may be resolved through
     * here. Routing a catalog-scoped one through it would be a behaviour change, and for two of them a
     * damaging one: reading the per-table set touches the schema cache, and those two are consulted while the
     * table is being initialized / in order to decide whether to load metadata at all.</p>
     */
    private boolean hasCapability(ConnectorCapability capability) {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return false;
        }
        Connector connector = ((PluginDrivenExternalCatalog) catalog).getConnector();
        if (connector == null) {
            return false;
        }
        return connector.getCapabilities().contains(capability) || tableCapabilities().contains(capability);
    }

    /** The connector-declared per-table capability set, from the cached schema; empty on any miss. */
    protected Set<ConnectorCapability> tableCapabilities() {
        makeSureInitialized();
        return getSchemaCacheValue()
                .map(value -> ((PluginDrivenSchemaCacheValue) value).getTableCapabilities())
                .orElse(Collections.emptySet());
    }

    /**
     * Returns whether the underlying connector's table properties are user-facing and safe to render in
     * SHOW CREATE TABLE. The SHOW CREATE TABLE plugin-driven arm renders LOCATION + PROPERTIES (+ the
     * pre-rendered PARTITION BY / ORDER BY clauses) only when this is true (in place of the legacy
     * paimon-only engine-name gate, which doubled as the JDBC/ES credential-leak guard).
     */
    public boolean supportsShowCreateDdl() {
        return hasCapability(ConnectorCapability.SUPPORTS_SHOW_CREATE_DDL);
    }

    public boolean supportsPartitionStats() {
        return hasCapability(ConnectorCapability.SUPPORTS_PARTITION_STATS);
    }

    /**
     * Returns whether the underlying connector exposes views (declares {@code SUPPORTS_VIEW}). When true,
     * {@link #isView()} resolves this table's view-ness from the connector ({@code viewExists}) and the
     * catalog merges the connector's {@code listViewNames} back into {@code SHOW TABLES}. View-less
     * connectors (jdbc/es) return false and keep every object a non-view. Mirror of the other capability
     * helpers.
     */
    public boolean supportsView() {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return false;
        }
        Connector connector = ((PluginDrivenExternalCatalog) catalog).getConnector();
        return connector != null
                && connector.getCapabilities().contains(ConnectorCapability.SUPPORTS_VIEW);
    }

    /**
     * Returns whether the underlying connector requires dynamic-partition writes to be
     * hash-distributed by partition columns and locally sorted by them (e.g. MaxCompute Storage
     * API). Used by {@code PhysicalConnectorTableSink} to require that distribution + sort for
     * dynamic-partition writes; defaults to false so non-partitioned connectors are unaffected.
     */
    public boolean requirePartitionLocalSortOnWrite() {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return false;
        }
        ConnectorWritePlanProvider provider = writePlanProvider();
        return provider != null
                && withPluginContextClassLoader(provider, provider::requiresPartitionLocalSort);
    }

    /**
     * Returns whether the underlying connector requires dynamic-partition writes to be hash-distributed by
     * partition columns but <b>not</b> locally sorted (e.g. Hive: the file writer buffers a per-partition
     * writer, so the hash alone keeps each partition on one instance without a sort). Used by
     * {@code PhysicalConnectorTableSink} to require that hash distribution (no {@code MustLocalSortOrderSpec}) for
     * dynamic-partition writes; a connector sets at most one of this and {@link #requirePartitionLocalSortOnWrite()}.
     * Defaults to false so non-partitioned connectors are unaffected.
     */
    public boolean requirePartitionHashOnWrite() {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return false;
        }
        Connector connector = ((PluginDrivenExternalCatalog) catalog).getConnector();
        if (connector == null) {
            return false;
        }
        // Per-table: hive requires partition-hash writes but iceberg does not, so resolve the handle.
        return resolveWritePlanProvider(connector)
                .map(provider -> withPluginContextClassLoader(provider,
                        provider::requiresPartitionHashWrite))
                .orElse(false);
    }

    /** Resolves all objects and traits used to plan one physical connector write in one metadata view. */
    public ConnectorWritePlanContext resolveWritePlanContext() {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            throw new DorisConnectorException("Write target is not backed by a plugin-driven catalog: "
                    + getName());
        }
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        if (connector == null) {
            throw new DorisConnectorException("Connector is unavailable for write target " + getName());
        }
        return withPluginContextClassLoader(connector, () -> {
            ConnectorSession session = pluginCatalog.buildConnectorSession();
            ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
            ConnectorTableHandle handle = resolveConnectorTableHandle(session, metadata)
                    .orElseThrow(() -> new DorisConnectorException(
                            "Cannot resolve connector table handle for write target " + getName()));
            ConnectorWritePlanProvider provider = connector.getWritePlanProvider(handle);
            if (provider == null) {
                throw new DorisConnectorException(
                        "Connector does not provide a write plan for target " + getName());
            }
            return withPluginContextClassLoader(provider, () -> new ConnectorWritePlanContext(
                    session, metadata, handle, provider,
                    provider.getWriteDistribution(session, handle), provider.requiresParallelWrite(),
                    provider.requiresPartitionLocalSort(), provider.requiresPartitionHashWrite(),
                    provider.requiresFullSchemaWriteOrder(),
                    ConnectContext.get().getStatementContext().getBeExecVersion()));
        });
    }

    /**
     * Returns whether the underlying connector maps write data columns positionally against the full
     * table schema (e.g. MaxCompute), requiring the sink to project rows to full-schema order with
     * unmentioned columns filled. Name-mapped connectors (e.g. JDBC) return false and keep their data
     * in user/cols order. Used by {@code BindSink.bindConnectorTableSink}; defaults to false.
     */
    public boolean requiresFullSchemaWriteOrder() {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return false;
        }
        ConnectorWritePlanProvider provider = writePlanProvider();
        return provider != null
                && withPluginContextClassLoader(provider, provider::requiresFullSchemaWriteOrder);
    }

    /**
     * Returns whether the underlying connector's data files retain partition columns, so a static-partition
     * write must materialize the PARTITION-clause literal into the data column instead of NULL-filling it
     * (e.g. Iceberg). Connectors that strip partition columns and refill them from {@code
     * static_partition_values} (e.g. MaxCompute) return false. Used by {@code BindSink.bindConnectorTableSink};
     * defaults to false.
     */
    public boolean materializeStaticPartitionValues() {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return false;
        }
        Connector connector = ((PluginDrivenExternalCatalog) catalog).getConnector();
        if (connector == null) {
            return false;
        }
        // Per-table: iceberg retains partition columns and hive derives the partition directory from the row
        // (both materialize the PARTITION literal); maxcompute refills from the static spec instead.
        return resolveWritePlanProvider(connector)
                .map(provider -> withPluginContextClassLoader(provider,
                        provider::requiresMaterializeStaticPartitionValues))
                .orElse(false);
    }

    @Override
    public boolean supportsExternalMetadataPreload() {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return false;
        }
        // F11: gate async metadata pre-load on the connector-declared SUPPORTS_METADATA_PRELOAD capability
        // (replacing the legacy engine-name "jdbc" string, per the iron rule). jdbc and iceberg both declare
        // it; connectors not yet validated for concurrent pre-warming (e.g. ES) do not, and fall back to
        // synchronous load at binding time. Pure planning/lock-latency optimization, no correctness effect.
        Connector connector = ((PluginDrivenExternalCatalog) catalog).getConnector();
        return connector != null
                && connector.getCapabilities().contains(ConnectorCapability.SUPPORTS_METADATA_PRELOAD);
    }

    @Override
    public Optional<SchemaCacheValue> initSchema() {
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        // Keep the JDBC schema delay debug point available for manual regression verification.
        if ("jdbc".equalsIgnoreCase(pluginCatalog.getType())
                && DebugPointUtil.isEnable("PluginDrivenExternalTable.initSchema.sleep")) {
            long sleepMs = DebugPointUtil.getDebugParamOrDefault(
                    "PluginDrivenExternalTable.initSchema.sleep", "sleepMs", 0L);
            if (sleepMs > 0) {
                LOG.info("debug point PluginDrivenExternalTable.initSchema.sleep hit for {}.{}, sleep {}ms",
                        db != null ? db.getRemoteName() : "", getRemoteName(), sleepMs);
                try {
                    Thread.sleep(sleepMs);
                } catch (InterruptedException ignore) {
                    Thread.currentThread().interrupt();
                }
            }
        }
        Connector connector = pluginCatalog.getConnector();
        ConnectorSession session = buildSchemaSession(pluginCatalog);
        try {
            ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
            MetadataRead read = observeConnectorMetadata(session, metadata);
            String dbName = db != null ? db.getRemoteName() : "";
            String tableName = getRemoteName();
            if (isView()) {
                // A connector view has no table handle (the SDK tableExists() is false for views); build the schema
                // from the view definition's columns instead. Mirrors legacy IcebergUtils.loadViewSchemaCacheValue
                // (icebergView.schema()). Gated on isView() => only view-supporting connectors (SUPPORTS_VIEW) reach
                // here; view-less connectors (jdbc/paimon/maxcompute) keep isView()==false and skip this.
                // With SUPPORTS_VIEW_METADATA the columns are the view's declared columns, read with this load's own
                // session: the cache is shared by every statement, so it must not take the version a running
                // statement pinned (getViewMetadata()), which a REFRESH may already have replaced. BindRelation
                // carries the pinned columns in its ExternalView. Otherwise they come from the single stored
                // definition, as before.
                List<ConnectorColumn> viewColumns = usesViewMetadata()
                        ? withPluginContextClassLoader(metadata, () -> read.execute(
                                () -> metadata.getViewMetadata(session, dbName, tableName))).columns()
                        : read.execute(() -> metadata.getViewDefinition(session, dbName, tableName)).getColumns();
                ConnectorTableSchema viewSchema = new ConnectorTableSchema(
                        tableName, viewColumns, null, Collections.emptyMap());
                return Optional.of(toSchemaCacheValue(metadata, session, dbName, tableName, viewSchema));
            }
            Optional<ConnectorTableHandle> handleOpt = resolveConnectorTableHandle(session, metadata);
            if (!handleOpt.isPresent()) {
                LOG.warn("Table handle not found for plugin-driven table: {}.{}", dbName, tableName);
                return Optional.empty();
            }

            ConnectorTableSchema tableSchema = read.execute(() -> metadata.getTableSchema(session, handleOpt.get()));
            return Optional.of(toSchemaCacheValue(metadata, session, dbName, tableName, tableSchema));
        } finally {
            closeSchemaSession(session);
        }
    }

    /**
     * The session used while binding this table's schema. Persisted base tables fill a cross-statement
     * schema cache, so their default is an operation-local scope. Transient system relations override
     * this to borrow the live SQL statement scope that their later hidden-column and scan paths also use.
     */
    protected ConnectorSession buildSchemaSession(PluginDrivenExternalCatalog pluginCatalog) {
        return pluginCatalog.buildCrossStatementSession();
    }

    /** Releases the operation-local schema scope; a borrower overrides this with a no-op. */
    protected void closeSchemaSession(ConnectorSession session) {
        session.getStatementScope().closeAll();
    }

    /**
     * Converts a connector {@link ConnectorTableSchema} into a {@link PluginDrivenSchemaCacheValue}:
     * applies identifier mapping to the column names and derives the partition-column views from the
     * {@code partition_columns} property. Shared by {@link #initSchema()} (latest schema) and the
     * MVCC subclass (schema AS OF a pinned snapshot), so both produce byte-identical cache values.
     */
    protected PluginDrivenSchemaCacheValue toSchemaCacheValue(ConnectorMetadata metadata,
            ConnectorSession session, String dbName, String tableName, ConnectorTableSchema tableSchema) {
        // Apply identifier mapping to column names (lowercase / explicit mapping)
        List<ConnectorColumn> mappedColumns = new ArrayList<>(tableSchema.getColumns().size());
        for (ConnectorColumn col : tableSchema.getColumns()) {
            String mappedName = metadata.fromRemoteColumnName(session, dbName, tableName, col.getName());
            if (!mappedName.equals(col.getName())) {
                ConnectorColumn remapped = new ConnectorColumn(mappedName, col.getType(),
                        col.getComment(), col.isNullable(), col.getDefaultValue(), col.isKey());
                // Preserve the WITH_TIMEZONE marker across the name remap (the 6-arg ctor defaults it off)
                // so DESC still shows the Extra marker for renamed/explicitly-mapped TZ columns.
                if (col.isWithTimeZone()) {
                    remapped = remapped.withTimeZone();
                }
                mappedColumns.add(remapped);
            } else {
                mappedColumns.add(col);
            }
        }

        List<Column> columns = ConnectorColumnConverter.convertColumns(mappedColumns);
        // The display view is projected HERE, from the same mapped columns, so the read and display schemas
        // always belong to one schema generation (a connector may deliberately read a column as nullable
        // while its source contract declares it NOT NULL; only metadata statements show the latter).
        List<Column> displayColumns = toDisplayColumns(columns, mappedColumns);

        // Identify partition columns from the connector's reserved PARTITION_COLUMNS_KEY property (a CSV of
        // RAW remote column names; producer: hive/hudi/iceberg/paimon/maxcompute). We keep two aligned
        // views: the Doris Columns (with mapped/local names, used for getPartitionColumns + types)
        // and the raw remote names (used to index the raw-keyed partition-value maps from the SPI).
        // The columns themselves are already present in `columns` (the connector appends partition
        // columns to the schema, mirroring legacy); here we only mark which ones are partitions.
        List<Column> partitionColumns = new ArrayList<>();
        List<String> partitionColumnRemoteNames = new ArrayList<>();
        String partColsProp = tableSchema.getProperties().get(ConnectorTableSchema.PARTITION_COLUMNS_KEY);
        if (partColsProp != null && !partColsProp.isEmpty()) {
            Map<String, Column> byName = Maps.newHashMapWithExpectedSize(columns.size());
            for (Column c : columns) {
                byName.putIfAbsent(c.getName(), c);
            }
            for (String rawName : partColsProp.split(",")) {
                rawName = rawName.trim();
                if (rawName.isEmpty()) {
                    continue;
                }
                String mappedName = metadata.fromRemoteColumnName(session, dbName, tableName, rawName);
                Column col = byName.get(mappedName);
                if (col != null) {
                    partitionColumns.add(col);
                    partitionColumnRemoteNames.add(rawName);
                }
            }
        }
        return new PluginDrivenSchemaCacheValue(columns, partitionColumns, partitionColumnRemoteNames,
                tableSchema.getProperties(), tableSchema.getTableCapabilities(),
                tableSchema.getWriteMetadataIdentity(), displayColumns, tableSchema.getDelegation());
    }

    /**
     * Projects {@code readColumns} onto the nullability the connector's source declares
     * ({@link ConnectorColumn#isSourceNullable()}), index-aligned with and the same size as {@code readColumns}
     * (the converter maps connector columns 1:1 and in order). A column whose declared nullability equals its
     * read nullability is shared, not copied, so a connector that declares no divergence — and every
     * never-opted-in connector — keeps a display view that is literally the read schema. A copied column
     * re-applies the one display marker {@link Column#Column(Column)} does not carry (the WITH_TIMEZONE
     * "Extra" marker the connector declared), so a required TIMESTAMP WITH TIME ZONE column keeps showing it.
     */
    private static List<Column> toDisplayColumns(List<Column> readColumns, List<ConnectorColumn> connectorColumns) {
        List<Column> displayColumns = new ArrayList<>(readColumns.size());
        for (int i = 0; i < readColumns.size(); i++) {
            Column readColumn = readColumns.get(i);
            ConnectorColumn connectorColumn = connectorColumns.get(i);
            boolean sourceNullable = connectorColumn.isSourceNullable();
            if (sourceNullable == readColumn.isAllowNull()) {
                displayColumns.add(readColumn);
                continue;
            }
            Column displayColumn = new Column(readColumn);
            displayColumn.setIsAllowNull(sourceNullable);
            // Column's copy constructor does not carry `extraInfo`, so the WITH_TIMEZONE marker
            // (ConnectorColumn.withTimeZone(), re-applied by ConnectorColumnConverter on the read column)
            // has to be re-applied here as well — otherwise DESC would show "Extra: NONE" for exactly the
            // required TZ columns this projection touches.
            if (connectorColumn.isWithTimeZone()) {
                displayColumn.setWithTZExtraInfo();
            }
            displayColumns.add(displayColumn);
        }
        return displayColumns;
    }

    @Override
    protected synchronized void makeSureInitialized() {
        super.makeSureInitialized();
        if (!objectCreated) {
            objectCreated = true;
            isView = resolveIsView();
        }
    }

    @Override
    public boolean isView() {
        makeSureInitialized();
        return isView;
    }

    /**
     * Resolves whether this table is a view by consulting the connector ({@code viewExists}), mirroring
     * legacy {@code IcebergExternalTable.makeSureInitialized -> catalog.viewExists}. Gated on
     * {@link #supportsView()} so view-less connectors (jdbc/es/paimon/maxcompute) issue no remote call and
     * stay {@code isView()==false}. The system-table subclass overrides this to a constant {@code false}
     * (metadata tables like {@code $snapshots} are never views, and a {@code viewExists} on their synthetic
     * name would be a wasted — possibly failing — round-trip).
     */
    protected boolean resolveIsView() {
        if (!supportsView()) {
            return false;
        }
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        if (connector == null) {
            return false;
        }
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        String dbName = db != null ? db.getRemoteName() : "";
        return metadata.viewExists(session, dbName, getRemoteName());
    }

    /**
     * Whether the connector serves this catalog's views through {@link ConnectorMetadata#getViewMetadata}
     * ({@link ConnectorCapability#SUPPORTS_VIEW_METADATA}). Without it a view is its single stored definition
     * ({@code getViewDefinition}), which may supply a default database for bare table names. Binding shares
     * that definition across references to the same view in the statement.
     * Within a statement the first answer for the catalog holds, so that every phase of planning takes the same path.
     */
    public boolean usesViewMetadata() {
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        BooleanSupplier current = () -> pluginCatalog.hasConnectorCapability(
                ConnectorCapability.SUPPORTS_VIEW_METADATA);
        ConnectContext context = ConnectContext.get();
        return context == null || context.getStatementContext() == null ? current.getAsBoolean()
                : context.getStatementContext().viewMetadataMode(pluginCatalog.getId(), current);
    }

    /**
     * Reads this view. With {@link #usesViewMetadata()} the connector's snapshot is shared by the whole statement;
     * otherwise the single stored definition is wrapped as a {@code LEGACY} snapshot, from which
     * {@link #getViewText()} takes the SQL every such view runs. A stored definition read inside an external view
     * expansion is shared by the statement too: the table collection reads it before the read locks, and binding
     * expands that body instead of reading the view again under the locks. Elsewhere every read goes to the
     * connector, as before.
     */
    public ConnectorViewMetadata getViewMetadata() {
        return getViewMetadata(false);
    }

    /** Binding must use the same declared positions for every reference, even for a standalone stored view. */
    public ConnectorViewMetadata getViewMetadata(boolean forBinding) {
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        String dbName = db != null ? db.getRemoteName() : "";
        ConnectContext context = ConnectContext.get();
        StatementContext statement = context == null ? null : context.getStatementContext();
        if (!usesViewMetadata()) {
            Supplier<ConnectorViewMetadata> storedDefinition = () -> ConnectorViewMetadata.unversioned(
                    ConnectorViewMetadata.Kind.LEGACY, dbName, getRemoteName(),
                    readConnectorMetadata(observeConnectorTableLookup(connector), session, metadata,
                            () -> metadata.getViewDefinition(session, dbName, getRemoteName())));
            return statement == null || (!forBinding && !statement.inExternalViewExpansion())
                    ? storedDefinition.get()
                    : statement.getOrLoadExternalView(session, dbName, getRemoteName(), storedDefinition);
        }
        Supplier<ConnectorViewMetadata> snapshot = () -> withPluginContextClassLoader(metadata,
                () -> readConnectorMetadata(observeConnectorTableLookup(connector), session, metadata,
                        () -> metadata.getViewMetadata(session, dbName, getRemoteName())));
        return statement == null ? snapshot.get()
                : statement.getOrLoadExternalView(session, dbName, getRemoteName(), snapshot);
    }

    /**
     * Returns the SQL Doris runs for this view. Without {@link #usesViewMetadata()} this is the original contract,
     * mirroring legacy {@code IcebergExternalTable.getViewText}: the connector's single stored definition.
     */
    public String getViewText() {
        if (!usesViewMetadata()) {
            return getViewMetadata().legacyDefinition().getSql();
        }
        ExternalViewDialect.Selection selection = ExternalViewDialect.select(getViewMetadata(), Set.of());
        if (selection.diagnostic() != null) {
            throw new DorisConnectorException(selection.diagnostic());
        }
        return selection.sql();
    }

    /**
     * The statement SHOW CREATE TABLE and SHOW CREATE VIEW print for this view. Without {@link #usesViewMetadata()}
     * it is {@code CREATE VIEW `name` AS <stored SQL>}, as before. With it the declared columns name the output, not
     * the aliases in the SQL, and the SQL is the one Doris runs; a view without one fails with the reason.
     */
    public String getCreateViewStatement() {
        if (!usesViewMetadata()) {
            return String.format("CREATE VIEW `%s` AS ", getName()) + getViewText();
        }
        ConnectorViewMetadata view = getViewMetadata();
        ExternalViewDialect.Selection selection = ExternalViewDialect.select(view, Set.of());
        if (selection.diagnostic() != null) {
            throw new DorisConnectorException(selection.diagnostic());
        }
        String columns = view.columns().stream()
                .map(column -> "`" + column.getName().replace("`", "``") + "`")
                .collect(Collectors.joining(", "));
        return "CREATE VIEW `" + getName().replace("`", "``") + "` (" + columns + ") AS " + selection.sql();
    }

    /**
     * Renders the connector's native {@code SHOW CREATE TABLE} DDL (a fresh, cache-bypassing metastore read) for
     * the SHOW CREATE TABLE command's connector arm. Mirrors {@link #getViewText}'s single connector round-trip
     * (and, like it, is safe to call under the command's table read-lock — no {@code makeSureInitialized}). Returns
     * {@link Optional#empty()} when the connector supplies no native DDL (iceberg/paimon/es/jdbc inherit the empty
     * SPI default {@link ConnectorMetadata#renderShowCreateTableDdl}), or when the handle cannot be resolved — the
     * command then falls through to the generic {@code Env.getDdlStmt} rendering unchanged. A native-rendering
     * connector (hive) returns the full statement, fetched fresh so it reflects a just-applied external ALTER even
     * while DESC serves a cached schema.
     */
    public Optional<String> getShowCreateTableDdl() {
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        if (connector == null) {
            return Optional.empty();
        }
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        MetadataRead read = observeConnectorMetadata(session, metadata);
        Optional<ConnectorTableHandle> handleOpt = resolveConnectorTableHandle(session, metadata);
        if (!handleOpt.isPresent()) {
            return Optional.empty();
        }
        return read.execute(() -> metadata.renderShowCreateTableDdl(session, handleOpt.get()));
    }

    @Override
    public boolean isPartitionedTable() {
        makeSureInitialized();
        return !getPartitionColumns().isEmpty();
    }

    @Override
    public List<Column> getPartitionColumns(Optional<MvccSnapshot> snapshot) {
        makeSureInitialized();
        // Resolve against the CALLER's pin, not the ambient context: a statement pinning this table at two
        // versions cannot be disambiguated ambiently and would degrade to the LATEST partition columns.
        return getSchemaCacheValue(snapshot)
                .map(value -> ((PluginDrivenSchemaCacheValue) value).getPartitionColumns())
                .orElse(Collections.emptyList());
    }

    public List<Column> getPartitionColumns() {
        makeSureInitialized();
        return getSchemaCacheValue()
                .map(value -> ((PluginDrivenSchemaCacheValue) value).getPartitionColumns())
                .orElse(Collections.emptyList());
    }

    /**
     * Opens the hidden-column gate while a row-level DML over THIS table is in flight, mirroring legacy
     * {@code IcebergExternalTable.needInternalHiddenColumns}. The signal is the neutral per-table ctx flag
     * the generic {@code RowLevelDmlCommand} sets (not an iceberg concept); a connector with no synthetic
     * write columns appends nothing even with the gate open, so this stays correct for every connector type.
     */
    @Override
    protected boolean needInternalHiddenColumns() {
        ConnectContext ctx = ConnectContext.get();
        return ctx != null && ctx.needsSyntheticWriteColForTable(getId());
    }

    /**
     * Appends the connector's request-scoped synthetic write columns to the full schema when a write/DML
     * over this table is in flight. The base schema (including any always-present hidden columns the
     * connector declares through the schema cache, e.g. iceberg v3 row-lineage) comes from
     * {@code super.getFullSchema()}; the request-scoped columns (e.g. iceberg's row-id STRUCT) are fetched
     * live from the connector — they must not be cached — and appended only when the request gate is open:
     * show-hidden, or the synthetic-write-column ctx flag set for this table during row-level DML. Mirrors
     * legacy {@code IcebergExternalTable.getFullSchema}, but connector-agnostic (iron-law: no iceberg branch
     * here) — a connector with no synthetic write columns (jdbc/es/paimon/maxcompute) keeps its byte-identical
     * full schema.
     */
    @Override
    public List<Column> getFullSchema() {
        return appendSyntheticWriteColumns(super.getFullSchema());
    }

    @Override
    public List<Column> getBaseSchemaForDisplay() {
        boolean showHidden = Util.showHiddenColumns();
        if (!showHidden && needInternalHiddenColumns()) {
            showHidden = true;
        }
        return getBaseSchemaForDisplay(showHidden);
    }

    /**
     * The metadata view of this table's base schema: the same columns and order, with the nullability the
     * connector's source declares. Mirrors {@link ExternalTable#getBaseSchema(boolean)} exactly — {@code full}
     * only decides whether invisible columns are kept, and request-scoped synthetic write columns join the
     * hidden view — but serves one schema-cache generation and never the read nullability.
     */
    @Override
    public List<Column> getBaseSchemaForDisplay(boolean full) {
        // ONE cache read: the columns and the declared-nullability projection were produced together at
        // schema load, so this can never mix generations or hit the connector twice (which it would under
        // a bypassed schema cache, e.g. a per-user delegated credential). Mirrors getWriteSchemaSnapshot().
        List<Column> displayColumns = getSchemaCacheValue()
                .map(value -> ((PluginDrivenSchemaCacheValue) value).getDisplayColumns())
                .orElse(null);
        if (displayColumns == null) {
            return null;
        }
        List<Column> schema = appendSyntheticWriteColumns(displayColumns);
        return full ? schema : schema.stream().filter(Column::isVisible).collect(Collectors.toList());
    }

    /**
     * Same as {@link #getFullSchema()}, but the BASE schema is resolved AS OF {@code snapshot} (this
     * reference's own pin). The synthetic write columns are request-scoped, not version-scoped, so they are
     * appended identically for either form — only the base schema read is version-aware.
     *
     * <p><b>Every</b> arity of this method must go through {@link #appendSyntheticWriteColumns}. The plan
     * path ({@code LogicalFileScan.computePluginDrivenOutput}) calls THIS one, and it must not lose the
     * append: when it did, iceberg's row-id STRUCT vanished from the scan's output, breaking every
     * row-level DML with "Unknown column '__DORIS_ICEBERG_ROWID_COL__'" and dropping the column from
     * {@code SELECT *} under show-hidden. A new overload that reads the schema cache directly silently
     * bypasses this append — the compiler cannot catch it, since these are overloads, not overrides.</p>
     */
    @Override
    public List<Column> getFullSchema(Optional<MvccSnapshot> snapshot) {
        return appendSyntheticWriteColumns(super.getFullSchema(snapshot));
    }

    private List<Column> appendSyntheticWriteColumns(List<Column> schema) {
        if (schema == null || !(Util.showHiddenColumns() || needInternalHiddenColumns())) {
            return schema;
        }
        List<ConnectorColumn> synthetic = fetchSyntheticWriteColumns();
        if (synthetic.isEmpty()) {
            return schema;
        }
        List<Column> result = new ArrayList<>(schema);
        result.addAll(ConnectorColumnConverter.convertColumns(synthetic));
        return result;
    }

    /** Immutable write-facing views captured from one schema-cache generation. */
    public static final class WriteSchemaSnapshot {
        private final List<Column> baseSchema;
        private final List<Column> fullSchema;
        private final List<Column> partitionColumns;
        private final String writeMetadataIdentity;

        private WriteSchemaSnapshot(List<Column> baseSchema, List<Column> fullSchema,
                List<Column> partitionColumns, String writeMetadataIdentity) {
            this.baseSchema = Collections.unmodifiableList(new ArrayList<>(baseSchema));
            this.fullSchema = Collections.unmodifiableList(new ArrayList<>(fullSchema));
            this.partitionColumns = Collections.unmodifiableList(new ArrayList<>(partitionColumns));
            this.writeMetadataIdentity = writeMetadataIdentity;
        }

        public List<Column> getBaseSchema() {
            return baseSchema;
        }

        public List<Column> getFullSchema() {
            return fullSchema;
        }

        public List<Column> getPartitionColumns() {
            return partitionColumns;
        }

        public String getWriteMetadataIdentity() {
            return writeMetadataIdentity;
        }
    }

    /**
     * Captures schema and partition identities from one cache value for write binding. Reading them through
     * separate table APIs can straddle a concurrent refresh and make the planner hash an older output by a
     * newer column ordinal.
     */
    public WriteSchemaSnapshot getWriteSchemaSnapshot() {
        makeSureInitialized();
        PluginDrivenSchemaCacheValue value = getSchemaCacheValue(Optional.empty())
                .map(PluginDrivenSchemaCacheValue.class::cast)
                .orElseGet(() -> new PluginDrivenSchemaCacheValue(
                        Collections.emptyList(), Collections.emptyList(), Collections.emptyList()));
        List<Column> baseSchema = value.getSchema();
        String writeMetadataIdentity = value.getWriteMetadataIdentity();
        ConnectContext ctx = ConnectContext.get();
        if (ctx != null && ctx.getStatementContext() != null) {
            writeMetadataIdentity = ctx.getStatementContext()
                    .getConnectorWriteMetadataIdentity(getId())
                    .orElse(writeMetadataIdentity);
        }
        return new WriteSchemaSnapshot(baseSchema, appendSyntheticWriteColumns(baseSchema),
                value.getPartitionColumns(), writeMetadataIdentity);
    }

    /**
     * Fetches the connector's declared synthetic write columns for this table, in engine-neutral form.
     * Degrades to an empty list on any miss (non-plugin catalog, a read-only connector with no write-plan
     * provider, or an unresolvable table handle) and never throws — schema resolution must not fail a query.
     */
    private List<ConnectorColumn> fetchSyntheticWriteColumns() {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return Collections.emptyList();
        }
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        if (connector == null) {
            return Collections.emptyList();
        }
        // Resolve the handle first so the write provider is selected per-table (a heterogeneous gateway routes
        // iceberg-on-HMS to its sibling by the handle type); both null-degrade checks keep the empty fallback.
        // Equivalent result for single-format connectors (getWritePlanProvider(handle) defaults to the no-arg
        // one); this gated (show-hidden / row-level-DML) path resolves the handle before the provider-null check,
        // so a read-only connector now resolves the handle here — a no-op for a write-capable connector, which
        // resolved it regardless.
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        Optional<ConnectorTableHandle> handleOpt = resolveConnectorTableHandle(session, metadata);
        if (!handleOpt.isPresent()) {
            return Collections.emptyList();
        }
        ConnectorWritePlanProvider writePlanProvider = writePlanProvider(connector, handleOpt.get());
        if (writePlanProvider == null) {
            return Collections.emptyList();
        }
        return withPluginContextClassLoader(writePlanProvider,
                () -> writePlanProvider.getSyntheticWriteColumns(session, handleOpt.get()));
    }

    /**
     * The connector-declared synthetic write columns (e.g. the row-level DML row-id STRUCT), converted to
     * engine {@link Column}s. Unlike {@link #getFullSchema()}, this is NOT gated on show-hidden / in-flight
     * DML — it always asks the connector. Row-level DML uses it to source the row-id column identity from the
     * connector instead of reconstructing the STRUCT in fe-core. Empty on any miss (mirrors
     * {@link #fetchSyntheticWriteColumns()}).
     */
    public List<Column> getSyntheticWriteColumns() {
        return ConnectorColumnConverter.convertColumns(fetchSyntheticWriteColumns());
    }

    /**
     * Resolves request-scoped data columns for write analysis. A connector may pin remote schema/default
     * metadata here; an empty result tells the engine to keep using the cached table schema.
     */
    public Optional<List<Column>> resolveWriteColumns(Optional<String> branchName) {
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        if (connector == null) {
            return Optional.empty();
        }
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        MetadataRead read = observeConnectorMetadata(session, metadata);
        Optional<ConnectorTableHandle> handle = resolveConnectorTableHandle(session, metadata);
        if (!handle.isPresent()) {
            return Optional.empty();
        }
        ConnectorWritePlanProvider provider = writePlanProvider(connector, handle.get());
        if (provider == null) {
            return Optional.empty();
        }
        return read.execute(() -> withPluginContextClassLoader(provider, () -> {
            Optional<List<ConnectorColumn>> connectorColumns =
                    provider.getWriteColumns(session, handle.get(), branchName);
            if (!connectorColumns.isPresent()) {
                return Optional.empty();
            }
            String identity = provider.getWriteMetadataIdentity(session, handle.get());
            ConnectContext ctx = ConnectContext.get();
            if (identity != null && ctx != null && ctx.getStatementContext() != null) {
                ctx.getStatementContext().setConnectorWriteMetadataIdentity(getId(), identity);
            }
            return connectorColumns.map(ConnectorColumnConverter::convertColumns);
        }));
    }

    /** The raw connector-emitted table-property map (including FE-internal / render-hint keys). */
    private Map<String, String> rawTableProperties() {
        makeSureInitialized();
        return getSchemaCacheValue()
                .map(value -> ((PluginDrivenSchemaCacheValue) value).getTableProperties())
                .orElse(Collections.emptyMap());
    }

    /**
     * The connector's user-facing table properties (e.g. paimon coreOptions: path / file.format /
     * write-only), used by SHOW CREATE TABLE to render the PROPERTIES(...) block (D-046). Every FE-internal
     * reserved control key ({@link ConnectorTableSchema#RESERVED_CONTROL_KEYS} — the partition-columns and
     * distribution-columns markers plus the SHOW CREATE render hints, all namespaced under
     * {@code __internal.}) is stripped: they are not user-facing options and must not
     * leak into the rendered PROPERTIES(...). Because the reserved keys are namespaced, a source table's own
     * user property can never collide with one, so it flows through here unchanged.
     */
    public Map<String, String> getTableProperties() {
        Map<String, String> raw = rawTableProperties();
        Map<String, String> result = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : raw.entrySet()) {
            if (ConnectorTableSchema.RESERVED_CONTROL_KEYS.contains(entry.getKey())) {
                continue;
            }
            result.put(entry.getKey(), entry.getValue());
        }
        return result;
    }

    /**
     * The table location string for the SHOW CREATE TABLE {@code LOCATION '...'} clause. Reads the
     * connector's {@code show.location} render-hint key, falling back to the user-facing {@code path}
     * property (paimon carries its location there, and keeps it in PROPERTIES). Returns "" if neither
     * is present.
     */
    public String getShowLocation() {
        Map<String, String> raw = rawTableProperties();
        String location = raw.getOrDefault(ConnectorTableSchema.SHOW_LOCATION_KEY, "");
        return location.isEmpty() ? raw.getOrDefault("path", "") : location;
    }

    /** The pre-rendered {@code PARTITION BY ...} clause for SHOW CREATE TABLE, or "" if none. */
    public String getShowPartitionClause() {
        return rawTableProperties().getOrDefault(ConnectorTableSchema.SHOW_PARTITION_CLAUSE_KEY, "");
    }

    /** The pre-rendered {@code ORDER BY (...)} clause for SHOW CREATE TABLE, or "" if none. */
    public String getShowSortClause() {
        return rawTableProperties().getOrDefault(ConnectorTableSchema.SHOW_SORT_CLAUSE_KEY, "");
    }

    @Override
    public boolean supportInternalPartitionPruned() {
        // Unconditional true, mirroring legacy MaxComputeExternalTable (and IcebergExternalTable).
        // This override is shared by every plugin-driven connector (jdbc/es/trino/max_compute among them)
        // and true is correct for all of them, partitioned or not:
        //   - partitioned     -> PruneFileScanPartition prunes to the surviving partitions;
        //   - non-partitioned -> PruneFileScanPartition takes its IF branch and pruneExternalPartitions
        //                        returns NOT_PRUNED for empty partition columns, so the scan reads all.
        // It must NOT be gated on `!getPartitionColumns().isEmpty()`: returning false for a
        // non-partitioned table sends PruneFileScanPartition down its ELSE branch, which overwrites the
        // selection with SelectedPartitions(0, {}, isPruned=true). PluginDrivenScanNode.getSplits() then
        // reads that as "pruned to zero partitions" and short-circuits to no splits, so a filtered query
        // over a non-partitioned table silently returns zero rows (data loss). See FIX-NONPART-PRUNE-DATALOSS.
        return true;
    }

    @Override
    public SelectedPartitions initSelectedPartitions(Optional<MvccSnapshot> snapshot) {
        if (supportsConnectorPartitionPruning()) {
            return SelectedPartitions.DEFERRED_PARTITION_PRUNING;
        }
        return super.initSelectedPartitions(snapshot);
    }

    /** Whether this table defers partition materialization until Nereids supplies a connector predicate. */
    public boolean supportsConnectorPartitionPruning() {
        return hasCapability(ConnectorCapability.SUPPORTS_CONNECTOR_PARTITION_PRUNING);
    }

    @Override
    public Map<String, PartitionItem> getNameToPartitionItems(Optional<MvccSnapshot> snapshot) {
        List<Column> partitionColumns = getPartitionColumns(snapshot);
        if (partitionColumns.isEmpty()) {
            return Collections.emptyMap();
        }
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        MetadataRead read = observeConnectorMetadata(session, metadata);
        Optional<ConnectorTableHandle> handleOpt = resolveConnectorTableHandle(session, metadata);
        if (!handleOpt.isPresent()) {
            return Collections.emptyMap();
        }
        // Thread the statement's MVCC pin onto the handle this view is enumerated from (see
        // pinPartitionViewHandle): materializing the latest generation for a time-travel / @options query
        // would describe a partition set the data scan never reads. The connector-FILTERED shape does not
        // come through here - it is served by applyPartitionFilterForScan - so this eager path is always
        // unfiltered.
        ConnectorTableHandle handle =
                read.execute(() -> pinPartitionViewHandle(handleOpt.get(), metadata, session, snapshot));
        return buildNameToPartitionItems(snapshot, read, metadata, session, handle, partitionColumns);
    }

    /**
     * The SCAN-path partition view (Nereids pruning and scan finalization), built with the degradation
     * contract: an entry that cannot be represented as a Doris partition item makes the whole view
     * UNAVAILABLE ({@code Optional.empty()}) instead of aborting the query. Callers MUST treat empty as
     * "partition pruning is unavailable" and read every partition - never as an empty partition set, and
     * never as a query failure.
     *
     * <p>Kept separate from {@link #getNameToPartitionItems}, which fails loud: the non-scan consumers (MTMV
     * partition alignment, UPDATE-by-partition) must not silently degrade to an empty partition view.</p>
     */
    public Optional<Map<String, PartitionItem>> getNameToPartitionItemsForScan(Optional<MvccSnapshot> snapshot) {
        return buildPartitionView(snapshot, Optional.empty()).map(PartitionView::getItems);
    }

    /**
     * A connector-filtered scan partition view: the built partition items plus the connector filter result they
     * were materialized from.
     */
    public static final class ConnectorFilteredPartitionView {
        private final Map<String, PartitionItem> items;
        private final FilterApplicationResult<ConnectorTableHandle> filterResult;

        private ConnectorFilteredPartitionView(Map<String, PartitionItem> items,
                FilterApplicationResult<ConnectorTableHandle> filterResult) {
            this.items = items;
            this.filterResult = filterResult;
        }

        public Map<String, PartitionItem> getItems() {
            return items;
        }

        public FilterApplicationResult<ConnectorTableHandle> getFilterResult() {
            return filterResult;
        }
    }

    /**
     * Applies a Nereids-derived connector predicate for the SCAN path, returning both the built partition items
     * and the filter result they were materialized from. The caller must carry that result into physical
     * planning and reuse its handle: applying the same predicate a second time could observe a different remote
     * generation, which would mix the selected partition names with another handle's partition metadata.
     *
     * <p>Empty when the connector declined the predicate OR the resulting view cannot be represented (see
     * {@link #getNameToPartitionItemsForScan}); both cases fall back to the unfiltered view.</p>
     */
    public Optional<ConnectorFilteredPartitionView> applyPartitionFilterForScan(Optional<MvccSnapshot> snapshot,
            ConnectorExpression partitionFilter) {
        return buildPartitionView(snapshot, Optional.of(partitionFilter)).map(view ->
                new ConnectorFilteredPartitionView(view.getItems(), view.getFilterResult()));
    }

    /**
     * Threads the statement's MVCC pin onto the handle a partition view is materialized from. The base class
     * has no pin to apply; {@link org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable} overrides
     * this so a time-travel / {@code @options} query enumerates the PINNED generation. Materializing from a
     * freshly resolved latest handle instead could prune the selection against metadata the data scan will
     * never read - e.g. list no partitions after one was dropped - and the stale (empty) selection would
     * short-circuit before the pinned handle ever reaches {@code planScan}.
     */
    protected ConnectorTableHandle pinPartitionViewHandle(ConnectorTableHandle handle,
            ConnectorMetadata metadata, ConnectorSession session, Optional<MvccSnapshot> snapshot) {
        return handle;
    }

    /**
     * One connector partition view: the partition items built from a single connector round-trip. A view is
     * absent (empty Optional) when it cannot be built at all - no partition columns, no handle, a declined
     * predicate, or an entry that is unrepresentable as a Doris partition item.
     */
    private static final class PartitionView {
        private final Map<String, PartitionItem> items;
        private final Optional<FilterApplicationResult<ConnectorTableHandle>> filterResult;

        private PartitionView(Map<String, PartitionItem> items,
                Optional<FilterApplicationResult<ConnectorTableHandle>> filterResult) {
            this.items = items;
            this.filterResult = filterResult;
        }

        private Map<String, PartitionItem> getItems() {
            return items;
        }

        private FilterApplicationResult<ConnectorTableHandle> getFilterResult() {
            return filterResult.orElseThrow(() -> new IllegalStateException(
                    "a connector-filtered partition view must carry its filter result"));
        }
    }

    /**
     * Materializes one connector partition view, with or without a connector predicate. The stored item is
     * built from the connector-supplied ordered values plus its SQL-NULL flags (the source-agnostic contract
     * shared with the eager MVCC LIST path); a partition the connector renders in a way that cannot be
     * represented in its Doris column type makes the whole view unavailable rather than failing the query.
     */
    private Optional<PartitionView> buildPartitionView(Optional<MvccSnapshot> snapshot,
            Optional<ConnectorExpression> partitionFilter) {
        List<Column> partitionColumns = getPartitionColumns(snapshot);
        if (partitionColumns.isEmpty()) {
            return Optional.empty();
        }
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        MetadataRead read = observeConnectorMetadata(session, metadata);
        Optional<ConnectorTableHandle> handleOpt = resolveConnectorTableHandle(session, metadata);
        if (!handleOpt.isPresent()) {
            return Optional.empty();
        }
        // Pin FIRST, in both shapes: a time-travel / @options query must apply the connector predicate to - and
        // enumerate - the generation this statement pinned, never the latest one.
        ConnectorTableHandle handle =
                read.execute(() -> pinPartitionViewHandle(handleOpt.get(), metadata, session, snapshot));
        Optional<FilterApplicationResult<ConnectorTableHandle>> filterResult = Optional.empty();
        if (partitionFilter.isPresent()) {
            ConnectorTableHandle pinnedHandle = handle;
            Optional<FilterApplicationResult<ConnectorTableHandle>> applied = read.execute(() -> metadata.applyFilter(
                    session, pinnedHandle, new ConnectorFilterConstraint(partitionFilter.get())));
            if (!applied.isPresent()) {
                return Optional.empty();
            }
            filterResult = applied;
            handle = applied.get().getHandle();
        }
        List<Type> types = partitionColumns.stream().map(Column::getType).collect(Collectors.toList());
        List<String> remoteNames = getSchemaCacheValue(snapshot)
                .map(value -> ((PluginDrivenSchemaCacheValue) value).getPartitionColumnRemoteNames())
                .orElse(Collections.emptyList());
        List<ConnectorPartitionInfo> partitions = listPartitionsInColumnOrder(
                read, metadata, session, handle, partitionFilter, partitionColumns);
        Map<String, PartitionItem> nameToPartitionItem = Maps.newHashMapWithExpectedSize(partitions.size());
        for (ConnectorPartitionInfo partition : partitions) {
            try {
                nameToPartitionItem.put(partition.getPartitionName(),
                        toPartitionItem(partition, types, remoteNames));
            } catch (Exception e) {
                LOG.warn("Cannot represent connector partition as a Doris partition item, so partition pruning "
                                + "is unavailable for this scan and every partition will be read: "
                                + "partitionName={}, partitionColumns={}",
                        partition.getPartitionName(), partitionColumns, e);
                return Optional.empty();
            }
        }
        return Optional.of(new PartitionView(nameToPartitionItem, filterResult));
    }

    /**
     * Lists the partitions of {@code handle}, each with its ordered values, their NULL flags and their types in the
     * order of {@code partitionColumns}. The callers bind them to those columns by position.
     *
     * <p>The connector orders them by the partition keys of the table that it has cached. The columns come from FE's
     * schema cache, which is reloaded separately. After another engine re-creates a table with the same partition
     * keys in another order, the two disagree until both have been reloaded. Bound by position, the value of one key
     * would then be taken for the value of another, and pruning would silently drop partitions that match.</p>
     */
    protected List<ConnectorPartitionInfo> listPartitionsInColumnOrder(MetadataRead read, ConnectorMetadata metadata,
            ConnectorSession session, ConnectorTableHandle handle, Optional<ConnectorExpression> partitionFilter,
            List<Column> partitionColumns) {
        List<ConnectorPartitionInfo> partitions =
                read.execute(() -> metadata.listPartitions(session, handle, partitionFilter));
        List<String> columnNames = partitionColumns.stream().map(Column::getName).collect(Collectors.toList());
        return partitions.stream().map(partition -> {
            List<String> keys = partition.getPartitionValues().keySet().stream()
                    .map(key -> metadata.fromRemoteColumnName(session, getRemoteDbName(), getRemoteName(), key))
                    .collect(Collectors.toList());
            return inColumnOrder(partition, keys, columnNames);
        }).collect(Collectors.toList());
    }

    private static ConnectorPartitionInfo inColumnOrder(ConnectorPartitionInfo partition, List<String> keys,
            List<String> columnNames) {
        // Only the order is repaired: with other keys, or another number of them, the values stay as they are. The
        // keys tell the position of a value only when the connector's map lists the values in the same order.
        if (keys.equals(columnNames) || keys.size() != columnNames.size() || !keys.containsAll(columnNames)
                || !partition.getOrderedPartitionValues().equals(
                        new ArrayList<>(partition.getPartitionValues().values()))) {
            return partition;
        }
        List<Integer> positions = columnNames.stream().map(keys::indexOf).collect(Collectors.toList());
        return new ConnectorPartitionInfo(partition.getPartitionName(), partition.getPartitionValues(),
                partition.getProperties(), partition.getRowCount(), partition.getSizeBytes(),
                partition.getLastModifiedMillis(), partition.getFileCount(),
                pick(partition.getOrderedPartitionValues(), positions),
                pick(partition.getPartitionValueNullFlags(), positions),
                pick(partition.getPartitionValueTypes(), positions));
    }

    /** The elements at {@code positions}; a list that the connector left empty stays empty. */
    private static <T> List<T> pick(List<T> list, List<Integer> positions) {
        return list.isEmpty() ? list : positions.stream().map(list::get).collect(Collectors.toList());
    }

    /**
     * Builds ONE partition item from the connector's partition view, using the source-agnostic contract the
     * eager MVCC LIST path uses: the connector-supplied values in name-segment order plus its per-value
     * SQL-NULL flags. A connector that supplies neither (its ordered values are empty) falls back to the raw
     * per-column value map, whose entries are keyed by the cached remote column names.
     */
    private static ListPartitionItem toPartitionItem(ConnectorPartitionInfo partition, List<Type> types,
            List<String> remoteNames) throws AnalysisException {
        List<String> orderedValues = partition.getOrderedPartitionValues();
        if (orderedValues.isEmpty()) {
            List<String> values = new ArrayList<>(remoteNames.size());
            for (String remoteName : remoteNames) {
                values.add(partition.getPartitionValues().get(remoteName));
            }
            return toListPartitionItem(partition.getPartitionName(), types, values, Collections.emptyList());
        }
        return toListPartitionItem(partition.getPartitionName(), types, orderedValues,
                partition.getPartitionValueNullFlags());
    }

    /**
     * Builds a {@link ListPartitionItem} from the connector-supplied values (in name-segment order) and its
     * per-value SQL-NULL flags. Source-agnostic: the connector - not fe-core - decides which values are
     * genuine NULL, so a rendered NULL sentinel (hive's {@code __HIVE_DEFAULT_PARTITION__}, paimon's
     * {@code partition.default-name}) becomes a typed {@code NullLiteral} instead of being parsed as its
     * column type - which for a non-string column (INT/DATE/...) would throw and silently drop the partition
     * (the table then mis-reported UNPARTITIONED, {@code partition=0/0}). The genuine-null partition prunes on
     * {@code col IS NULL} and an MTMV refresh materializes its null rows. A connector that supplies no flags
     * ({@code nullFlags} empty) treats every value as non-null - unchanged behavior for connectors that do not
     * opt in. {@code fe-core} never string-compares a sentinel (iron rule): hive and paimon render the
     * identical {@code __HIVE_DEFAULT_PARTITION__} string with connector-specific NULL semantics, so nullness
     * must be connector-supplied.
     *
     * <p>Shared by the eager MVCC LIST path and the deferred scan path so both apply the same source-agnostic
     * contract; only their failure policy differs (the eager LIST path skips a bad entry, the deferred scan
     * path makes the whole view unavailable).</p>
     */
    protected static ListPartitionItem toListPartitionItem(String partitionName, List<Type> types,
            List<String> connectorValues, List<Boolean> nullFlags) throws AnalysisException {
        // This size check is LOAD-BEARING, not defensive: it is what turns a heterogeneous-arity partition
        // (legitimate under e.g. iceberg partition spec evolution) into the caller's degrade-to-scan-all.
        Preconditions.checkState(connectorValues.size() == types.size(), partitionName + " vs. " + types);
        // Fail loud: a connector that opts in MUST supply one flag per value; a short list would silently
        // default the tail to isNull=false and re-introduce the drop bug. Empty = not opted in = OK.
        Preconditions.checkState(nullFlags.isEmpty() || nullFlags.size() == types.size(),
                "nullFlags " + nullFlags + " vs. " + types);
        List<PartitionValue> values = Lists.newArrayListWithExpectedSize(types.size());
        for (int i = 0; i < connectorValues.size(); i++) {
            boolean isNull = i < nullFlags.size() && nullFlags.get(i);
            values.add(new PartitionValue(connectorValues.get(i), isNull));
        }
        PartitionKey key = PartitionKey.createListPartitionKeyWithTypes(values, types, true);
        return new ListPartitionItem(Lists.newArrayList(key));
    }

    private Map<String, PartitionItem> buildNameToPartitionItems(Optional<MvccSnapshot> snapshot,
            MetadataRead read, ConnectorMetadata metadata, ConnectorSession session, ConnectorTableHandle handle,
            List<Column> partitionColumns) {
        List<String> remoteNames = getSchemaCacheValue(snapshot)
                .map(value -> ((PluginDrivenSchemaCacheValue) value).getPartitionColumnRemoteNames())
                .orElse(Collections.emptyList());
        List<Type> types = partitionColumns.stream().map(Column::getType).collect(Collectors.toList());
        List<ConnectorPartitionInfo> partitions =
                read.execute(() -> metadata.listPartitions(session, handle, Optional.empty()));
        List<String> partitionNames = new ArrayList<>(partitions.size());
        List<List<String>> partitionValues = new ArrayList<>(partitions.size());
        for (ConnectorPartitionInfo partition : partitions) {
            partitionNames.add(partition.getPartitionName());
            List<String> values = new ArrayList<>(remoteNames.size());
            for (String remoteName : remoteNames) {
                values.add(partition.getPartitionValues().get(remoteName));
            }
            partitionValues.add(values);
        }

        // Reuse TablePartitionValues so the PartitionItem construction (ListPartitionItem,
        // isHive=false) is identical to legacy MaxComputeExternalMetaCache.loadPartitionValues,
        // then invert id->item via id->name (mirroring MaxComputeExternalTable.getNameToPartitionItems).
        TablePartitionValues tablePartitionValues = new TablePartitionValues();
        tablePartitionValues.addPartitions(partitionNames, partitionValues, types,
                Collections.nCopies(partitionNames.size(), 0L));
        Map<Long, PartitionItem> idToPartitionItem = tablePartitionValues.getIdToPartitionItem();
        Map<Long, String> idToNameMap = tablePartitionValues.getPartitionIdToNameMap();
        Map<String, PartitionItem> nameToPartitionItem = Maps.newHashMapWithExpectedSize(idToPartitionItem.size());
        for (Entry<Long, PartitionItem> entry : idToPartitionItem.entrySet()) {
            nameToPartitionItem.put(idToNameMap.get(entry.getKey()), entry.getValue());
        }
        return nameToPartitionItem;
    }

    /**
     * Read the partition_values() schema and values from one connector handle. A second schema
     * lookup by name could return a replacement table after the partitions have been listed.
     */
    public Pair<List<Column>, Map<String, List<String>>> getPartitionValues(
            Optional<TPartitionValuesSnapshot> requested) {
        makeSureInitialized();
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        MetadataRead read = observeConnectorMetadata(session, metadata);
        ConnectorTableHandle handle = resolveConnectorTableHandle(session, metadata)
                .orElseThrow(() -> new IllegalStateException("Table not found: " + getName()));
        ConnectorTableHandle selected;
        ConnectorTableSchema schema;
        if (requested.isPresent()) {
            TPartitionValuesSnapshot version = requested.get();
            if (!version.isSetSnapshotId() || !version.isSetSchemaId() || !version.isSetFingerprint()) {
                throw new DorisConnectorException("Incomplete partition_values() snapshot for " + getName());
            }
            ConnectorMvccSnapshot pin = read.execute(() -> metadata.restorePartitionValuesSnapshot(
                    session, handle, version.getSnapshotId(), version.getSchemaId(), version.getFingerprint()));
            selected = read.execute(() -> metadata.applySnapshot(session, handle, pin));
            schema = read.execute(() -> metadata.getTableSchema(session, selected, pin));
        } else {
            // Legacy requests and tables without a portable snapshot retain name-based binding.
            selected = handle;
            schema = read.execute(() -> metadata.getTableSchema(session, handle));
        }
        PluginDrivenSchemaCacheValue view = toSchemaCacheValue(
                metadata, session, getRemoteDbName(), getRemoteName(), schema);
        List<String> remoteNames = view.getPartitionColumnRemoteNames();
        if (remoteNames.isEmpty()) {
            throw new DorisConnectorException("Table " + getName() + " is not a partitioned table");
        }
        List<ConnectorPartitionInfo> partitions =
                read.execute(() -> metadata.listPartitions(session, selected, Optional.empty()));
        Map<String, List<String>> nameToValues = Maps.newLinkedHashMap();
        for (ConnectorPartitionInfo partition : partitions) {
            List<String> values = new ArrayList<>(remoteNames.size());
            for (String remoteName : remoteNames) {
                values.add(partition.getPartitionValues().get(remoteName));
            }
            nameToValues.put(partition.getPartitionName(), values);
        }
        return Pair.of(view.getPartitionColumns(), nameToValues);
    }

    @Override
    public long getCachedRowCount() {
        // Do NOT call makeSureInitialized() here.
        // ExternalTable.getCachedRowCount() intentionally returns -1 for uninitialized tables
        // so that SHOW TABLE STATUS / information_schema.tables stays non-blocking.
        if (!isObjectCreated()) {
            return -1;
        }
        return Env.getCurrentEnv().getExtMetaCacheMgr().getRowCountCache()
                .getCachedRowCount(catalog.getId(), dbId, id, false);
    }

    @Override
    public String getComment() {
        return getComment(false);
    }

    @Override
    public String getComment(boolean escapeQuota) {
        String remoteDbName = db != null ? db.getRemoteName() : "";
        try {
            PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
            Connector connector = pluginCatalog.getConnector();
            ConnectorSession session = pluginCatalog.buildConnectorSession();
            ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
            String tableName = getRemoteName();
            String comment = readConnectorMetadata(observeConnectorTableLookup(connector), session, metadata,
                    () -> metadata.getTableComment(session, remoteDbName, tableName));
            if (escapeQuota && comment != null) {
                return comment.replace("'", "\\'");
            }
            return comment != null ? comment : "";
        } catch (Exception e) {
            LOG.debug("Failed to get table comment for {}.{}", remoteDbName, name, e);
            return "";
        }
    }

    /**
     * Exposes the connector's system tables (e.g. {@code tbl$snapshots}) through the live fe-core
     * system-table machinery. Delegates name discovery to the connector SPI
     * ({@link ConnectorMetadata#listSupportedSysTables}); each returned bare name (already lowercase)
     * is wrapped in a {@link PluginDrivenSysTable} so {@link org.apache.doris.catalog.TableIf#findSysTable}
     * resolves {@code tbl$name} and {@link org.apache.doris.datasource.systable.SysTableResolver} can
     * build the transient sys ExternalTable. Mirrors the legacy no-cache getTableHandle pattern: the
     * handle/name list is fetched per call (system-table planning is infrequent), so no extra caching.
     */
    @Override
    public Map<String, SysTable> getSupportedSysTables() {
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return Collections.emptyMap();
        }
        makeSureInitialized();
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        Optional<ConnectorTableHandle> handleOpt = resolveConnectorTableHandle(session, metadata);
        if (!handleOpt.isPresent()) {
            return Collections.emptyMap();
        }
        List<String> names = metadata.listSupportedSysTables(session, handleOpt.get());
        if (names.isEmpty()) {
            return Collections.emptyMap();
        }
        // Keep keys exactly as returned by the connector (already lowercase) so the inherited,
        // case-sensitive findSysTable exact-match works, mirroring legacy PaimonSysTable keys.
        Map<String, SysTable> result = Maps.newHashMapWithExpectedSize(names.size());
        for (String sysName : names) {
            if (metadata.isPartitionValuesSysTable(session, handleOpt.get(), sysName)) {
                // Connector declares this name is served by the generic partition_values TVF (e.g. hive
                // t$partitions), not a native scan. Key on the singleton's OWN name (== "partitions"):
                // PartitionsSysTable strips its hard-wired "$partitions" suffix in createFunction, so a
                // differing key would crash there; identical to sysName for hive today, strictly safer.
                result.put(PartitionsSysTable.INSTANCE.getSysTableName(), PartitionsSysTable.INSTANCE);
            } else {
                result.put(sysName, new PluginDrivenSysTable(sysName));
            }
        }
        return Collections.unmodifiableMap(result);
    }

    @Override
    public void gsonPostProcess() throws IOException {
        super.gsonPostProcess();
        // After deserializing a migrated old table (e.g., EsExternalTable → PluginDrivenExternalTable),
        // fix the table type so that BindRelation routes to LogicalFileScan (new path).
        if (type != TableType.PLUGIN_EXTERNAL_TABLE) {
            LOG.info("Migrating table '{}' type from {} to PLUGIN_EXTERNAL_TABLE", name, type);
            type = TableType.PLUGIN_EXTERNAL_TABLE;
        }
    }

    @Override
    public BaseAnalysisTask createAnalysisTask(AnalysisInfo info) {
        makeSureInitialized();
        if (supportsSampleAnalyze()) {
            // A flipped plain-hive table keeps ANALYZE ... WITH SAMPLE working (ExternalAnalysisTask.doSample
            // throws NotImplementedException). iceberg/paimon do NOT declare the capability, so they stay on the
            // byte-identical ExternalAnalysisTask path — the extra check is one cached capability lookup.
            return new PluginDrivenSampleAnalysisTask(info);
        }
        return new ExternalAnalysisTask(info);
    }

    /**
     * The query-planner column-statistics fast path (consulted by {@code ColumnStatisticsCacheLoader} on a
     * stats-cache miss): asks the connector for the no-scan column stats it can serve cheaply and turns the raw
     * facts into a Doris {@link ColumnStatistic}. Empty (fe-core falls back to a full ANALYZE) when the
     * connector has no such stats. Mirrors legacy {@code HMSExternalTable.getHiveColumnStats} +
     * {@code setStatData}: the connector returns raw ndv / numNulls / (string) avgColLen, and THIS side does the
     * Doris-type-dependent size math the connector cannot (it must not import fe-type) — a string column's size
     * is {@code round(avgColLen * count)}, every other type's is {@code count * <slot width>}; min/max stay
     * unconstrained (the {@link ColumnStatisticBuilder} defaults, i.e. legacy's NEGATIVE/POSITIVE_INFINITY).
     */
    @Override
    public Optional<ColumnStatistic> getColumnStatistic(String colName) {
        makeSureInitialized();
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return Optional.empty();
        }
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        if (connector == null) {
            return Optional.empty();
        }
        ConnectorSession session = pluginCatalog.buildCrossStatementSession();
        try {
            ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
            Optional<ConnectorTableHandle> handleOpt = resolveConnectorTableHandle(session, metadata);
            if (!handleOpt.isPresent()) {
                return Optional.empty();
            }
            Optional<ConnectorColumnStatistics> statsOpt =
                    metadata.getColumnStatistics(session, handleOpt.get(), colName);
            if (!statsOpt.isPresent()) {
                return Optional.empty();
            }
            return toColumnStatistic(statsOpt.get(), getColumn(colName));
        } finally {
            session.getStatementScope().closeAll();
        }
    }

    /**
     * The raw per-file byte sizes that {@code ANALYZE ... WITH SAMPLE} seed-shuffles and cumulates into a sample
     * scale factor, from the connector's file listing (like legacy {@code HMSExternalTable.getChunkSizes}). The
     * connector returns only the raw byte lengths; the Doris-type slot-width math stays fe-core-side in the sample
     * task. Overrides {@link ExternalTable#getChunkSizes()} (which throws {@code NotImplementedException}); returns
     * empty on any miss (non-plugin catalog / null connector / unresolved handle) so a connector that cannot list
     * degrades the sampler to scale factor 1. Inert for iceberg/paimon — only reached from the sample task, which
     * they never create. No TCCL pin here; the hive {@code listFileSizes} impl pins internally (parity with
     * {@link #fetchRowCount()} / {@link #getColumnStatistic}).
     */
    @Override
    public List<Long> getChunkSizes() {
        makeSureInitialized();
        if (!(catalog instanceof PluginDrivenExternalCatalog)) {
            return Collections.emptyList();
        }
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        if (connector == null) {
            return Collections.emptyList();
        }
        ConnectorSession session = pluginCatalog.buildCrossStatementSession();
        try {
            ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
            MetadataRead read = observeConnectorMetadata(session, metadata);
            Optional<ConnectorTableHandle> handleOpt = resolveConnectorTableHandle(session, metadata);
            if (!handleOpt.isPresent()) {
                return Collections.emptyList();
            }
            return read.execute(() -> metadata.listFileSizes(session, handleOpt.get()));
        } finally {
            session.getStatementScope().closeAll();
        }
    }

    /**
     * The table's distribution (bucketing) column names, lowercased, from the connector's per-table
     * {@code connector.distribution-columns} schema marker (read from the already-cached schema, no round-trip).
     * Overrides the {@code TableIf} empty default so a flipped bucketed hive table matches legacy
     * {@code HMSExternalTable.getDistributionColumnNames} (which lowercased on this side too). Empty for a
     * non-bucketed table and for connectors that emit no marker (paimon/iceberg) — byte-invariant for them. Used by
     * sampled ANALYZE to pick the linear-vs-DUJ1 NDV estimator.
     */
    @Override
    public Set<String> getDistributionColumnNames() {
        String csv = rawTableProperties().get(ConnectorTableSchema.DISTRIBUTION_COLUMNS_KEY);
        if (csv == null || csv.isEmpty()) {
            return Collections.emptySet();
        }
        Set<String> result = new HashSet<>();
        for (String name : csv.split(",")) {
            String trimmed = name.trim();
            if (!trimmed.isEmpty()) {
                result.add(trimmed.toLowerCase());
            }
        }
        return result;
    }

    /**
     * Turns the connector's raw {@link ConnectorColumnStatistics} into a Doris {@link ColumnStatistic},
     * doing the Doris-type-dependent size math the connector cannot (legacy {@code setStatData} parity): a
     * string column (avgSizeBytes &gt;= 0) sizes to {@code round(avgColLen * count)}, every other type to
     * {@code count * <slot width>}; {@code avgSizeByte = dataSize / count}; min/max stay at the builder's
     * unconstrained defaults. Empty when the column is unknown or the row count is non-positive (no size
     * basis, legacy returned empty). Package-private + static so the math can be unit-tested directly.
     */
    static Optional<ColumnStatistic> toColumnStatistic(ConnectorColumnStatistics stats, Column column) {
        long count = stats.getRowCount();
        if (column == null || count <= 0) {
            return Optional.empty();
        }
        double dataSize;
        if (stats.getAvgSizeBytes() >= 0) {
            dataSize = Math.round(stats.getAvgSizeBytes() * count);
        } else {
            // Long arithmetic (count * slotSize) exactly like legacy setStatData, then widened.
            dataSize = count * column.getType().getSlotSize();
        }
        ColumnStatisticBuilder builder = new ColumnStatisticBuilder(count);
        builder.setNdv(stats.getNdv());
        builder.setNumNulls(stats.getNumNulls());
        builder.setDataSize(dataSize);
        builder.setAvgSizeByte(dataSize / count);
        return Optional.of(builder.build());
    }

    @Override
    public long fetchRowCount() {
        makeSureInitialized();
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        ConnectorSession session = pluginCatalog.buildCrossStatementSession();
        try {
            return fetchRowCount(session, PluginDrivenMetadata.get(session, connector));
        } finally {
            session.getStatementScope().closeAll();
        }
    }

    private long fetchRowCount(ConnectorSession session, ConnectorMetadata metadata) {
        MetadataRead read = observeConnectorMetadata(session, metadata);
        Optional<ConnectorTableHandle> handleOpt = resolveConnectorTableHandle(session, metadata);
        if (!handleOpt.isPresent()) {
            return UNKNOWN_ROW_COUNT;
        }

        Optional<ConnectorTableStatistics> statsOpt =
                read.execute(() -> metadata.getTableStatistics(session, handleOpt.get()));
        if (statsOpt.isPresent()) {
            ConnectorTableStatistics stats = statsOpt.get();
            if (stats.getRowCount() >= 0) {
                return stats.getRowCount();
            }
            // The connector surfaced an on-disk data size but no exact row count (e.g. a hive table with
            // totalSize set but no numRows). Estimate the cardinality as dataSize / <average Doris row
            // width> — the Doris-type-dependent division the connector cannot perform (it must not import
            // fe-type). Connector-agnostic: every other connector reports dataSize -1, so this branch is
            // inert for them. Mirrors legacy StatisticsUtil.getHiveRowCount's totalSize/estimatedRowSize
            // path (row width summed over the FULL schema, partition columns included, exactly as legacy).
            // A quotient that truncates to 0 is NOT a valid "empty table" answer — legacy collapsed 0 ->
            // UNKNOWN and fell through to the file-list estimate below, so only a positive quotient returns.
            if (stats.getDataSize() > 0) {
                long rowWidth = estimatedRowWidth(false);
                if (rowWidth > 0) {
                    long rows = stats.getDataSize() / rowWidth;
                    if (rows > 0) {
                        return rows;
                    }
                }
            }
        }

        // Neither an exact count nor a metastore-recorded size: estimate the on-disk data size by listing
        // the table's data files (connector-provided; every non-file connector returns -1) and divide by the
        // row width, this time EXCLUDING partition columns because their values live in the directory path,
        // not the data files. Mirrors legacy HMSExternalTable.getRowCountFromFileList. Gated by the global
        // feature flag because the listing can be a costly remote round-trip; the connector self-samples,
        // pins its classloader, and degrades ordinary failures to -1. Confirmed absence first repairs the lookup.
        if (GlobalVariable.enable_get_row_count_from_file_list) {
            long dataSize;
            try {
                dataSize = read.execute(() -> metadata.estimateDataSizeByListingFiles(session, handleOpt.get()));
            } catch (ConnectorTableNotFoundException missing) {
                // Repair confirmed absence before preserving this best-effort estimate's UNKNOWN result.
                return UNKNOWN_ROW_COUNT;
            }
            if (dataSize > 0) {
                long rowWidth = estimatedRowWidth(true);
                if (rowWidth > 0) {
                    // 0 -> UNKNOWN (legacy getRowCountFromFileList's `rows > 0 ? rows : UNKNOWN` gate).
                    long rows = dataSize / rowWidth;
                    if (rows > 0) {
                        return rows;
                    }
                }
            }
        }
        return UNKNOWN_ROW_COUNT;
    }

    @Override
    public long getRowCount() {
        // Time-travel row count: the shared cross-statement row-count cache is keyed by table only and
        // computes at the LATEST snapshot, so a FOR VERSION/TIME AS OF (or @branch/@tag) read would get the
        // latest cardinality while its scan reads the pinned snapshot -> skewed CBO estimate (estimate-only;
        // results stay correct). When THIS statement pins a genuine versioned snapshot for this table, compute
        // the row count directly AT that snapshot, bypassing the latest-keyed shared cache (a historical count
        // is not worth caching cross-statement). A plain/latest read has no versioned pin and keeps the cached
        // path unchanged; a call with no statement context (e.g. background stats) also keeps it.
        ConnectContext ctx = ConnectContext.get();
        if (ctx != null && ctx.getStatementContext() != null) {
            Optional<MvccSnapshot> versioned = ctx.getStatementContext().getVersionedSnapshot(this);
            if (versioned.isPresent() && versioned.get() instanceof PluginDrivenMvccSnapshot) {
                long rows = fetchRowCountAtSnapshot(
                        ((PluginDrivenMvccSnapshot) versioned.get()).getConnectorSnapshot());
                if (rows != UNKNOWN_ROW_COUNT) {
                    return rows;
                }
                // The connector could not count at the snapshot -> fall through to the latest cached estimate.
            }
        }
        return super.getRowCount();
    }

    /**
     * Computes the row count AT a pinned snapshot for a time-travel read: mirrors the exact-count branch of
     * {@link #fetchRowCount()} but threads the snapshot into the 3-arg {@code getTableStatistics}. Runs in the
     * query thread (not the background cache loader, which has no statement context), so it is deliberately
     * NOT cached &mdash; the handful of versioned reads per statement is cheap. Returns
     * {@link #UNKNOWN_ROW_COUNT} when the connector cannot serve an exact count at the snapshot. Ordinary
     * tables may fall back to the latest estimate; system relations must preserve UNKNOWN to avoid snapshot
     * skew, so the decision belongs to the caller.
     */
    protected long fetchRowCountAtSnapshot(ConnectorMvccSnapshot snapshot) {
        makeSureInitialized();
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        ConnectorSession session = pluginCatalog.buildCrossStatementSession();
        try {
            ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
            MetadataRead read = observeConnectorMetadata(session, metadata);
            Optional<ConnectorTableHandle> handleOpt = resolveConnectorTableHandle(session, metadata);
            if (!handleOpt.isPresent()) {
                return UNKNOWN_ROW_COUNT;
            }
            Optional<ConnectorTableStatistics> statsOpt =
                    read.execute(() -> metadata.getTableStatistics(session, handleOpt.get(), snapshot));
            if (statsOpt.isPresent() && statsOpt.get().getRowCount() >= 0) {
                return statsOpt.get().getRowCount();
            }
            return UNKNOWN_ROW_COUNT;
        } finally {
            session.getStatementScope().closeAll();
        }
    }

    /**
     * Sum of Doris slot sizes over the full schema (or over the non-partition columns when
     * {@code excludePartitionColumns}) — the average uncompressed row width used to turn a connector-reported
     * on-disk data size into an estimated row count. Mirrors the two legacy hive formulas: a metastore
     * {@code totalSize} is divided by the FULL-schema width ({@code StatisticsUtil.getHiveRowCount}), whereas
     * a file-listed size is divided by the width EXCLUDING partition columns (whose values are not stored in
     * the data files, {@code HMSExternalTable.getRowCountFromFileList}). Returns 0 for an empty/unavailable
     * schema, which {@link #fetchRowCount} treats as "cannot estimate" (-> UNKNOWN).
     */
    private long estimatedRowWidth(boolean excludePartitionColumns) {
        List<Column> schema = getFullSchema();
        if (schema == null) {
            return 0;
        }
        List<Column> partitionColumns = excludePartitionColumns ? getPartitionColumns() : null;
        long rowWidth = 0;
        for (Column column : schema) {
            if (partitionColumns != null && partitionColumns.contains(column)) {
                continue;
            }
            rowWidth += column.getDataType().getSlotSize();
        }
        return rowWidth;
    }

    /**
     * The engine name shown in the {@code ENGINE} column of {@code SHOW TABLE STATUS} and
     * {@code information_schema.tables} (and through the REST metadata API). Named by the connector, which
     * defaults it to the catalog type; the engine keeps no mapping from data source to displayed name.
     *
     * <p>Falls back to the generic {@code Plugin} only for a table whose catalog is not plugin-driven, which
     * no production path builds.</p>
     */
    @Override
    public String getEngine() {
        return catalog instanceof PluginDrivenExternalCatalog
                ? ((PluginDrivenExternalCatalog) catalog).getDisplayEngineName()
                : super.getEngine();
    }

    /** Only a gateway with multiple CREATE engines needs the table schema to render ENGINE. */
    @Override
    public String getEngineTableTypeName() {
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Map<String, String> engines = pluginCatalog.getDelegatedCreateTableEngines();
        if (engines.isEmpty()) {
            return getEngine();
        }
        return getSchemaCacheValue().map(value -> ((PluginDrivenSchemaCacheValue) value).getDelegatedConnectorType())
                .map(engines::get).orElseGet(this::getEngine);
    }

    @Override
    public TTableDescriptor toThrift() {
        makeSureInitialized();
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);

        String dbName = db != null ? db.getRemoteName() : "";
        List<Column> schema = getFullSchema();
        TTableDescriptor desc = metadata.buildTableDescriptor(session,
                getId(), getName(), dbName, getRemoteName(),
                schema.size(), pluginCatalog.getId());
        if (desc != null) {
            return desc;
        }
        LOG.warn("Connector returned null table descriptor for plugin table {}.{}, "
                + "using generic fallback", dbName, getName());
        return new TTableDescriptor(getId(), TTableType.SCHEMA_TABLE,
                schema.size(), 0, getName(), dbName);
    }
}
