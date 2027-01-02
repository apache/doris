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

package org.apache.doris.datasource.mvcc;

import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.SupportBinarySearchFilteringPartitions;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.connector.cache.CacheSpec;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartition;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorSqlCacheVersion;
import org.apache.doris.connector.spi.mvcc.ConnectorTableFreshness;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.datasource.connector.converter.ConnectorColumnConverter;
import org.apache.doris.datasource.plugin.PluginDrivenExternalCatalog;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenMetadata;
import org.apache.doris.datasource.plugin.PluginDrivenSchemaCacheValue;
import org.apache.doris.mtmv.MTMVBaseTableIf;
import org.apache.doris.mtmv.MTMVMaxTimestampSnapshot;
import org.apache.doris.mtmv.MTMVRefreshContext;
import org.apache.doris.mtmv.MTMVRelatedTableIf;
import org.apache.doris.mtmv.MTMVSnapshotIdSnapshot;
import org.apache.doris.mtmv.MTMVSnapshotIf;
import org.apache.doris.mtmv.MTMVTimestampSnapshot;
import org.apache.doris.nereids.ExternalTablePreloadInfo;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.rules.expression.rules.SortedPartitionRanges;
import org.apache.doris.nereids.trees.plans.algebra.CatalogRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.cache.SqlCacheVersionProvider;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Generic MVCC/MTMV-capable {@link PluginDrivenExternalTable} for connectors that expose a
 * point-in-time snapshot (e.g. Paimon, Iceberg, Hudi). All behavior is source-agnostic and driven
 * through the connector SPI; the data-source-specific rendering of partition names/dates happens in
 * the connector, so this class never parses raw values or imports any data-source library.
 *
 * <p>Selected by a capability factory and wired into the scan node in a later dispatch; until then
 * it has no production caller and is exercised only by direct-construction unit tests.</p>
 *
 * <p><b>MVCC/MTMV contract:</b> a connector that advertises this capability MUST supply a real
 * per-partition {@code lastModifiedMillis}. An {@link ConnectorPartitionInfo#UNKNOWN}(-1) is not a
 * valid timestamp: it pins {@code MTMVTimestampSnapshot(-1)} in {@link #getPartitionSnapshot}, which
 * degrades MTMV to conservative over-refresh (the partition never matches its prior snapshot).</p>
 */
public class PluginDrivenMvccExternalTable extends PluginDrivenExternalTable
        implements MTMVRelatedTableIf, MTMVBaseTableIf, MvccTable, SupportBinarySearchFilteringPartitions,
        SqlCacheVersionProvider {

    private static final Logger LOG = LogManager.getLogger(PluginDrivenMvccExternalTable.class);

    /** Matches an all-digits string (epoch millis / snapshot id). Parity with {@code PaimonUtil.isDigitalString}. */
    private static final Pattern DIGITAL_REGEX = Pattern.compile("\\d+");

    /** No-arg constructor for GSON deserialization. */
    public PluginDrivenMvccExternalTable() {
        super();
    }

    public PluginDrivenMvccExternalTable(long id, String name, String remoteName,
            ExternalCatalog catalog, ExternalDatabase db) {
        super(id, name, remoteName, catalog, db);
    }

    @Override
    public boolean supportsLatestSnapshotPreload() {
        return supportsConnectorPartitionPruning();
    }

    // ──────────────────── snapshot materialization ────────────────────

    /**
     * Returns the pinned snapshot if the caller supplied one (read the PIN, do NOT re-list), else
     * materializes the LATEST snapshot from the connector. The query-begin pin path goes through
     * {@link #loadSnapshot} which calls {@link #materializeLatest()} once; subsequent accessors
     * receive that pin here and never re-query the connector (single-pin invariant).
     */
    private PluginDrivenMvccSnapshot getOrMaterialize(Optional<MvccSnapshot> snapshot) {
        if (snapshot.isPresent()) {
            return (PluginDrivenMvccSnapshot) snapshot.get();
        }
        return materializeLatest();
    }

    /**
     * Lists the partition set at LATEST and pins the connector snapshot. The per-partition build is
     * delegated to {@link #listPartitions} (shared with the @incr path, which legacy also reads
     * at LATEST).
     */
    private PluginDrivenMvccSnapshot materializeLatest() {
        return materializeLatest(Optional.empty());
    }

    private PluginDrivenMvccSnapshot materializeLatest(
            Optional<ConnectorMvccSnapshot> existingFence) {
        makeSureInitialized();
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        if (connector == null) {
            // The backing catalog was concurrently DROPPED: onClose() nulled the (transient) connector but
            // left objectCreated=true, so makeSureInitialized() does not re-create it and getConnector()
            // returns null. A stale metadata-table access (e.g. an mv_infos()/jobs() scan over all MTMVs ->
            // isMTMVSync -> a related table here) must DEGRADE to a valid empty pin so it yields an empty
            // partition view instead of NPE-ing and aborting the whole metadata query. Mirrors the
            // table-dropped (no-handle) branch below. On a HEALTHY catalog the connector is never null after
            // makeSureInitialized() (initLocalObjectsImpl throws if it cannot create one), so this guard only
            // covers the dropped-catalog race and cannot mask a genuine init failure.
            return new PluginDrivenMvccSnapshot(emptySnapshot(),
                    Collections.emptyMap(), Collections.emptyMap());
        }
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        MetadataRead read = observeConnectorMetadata(session, metadata);

        Optional<ConnectorTableHandle> handleOpt = resolveConnectorTableHandle(session, metadata);
        if (!handleOpt.isPresent()) {
            // No handle (e.g. table dropped): still return a valid empty pin so callers degrade to
            // UNPARTITIONED / snapshot id -1 instead of NPE-ing.
            return new PluginDrivenMvccSnapshot(emptySnapshot(),
                    Collections.emptyMap(), Collections.emptyMap());
        }
        ConnectorTableHandle handle = handleOpt.get();

        // An empty (no-snapshot) connector still pins: fall back to a snapshot id of -1.
        ConnectorMvccSnapshot connectorSnapshot = existingFence.orElseGet(
                () -> read.execute(() -> metadata.beginQuerySnapshot(session, handle)).orElseGet(this::emptySnapshot));

        // A connector that can materialize a partition predicate remotely must not populate the latest
        // snapshot with every partition before Nereids has supplied that predicate. Plain Hive reaches this
        // MVCC table class because the catalog also serves snapshot-capable sibling formats, but its latest
        // pin is deliberately not a data snapshot and applySnapshot is a no-op. Keep only that lightweight
        // query-begin pin here; PruneFileScanPartition will request the selected partition view later.
        boolean deferPartitionPruning = supportsConnectorPartitionPruning();
        if (deferPartitionPruning
                && (!connectorSnapshot.isSchemaRetained() || connectorSnapshot.getSchemaId() < 0)) {
            return PluginDrivenMvccSnapshot.deferred(connectorSnapshot);
        }

        // Range-view path (e.g. iceberg): thread the query's pin onto the handle FIRST (applySnapshot), so
        // the partition/freshness enumeration stays consistent with the data-scan pin, then ask the connector
        // for its range-aware view. A connector without a range view returns empty -> fall through to the
        // legacy listPartitions/LIST/timestamp path below (byte-unchanged; the no-op applySnapshot for the
        // latest pin is side-effect-free for both paimon and iceberg).
        ConnectorTableHandle pinnedHandle =
                read.execute(() -> metadata.applySnapshot(session, handle, connectorSnapshot));
        PluginDrivenSchemaCacheValue pinnedSchema = null;
        if (connectorSnapshot.isSchemaRetained() && connectorSnapshot.getSchemaId() >= 0) {
            // A schema coordinate alone is not permission to replace the ordinary schema. Only
            // connectors that own the complete statement schema opt into this publication path.
            ConnectorTableSchema atSchema =
                    read.execute(() -> metadata.getTableSchema(session, pinnedHandle, connectorSnapshot));
            pinnedSchema = toSchemaCacheValue(metadata, session,
                    db != null ? db.getRemoteName() : "", getRemoteName(), atSchema);
            // Eager pins bypass the schema cache loader, so preserve its mapped-column validation.
            pinnedSchema.validateSchema();
        }
        if (deferPartitionPruning) {
            return PluginDrivenMvccSnapshot.deferred(connectorSnapshot, pinnedSchema);
        }
        if (canDeferPartitionView(metadata, session, pinnedHandle)) {
            PluginDrivenSchemaCacheValue schema = pinnedSchema != null ? pinnedSchema
                    : (PluginDrivenSchemaCacheValue) getLatestSchemaCacheValue().orElseThrow(
                            () -> new IllegalStateException("Missing schema for pinned table " + getName()));
            return new PluginDrivenMvccSnapshot(connectorSnapshot, schema,
                    () -> materializePartitionView(read, metadata, session, pinnedHandle, connectorSnapshot, schema,
                            schema.getPartitionColumns()));
        }
        List<Column> partitionColumns = pinnedSchema == null
                ? getPartitionColumns() : pinnedSchema.getPartitionColumns();
        return materializePartitionView(read, metadata, session, pinnedHandle, connectorSnapshot,
                pinnedSchema, partitionColumns);
    }

    private boolean canDeferPartitionView(ConnectorMetadata metadata, ConnectorSession session,
            ConnectorTableHandle handle) {
        ConnectContext ctx = ConnectContext.get();
        // Candidates are collected before binding/pinning. Keep the existing MV path intact in this first
        // step, including its partition pruning and compensation. Non-query MTMV callers stay eager too.
        return ctx != null && ctx.getStatementContext() != null && !ctx.getState().isInternal()
                && metadata.supportsNativePartitionPlanning(session, handle)
                && ctx.getStatementContext().getCandidateMTMVs().isEmpty()
                && !ctx.getEnv().getSqlBlockRuleMgr().hasPartitionMetadataRules();
    }

    private PluginDrivenMvccSnapshot materializePartitionView(MetadataRead read, ConnectorMetadata metadata,
            ConnectorSession session,
            ConnectorTableHandle pinnedHandle, ConnectorMvccSnapshot connectorSnapshot,
            PluginDrivenSchemaCacheValue pinnedSchema, List<Column> partitionColumns) {
        // Partition-aware consumers must enumerate the same pinned generation that the data scan reads,
        // whether this view is requested during binding or loaded later.
        ConnectorTableHandle partitionHandle = pinnedHandle;
        Optional<String> partitionViewVersion =
                read.execute(() -> metadata.getPartitionViewVersion(session, pinnedHandle));
        Optional<ConnectorMvccPartitionView> viewOpt =
                read.execute(() -> metadata.getMvccPartitionView(session, pinnedHandle));
        if (viewOpt.isPresent()) {
            ConnectorMvccPartitionView view = viewOpt.get();
            if (connectorSnapshot.getSnapshotId() < 0) {
                // A negative query-begin pin is the connector's resolved-empty generation. Falling through to
                // a live LIST read would mix partitions committed after the data scan's empty boundary.
                return buildFromRangeView(
                        connectorSnapshot, view, pinnedSchema, partitionColumns, partitionViewVersion);
            }
            // A non-RANGE (UNPARTITIONED) view is the connector's "not RANGE / not MTMV-range-eligible" verdict
            // (iceberg's range view only covers single time-transform specs). If the table nonetheless declares
            // partition columns (e.g. iceberg identity / bucket / truncate partitions), enumerate them via the
            // generic LIST path so partition pruning / selectedPartitionNum / SQL-block-rule enforcement see the
            // real partition set — WITHOUT which they wrongly report 0 partitions. The connector's UNPARTITIONED
            // verdict is preserved on the pin (partitionType), so getPartitionType() and isValidRelatedTable()
            // (MTMV eligibility) stay byte-unchanged; only getNameToPartitionItem() gains the LIST partitions.
            // A RANGE view (range items) and a genuinely unpartitioned table (no partition columns) are
            // unaffected. Freshness matches the legacy LIST path (timestamps / 0), harmless here because the
            // UNPARTITIONED verdict keeps this table out of the snapshot-id MTMV path.
            if (view.getStyle() != ConnectorMvccPartitionView.Style.RANGE && !partitionColumns.isEmpty()) {
                PluginDrivenPartitionView viewItems = listPartitions(read, metadata, session, partitionHandle,
                        partitionColumns);
                return new PluginDrivenMvccSnapshot(connectorSnapshot, viewItems,
                        pinnedSchema, PartitionType.UNPARTITIONED, false, 0L, 0L);
            }
            return buildFromRangeView(connectorSnapshot, view, pinnedSchema, partitionColumns, partitionViewVersion);
        }

        PluginDrivenPartitionView viewItems =
                listPartitions(read, metadata, session, partitionHandle, partitionColumns);
        return new PluginDrivenMvccSnapshot(connectorSnapshot, viewItems, pinnedSchema);
    }

    /**
     * Builds a pin from a connector-supplied {@link ConnectorMvccPartitionView} (range-view path). The
     * connector has already done ALL source-specific math (transform-to-range, partition-evolution overlap
     * merge, per-partition snapshot-id resolution); this turns the pre-rendered bounds into generic
     * {@link RangePartitionItem}s and stores the partition type / freshness kind / newest-update-time the
     * accessors then read. A partition that fails to build FAILS LOUD (parity with legacy
     * {@code IcebergUtils.loadPartitionInfo}, which does not swallow a bad partition — unlike the LIST path's
     * per-partition log-and-skip).
     */
    private PluginDrivenMvccSnapshot buildFromRangeView(ConnectorMvccSnapshot connectorSnapshot,
            ConnectorMvccPartitionView view, PluginDrivenSchemaCacheValue pinnedSchema, List<Column> partitionColumns,
            Optional<String> version) {
        PartitionType partitionType = view.getStyle() == ConnectorMvccPartitionView.Style.RANGE
                ? PartitionType.RANGE : PartitionType.UNPARTITIONED;
        boolean snapshotIdFreshness =
                view.getFreshness() == ConnectorMvccPartitionView.Freshness.SNAPSHOT_ID;
        List<Type> types = partitionColumns.stream().map(Column::getType).collect(Collectors.toList());
        List<ConnectorMvccPartition> partitions = view.getStyle() == ConnectorMvccPartitionView.Style.RANGE
                ? view.getPartitions() : Collections.emptyList();
        PluginDrivenPartitionView.Key key = version
                .map(v -> PluginDrivenPartitionView.Key.versioned(getId(), getDbName(), getName(), v, types, true))
                .orElseGet(() -> PluginDrivenPartitionView.Key.range(
                        getId(), getDbName(), getName(), partitions, types));
        PluginDrivenPartitionView converted = cachedPartitionView(key, k -> {
            List<Type> frozenTypes = k.frozenTypes();
            List<Column> columns = Lists.newArrayListWithCapacity(partitionColumns.size());
            for (int i = 0; i < partitionColumns.size(); i++) {
                columns.add(new Column(partitionColumns.get(i).getName(), frozenTypes.get(i)));
            }
            return buildRangePartitionView(version.isPresent() ? partitions : k.rangePartitions(),
                    columns, k.buildSortedRanges());
        });
        return new PluginDrivenMvccSnapshot(connectorSnapshot, converted,
                pinnedSchema, partitionType, snapshotIdFreshness, view.getNewestUpdateMonotonicMarker(),
                view.getNewestUpdateWallClockMillis());
    }

    private PluginDrivenPartitionView buildRangePartitionView(List<ConnectorMvccPartition> partitions,
            List<Column> partitionColumns, boolean buildSortedRanges) {
        Map<String, PartitionItem> nameToPartitionItem = Maps.newHashMap();
        Map<String, Long> nameToFreshnessValue = Maps.newHashMap();
        for (ConnectorMvccPartition partition : partitions) {
            try {
                nameToPartitionItem.put(partition.getName(),
                        toRangePartitionItem(partition, partitionColumns));
            } catch (AnalysisException e) {
                // Fail loud: a range partition that cannot build is a real metadata error, not a
                // skippable row (legacy loadPartitionInfo lets getPartitionRange throw).
                throw new RuntimeException("Failed to build range partition item for "
                        + partition.getName() + ", partitionColumns: " + partitionColumns, e);
            }
            nameToFreshnessValue.put(partition.getName(), partition.getFreshnessValue());
        }
        return new PluginDrivenPartitionView(nameToPartitionItem, nameToFreshnessValue, buildSortedRanges);
    }

    /**
     * Assembles a {@link RangePartitionItem} from the connector's pre-rendered {@code [lower, upper)} bounds
     * and the table's partition column types. An EMPTY upper-bound tuple denotes the NULL-min partition: the
     * exclusive upper is the column-type/scale-aware {@code lowerKey.successor()} (only fe-core owns the Doris
     * {@code Column}/{@code PartitionKey}), matching the source's null-partition behavior (e.g. iceberg's
     * {@code nullLowKey.successor()}). Mirrors {@code IcebergUtils.getPartitionRange}'s key building.
     */
    private static RangePartitionItem toRangePartitionItem(ConnectorMvccPartition partition,
            List<Column> partitionColumns) throws AnalysisException {
        // The NULL-min sentinel is not a wall-clock date: parsing it in a positive offset underflows year zero.
        PartitionKey lowerKey = partition.getUpperBound().isEmpty()
                ? PartitionKey.createInfinityPartitionKey(partitionColumns, false)
                : PartitionKey.createPartitionKey(toPartitionValues(partition.getLowerBound()), partitionColumns);
        PartitionKey upperKey = partition.getUpperBound().isEmpty()
                ? lowerKey.successor()
                : PartitionKey.createPartitionKey(toPartitionValues(partition.getUpperBound()), partitionColumns);
        return new RangePartitionItem(Range.closedOpen(lowerKey, upperKey));
    }

    /** Wraps each pre-rendered bound string into a (non-null) {@link PartitionValue}. */
    private static List<PartitionValue> toPartitionValues(List<String> bound) {
        List<PartitionValue> values = Lists.newArrayListWithExpectedSize(bound.size());
        for (String v : bound) {
            values.add(new PartitionValue(v));
        }
        return values;
    }

    /**
     * Lists partitions from the supplied handle, using the same column types that the caller publishes.
     * Both an opted-in latest pin and explicit time travel must use their retained schema here.
     * Unparseable partitions remain logged and skipped so the snapshot can fall back to scan-all.
     *
     * <p>A versioned listing and its columns belong to one pinned version. Without a version they come from two
     * caches, so the values are first put in the order of the columns. That happens before the view cache is asked:
     * its key holds the values and the column types, not the column names.</p>
     */
    private PluginDrivenPartitionView listPartitions(MetadataRead read, ConnectorMetadata metadata,
            ConnectorSession session,
            ConnectorTableHandle handle, List<Column> partitionColumns) {
        List<Type> types = partitionColumns.stream().map(Column::getType).collect(Collectors.toList());
        Optional<String> version = read.execute(() -> metadata.getPartitionViewVersion(session, handle));
        if (version.isPresent()) {
            PluginDrivenPartitionView.Key key = PluginDrivenPartitionView.Key.versioned(
                    getId(), getDbName(), getName(), version.get(), types, false);
            return cachedPartitionView(key, k -> buildListPartitionView(
                    read.execute(() -> metadata.listPartitions(session, handle, Optional.empty())), k.frozenTypes(),
                    k.buildSortedRanges()));
        }
        return partitionView(listPartitionsInColumnOrder(
                read, metadata, session, handle, Optional.empty(), partitionColumns), types);
    }

    PluginDrivenPartitionView partitionView(List<ConnectorPartitionInfo> parts, List<Type> types) {
        PluginDrivenPartitionView.Key key = PluginDrivenPartitionView.Key.list(
                getId(), getDbName(), getName(), parts, types);
        return cachedPartitionView(key, k -> buildListPartitionView(
                k.listPartitions(), k.frozenTypes(), k.buildSortedRanges()));
    }

    PluginDrivenPartitionView cachedPartitionView(PluginDrivenPartitionView.Key key,
            Function<PluginDrivenPartitionView.Key, PluginDrivenPartitionView> loader) {
        return Env.getCurrentEnv().getExtMetaCacheMgr().getPartitionView(this, key, loader);
    }

    private PluginDrivenPartitionView buildListPartitionView(List<ConnectorPartitionInfo> parts, List<Type> types,
            boolean buildSortedRanges) {
        Map<String, PartitionItem> nameToPartitionItem = Maps.newHashMapWithExpectedSize(parts.size());
        Map<String, Long> nameToLastModifiedMillis = Maps.newHashMapWithExpectedSize(parts.size());
        int skipped = 0;
        String firstSkippedName = null;
        Exception firstSkippedCause = null;
        for (ConnectorPartitionInfo part : parts) {
            String partitionName = part.getPartitionName();
            nameToLastModifiedMillis.put(partitionName, part.getLastModifiedMillis());
            try {
                // The connector supplies the parsed values in name-segment order; building from them is
                // byte-parity with legacy. Two shapes are tolerated by skipping the partition rather than
                // failing the whole query (parity PaimonUtil.generatePartitionInfo):
                //   - a value that is un-representable in its column type;
                //   - a value/column count mismatch, which is LEGITIMATE under iceberg partition spec
                //     evolution: the column list comes from the CURRENT spec while each row's values come
                //     from the spec its data file was written under, so rows written before an
                //     ADD/DROP PARTITION FIELD carry fewer values (a table that began life unpartitioned
                //     carries none). Skipping leaves the built-item set short of the listed-name set,
                //     which isPartitionInvalid turns into UNPARTITIONED: the query still returns correct
                //     rows, it only loses partition pruning. Do NOT hoist this check out of the catch to
                //     "fail loud" — that was tried (cfb0958e607) and every real-world hit was a legitimate
                //     spec evolution, not a mis-wired connector, taking down 6 suites (CI 996541).
                // Partition transforms can produce a different type from the source column.
                List<Type> valueTypes = part.getPartitionValueTypes().isEmpty() ? types
                        : part.getPartitionValueTypes().stream().map(ConnectorColumnConverter::convertType)
                                .collect(Collectors.toList());
                nameToPartitionItem.put(partitionName,
                        toListPartitionItem(partitionName, valueTypes,
                                part.getOrderedPartitionValues(), part.getPartitionValueNullFlags()));
            } catch (Exception e) {
                // Counted here and reported once below. Both skip shapes are per-TABLE conditions that
                // repeat on EVERY snapshot load, i.e. on every query planned against the table: a spec
                // whose values are not representable in the partition columns' types (an iceberg spec
                // mixing an identity field with a month()/bucket() transform, say - the connector
                // supplies the transform result, keyed under the source column) fails for every
                // partition, every time. A WARN with a stack trace per partition is then thousands of
                // log lines per query, enough to fill an FE log volume; the per-partition detail stays
                // available at DEBUG.
                skipped++;
                if (firstSkippedCause == null) {
                    firstSkippedName = partitionName;
                    firstSkippedCause = e;
                }
                if (LOG.isDebugEnabled()) {
                    LOG.debug("toListPartitionItem failed, partitionColumns: {}, partitionName: {}",
                            types, partitionName, e);
                }
            }
        }
        // One line for the listing: the two counts, the first failure, and the fact that the table just
        // went UNPARTITIONED for this read - not N copies of one stack trace.
        //
        // The all-skipped shape is what a pinned read produces when the at-snapshot schema declares
        // partition columns the pinned listing does not match (see
        // ConnectorMetadata.listsPartitionsAtSnapshot): the two lists never agreed at all. The partial
        // shape is iceberg spec evolution, where SOME rows carry fewer values than the current spec has
        // columns.
        if (skipped > 0 && nameToPartitionItem.isEmpty()) {
            LOG.warn("every partition of {}.{} was skipped while building partition items, so the "
                            + "table is reported UNPARTITIONED for this read: {} listed, 0 built, "
                            + "typed by {} partition column(s) {}. The connector's partition columns "
                            + "and the values it lists do not agree. First failure: partitionName: {}, "
                            + "cause: {}",
                    getDbName(), getName(), parts.size(), types.size(), types,
                    firstSkippedName, firstSkippedCause.getMessage());
        } else if (skipped > 0) {
            LOG.warn("skipped {} of {} partitions of {}.{} while building partition items, so the table "
                            + "is reported UNPARTITIONED for this read; typed by {} partition column(s) {}. "
                            + "First failure: partitionName: {}, cause: {}",
                    skipped, parts.size(), getDbName(), getName(), types.size(), types,
                    firstSkippedName, firstSkippedCause.getMessage());
        }
        return new PluginDrivenPartitionView(nameToPartitionItem, nameToLastModifiedMillis, buildSortedRanges);
    }

    private ConnectorMvccSnapshot emptySnapshot() {
        return ConnectorMvccSnapshot.builder().snapshotId(-1L).build();
    }

    // ──────────────────── MvccTable ────────────────────

    @Override
    public MvccSnapshot loadSnapshot(Optional<TableSnapshot> tableSnapshot, Optional<TableScanParams> scanParams) {
        return loadSnapshotInternal(tableSnapshot, scanParams, Optional.empty());
    }

    @Override
    public MvccSnapshot loadLatestSnapshotFence() {
        makeSureInitialized();
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        if (connector == null) {
            return new PluginDrivenMvccSnapshot(emptySnapshot(),
                    Collections.emptyMap(), Collections.emptyMap());
        }
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        MetadataRead read = observeConnectorMetadata(session, metadata);
        Optional<ConnectorTableHandle> handle = resolveConnectorTableHandle(session, metadata);
        ConnectorMvccSnapshot fence = handle.isPresent()
                ? read.execute(() -> metadata.beginQuerySnapshot(session, handle.get())).orElseGet(this::emptySnapshot)
                : emptySnapshot();
        // A fence carries version identity only; raw partitions may be invalid for relation options.
        return PluginDrivenMvccSnapshot.deferred(fence);
    }

    @Override
    public boolean requiresLatestSnapshotFence(
            Optional<TableSnapshot> tableSnapshot, Optional<TableScanParams> scanParams) {
        if (tableSnapshot.isPresent() || !scanParams.isPresent() || !scanParams.get().isOptions()) {
            return false;
        }
        makeSureInitialized();
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        if (connector == null) {
            return false;
        }
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        MetadataRead read = observeConnectorMetadata(session, metadata);
        Optional<ConnectorTableHandle> handle = resolveConnectorTableHandle(session, metadata);
        return handle.isPresent() && read.execute(() -> metadata.usesStatementSnapshotForOptions(
                session, handle.get(), scanParams.get().getMapParams()));
    }

    @Override
    public MvccSnapshot loadSnapshot(
            Optional<TableSnapshot> tableSnapshot,
            Optional<TableScanParams> scanParams,
            Optional<MvccSnapshot> latestSnapshotFence) {
        return loadSnapshotInternal(tableSnapshot, scanParams, latestSnapshotFence);
    }

    private MvccSnapshot loadSnapshotInternal(
            Optional<TableSnapshot> tableSnapshot,
            Optional<TableScanParams> scanParams,
            Optional<MvccSnapshot> latestSnapshotFence) {
        // Views have no table snapshot. BindRelation expands their SQL and pins the base tables;
        // resolving a table handle here would load the view name through the table API.
        if (isView()) {
            // View expansion cannot apply relation scan parameters to the base tables.
            if (scanParams.isPresent()) {
                throw new UnsupportedOperationException(
                        "view not supported with scan params: @" + scanParams.get().getParamType());
            }
            return new PluginDrivenMvccSnapshot(emptySnapshot(),
                    Collections.emptyMap(), Collections.emptyMap());
        }
        if (!tableSnapshot.isPresent() && !scanParams.isPresent()) {
            // B5a implicit query-begin (latest) pin.
            return latestSnapshotFence.isPresent()
                    ? materializeLatest(Optional.of(((PluginDrivenMvccSnapshot)
                            latestSnapshotFence.get()).getConnectorSnapshot()))
                    : materializeLatest();
        }
        makeSureInitialized();
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        boolean snapshotInBranch = tableSnapshot.isPresent() && scanParams.isPresent();
        // Mutual exclusion — parity with legacy PaimonScanNode.getProcessedTable:891-892 — except for a version
        // or a time inside an @branch, which a connector declaring SUPPORTS_BRANCH_TIME_TRAVEL resolves on the
        // branch's own chain. Any other connector would read its main chain instead.
        if (snapshotInBranch && (!scanParams.get().isBranch()
                || !connector.getCapabilities().contains(ConnectorCapability.SUPPORTS_BRANCH_TIME_TRAVEL))) {
            throw new RuntimeException("Can not specify scan params and table snapshot at same time.");
        }
        ConnectorTimeTravelSpec unqualified = toTimeTravelSpec(tableSnapshot, scanParams, latestSnapshotFence);
        ConnectorTimeTravelSpec spec = snapshotInBranch
                ? unqualified.withinBranch(extractBranchOrTagName(scanParams.get())) : unqualified;
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        MetadataRead read = observeConnectorMetadata(session, metadata);
        String dbName = db != null ? db.getRemoteName() : "";
        String tableName = getRemoteName();
        Optional<ConnectorTableHandle> handleOpt = resolveConnectorTableHandle(session, metadata);
        if (!handleOpt.isPresent()) {
            throw new RuntimeException("can not find table for time travel: " + dbName + "." + tableName);
        }
        ConnectorTableHandle handle = handleOpt.get();

        // The connector owns all provider-specific resolution (snapshot-id lookup, datetime parsing,
        // tag/branch resolution, incremental-window validation). It returns empty when the target is
        // not found; a DorisConnectorException (TZ-alias / incremental-validation) propagates as-is
        // (fail-loud — a degraded result would read wrong rows for a time-travel query).
        Optional<ConnectorMvccSnapshot> resolved =
                read.execute(() -> metadata.resolveTimeTravel(session, handle, spec));
        if (!resolved.isPresent()) {
            throw new RuntimeException(notFoundMessage(spec));
        }
        ConnectorMvccSnapshot connectorSnapshot = resolved.get();

        if (spec.getKind() == ConnectorTimeTravelSpec.Kind.INCREMENTAL) {
            // @incr is NOT a point-in-time snapshot pin. Legacy PaimonExternalTable.getPaimonSnapshotCacheValue
            // falls through (it is neither tag/branch nor FOR VERSION/TIME AS OF) to getLatestSnapshotCacheValue
            // — i.e. the LATEST partition view + LATEST schema — and applies the incremental-between window at
            // SCAN time. Mirror that: list the LATEST partitions and use the LATEST schema (pinnedSchema == null
            // so getSchemaCacheValue() falls back to latest), while carrying the incremental scan options on the
            // pin (connectorSnapshot.getProperties()); the scan node's applySnapshot threads them onto the handle.
            // Partitions are listed on the BASE handle at latest — the full latest set, identical to the
            // normal-read materializeLatest path — NOT a snapshot-pinned handle.
            PluginDrivenPartitionView viewItems =
                    listPartitions(read, metadata, session, handle, getPartitionColumns());
            return new PluginDrivenMvccSnapshot(connectorSnapshot, viewItems, null);
        }

        // Schema-at-snapshot: thread the pin onto the handle FIRST (applySnapshot), so a BRANCH pin
        // yields a branch-aware handle whose schemaManager resolves the branch schema; then resolve
        // the schema AT the pinned schemaId. For non-branch specs applySnapshot only adds scan options
        // that getTableSchema ignores, so passing the pinned handle is harmless. (Apply-before-
        // getTableSchema is REQUIRED for branch — using the base handle would resolve the branch
        // schemaId against the base table's schemaManager = wrong schema.)
        ConnectorTableHandle pinnedHandle =
                read.execute(() -> metadata.applySnapshot(session, handle, connectorSnapshot));
        ConnectorTableSchema atSchema =
                read.execute(() -> metadata.getTableSchema(session, pinnedHandle, connectorSnapshot));
        PluginDrivenSchemaCacheValue pinnedSchema =
                toSchemaCacheValue(metadata, session, dbName, tableName, atSchema);

        // Explicit point-in-time time-travel (snapshot id / tag / timestamp / branch) lists partitions only
        // from a connector that can list them AT the pin. A listing at LATEST is the wrong universe in both
        // directions — it hides a partition dropped since the pin (pruning it away would lose rows) and
        // invents ones created after it — so a snapshot-blind connector keeps EMPTY maps, parity with legacy
        // PaimonPartitionInfo.EMPTY: isPartitionInvalid() == (0!=0) == false, getPartitionColumns(snapshot)
        // flows through super -> the schema-aware getSchemaCacheValue() -> the pinned schema's partition
        // columns, and pruning is deferred to the connector's predicate pushdown (the generic scan node's
        // resolveRequiredPartitions treats an empty universe as scan-all).
        //
        // The cost of that safe answer is a query that reads every partition and an EXPLAIN that reports
        // `partition=0/0` for it — indistinguishable from "pruned to nothing". So a connector that DOES
        // read the pin when listing (listsPartitionsAtSnapshot) gets the real set instead, listed on the
        // snapshot-applied handle, and pruning and partition=N/M both become truthful.
        if (metadata.listsPartitionsAtSnapshot(session, pinnedHandle)) {
            // Typed by the PINNED schema, which is the one this snapshot publishes: see listPartitions.
            Supplier<PluginDrivenMvccSnapshot> loader = () -> new PluginDrivenMvccSnapshot(connectorSnapshot,
                    listPartitions(read, metadata, session, pinnedHandle, pinnedSchema.getPartitionColumns()),
                    pinnedSchema);
            return canDeferPartitionView(metadata, session, pinnedHandle)
                    ? new PluginDrivenMvccSnapshot(connectorSnapshot, pinnedSchema, loader) : loader.get();
        }
        return PluginDrivenMvccSnapshot.unavailable(connectorSnapshot, pinnedSchema);
    }

    /**
     * Source-agnostic dispatch of the analyzer's {@code FOR VERSION/TIME AS OF} ({@link TableSnapshot})
     * or {@code @tag/@branch/@incr} ({@link TableScanParams}) into a {@link ConnectorTimeTravelSpec}; a
     * {@code FOR VERSION/TIME AS OF} wins over the scan params, which the caller rejects or adds as a branch.
     * A digital {@code FOR VERSION AS OF} is a snapshot id; a non-digital one is a source-resolved ref
     * ({@link ConnectorTimeTravelSpec.Kind#VERSION_REF}) — fe-core does NOT pre-decide tag-vs-branch
     * (the connector owns that: iceberg accepts a branch or a tag, paimon resolves it as a tag).
     */
    private ConnectorTimeTravelSpec toTimeTravelSpec(
            Optional<TableSnapshot> ts,
            Optional<TableScanParams> sp,
            Optional<MvccSnapshot> latestSnapshotFence) {
        if (ts.isPresent()) {
            TableSnapshot snap = ts.get();
            String value = snap.getValue();
            if (snap.getType() == TableSnapshot.VersionType.TIME) {
                return ConnectorTimeTravelSpec.timestamp(value, isDigital(value));   // FOR TIME AS OF
            }
            // FOR VERSION AS OF: digital -> snapshot id, non-digital -> source-resolved ref (branch/tag).
            return isDigital(value)
                    ? ConnectorTimeTravelSpec.snapshotId(value)
                    : ConnectorTimeTravelSpec.versionRef(value);
        }
        TableScanParams params = sp.get();
        if (params.isTag()) {
            return ConnectorTimeTravelSpec.tag(extractBranchOrTagName(params));
        }
        if (params.isBranch()) {
            return ConnectorTimeTravelSpec.branch(extractBranchOrTagName(params));
        }
        if (params.incrementalRead()) {
            return ConnectorTimeTravelSpec.incremental(params.getMapParams());
        }
        if (params.isOptions()) {
            // @options carries the SOURCE's own scan-option vocabulary. fe-core hands the raw map over
            // untouched -- it does not know a single key -- and the connector validates and resolves it
            // into a pin, exactly like the @incr window params.
            if (latestSnapshotFence.isPresent()) {
                PluginDrivenMvccSnapshot fence =
                        (PluginDrivenMvccSnapshot) latestSnapshotFence.get();
                // Carry only the source-neutral snapshot id; the connector decides whether the
                // option set selects latest or owns an explicit version selector.
                return ConnectorTimeTravelSpec.options(
                        params.getMapParams(), fence.getConnectorSnapshot().getSnapshotId());
            }
            return ConnectorTimeTravelSpec.options(params.getMapParams());
        }
        throw new RuntimeException("unsupported scan params: " + params.getParamType());
    }

    /** Parity: {@code PaimonUtil.isDigitalString}. */
    private static boolean isDigital(String value) {
        return value != null && DIGITAL_REGEX.matcher(value).matches();
    }

    /** Parity: {@code PaimonUtil.extractBranchOrTagName} (uses {@code TableScanParams.PARAMS_NAME == "name"}). */
    private static String extractBranchOrTagName(TableScanParams params) {
        if (!params.getMapParams().isEmpty()) {
            if (!params.getMapParams().containsKey(TableScanParams.PARAMS_NAME)) {
                throw new IllegalArgumentException("must contain key 'name' in params");
            }
            return params.getMapParams().get(TableScanParams.PARAMS_NAME);
        }
        if (params.getListParams().isEmpty() || params.getListParams().get(0) == null) {
            throw new IllegalArgumentException("must contain a branch/tag name in params");
        }
        return params.getListParams().get(0);
    }

    /**
     * Translates a {@code resolveTimeTravel}-returned empty into a user error message, which names the branch of a
     * spec resolved inside an {@code @branch}: the branch's versions and times are not its main chain's.
     */
    private static String notFoundMessage(ConnectorTimeTravelSpec spec) {
        return notFoundMessageByKind(spec) + spec.getBranch().map(branch -> " in branch " + branch).orElse("");
    }

    /** The kind-specific part of {@link #notFoundMessage}. */
    private static String notFoundMessageByKind(ConnectorTimeTravelSpec spec) {
        switch (spec.getKind()) {
            case SNAPSHOT_ID:
                return "can't find snapshot by id: " + spec.getStringValue();   // parity PaimonUtil:687
            case VERSION_REF:
                // Non-numeric FOR VERSION AS OF may name a branch OR a tag (iceberg resolves both), but the
                // source-agnostic wording must NOT claim a branch lookup a tag-only source never performed
                // (paimon: FOR VERSION AS OF == tag), and "no such tag" is never false. Empty fall-through to
                // TAG keeps the message byte-identical to legacy paimon. (iceberg legacy's more precise "tag
                // or branch" wording is a pre-existing cosmetic gap, out of this functional fix's scope.)
            case TAG:
                return "can't find snapshot by tag: " + spec.getStringValue();  // parity PaimonUtil:694
            case BRANCH:
                return "can't find branch: " + spec.getStringValue();           // parity PaimonUtil:707
            case TIMESTAMP:
                // Best-effort: the connector returns empty (it owns the parsed millis + earliest
                // snapshot, which fe-core cannot see), so this diverges from legacy's detailed
                // "...the earliest snapshot's timestamp is [...]" message in TEXT ONLY (same error
                // condition). Documented divergence.
                return "can't find snapshot earlier than or equal to time: " + spec.getStringValue();
            default:
                return "can't resolve time travel: " + spec;
        }
    }

    // ──────────────────── schema (snapshot-aware) ────────────────────

    /**
     * Returns the schema AS OF the snapshot resolved from the AMBIENT context, else the latest schema.
     *
     * <p>Version-BLIND: it asks the statement "what is pinned for this table?" without saying WHICH
     * reference is asking, so a statement pinning this table at two versions (e.g. a self-join of two
     * {@code @tag} references) cannot be disambiguated and degrades to LATEST here — a schema no reference
     * asked for. Correct only for statement-global callers (MTMV refresh, preload, the write sink) that
     * genuinely have no reference to speak of. <b>The plan path must call {@link #getSchemaCacheValue(
     * Optional)} with the reference's own pin instead.</b>
     */
    @Override
    public Optional<SchemaCacheValue> getSchemaCacheValue() {
        return schemaAt(MvccUtil.getSnapshotFromContext(this));
    }

    /**
     * Returns the schema AS OF {@code snapshot} — the pin resolved for ONE specific table reference — when
     * it carries a pinned schema (schema-at-snapshot under schema evolution), else the latest schema.
     * Parity with legacy {@code PaimonExternalTable.getSchemaCacheValue}, which returns the schema of the
     * context-pinned snapshot.
     *
     * <p>Deliberately NOT delegated to/from the no-arg override: an empty {@code snapshot} means "this
     * reference has no pin" (=> latest), whereas the no-arg form means "resolve from the ambient context".
     * They are siblings; collapsing them would strip ambient resolution from the statement-global callers.
     */
    @Override
    public Optional<SchemaCacheValue> getSchemaCacheValue(Optional<MvccSnapshot> snapshot) {
        return schemaAt(snapshot);
    }

    private Optional<SchemaCacheValue> schemaAt(Optional<MvccSnapshot> snapshot) {
        if (snapshot.isPresent() && snapshot.get() instanceof PluginDrivenMvccSnapshot) {
            SchemaCacheValue pinned = ((PluginDrivenMvccSnapshot) snapshot.get()).getPinnedSchema();
            if (pinned != null) {
                return Optional.of(pinned);     // time-travel: schema AS OF the pinned snapshot
            }
        }
        return getLatestSchemaCacheValue();     // latest (B5a pin has pinnedSchema==null, or no pin)
    }

    /**
     * The LATEST (non-pinned) schema. For a no-cache catalog (the connector's {@code schemaCacheTtlSecondOverride}
     * is {@code 0}) the schema is read FRESH via {@link #initSchema()}, bypassing the generic name-keyed schema
     * cache.
     *
     * <p>Why bypass rather than rely on the cache TTL: the SPI routes the latest schema through the generic
     * {@code DefaultExternalMetaCache} schema entry keyed by table NAME only (no schema id), and that entry's TTL
     * spec is frozen at first build ({@code ExternalCatalogMetaCache.initCatalog} computeIfAbsent), so a
     * {@code ttl-second=0} cannot reliably bust it after an external schema change. Reading fresh is cheap at
     * ttl=0 by definition; {@code initSchema()} reloads through the connector. A catalog whose override is absent,
     * {@code -1} or positive keeps the cached path; {@code REFRESH TABLE} still busts it.
     */
    protected Optional<SchemaCacheValue> getLatestSchemaCacheValue() {
        Connector localConnector = ((PluginDrivenExternalCatalog) catalog).getConnector();
        if (schemaCacheDisabled(localConnector)) {
            return initSchema();
        }
        return cachedSchemaCacheValue();
    }

    /**
     * The generic name-keyed schema cache read ({@code super.getSchemaCacheValue()}). Isolated as a seam so
     * {@link #getLatestSchemaCacheValue()} can bypass it for a no-cache catalog and so tests can stub it.
     */
    protected Optional<SchemaCacheValue> cachedSchemaCacheValue() {
        return super.getSchemaCacheValue();
    }

    /**
     * Whether the connector disables its schema cache (its {@code schemaCacheTtlSecondOverride()} is present
     * and {@link CacheSpec#ttlDisablesCache} holds for it: {@code 0}, the no-cache catalog). Such a catalog must
     * serve a FRESH schema on every read. A null/empty/positive override, or {@code -1} (no expiration), keeps the
     * cached path.
     */
    static boolean schemaCacheDisabled(Connector connector) {
        if (connector == null) {
            return false;
        }
        OptionalLong override = connector.schemaCacheTtlSecondOverride();
        return override != null && override.isPresent() && CacheSpec.ttlDisablesCache(override.getAsLong());
    }

    // ──────────────────── partition view (snapshot-aware) ────────────────────

    @Override
    public LogicalFileScan.SelectedPartitions initSelectedPartitions(Optional<MvccSnapshot> snapshot) {
        PluginDrivenMvccSnapshot pin = getOrMaterialize(snapshot);
        if (pin.isPartitionViewUnavailable() || pin.isPartitionViewMaterialized() && pin.isPartitionInvalid()) {
            return LogicalFileScan.SelectedPartitions.NOT_PRUNED;
        }
        if (pin.hasDeferredPartitions()) {
            return LogicalFileScan.SelectedPartitions.NATIVE;
        }
        return super.initSelectedPartitions(Optional.of(pin));
    }

    @Override
    public boolean supportInternalPartitionPruned(Optional<MvccSnapshot> snapshot) {
        // Non-range connector views enumerate raw transforms and historical specs for counts.
        // Those values are not source-column LIST keys, even when their types happen to match.
        return getOrMaterialize(snapshot).getPartitionType() != PartitionType.UNPARTITIONED;
    }

    @Override
    public Map<String, PartitionItem> getNameToPartitionItems(Optional<MvccSnapshot> snapshot) {
        if (supportsConnectorPartitionPruning()) {
            PluginDrivenMvccSnapshot pin = getOrMaterialize(snapshot);
            if (pin.isPartitionViewMaterialized()) {
                if (pin.isPartitionInvalid()) {
                    throw new IllegalStateException("Partition view is unavailable for table " + getName());
                }
                return pin.getNameToPartitionItem();
            }
            if (pin.isPartitionViewUnavailable()) {
                return Collections.emptyMap();
            }
            Optional<ExternalTablePreloadInfo> sharedView = sharedLatestPreloadInfo(snapshot);
            if (sharedView.isPresent()) {
                if (sharedView.get().hasScanPartitionView()
                        && sharedView.get().getScanPartitionView().isPresent()) {
                    return sharedView.get().getScanPartitionView().get();
                }
                // A FILTERED latest scan deliberately leaves its scan view unwarmed so connector predicate
                // pruning stays effective, but this per-name reader is also the async-MV compensation path
                // (PartitionCompensator resolves each compensated base partition by name while planner locks
                // are held). The pre-lock pass materializes the complete mapping view separately; reuse it
                // rather than re-listing every partition under those locks.
                if (sharedView.get().hasMtmvPartitionView()
                        && sharedView.get().getMtmvPartitionView().isPresent()) {
                    return sharedView.get().getMtmvPartitionView().get();
                }
            }
            // The latest Hive query pin intentionally carries no partition map so selective scans can send a
            // predicate to HMS first. Consumers that explicitly ask for a partition map (MTMV alignment,
            // no-filter scan finalization, and a connector-declined pruning fallback) require the real full
            // view instead of treating that query-only pin as an empty table. An unavailable shared scan view
            // is not an authoritative empty map either: checked MTMV consumers reject it in
            // getAndCopyPartitionItems, while other explicit map consumers retain this fail-loud full-view path.
            return super.getNameToPartitionItems(snapshot);
        }
        return getOrMaterialize(snapshot).getNameToPartitionItem();
    }

    @Override
    public Optional<Map<String, PartitionItem>> getNameToPartitionItemsForScan(Optional<MvccSnapshot> snapshot) {
        if (snapshot.isPresent() && snapshot.get() instanceof PluginDrivenMvccSnapshot
                && ((PluginDrivenMvccSnapshot) snapshot.get()).isPartitionViewUnavailable()) {
            return Optional.empty();
        }
        if (supportsConnectorPartitionPruning()) {
            PluginDrivenMvccSnapshot pin = getOrMaterialize(snapshot);
            if (pin.isPartitionViewMaterialized()) {
                // MTMV warmup can skip an unrepresentable partition and retain only the valid items. That
                // partial map is not a full scan view: finalization would otherwise let batch split generation
                // schedule only its keys, silently omitting the skipped partition's rows.
                if (pin.isPartitionInvalid()) {
                    return Optional.empty();
                }
                // This statement's pin already carries a materialized view: reuse it instead of paying another
                // connector round-trip that could observe a different remote generation.
                return Optional.of(pin.getNameToPartitionItem());
            }
        }
        return super.getNameToPartitionItemsForScan(snapshot);
    }

    @Override
    public Optional<ConnectorFilteredPartitionView> applyPartitionFilterForScan(Optional<MvccSnapshot> snapshot,
            ConnectorExpression partitionFilter) {
        if (snapshot.isPresent() && snapshot.get() instanceof PluginDrivenMvccSnapshot) {
            PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot) snapshot.get();
            if (pin.isPartitionViewUnavailable() || pin.isPartitionViewMaterialized()) {
                return Optional.empty();
            }
        }
        return super.applyPartitionFilterForScan(snapshot, partitionFilter);
    }

    /**
     * Threads this statement's MVCC pin onto the handle the partition view is enumerated from, so a
     * time-travel / {@code @options} query never prunes against the latest generation: the data scan reads the
     * pinned snapshot, and a latest view can be missing (or contain) partitions it will never read.
     */
    @Override
    protected ConnectorTableHandle pinPartitionViewHandle(ConnectorTableHandle handle,
            ConnectorMetadata metadata, ConnectorSession session, Optional<MvccSnapshot> snapshot) {
        if (snapshot.isPresent() && snapshot.get() instanceof PluginDrivenMvccSnapshot) {
            return metadata.applySnapshot(session, handle,
                    ((PluginDrivenMvccSnapshot) snapshot.get()).getConnectorSnapshot());
        }
        return handle;
    }

    /**
     * Materializes the complete partition view for an MTMV refresh before it acquires base-table locks.
     * The lightweight Hive query pin keeps the connector snapshot/freshness kind but deliberately omits the
     * partition map; MTMV alignment needs that map and must not load it while holding internal table locks.
     */
    public MvccSnapshot materializePartitionViewForMtmv(MvccSnapshot snapshot) {
        if (!supportsConnectorPartitionPruning() || !(snapshot instanceof PluginDrivenMvccSnapshot)) {
            return snapshot;
        }
        PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot) snapshot;
        if (!pin.isPartitionViewDeferred()) {
            return pin;
        }
        // The warmup runs BEFORE the task takes its base-table locks, and a SELF_MANAGE MTMV must still be
        // refreshed when ONE partition cannot be represented in its column type (an HMS/API-created DATE
        // partition `dt=not-a-date` is the canonical case). Enumerate with the LIST path's per-partition
        // contract (listPartitions: log the bad partition, skip it, leave the item map short of the listed
        // names) rather than the fail-loud eager MTMV-alignment build: the short map makes
        // isPartitionInvalid() true, which degrades this base table to UNPARTITIONED so the whole-MV refresh
        // continues as a scan-all instead of aborting the task.
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        MetadataRead read = observeConnectorMetadata(session, metadata);
        Optional<ConnectorTableHandle> handleOpt = resolveConnectorTableHandle(session, metadata);
        if (!handleOpt.isPresent()) {
            // No handle (e.g. the base table was concurrently dropped): the view cannot be materialized at
            // all, so publish it UNAVAILABLE instead of an authoritative empty map that the consumers would
            // read as a real zero-partition table.
            return PluginDrivenMvccSnapshot.unavailable(pin.getConnectorSnapshot(), pin.getPinnedSchema());
        }
        // Enumerate from the SNAPSHOT-PINNED handle - the same generation the data scan reads - never the
        // freshly resolved latest one (see pinPartitionViewHandle).
        ConnectorTableHandle pinnedHandle =
                read.execute(() -> pinPartitionViewHandle(handleOpt.get(), metadata, session, Optional.of(pin)));
        PluginDrivenPartitionView view = listPartitions(
                read, metadata, session, pinnedHandle, getPartitionColumns(Optional.of(pin)));
        return new PluginDrivenMvccSnapshot(pin.getConnectorSnapshot(), view, pin.getPinnedSchema());
    }

    /**
     * Returns the latest-view preload record materialized by the statement before internal table locks were
     * acquired, or empty when this request does not refer to that latest view.
     *
     * <p>The record keeps the scan view and the async-MV mapping view separate. A filtered scan intentionally
     * leaves its scan view unwarmed so connector predicate pruning remains effective, while query-time async-MV
     * validation and union compensation read the complete mapping view materialized before planner locks. Each
     * view also distinguishes UNAVAILABLE ({@link Optional#empty()}) from an authoritative empty map. A
     * supplied pin is accepted only when it is the statement's own latest pin; historical/time-travel pins and
     * calls without a statement context keep their existing snapshot semantics.</p>
     *
     * <p>Only a connector partition-pruning table can ever have a warmed view: both pre-lock warmups
     * ({@code preloadDeferredScanPartitionView} / {@code preloadMtmvPartitionView}) return early for a table
     * that does not declare {@code SUPPORTS_CONNECTOR_PARTITION_PRUNING}. Returning the record for such a table
     * would make its consumers expect a view that was never materialized (and throw) even though the table's own
     * MVCC pin already carries the complete map, so the capability is part of the lookup.</p>
     */
    private Optional<ExternalTablePreloadInfo> sharedLatestPreloadInfo(Optional<MvccSnapshot> snapshot) {
        if (!supportsConnectorPartitionPruning()) {
            return Optional.empty();
        }
        ConnectContext connectContext = ConnectContext.get();
        StatementContext statementContext = connectContext == null ? null : connectContext.getStatementContext();
        if (statementContext == null) {
            return Optional.empty();
        }
        Optional<ExternalTablePreloadInfo> preloadInfo = statementContext.getExternalTablePreloadInfo(getId());
        if (!preloadInfo.isPresent() || !preloadInfo.get().hasLatestOnlyRelation()) {
            return Optional.empty();
        }
        Optional<MvccSnapshot> latestSnapshot = statementContext.getSnapshot(this);
        boolean isLatestRequest = !snapshot.isPresent()
                || (latestSnapshot.isPresent() && latestSnapshot.get() == snapshot.get());
        return isLatestRequest ? preloadInfo : Optional.empty();
    }

    @Override
    public Map<String, PartitionItem> getAndCopyPartitionItems(Optional<MvccSnapshot> snapshot)
            throws AnalysisException {
        if (snapshot.isPresent() && snapshot.get() instanceof PluginDrivenMvccSnapshot) {
            PluginDrivenMvccSnapshot pin = (PluginDrivenMvccSnapshot) snapshot.get();
            // The latest table can qualify for RANGE while this refresh pin only has LIST
            // entries for scan statistics. Aligning an MV with those entries could drop valid ranges.
            if (pin.getPartitionType() == PartitionType.UNPARTITIONED) {
                throw new AnalysisException("Pinned snapshot cannot supply MV partitions for table " + getName());
            }
            if (pin.isPartitionViewUnavailable() || pin.isPartitionViewMaterialized() && pin.isPartitionInvalid()) {
                throw new AnalysisException("Partition view is unavailable for table " + getName());
            }
            if (supportsConnectorPartitionPruning() && pin.isPartitionViewMaterialized()) {
                return new HashMap<>(pin.getNameToPartitionItem());
            }
        }
        Optional<ExternalTablePreloadInfo> sharedView = sharedLatestPreloadInfo(snapshot);
        if (sharedView.isPresent()) {
            ExternalTablePreloadInfo preloadInfo = sharedView.get();
            Optional<Map<String, PartitionItem>> partitionItems;
            if (preloadInfo.hasMtmvPartitionView()) {
                partitionItems = preloadInfo.getMtmvPartitionView();
            } else if (preloadInfo.hasScanPartitionView()) {
                partitionItems = preloadInfo.getScanPartitionView();
            } else {
                // This path runs from async-MV mapping while planner locks are held. The pre-lock pass must have
                // supplied one of the complete views; enumerating here would move connector I/O under those locks.
                throw new AnalysisException("Partition view was not preloaded for table " + getName());
            }
            if (!partitionItems.isPresent()) {
                throw new AnalysisException("Partition view is unavailable for table " + getName());
            }
            return new HashMap<>(partitionItems.get());
        }
        return new HashMap<>(getNameToPartitionItems(snapshot));
    }

    @Override
    public PartitionType getPartitionType(Optional<MvccSnapshot> snapshot) {
        PluginDrivenMvccSnapshot pin = getOrMaterialize(snapshot);
        if (pin.isPartitionViewUnavailable()) {
            return PartitionType.UNPARTITIONED;
        }
        if (pin.getPartitionType() != null) {
            // Range-view path: the connector already decided RANGE vs UNPARTITIONED (its eligibility gate).
            return pin.getPartitionType();
        }
        if (pin.isPartitionInvalid()) {
            return PartitionType.UNPARTITIONED;
        }
        return getPartitionColumns(snapshot).size() > 0 ? PartitionType.LIST : PartitionType.UNPARTITIONED;
    }

    @Override
    public List<Column> getPartitionColumns(Optional<MvccSnapshot> snapshot) {
        PluginDrivenMvccSnapshot pin = getOrMaterialize(snapshot);
        if (pin.hasDeferredPartitions()) {
            return super.getPartitionColumns(Optional.of(pin));
        }
        if (pin.getPartitionType() != null) {
            // Range-view path: do NOT empty the columns here (parity master getIcebergPartitionColumns, which
            // always returns the spec columns); UNPARTITIONED is enforced via getPartitionType above.
            return super.getPartitionColumns(snapshot);
        }
        // Legacy empties the partition columns on an invalid partition set so the table is treated
        // as UNPARTITIONED everywhere downstream.
        return pin.isPartitionInvalid() ? Collections.emptyList() : super.getPartitionColumns(snapshot);
    }

    @Override
    public Set<String> getPartitionColumnNames(Optional<MvccSnapshot> snapshot) {
        return getPartitionColumns(snapshot).stream()
                .map(c -> c.getName().toLowerCase()).collect(Collectors.toSet());
    }

    // ── SupportBinarySearchFilteringPartitions: lets NereidsSortedPartitionsCacheManager cache the
    //    pre-built SortedPartitionRanges across queries, keyed by the pinned connector snapshot. ──
    @Override
    public Map<?, PartitionItem> getOriginPartitions(CatalogRelation scan) {
        // The SAME frozen map the pin exposes — no re-list, so ranges stay consistent with
        // nameToPartitionItem (no #65659 TOCTOU).
        return getNameToPartitionItems(pinnedSnapshot(scan));
    }

    @Override
    public Object getPartitionMetaVersion(CatalogRelation scan) {
        // The version token MUST equal the EXACT partition content the ranges are built from
        // (getOriginPartitions reads the SAME pin), so Cache B can never disagree with the pin's own
        // nameToPartitionItem regardless of how/when a connector's listPartitions cache (Cache A)
        // refreshes: the cache rebuilds precisely when the partition set changes, never on a stale set.
        // A compact copy of just the name strings (NOT the live keySet view), so the cross-query cache
        // entry does not retain the whole pin's partition-item map.
        //
        // The former "<snapshotId>@<schemaId>" O(1) token was REMOVED: it is only sound where a
        // connector's listPartitions content is a pure function of the snapshot id, which is NOT true for
        // iceberg NON-RANGE tables (identity / bucket / truncate / multi-field partitioning). There the
        // pin's nameToPartitionItem is served by listPartitions (Cache A, keyed (-1,-1), enumerated at
        // currentSnapshot with its own TTL, ignoring the pin) while the snapshot-id token comes from a
        // DIFFERENT cache (IcebergLatestSnapshotCache) with its own TTL; the two expire independently, so
        // a snapshot-id token could serve SortedPartitionRanges STALER than the pin's own partitions ->
        // within-query disagreement -> silent under-inclusive pruning. Deriving the version from the
        // frozen name set makes it uniform across ALL engines -- the same rigorous scheme snapshot-less
        // hive already relied on -- at the cost of an O(partitions) set copy per lookup.
        return new HashSet<>(getOriginPartitions(scan).keySet());
    }

    @Override
    public long getPartitionMetaLoadTimeMillis(CatalogRelation scan) {
        // No insert-frequency signal for external tables; 0 = always allow sorting (the manager's
        // "skip sort if loaded within cacheSortedPartitionIntervalSecond" heuristic never trips).
        return 0L;
    }

    @Override
    public Optional<SortedPartitionRanges<String>> getSortedPartitionRanges(CatalogRelation scan) {
        ConnectContext context = ConnectContext.get();
        if (context != null && !context.getSessionVariable().enableBinarySearchFilteringPartitions) {
            return Optional.empty();
        }
        // The index belongs to the query's frozen view, not a separately refreshed table-wide cache.
        return getOrMaterialize(pinnedSnapshot(scan)).getPartitionView().getSortedRanges();
    }

    private Optional<MvccSnapshot> pinnedSnapshot(CatalogRelation scan) {
        if (scan instanceof LogicalFileScan) {
            LogicalFileScan fileScan = (LogicalFileScan) scan;
            return MvccUtil.getSnapshotFromContext(this, fileScan.getTableSnapshot(), fileScan.getScanParams());
        }
        return MvccUtil.getSnapshotFromContext(this);
    }

    // ──────────────────── MTMV snapshots ────────────────────

    @Override
    public MTMVSnapshotIf getPartitionSnapshot(String partitionName, MTMVRefreshContext context,
            Optional<MvccSnapshot> snapshot) throws AnalysisException {
        PluginDrivenMvccSnapshot pin = getOrMaterialize(snapshot);
        if (supportsConnectorPartitionPruning() && pin.getConnectorSnapshot().isLastModifiedFreshness()) {
            OptionalLong onDemand = queryPartitionFreshnessMillis(partitionName);
            if (!onDemand.isPresent()) {
                throw new AnalysisException("can not find partition: " + partitionName);
            }
            return new MTMVTimestampSnapshot(onDemand.getAsLong());
        }
        Long value = pin.getNameToLastModifiedMillis().get(partitionName);
        if (value == null) {
            throw new AnalysisException("can not find partition: " + partitionName);
        }
        if (pin.isSnapshotIdFreshness()) {
            // Range-view path with snapshot-id freshness pins the per-partition snapshot id (parity master
            // IcebergExternalTable.getPartitionSnapshot -> MTMVSnapshotIdSnapshot). The connector pre-resolved
            // the `<= 0 -> table snapshot id` fallback, so a non-empty table never carries a non-positive value.
            return new MTMVSnapshotIdSnapshot(value);
        }
        if (pin.getConnectorSnapshot().isLastModifiedFreshness()) {
            // Last-modified connector (e.g. hive): the REAL per-partition modify time is not in the pin — the
            // connector's listPartitions is names-only on the scan hot path (pin value is the -1 sentinel) — so
            // fetch it on demand here, on the MTMV refresh path only (parity legacy HiveDlaTable
            // .getPartitionSnapshot -> MTMVTimestampSnapshot(partition.getLastModifiedTime())). The pin flag
            // gates this, so a snapshot-id connector (paimon/iceberg) NEVER reaches the probe. An empty return
            // means the partition vanished after the materialize-time existence check above (a refresh-time
            // race): raise the legacy "can not find partition" (parity checkPartitionExists).
            OptionalLong onDemand = queryPartitionFreshnessMillis(partitionName);
            if (!onDemand.isPresent()) {
                throw new AnalysisException("can not find partition: " + partitionName);
            }
            return new MTMVTimestampSnapshot(onDemand.getAsLong());
        }
        // Pin-timestamp connector (paimon): the pin's per-partition last-modified millis is authoritative
        // (byte-unchanged — no probe).
        return new MTMVTimestampSnapshot(value);
    }

    @Override
    public Map<String, MTMVSnapshotIf> getPartitionSnapshots(Set<String> partitionNames,
            MTMVRefreshContext context, Optional<MvccSnapshot> snapshot) throws AnalysisException {
        PluginDrivenMvccSnapshot pin = getOrMaterialize(snapshot);
        Map<String, MTMVSnapshotIf> snapshots = new LinkedHashMap<>();
        if (pin.getConnectorSnapshot().isLastModifiedFreshness()) {
            List<String> existingPartitionNames = supportsConnectorPartitionPruning()
                    ? new ArrayList<>(partitionNames)
                    : partitionNames.stream().filter(pin.getNameToLastModifiedMillis()::containsKey)
                            .collect(Collectors.toList());
            Map<String, Long> freshness = queryPartitionFreshnessMillis(existingPartitionNames);
            for (String partitionName : partitionNames) {
                Long value = freshness.get(partitionName);
                if (value != null) {
                    snapshots.put(partitionName, new MTMVTimestampSnapshot(value));
                }
            }
            return snapshots;
        }

        for (String partitionName : partitionNames) {
            Long value = pin.getNameToLastModifiedMillis().get(partitionName);
            if (value != null) {
                snapshots.put(partitionName, pin.isSnapshotIdFreshness()
                        ? new MTMVSnapshotIdSnapshot(value) : new MTMVTimestampSnapshot(value));
            }
        }
        return snapshots;
    }

    @Override
    public MTMVSnapshotIf getTableSnapshot(MTMVRefreshContext context, Optional<MvccSnapshot> snapshot)
            throws AnalysisException {
        return getTableSnapshot(snapshot);
    }

    @Override
    public MTMVSnapshotIf getTableSnapshot(Optional<MvccSnapshot> snapshot) throws AnalysisException {
        // Freshness-kind-aware (mirrors getPartitionSnapshot), gated by the pin fe-core already holds so a
        // snapshot-id connector pays ZERO extra metadata calls. A last-modified connector (e.g. hive, whose
        // whole-table change signal is transient_lastDdlTime / the max partition modify time, NOT a snapshot
        // id) flags the query-begin pin; fe-core then wraps getTableFreshness into an MTMVMaxTimestampSnapshot
        // (byte-parity with legacy HiveDlaTable.getTableSnapshot). WITHOUT this a plain-hive empty pin's
        // snapshot id is a constant -1, so an MV over a hive base table would never detect change. A snapshot-id
        // connector (paimon/iceberg) leaves the flag false and keeps the snapshot-id table snapshot, taking the
        // EXACT pre-change path (getOrMaterialize was already required for the id — no added round-trip).
        PluginDrivenMvccSnapshot pin = getOrMaterialize(snapshot);
        if (pin.getConnectorSnapshot().isLastModifiedFreshness()) {
            Optional<ConnectorTableFreshness> tableFreshness = queryTableFreshness();
            if (tableFreshness.isPresent()) {
                return new MTMVMaxTimestampSnapshot(tableFreshness.get().getName(),
                        tableFreshness.get().getTimestampMillis());
            }
        }
        return new MTMVSnapshotIdSnapshot(pin.getConnectorSnapshot().getSnapshotId());
    }

    // ──────────────────── on-demand freshness (last-modified connectors) ────────────────────

    /**
     * Whole-table freshness from a last-modified connector (present only for e.g. hive), or empty for a
     * snapshot-id connector / a dropped catalog/table. See {@link ConnectorMetadata#getTableFreshness}.
     */
    private Optional<ConnectorTableFreshness> queryTableFreshness() {
        Optional<FreshnessProbe> probe = resolveFreshnessProbe();
        if (!probe.isPresent()) {
            return Optional.empty();
        }
        FreshnessProbe p = probe.get();
        return p.read.execute(() -> p.metadata.getTableFreshness(p.session, p.handle));
    }

    /**
     * Per-partition last-modified millis from a last-modified connector (present only for e.g. hive), or
     * empty for a snapshot-id connector / a dropped catalog/table. See
     * {@link ConnectorMetadata#getPartitionFreshnessMillis}.
     */
    private OptionalLong queryPartitionFreshnessMillis(String partitionName) {
        Optional<FreshnessProbe> probe = resolveFreshnessProbe();
        if (!probe.isPresent()) {
            return OptionalLong.empty();
        }
        FreshnessProbe p = probe.get();
        return p.read.execute(() -> p.metadata.getPartitionFreshnessMillis(p.session, p.handle, partitionName));
    }

    private Map<String, Long> queryPartitionFreshnessMillis(List<String> partitionNames) {
        Optional<FreshnessProbe> probe = resolveFreshnessProbe();
        if (!probe.isPresent()) {
            return Collections.emptyMap();
        }
        FreshnessProbe p = probe.get();
        return p.read.execute(() -> p.metadata.getPartitionsFreshnessMillis(p.session, p.handle, partitionNames));
    }

    /**
     * Resolves (session, metadata, handle) for an on-demand freshness probe, or empty when the catalog/table
     * is gone (degrade to the snapshot-id / pin path). Unlike {@link #materializeLatest} this lists NOTHING
     * and pins NOTHING — a last-modified connector fetches only the freshness it needs, off the scan hot path.
     */
    private Optional<FreshnessProbe> resolveFreshnessProbe() {
        makeSureInitialized();
        PluginDrivenExternalCatalog pluginCatalog = (PluginDrivenExternalCatalog) catalog;
        Connector connector = pluginCatalog.getConnector();
        if (connector == null) {
            return Optional.empty();
        }
        ConnectorSession session = pluginCatalog.buildConnectorSession();
        ConnectorMetadata metadata = PluginDrivenMetadata.get(session, connector);
        MetadataRead read = observeConnectorMetadata(session, metadata);
        Optional<ConnectorTableHandle> handleOpt = resolveConnectorTableHandle(session, metadata);
        return handleOpt.map(handle -> new FreshnessProbe(session, metadata, handle, read));
    }

    /** Bundles the (session, metadata, handle) an on-demand freshness probe needs. */
    private static final class FreshnessProbe {
        private final ConnectorSession session;
        private final ConnectorMetadata metadata;
        private final ConnectorTableHandle handle;
        private final MetadataRead read;

        private FreshnessProbe(ConnectorSession session, ConnectorMetadata metadata,
                ConnectorTableHandle handle, MetadataRead read) {
            this.read = read;
            this.session = session;
            this.metadata = metadata;
            this.handle = handle;
        }
    }

    @Override
    public Optional<ConnectorSqlCacheVersion> getSqlCacheVersion(Optional<MvccSnapshot> snapshot) {
        Optional<FreshnessProbe> probe = resolveFreshnessProbe();
        if (!probe.isPresent()) {
            return Optional.empty();
        }
        FreshnessProbe p = probe.get();
        ConnectorMvccSnapshot pin = snapshot
                .map(value -> ((PluginDrivenMvccSnapshot) value).getConnectorSnapshot())
                .orElseGet(() -> p.read.execute(() -> p.metadata.beginQuerySnapshot(p.session, p.handle))
                        .orElseGet(this::emptySnapshot));
        ConnectorTableHandle pinnedHandle = p.read.execute(() -> p.metadata.applySnapshot(p.session, p.handle, pin));
        return p.read.execute(() -> p.metadata.getSqlCacheVersion(p.session, pinnedHandle));
    }

    @Override
    public long getNewestUpdateVersionOrTime() {
        // Dictionary-update path: always probe LATEST (bypass any context pin), mirroring legacy
        // which passes empty/empty to force a fresh listing.
        PluginDrivenMvccSnapshot pin = materializeLatest();
        // Last-modified connector (e.g. hive): the whole-table newest-change signal is a modify TIMESTAMP
        // (transient_lastDdlTime / the max partition modify time), NOT the partition listing — which for hive is
        // names-only, so every nameToLastModifiedMillis below is -1, gets filtered, and collapses to a CONSTANT 0.
        // That constant would make Dictionary.hasNewerSourceVersion compare equal forever, so a SQL dictionary / MV
        // over a hive base table would NEVER auto-refresh. Mirror getTableSnapshot: when the pin flags last-modified
        // freshness, return the connector's whole-table freshness millis (cache-backed getTableFreshness, so the
        // periodic dictionary poll stays cheap), else 0 (dropped catalog/table or a genuinely empty partition set —
        // parity legacy). A snapshot-id connector (paimon/iceberg) leaves the flag false and takes the EXACT
        // pre-change path below: a single boolean read, zero added metadata calls — byte- and cost-neutral.
        if (pin.getConnectorSnapshot().isLastModifiedFreshness()) {
            return queryTableFreshness().map(ConnectorTableFreshness::getTimestampMillis).orElse(0L);
        }
        if (pin.getPartitionType() != null) {
            // Range-view path: nameToLastModifiedMillis holds (non-monotonic) snapshot ids, NOT a usable
            // change marker. Use the connector-supplied newest-update-time, which IS monotonic (parity master
            // IcebergExternalTable.getNewestUpdateVersionOrTime = max(partition.lastUpdateTime)). The dictionary
            // requires a monotonically non-decreasing value or it throws (Dictionary.hasNewerSourceVersion).
            return pin.getNewestUpdateMonotonicMarker();
        }
        // Skip the UNKNOWN(-1) sentinel (a connector that did not collect a modified time): legacy
        // used Paimon's lastFileCreationTime() which has no -1 sentinel, so feeding -1 into max()
        // would let the sentinel win on an all-unknown table (returning -1 instead of the legacy 0).
        return pin.getNameToLastModifiedMillis().values().stream()
                .mapToLong(Long::longValue).filter(v -> v >= 0).max().orElse(0L);
    }

    @Override
    public long getNewestUpdateTimeMillisForCache() {
        // Same branches as getNewestUpdateVersionOrTime, but the range-view (iceberg) branch returns a genuine
        // wall-clock epoch-millis (the connector normalizes its unit, e.g. iceberg micros/1000) instead of the
        // micros version token, so the SqlCache quiet-window gate can subtract it from wall-clock now without
        // the micros value dominating. Staleness/version comparison keeps using the token via
        // getNewestUpdateVersionOrTime; this value is gate-only. The last-modified (hive) and legacy (paimon)
        // branches already yield epoch millis, so they are unchanged.
        PluginDrivenMvccSnapshot pin = materializeLatest();
        if (pin.getConnectorSnapshot().isLastModifiedFreshness()) {
            return queryTableFreshness().map(ConnectorTableFreshness::getTimestampMillis).orElse(0L);
        }
        if (pin.getPartitionType() != null) {
            return pin.getNewestUpdateWallClockMillis();
        }
        return pin.getNameToLastModifiedMillis().values().stream()
                .mapToLong(Long::longValue).filter(v -> v >= 0).max().orElse(0L);
    }

    @Override
    public boolean isValidRelatedTable() {
        // MTMV refresh safety gate (MTMVTask): a base table that evolved into an unsupported partitioning
        // (e.g. a single time transform changed to bucket, or gained a second partition column) must stop the
        // refresh loud (parity master IcebergExternalTable.isValidRelatedTable). The connector encodes its
        // eligibility verdict in the range view's style: a valid related table is RANGE, an ineligible one is
        // UNPARTITIONED. The legacy path (no range view) keeps the interface default (always valid; paimon does
        // not override isValidRelatedTable either). Probe LATEST, bypassing any context pin, like the gate does.
        // Cost note: unlike master's cached spec-only check, this materializes (a remote partition enumeration for
        // a valid table; an invalid one early-returns before the scan). Bounded — the only generic caller is
        // MTMVTask, once per refresh — so the extra listing is acceptable. A cheap specs-only eligibility SPI is a
        // possible future optimization if it ever matters.
        PluginDrivenMvccSnapshot pin = materializeLatest();
        if (pin.getPartitionType() != null) {
            return pin.getPartitionType() == PartitionType.RANGE;
        }
        return true;
    }

    @Override
    public boolean isPartitionColumnAllowNull() {
        // Returns true so MTMV creation over a snapshot connector is not blocked: a source may write a
        // physical "null" partition that does not match Doris' empty-partition semantics (e.g. paimon
        // writes both null and the literal 'null' to the 'null' partition). Returning false would
        // reject the MV; the connector owns the null-partition semantics, so we allow it. Parity with
        // legacy PaimonExternalTable.isPartitionColumnAllowNull.
        return true;
    }

    // ──────────────────── MTMVBaseTableIf ────────────────────

    @Override
    public void beforeMTMVRefresh(MTMV mtmv) {
        // No-op: parity with legacy PaimonExternalTable.beforeMTMVRefresh.
    }
}
