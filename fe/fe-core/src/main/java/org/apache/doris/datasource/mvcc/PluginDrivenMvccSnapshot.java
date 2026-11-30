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

import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.datasource.SchemaCacheValue;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan.SelectedPartitions;

import com.google.common.base.Suppliers;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Generic MVCC snapshot for plugin-driven (connector SPI) tables.
 *
 * <p>Pins a single point-in-time view of an MVCC-capable connector table for the whole duration of
 * a query: the scalar {@link ConnectorMvccSnapshot} (the snapshot-id pin used for reads) plus the
 * partition view for that same generation. Native file planning can defer partition enumeration; the
 * first partition-aware accessor loads it once using the already pinned handle and schema. All later
 * accessors share that immutable view, without resolving latest again (single-pin invariant).</p>
 *
 * <p>Source-agnostic: it carries already-rendered partition names/items and per-partition staleness
 * timestamps, so no data-source-specific logic lives in fe-core. Parity with the legacy
 * {@code PaimonMvccSnapshot}/{@code PaimonPartitionInfo} pair.</p>
 *
 * <p>For an explicit time-travel pin it ALSO carries the schema AS OF the pinned snapshot
 * ({@code pinnedSchema}), so reads under schema evolution see the historical columns; a {@code null}
 * pinnedSchema means "use the latest schema" (parity with legacy
 * {@code PaimonExternalTable.getSchemaCacheValue} reading the context-pinned snapshot's schema).</p>
 *
 * <p><b>Two paths.</b> On the legacy (Paimon-style {@code listPartitions}) path {@code partitionType} is
 * {@code null}: the caller derives LIST/UNPARTITIONED from {@link #isPartitionInvalid()} and treats
 * {@code nameToLastModifiedMillis} as last-modified timestamps. On the connector-supplied range-view path
 * (e.g. iceberg) {@code partitionType} is non-null (RANGE/UNPARTITIONED), {@code nameToLastModifiedMillis}
 * holds the per-partition FRESHNESS values (snapshot ids when {@link #isSnapshotIdFreshness()}), and
 * {@code newestUpdateMonotonicMarker} carries the table's monotonic dictionary-refresh marker.</p>
 */
public class PluginDrivenMvccSnapshot implements MvccSnapshot {

    public enum PartitionViewState {
        DEFERRED,
        MATERIALIZED,
        UNAVAILABLE
    }

    // Both maps have the lifetime of this pin. Costing uses selection identity: comparing or
    // hashing a set of partition names would itself walk the entire selection on every memo alternative.
    private final Map<SelectedPartitions, OptionalLong> selectedRowCounts =
            Collections.synchronizedMap(new IdentityHashMap<>(1));
    private final Map<SelectedPartitions, Set<Expression>> pruningFilters =
            Collections.synchronizedMap(new IdentityHashMap<>(1));
    private final boolean filePlannerEnforcesSelection;
    private final ConnectorMvccSnapshot connectorSnapshot;
    private final PluginDrivenPartitionView partitionView;
    // Read-only statistics access must not invoke the deferred metadata loader.
    private volatile PluginDrivenMvccSnapshot materializedPartitions;
    private final SchemaCacheValue pinnedSchema;
    // Memoized per pin, never a new latest read. Released after loading along with its captured loader.
    private final Supplier<PluginDrivenMvccSnapshot> deferredPartitions;
    // Range-view path (connector-supplied); null/false/0 on the legacy path so its behavior is byte-unchanged.
    private final PartitionType partitionType;   // null => legacy LIST/UNPARTITIONED computed from isPartitionInvalid
    private final boolean snapshotIdFreshness;   // true => getPartitionSnapshot wraps a snapshot id, else a timestamp
    private final long newestUpdateMonotonicMarker;   // range-view table newest-update-time (dictionary refresh marker)
    private final long newestUpdateWallClockMillis;   // range-view newest-update wall-clock millis (SqlCache gate)
    private final PartitionViewState partitionViewState;

    /**
     * @param connectorSnapshot        the scalar snapshot pin (snapshot id used for reads)
     * @param nameToPartitionItem      rendered partition name -&gt; built {@link PartitionItem}
     * @param nameToLastModifiedMillis rendered partition name -&gt; last-modified epoch millis (one
     *                                 entry per listed partition, BEFORE any per-partition item build
     *                                 failure dropped a name from {@code nameToPartitionItem})
     */
    public PluginDrivenMvccSnapshot(ConnectorMvccSnapshot connectorSnapshot,
            Map<String, PartitionItem> nameToPartitionItem,
            Map<String, Long> nameToLastModifiedMillis) {
        this(connectorSnapshot, nameToPartitionItem, nameToLastModifiedMillis, null);
    }

    /**
     * @param connectorSnapshot        the scalar snapshot pin (snapshot id used for reads)
     * @param nameToPartitionItem      rendered partition name -&gt; built {@link PartitionItem}
     * @param nameToLastModifiedMillis rendered partition name -&gt; last-modified epoch millis
     * @param pinnedSchema             the schema AS OF the pinned snapshot (schema-at-snapshot under
     *                                 schema evolution); {@code null} = use the latest schema
     */
    public PluginDrivenMvccSnapshot(ConnectorMvccSnapshot connectorSnapshot,
            Map<String, PartitionItem> nameToPartitionItem,
            Map<String, Long> nameToLastModifiedMillis,
            SchemaCacheValue pinnedSchema) {
        // Legacy (Paimon-style) path: partitionType null => caller computes LIST/UNPARTITIONED; timestamp freshness.
        this(connectorSnapshot, nameToPartitionItem, nameToLastModifiedMillis, pinnedSchema,
                null, false, 0L, 0L, PartitionViewState.MATERIALIZED);
    }

    /** Creates a lightweight latest/fence pin whose partition view must be materialized on demand. */
    public static PluginDrivenMvccSnapshot deferred(ConnectorMvccSnapshot connectorSnapshot) {
        return deferred(connectorSnapshot, null);
    }

    static PluginDrivenMvccSnapshot deferred(ConnectorMvccSnapshot connectorSnapshot,
            SchemaCacheValue pinnedSchema) {
        return new PluginDrivenMvccSnapshot(connectorSnapshot, Collections.emptyMap(), Collections.emptyMap(),
                pinnedSchema, null, false, 0L, 0L, PartitionViewState.DEFERRED);
    }

    /** Creates a historical pin whose connector cannot provide a snapshot-consistent partition view. */
    public static PluginDrivenMvccSnapshot unavailable(ConnectorMvccSnapshot connectorSnapshot,
            SchemaCacheValue pinnedSchema) {
        return new PluginDrivenMvccSnapshot(connectorSnapshot, Collections.emptyMap(), Collections.emptyMap(),
                pinnedSchema, null, false, 0L, 0L, PartitionViewState.UNAVAILABLE);
    }

    /**
     * Range-view path constructor (connector-supplied {@code ConnectorMvccPartitionView}).
     *
     * @param connectorSnapshot        the scalar snapshot pin (snapshot id used for reads)
     * @param nameToPartitionItem      partition name -&gt; built {@code RangePartitionItem}
     * @param nameToFreshnessValue     partition name -&gt; per-partition freshness value (a snapshot id when
     *                                 {@code snapshotIdFreshness}, else last-modified epoch millis)
     * @param pinnedSchema             schema AS OF the pinned snapshot, or {@code null} for the latest schema
     * @param partitionType            the connector-decided partition type (RANGE / UNPARTITIONED); {@code null}
     *                                 only on the legacy path (then LIST/UNPARTITIONED is computed)
     * @param snapshotIdFreshness      whether {@code nameToFreshnessValue} holds snapshot ids (vs timestamps)
     * @param newestUpdateMonotonicMarker   the table's monotonic newest-update-time (dictionary refresh marker)
     */
    public PluginDrivenMvccSnapshot(ConnectorMvccSnapshot connectorSnapshot,
            Map<String, PartitionItem> nameToPartitionItem,
            Map<String, Long> nameToFreshnessValue,
            SchemaCacheValue pinnedSchema,
            PartitionType partitionType,
            boolean snapshotIdFreshness,
            long newestUpdateMonotonicMarker) {
        this(connectorSnapshot, nameToPartitionItem, nameToFreshnessValue, pinnedSchema,
                partitionType, snapshotIdFreshness, newestUpdateMonotonicMarker, 0L);
    }

    /**
     * Range-view constructor that also carries the wall-clock update millis for the SqlCache gate. The
     * {@code newestUpdateWallClockMillis} is a genuine epoch-millis value (the connector normalizes its unit,
     * e.g. iceberg micros/1000); it is used ONLY by the cache eligibility quiet-window gate and never for
     * staleness (that stays the monotonic marker / version token).
     */
    public PluginDrivenMvccSnapshot(ConnectorMvccSnapshot connectorSnapshot,
            Map<String, PartitionItem> nameToPartitionItem,
            Map<String, Long> nameToFreshnessValue,
            SchemaCacheValue pinnedSchema,
            PartitionType partitionType,
            boolean snapshotIdFreshness,
            long newestUpdateMonotonicMarker,
            long newestUpdateWallClockMillis) {
        this(connectorSnapshot, nameToPartitionItem, nameToFreshnessValue, pinnedSchema, partitionType,
                snapshotIdFreshness, newestUpdateMonotonicMarker, newestUpdateWallClockMillis,
                PartitionViewState.MATERIALIZED);
    }

    private PluginDrivenMvccSnapshot(ConnectorMvccSnapshot connectorSnapshot,
            Map<String, PartitionItem> nameToPartitionItem,
            Map<String, Long> nameToFreshnessValue,
            SchemaCacheValue pinnedSchema,
            PartitionType partitionType,
            boolean snapshotIdFreshness,
            long newestUpdateMonotonicMarker,
            long newestUpdateWallClockMillis,
            PartitionViewState partitionViewState) {
        this(connectorSnapshot, new PluginDrivenPartitionView(
                nameToPartitionItem == null ? Collections.emptyMap() : nameToPartitionItem,
                nameToFreshnessValue == null ? Collections.emptyMap() : nameToFreshnessValue), pinnedSchema,
                partitionType, snapshotIdFreshness, newestUpdateMonotonicMarker, newestUpdateWallClockMillis,
                partitionViewState, false);
    }

    PluginDrivenMvccSnapshot(ConnectorMvccSnapshot connectorSnapshot, PluginDrivenPartitionView partitionView,
            SchemaCacheValue pinnedSchema) {
        this(connectorSnapshot, partitionView, pinnedSchema, null, false, 0L, 0L);
    }

    PluginDrivenMvccSnapshot(ConnectorMvccSnapshot connectorSnapshot, PluginDrivenPartitionView partitionView,
            SchemaCacheValue pinnedSchema, PartitionType partitionType, boolean snapshotIdFreshness,
            long newestUpdateMonotonicMarker, long newestUpdateWallClockMillis) {
        this(connectorSnapshot, partitionView, pinnedSchema, partitionType, snapshotIdFreshness,
                newestUpdateMonotonicMarker, newestUpdateWallClockMillis, false);
    }

    PluginDrivenMvccSnapshot(ConnectorMvccSnapshot connectorSnapshot, PluginDrivenPartitionView partitionView,
            SchemaCacheValue pinnedSchema, PartitionType partitionType, boolean snapshotIdFreshness,
            long newestUpdateMonotonicMarker, long newestUpdateWallClockMillis, boolean filePlannerEnforcesSelection) {
        this(connectorSnapshot, partitionView, pinnedSchema, partitionType, snapshotIdFreshness,
                newestUpdateMonotonicMarker, newestUpdateWallClockMillis, PartitionViewState.MATERIALIZED,
                filePlannerEnforcesSelection);
    }

    private PluginDrivenMvccSnapshot(ConnectorMvccSnapshot connectorSnapshot, PluginDrivenPartitionView partitionView,
            SchemaCacheValue pinnedSchema, PartitionType partitionType, boolean snapshotIdFreshness,
            long newestUpdateMonotonicMarker, long newestUpdateWallClockMillis, PartitionViewState partitionViewState,
            boolean filePlannerEnforcesSelection) {
        this.filePlannerEnforcesSelection = filePlannerEnforcesSelection;
        this.connectorSnapshot = connectorSnapshot;
        this.partitionView = partitionView;
        this.deferredPartitions = null;
        this.pinnedSchema = pinnedSchema;
        this.partitionType = partitionType;
        this.snapshotIdFreshness = snapshotIdFreshness;
        this.newestUpdateMonotonicMarker = newestUpdateMonotonicMarker;
        this.newestUpdateWallClockMillis = newestUpdateWallClockMillis;
        this.partitionViewState = partitionViewState;
    }

    PluginDrivenMvccSnapshot(ConnectorMvccSnapshot connectorSnapshot, SchemaCacheValue pinnedSchema,
            Supplier<PluginDrivenMvccSnapshot> partitionLoader) {
        this.connectorSnapshot = connectorSnapshot;
        this.pinnedSchema = pinnedSchema;
        this.partitionView = null;
        this.filePlannerEnforcesSelection = false;
        this.partitionType = null;
        this.snapshotIdFreshness = false;
        this.newestUpdateMonotonicMarker = 0L;
        this.newestUpdateWallClockMillis = 0L;
        this.deferredPartitions = Suppliers.memoize(() -> {
            PluginDrivenMvccSnapshot loaded = partitionLoader.get();
            materializedPartitions = loaded;
            return loaded;
        });
        this.partitionViewState = PartitionViewState.DEFERRED;
    }

    public boolean hasDeferredPartitions() {
        return deferredPartitions != null;
    }

    private PluginDrivenMvccSnapshot partitionSnapshot() {
        return hasDeferredPartitions() ? deferredPartitions.get() : this;
    }

    PluginDrivenPartitionView getPartitionView() {
        return partitionSnapshot().partitionView;
    }

    public ConnectorMvccSnapshot getConnectorSnapshot() {
        return connectorSnapshot;
    }

    /**
     * The schema AS OF the pinned snapshot for time-travel under schema evolution; {@code null} for
     * the latest pin (B5a query-begin) or the no-handle path, meaning the caller uses the latest
     * schema.
     */
    public SchemaCacheValue getPinnedSchema() {
        return pinnedSchema;
    }

    /** Convenience: the schema version of the pinned connector snapshot ({@code -1} = unknown). */
    public long getSchemaId() {
        return connectorSnapshot.getSchemaId();
    }

    public Map<String, PartitionItem> getNameToPartitionItem() {
        return getPartitionView().getItems();
    }

    public Map<String, Long> getNameToLastModifiedMillis() {
        return getPartitionView().getFreshness();
    }

    /** Whether the partition view is materialized, even when it is authoritatively empty. */
    public boolean isPartitionViewMaterialized() {
        return partitionViewState == PartitionViewState.MATERIALIZED;
    }

    public boolean isPartitionViewDeferred() {
        return partitionViewState == PartitionViewState.DEFERRED;
    }

    public boolean isPartitionViewUnavailable() {
        return partitionViewState == PartitionViewState.UNAVAILABLE;
    }

    /** Remember which retained filter pruned the full pinned range view for this selection. */
    public void recordPruningFilter(Map<String, PartitionItem> input, SelectedPartitions selected,
            Set<Expression> conjuncts) {
        PluginDrivenMvccSnapshot pin = hasDeferredPartitions() ? materializedPartitions : this;
        if (pin != null && pin.partitionType == PartitionType.RANGE && !pin.filePlannerEnforcesSelection
                && input == pin.partitionView.getItems() && !pin.partitionView.getRowCounts().isEmpty()) {
            // A connector can withhold every estimate when its range attribution is incomplete. Even an
            // empty logical selection then has no proven output bound on a predicate-driven scan.
            pin.pruningFilters.put(selected, conjuncts);
        }
    }

    /** Estimate scan input or filtered output, reading only already-materialized metadata. */
    public OptionalLong getSelectedPartitionRowCount(SelectedPartitions selected, Set<Expression> appliedConjuncts) {
        PluginDrivenMvccSnapshot pin = hasDeferredPartitions() ? materializedPartitions : this;
        if (pin == null || pin.partitionType != PartitionType.RANGE) {
            return OptionalLong.empty();
        }
        if (!pin.filePlannerEnforcesSelection) {
            // An SDK may ignore requiredPartitions, even for a prune to zero. Only the actual filter
            // over this scan proves a bound on its output; a raw file scan can still read every file.
            Set<Expression> required = pin.pruningFilters.get(selected);
            if (required == null || !appliedConjuncts.containsAll(required)) {
                return OptionalLong.empty();
            }
        }
        return pin.selectedRowCounts.computeIfAbsent(selected,
                selection -> pin.sumPartitionRows(selection.selectedPartitions.keySet()));
    }

    OptionalLong sumPartitionRows(Set<String> partitionNames) {
        long rowCount = 0;
        for (String name : partitionNames) {
            long rows = partitionView.getRowCounts().getOrDefault(name, ConnectorPartitionInfo.UNKNOWN);
            if (rows == ConnectorPartitionInfo.UNKNOWN) {
                return OptionalLong.empty();
            }
            rowCount = Math.addExact(rowCount, rows);
        }
        return OptionalLong.of(rowCount);
    }

    /**
     * The connector-decided partition type (RANGE / UNPARTITIONED) on the range-view path, or {@code null}
     * on the legacy path (then the caller computes LIST/UNPARTITIONED from {@link #isPartitionInvalid()}).
     */
    public PartitionType getPartitionType() {
        return partitionSnapshot().partitionType;
    }

    /**
     * Whether {@link #getNameToLastModifiedMillis()} holds per-partition SNAPSHOT IDS (range-view path) rather
     * than last-modified timestamps (legacy path); selects {@code MTMVSnapshotIdSnapshot} vs
     * {@code MTMVTimestampSnapshot} in {@code getPartitionSnapshot}.
     */
    public boolean isSnapshotIdFreshness() {
        return partitionSnapshot().snapshotIdFreshness;
    }

    /**
     * The table's newest-update monotonic marker on the range-view path — a source-defined-scale,
     * monotonically non-decreasing change token (NOT epoch millis; e.g. iceberg passes micros through) that
     * the dictionary auto-refresh probe compares. Only meaningful when {@link #getPartitionType()} is non-null.
     */
    public long getNewestUpdateMonotonicMarker() {
        return partitionSnapshot().newestUpdateMonotonicMarker;
    }

    /**
     * The table's newest-update WALL-CLOCK epoch-millis on the range-view path — used only by the SqlCache
     * eligibility quiet-window gate, distinct from the monotonic marker used for staleness. {@code 0} outside
     * the range-view path.
     */
    public long getNewestUpdateWallClockMillis() {
        return partitionSnapshot().newestUpdateWallClockMillis;
    }

    /**
     * True when at least one listed partition failed to build into a {@link PartitionItem} (its
     * rendered name could not be parsed), i.e. the built item map is short of the listed partition
     * set, so the caller falls back to UNPARTITIONED rather than silently pruning to a partial set.
     * Both maps are keyed by the rendered partition name, so this compares like-for-like: a connector
     * emitting two partitions that render to the same name collapses both maps equally and is NOT
     * flagged invalid. Parity with legacy {@code PaimonPartitionInfo.isPartitionInvalid}.
     */
    public boolean isPartitionInvalid() {
        return getPartitionView().getFreshness().size() != getPartitionView().getItems().size();
    }
}
