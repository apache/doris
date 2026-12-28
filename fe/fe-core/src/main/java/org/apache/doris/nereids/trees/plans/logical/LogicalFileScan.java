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

package org.apache.doris.nereids.trees.plans.logical;

import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.common.IdGenerator;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.pushdown.FilterApplicationResult;
import org.apache.doris.connector.spi.scan.ConnectorVectorSearch;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.datasource.plugin.PluginDrivenSysExternalTable;
import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.properties.LogicalProperties;
import org.apache.doris.nereids.rules.expression.rules.SortedPartitionRanges;
import org.apache.doris.nereids.trees.TableSample;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.plans.AbstractPlan;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.nereids.util.Utils;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableList.Builder;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Logical file scan for external catalog.
 */
public class LogicalFileScan extends LogicalCatalogRelation implements SupportPruneNestedColumn {
    protected final SelectedPartitions selectedPartitions;
    protected final Optional<TableSample> tableSample;
    protected final Optional<TableSnapshot> tableSnapshot;
    protected final Optional<TableScanParams> scanParams;
    protected final Optional<List<Slot>> cachedOutputs;
    // Collection preloads this reference before locking. CTE copies have fresh relation/ExprIds but
    // must still consume the same prepared view, without repeating connector IO under internal locks.
    private final RelationId preloadRelationId;
    private final Optional<ConnectorVectorSearch> vectorSearch;

    /**
     * Constructor for LogicalFileScan.
     */
    public LogicalFileScan(RelationId id, ExternalTable table, List<String> qualifier,
            Collection<Slot> operativeSlots,
            Optional<TableSample> tableSample, Optional<TableSnapshot> tableSnapshot,
            Optional<TableScanParams> scanParams, Optional<List<Slot>> cachedOutputs) {
        this(id, table, qualifier,
                // This reference's OWN version, not the ambient one: the selectors are right here as ctor
                // params, and the blind lookup degrades to LATEST once the table is pinned at two versions.
                table.initSelectedPartitions(
                        MvccUtil.getSnapshotFromContext(table, tableSnapshot, scanParams)),
                operativeSlots, ImmutableList.of(),
                tableSample, tableSnapshot,
                scanParams, Optional.empty(), Optional.empty(), "",
                cachedOutputs);
    }

    /**
     * Constructor for LogicalFileScan.
     */
    protected LogicalFileScan(RelationId id, ExternalTable table, List<String> qualifier,
            SelectedPartitions selectedPartitions, Collection<Slot> operativeSlots,
            List<NamedExpression> virtualColumns, Optional<TableSample> tableSample,
            Optional<TableSnapshot> tableSnapshot, Optional<TableScanParams> scanParams,
            Optional<GroupExpression> groupExpression, Optional<LogicalProperties> logicalProperties,
            String tableAlias, Optional<List<Slot>> cachedSlots) {
        this(id, table, qualifier, selectedPartitions, operativeSlots, virtualColumns, tableSample, tableSnapshot,
                scanParams, groupExpression, logicalProperties, tableAlias, cachedSlots, id, Optional.empty());
    }

    private LogicalFileScan(RelationId id, ExternalTable table, List<String> qualifier,
            SelectedPartitions selectedPartitions, Collection<Slot> operativeSlots,
            List<NamedExpression> virtualColumns, Optional<TableSample> tableSample,
            Optional<TableSnapshot> tableSnapshot, Optional<TableScanParams> scanParams,
            Optional<GroupExpression> groupExpression, Optional<LogicalProperties> logicalProperties,
            String tableAlias, Optional<List<Slot>> cachedSlots, RelationId preloadRelationId,
            Optional<ConnectorVectorSearch> vectorSearch) {
        super(id, PlanType.LOGICAL_FILE_SCAN, table, qualifier, operativeSlots, virtualColumns,
                groupExpression, logicalProperties, tableAlias);
        this.preloadRelationId = preloadRelationId;
        this.vectorSearch = vectorSearch;
        this.selectedPartitions = selectedPartitions;
        this.tableSample = tableSample;
        this.tableSnapshot = tableSnapshot;
        this.scanParams = scanParams;
        this.cachedOutputs = cachedSlots;
    }

    protected LogicalFileScan(RelationId id, ExternalTable table, List<String> qualifier,
            SelectedPartitions selectedPartitions, Collection<Slot> operativeSlots,
            List<NamedExpression> virtualColumns, Optional<TableSample> tableSample,
            Optional<TableSnapshot> tableSnapshot, Optional<TableScanParams> scanParams,
            Optional<GroupExpression> groupExpression, Optional<LogicalProperties> logicalProperties,
            Optional<List<Slot>> cachedOutputs) {
        this(id, table, qualifier, selectedPartitions, operativeSlots, virtualColumns, tableSample, tableSnapshot,
                scanParams, groupExpression, logicalProperties, "", cachedOutputs);
    }

    public Optional<ConnectorVectorSearch> getVectorSearch() {
        return vectorSearch;
    }

    /** Add the reader-produced distance while retaining this relation's prepared metadata identity. */
    public LogicalFileScan withVectorSearch(SlotReference distance, ConnectorVectorSearch search) {
        List<Slot> outputs = ImmutableList.<Slot>builder().addAll(getOutput()).add(distance).build();
        List<Slot> required = ImmutableList.<Slot>builder().addAll(operativeSlots).add(distance).build();
        List<NamedExpression> virtual = ImmutableList.<NamedExpression>builder()
                .addAll(virtualColumns).add(distance).build();
        return new LogicalFileScan(relationId, getTable(), qualifier, selectedPartitions, required,
                virtual, tableSample, tableSnapshot, scanParams, Optional.empty(), Optional.empty(), tableAlias,
                Optional.of(outputs), preloadRelationId, Optional.of(search));
    }

    /** Replace virtual outputs and scan requirements while retaining the physical slots' ExprIds. */
    @Override
    public LogicalFileScan withVirtualColumns(List<NamedExpression> virtualColumns) {
        Set<ExprId> oldVirtualIds = this.virtualColumns.stream()
                .map(NamedExpression::getExprId).collect(ImmutableSet.toImmutableSet());
        Builder<Slot> outputs = ImmutableList.builder();
        getOutput().stream().filter(slot -> !oldVirtualIds.contains(slot.getExprId())).forEach(outputs::add);
        Builder<Slot> required = ImmutableList.builder();
        operativeSlots.stream().filter(slot -> !oldVirtualIds.contains(slot.getExprId())).forEach(required::add);
        for (NamedExpression column : virtualColumns) {
            Slot slot = column.toSlot();
            outputs.add(slot);
            required.add(slot);
        }
        return AbstractPlan.copyWithSameId(this, () ->
                new LogicalFileScan(relationId, getTable(), qualifier, selectedPartitions, required.build(),
                virtualColumns, tableSample, tableSnapshot, scanParams, groupExpression, Optional.empty(), tableAlias,
                Optional.of(outputs.build()), preloadRelationId, vectorSearch));
    }

    public RelationId getPreloadRelationId() {
        return preloadRelationId;
    }

    public SelectedPartitions getSelectedPartitions() {
        return selectedPartitions;
    }

    public boolean hasPartitionPredicate() {
        return selectedPartitions.hasPartitionPredicate;
    }

    public Optional<TableSample> getTableSample() {
        return tableSample;
    }

    public Optional<TableSnapshot> getTableSnapshot() {
        return tableSnapshot;
    }

    public Optional<TableScanParams> getScanParams() {
        return scanParams;
    }

    @Override
    public ExternalTable getTable() {
        Preconditions.checkArgument(table instanceof ExternalTable,
                "LogicalFileScan's table must be ExternalTable, but table is " + table.getClass().getSimpleName());
        return (ExternalTable) table;
    }

    @Override
    public String toString() {
        return Utils.toSqlStringSkipNull("LogicalFileScan[" + id.asInt() + "]",
                "qualified", qualifiedName(),
                "alias", tableAlias,
                "output", getOutput(),
                "operativeCols", operativeSlots,
                "stats", statistics);
    }

    @Override
    public LogicalFileScan withGroupExpression(Optional<GroupExpression> groupExpression) {
        return AbstractPlan.copyWithSameId(this, () ->
                new LogicalFileScan(relationId, (ExternalTable) table, qualifier,
                selectedPartitions, operativeSlots, virtualColumns, tableSample, tableSnapshot,
                scanParams, groupExpression, Optional.of(getLogicalProperties()), tableAlias,
                cachedOutputs, preloadRelationId, vectorSearch));
    }

    @Override
    public Plan withGroupExprLogicalPropChildren(Optional<GroupExpression> groupExpression,
            Optional<LogicalProperties> logicalProperties, List<Plan> children) {
        return AbstractPlan.copyWithSameId(this, () ->
                new LogicalFileScan(relationId, (ExternalTable) table, qualifier,
                selectedPartitions, operativeSlots, virtualColumns, tableSample, tableSnapshot,
                scanParams, groupExpression, logicalProperties, tableAlias,
                cachedOutputs, preloadRelationId, vectorSearch));
    }

    public LogicalFileScan withSelectedPartitions(SelectedPartitions selectedPartitions) {
        return AbstractPlan.copyWithSameId(this, () ->
                new LogicalFileScan(relationId, (ExternalTable) table, qualifier,
                selectedPartitions, operativeSlots, virtualColumns, tableSample, tableSnapshot,
                scanParams, Optional.empty(), Optional.of(getLogicalProperties()), tableAlias,
                cachedOutputs, preloadRelationId, vectorSearch));
    }

    /**
     * Return a new scan with the specified partition pruning state.
     */
    public LogicalFileScan withPartitionPruned(boolean isPruned) {
        if (selectedPartitions.isNativePlanning() || selectedPartitions.isPruned == isPruned) {
            return this;
        }
        return withSelectedPartitions(selectedPartitions.withPruned(isPruned));
    }

    @Override
    public LogicalFileScan withRelationId(RelationId relationId) {
        return AbstractPlan.copyWithSameId(this, () ->
                new LogicalFileScan(relationId, (ExternalTable) table, qualifier,
                selectedPartitions, operativeSlots, virtualColumns, tableSample, tableSnapshot,
                scanParams, Optional.empty(), Optional.empty(), tableAlias,
                cachedOutputs, preloadRelationId, vectorSearch));
    }

    public LogicalFileScan withTableAlias(String tableAlias) {
        return AbstractPlan.copyWithSameId(this, () ->
                new LogicalFileScan(relationId, (ExternalTable) table, qualifier,
                selectedPartitions, operativeSlots, virtualColumns, tableSample, tableSnapshot,
                scanParams, Optional.empty(), Optional.of(getLogicalProperties()), tableAlias,
                cachedOutputs, preloadRelationId, vectorSearch));
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context) {
        return visitor.visitLogicalFileScan(this, context);
    }

    @Override
    public boolean equals(Object o) {
        return super.equals(o) && Objects.equals(selectedPartitions, ((LogicalFileScan) o).selectedPartitions)
                && vectorSearch.equals(((LogicalFileScan) o).vectorSearch);
    }

    @Override
    protected boolean hasSameScanState(LogicalCatalogRelation other) {
        if (!Utils.isSameClass(this, other)) {
            return false;
        }
        LogicalFileScan that = (LogicalFileScan) other;
        return Objects.equals(selectedPartitions, that.selectedPartitions)
                && Objects.equals(tableSample, that.tableSample)
                && hasSameSnapshot(tableSnapshot, that.tableSnapshot)
                && hasSameScanParams(scanParams, that.scanParams)
                && vectorSearch.equals(that.vectorSearch);
    }

    @Override
    public List<Slot> computeOutput() {
        if (cachedOutputs.isPresent()) {
            return cachedOutputs.get();
        }

        if (table instanceof PluginDrivenExternalTable) {
            // SPI-driven tables: schema is fetched via ConnectorMetadata.getTableSchema()
            // (see PluginDrivenExternalTable.initSchema). Use getFullSchema() so any
            // hidden/metadata columns the connector exposes are reachable.
            return computePluginDrivenOutput();
        }
        return super.computeOutput();
    }

    private List<Slot> computePluginDrivenOutput() {
        IdGenerator<ExprId> exprIdGenerator = StatementScopeIdGenerator.getExprIdGenerator();
        Builder<Slot> slots = ImmutableList.builder();
        pluginDrivenSchemaAtThisVersion()
                .stream()
                .map(col -> SlotReference.fromColumn(exprIdGenerator.getNextId(), table, col, qualified()))
                .forEach(slots::add);
        for (NamedExpression virtualColumn : virtualColumns) {
            slots.add(virtualColumn.toSlot());
        }
        return slots.build();
    }

    /**
     * The plugin table's schema AS OF THIS reference's own version. {@code tableSnapshot}/{@code scanParams}
     * are final fields set in the ctor, so they are available even though {@code computeOutput()} is
     * evaluated lazily ({@code AbstractPlan.logicalPropertiesSupplier}) -- and the version-aware lookup is
     * key-exact, so the answer does not depend on how many versions the statement pins or on when this runs.
     * The version-BLIND {@code getFullSchema()} would degrade to LATEST once this table is pinned at two
     * versions (e.g. {@code t@tag(a) JOIN t@tag(b)}), binding a schema NO reference asked for and making the
     * scan-time guard fire on a column the query never referenced.
     */
    private List<Column> pluginDrivenSchemaAtThisVersion() {
        if (table instanceof PluginDrivenSysExternalTable) {
            // A SYSTEM table resolves its own pin: it is not an MvccTable, and BindRelation returns from
            // handleMetaTable BEFORE loadSnapshots, so the context lookup is empty by construction and the
            // schema would silently degrade to LATEST -- binding a since-renamed column as missing and a
            // since-retyped one at the WRONG TYPE, while the scan reads the pinned snapshot. The pin is
            // resolved off the SOURCE table and memoized there, so this and the scan node share one answer.
            return ((PluginDrivenSysExternalTable) table).getFullSchemaAt(tableSnapshot, scanParams);
        }
        return getTable().getFullSchema(MvccUtil.getSnapshotFromContext(table, tableSnapshot, scanParams));
    }

    @Override
    public List<Slot> computeAsteriskOutput() {
        return super.computeAsteriskOutput();
    }

    @Override
    public boolean supportPruneNestedColumn() {
        ExternalTable table = getTable();
        if (vectorSearch.isPresent()) {
            return false;
        }
        if (table instanceof PluginDrivenMvccExternalTable) {
            return ((PluginDrivenMvccExternalTable) table).supportsNestedColumnPrune(
                    MvccUtil.getSnapshotFromContext(table, tableSnapshot, scanParams));
        }
        if (table instanceof PluginDrivenExternalTable) {
            // Post-flip plugin-driven tables (e.g. iceberg as PluginDrivenMvccExternalTable) declare
            // nested-column prune via ConnectorCapability; the legacy exact-class IcebergExternalTable arm
            // below is dead for them. Field ids are NOT required here: a connector addressed by name
            // (paimon, fluss) declares SUPPORTS_NESTED_COLUMN_PRUNE alone, and only the separate
            // SUPPORTS_FIELD_ID_ACCESS_PATH lets SlotTypeReplacer rewrite the paths to ids.
            return ((PluginDrivenExternalTable) table).supportsNestedColumnPrune();
        }
        return false;
    }

    private boolean hasSameSnapshot(Optional<TableSnapshot> left, Optional<TableSnapshot> right) {
        if (!left.isPresent() || !right.isPresent()) {
            return left.isPresent() == right.isPresent();
        }
        return left.get().getType() == right.get().getType()
                && Objects.equals(left.get().getValue(), right.get().getValue());
    }

    private boolean hasSameScanParams(Optional<TableScanParams> left, Optional<TableScanParams> right) {
        if (!left.isPresent() || !right.isPresent()) {
            return left.isPresent() == right.isPresent();
        }
        return Objects.equals(left.get().getParamType(), right.get().getParamType())
                && Objects.equals(left.get().getMapParams(), right.get().getMapParams())
                && Objects.equals(left.get().getListParams(), right.get().getListParams());
    }

    /**
     * SelectedPartitions contains the selected partitions and the total partition number.
     * Mainly for hive table partition pruning.
     */
    public static class SelectedPartitions {
        /** Materialization state for the partition selection. */
        public enum State {
            NOT_PRUNED,
            DEFERRED,
            MATERIALIZED,
            NATIVE
        }

        public static final long UNKNOWN_TOTAL_PARTITION_NUM = -1L;

        // NOT_PRUNED means the Nereids planner does not handle the partition pruning.
        // This can be treated as the initial value of SelectedPartitions.
        // Or used to indicate that the partition pruning is not processed.
        public static SelectedPartitions NOT_PRUNED = new SelectedPartitions(0, ImmutableMap.of(), false, false,
                Optional.empty(), State.NOT_PRUNED);
        // DEFERRED_PARTITION_PRUNING means a connector will materialize the partition view after Nereids has
        // supplied a predicate. It must stay distinct from NOT_PRUNED because PluginDrivenScanNode preserves
        // batch split generation for a no-predicate full scan by materializing this state before dispatch.
        public static SelectedPartitions DEFERRED_PARTITION_PRUNING = new SelectedPartitions(
                UNKNOWN_TOTAL_PARTITION_NUM, ImmutableMap.of(), false, false, Optional.empty(), State.DEFERRED);
        /** Connector-owned file planning; an unknown universe, never an empty pruned selection. */
        public static final SelectedPartitions NATIVE = new SelectedPartitions(
                UNKNOWN_TOTAL_PARTITION_NUM, ImmutableMap.of(), false, false, Optional.empty(), State.NATIVE);
        /**
         * total partition number
         */
        public final long totalPartitionNum;
        /**
         * partition name -> partition item
         */
        public final Map<String, PartitionItem> selectedPartitions;
        /**
         * true means the result is after partition pruning
         * false means the partition pruning is not processed.
         */
        public final boolean isPruned;

        /**
         * true means the pruning logic found a usable partition predicate.
         */
        public final boolean hasPartitionPredicate;

        /**
         * sorted partition ranges for binary search filtering.
         * Frozen at construction time to ensure consistency with selectedPartitions.
         * Empty if binary search is not applicable (e.g., default partition only).
         */
        public final Optional<SortedPartitionRanges<String>> sortedPartitionRanges;

        public final State state;

        /**
         * The connector filter application result the logical pruning rule obtained for this scan, carried so
         * the physical scan reuses the SAME handle instead of applying the connector predicate a second time.
         * Two applications can observe different remote generations, which would mix the selected partition
         * names with another handle's partition metadata (the batched split path resolves those names through
         * the handle's own pruned-partition map). Empty unless a connector materialized this view from a
         * predicate.
         *
         * <p>Deliberately excluded from {@link #equals}/{@link #hashCode}: it is an execution detail of this
         * scan, not part of the plan's semantic identity.</p>
         */
        public final Optional<FilterApplicationResult<ConnectorTableHandle>> connectorFilterResult;

        /**
         * The connector predicate represented by {@link #connectorFilterResult}. The physical scan may reuse
         * the result only while its predicate set still equals this expression; a later compensation predicate
         * must remain available for backend evaluation.
         *
         * <p>Deliberately excluded from {@link #equals}/{@link #hashCode}: it is an execution detail of this
         * scan, not part of the plan's semantic identity.</p>
         */
        public final Optional<ConnectorExpression> coveredConnectorFilter;

        /**
         * Constructor for SelectedPartitions.
         */

        public SelectedPartitions(long totalPartitionNum, Map<String, PartitionItem> selectedPartitions,
                boolean isPruned) {
            this(totalPartitionNum, selectedPartitions, isPruned, false, Optional.empty());
        }

        /**
         * Constructor for SelectedPartitions.
         */
        public SelectedPartitions(long totalPartitionNum, Map<String, PartitionItem> selectedPartitions,
                boolean isPruned, boolean hasPartitionPredicate) {
            this(totalPartitionNum, selectedPartitions, isPruned, hasPartitionPredicate, Optional.empty());
        }

        /**
         * Constructor for SelectedPartitions with sorted partition ranges.
         */
        public SelectedPartitions(long totalPartitionNum, Map<String, PartitionItem> selectedPartitions,
                boolean isPruned, boolean hasPartitionPredicate,
                Optional<SortedPartitionRanges<String>> sortedPartitionRanges) {
            this(totalPartitionNum, selectedPartitions, isPruned, hasPartitionPredicate, sortedPartitionRanges,
                    State.MATERIALIZED);
        }

        private SelectedPartitions(long totalPartitionNum, Map<String, PartitionItem> selectedPartitions,
                boolean isPruned, boolean hasPartitionPredicate,
                Optional<SortedPartitionRanges<String>> sortedPartitionRanges, State state) {
            this(totalPartitionNum, selectedPartitions, isPruned, hasPartitionPredicate, sortedPartitionRanges,
                    state, Optional.empty());
        }

        private SelectedPartitions(long totalPartitionNum, Map<String, PartitionItem> selectedPartitions,
                boolean isPruned, boolean hasPartitionPredicate,
                Optional<SortedPartitionRanges<String>> sortedPartitionRanges, State state,
                Optional<FilterApplicationResult<ConnectorTableHandle>> connectorFilterResult) {
            this(totalPartitionNum, selectedPartitions, isPruned, hasPartitionPredicate, sortedPartitionRanges,
                    state, connectorFilterResult, Optional.empty());
        }

        private SelectedPartitions(long totalPartitionNum, Map<String, PartitionItem> selectedPartitions,
                boolean isPruned, boolean hasPartitionPredicate,
                Optional<SortedPartitionRanges<String>> sortedPartitionRanges, State state,
                Optional<FilterApplicationResult<ConnectorTableHandle>> connectorFilterResult,
                Optional<ConnectorExpression> coveredConnectorFilter) {
            this.totalPartitionNum = totalPartitionNum;
            this.selectedPartitions = ImmutableMap.copyOf(Objects.requireNonNull(selectedPartitions,
                    "selectedPartitions is null"));
            this.isPruned = isPruned;
            this.hasPartitionPredicate = hasPartitionPredicate;
            this.sortedPartitionRanges = sortedPartitionRanges;
            this.state = state;
            this.connectorFilterResult = connectorFilterResult;
            this.coveredConnectorFilter = coveredConnectorFilter;
        }

        /**
         * A selection materialized from a connector-filtered partition view, carrying the filter result so the
         * physical scan reuses the exact handle instead of applying the connector predicate again.
         *
         * <p>A named factory rather than a constructor: an {@code Optional<FilterApplicationResult<...>>}
         * parameter would erase to the same signature as the {@code Optional<SortedPartitionRanges<String>>}
         * constructor.</p>
         */
        public static SelectedPartitions connectorFiltered(long totalPartitionNum,
                Map<String, PartitionItem> selectedPartitions, boolean hasPartitionPredicate,
                FilterApplicationResult<ConnectorTableHandle> connectorFilterResult,
                ConnectorExpression coveredConnectorFilter) {
            return new SelectedPartitions(totalPartitionNum, selectedPartitions, true, hasPartitionPredicate,
                    Optional.empty(), State.MATERIALIZED, Optional.of(connectorFilterResult),
                    Optional.of(coveredConnectorFilter));
        }

        /** The connector filter result this selection was materialized from, or empty. */
        public Optional<FilterApplicationResult<ConnectorTableHandle>> getConnectorFilterResult() {
            return connectorFilterResult;
        }

        /** The connector predicate covered by {@link #connectorFilterResult}, or empty. */
        public Optional<ConnectorExpression> getCoveredConnectorFilter() {
            return coveredConnectorFilter;
        }

        public boolean isNotPruned() {
            return state == State.NOT_PRUNED;
        }

        public boolean isDeferredPartitionPruning() {
            return state == State.DEFERRED;
        }

        public boolean isNativePlanning() {
            return state == State.NATIVE;
        }

        /**
         * Return a copy with the specified partition pruning state.
         */
        public SelectedPartitions withPruned(boolean isPruned) {
            if (isNativePlanning() || this.isPruned == isPruned) {
                return this;
            }
            return new SelectedPartitions(totalPartitionNum, selectedPartitions, isPruned,
                    hasPartitionPredicate, sortedPartitionRanges, state,
                    connectorFilterResult, coveredConnectorFilter);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            SelectedPartitions that = (SelectedPartitions) o;
            return state == that.state && isPruned == that.isPruned
                    && hasPartitionPredicate == that.hasPartitionPredicate
                    && Objects.equals(
                    selectedPartitions.keySet(), that.selectedPartitions.keySet())
                    && Objects.equals(
                    sortedPartitionRanges.isPresent(), that.sortedPartitionRanges.isPresent());
        }

        @Override
        public int hashCode() {
            return Objects.hash(selectedPartitions, isPruned, hasPartitionPredicate,
                    sortedPartitionRanges.isPresent(), state);
        }
    }

    @Override
    public LogicalFileScan withOperativeSlots(Collection<Slot> operativeSlots) {
        return AbstractPlan.copyWithSameId(this, () ->
                new LogicalFileScan(relationId, (ExternalTable) table, qualifier,
                selectedPartitions, operativeSlots, virtualColumns, tableSample, tableSnapshot,
                scanParams, groupExpression, Optional.of(getLogicalProperties()), tableAlias,
                cachedOutputs, preloadRelationId, vectorSearch));
    }

    public LogicalFileScan withCachedOutput(List<Slot> cachedOutputs) {
        return AbstractPlan.copyWithSameId(this, () ->
                new LogicalFileScan(relationId, (ExternalTable) table, qualifier,
                selectedPartitions, operativeSlots, virtualColumns, tableSample, tableSnapshot,
                scanParams, groupExpression, Optional.empty(), tableAlias,
                Optional.of(cachedOutputs), preloadRelationId, vectorSearch));
    }

    @Override
    public List<Slot> getOperativeSlots() {
        return operativeSlots;
    }
}
