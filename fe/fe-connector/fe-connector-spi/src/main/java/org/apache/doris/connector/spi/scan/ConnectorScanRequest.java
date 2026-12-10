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

package org.apache.doris.connector.spi.scan;

import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;

import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Everything the engine knows about one scan when it asks a connector to plan it:
 * {@link ConnectorScanPlanProvider#planScan}'s single parameter object.
 *
 * <p><b>Why a parameter object.</b> These fields arrived one at a time, each as another {@code planScan}
 * overload that delegated to the previous one — four in the end, of which only the shortest was abstract. A
 * connector that implemented that abstract method, the obvious thing to do when reading the interface, ended
 * up silently ignoring the row limit, the pruned partition set and the {@code COUNT(*)} signal: everything
 * still worked, just slower, with nothing to point at. There is now one method to implement and one object
 * carrying whatever the engine has; a signal added later becomes a field with a default, and no connector
 * silently loses it.</p>
 *
 * <p>Immutable. The engine builds one per scan; {@link #withRequiredPartitions} makes the batched variant
 * ({@link ConnectorScanPlanProvider#planScanForPartitionBatch}) without copying the rest by hand.</p>
 */
public final class ConnectorScanRequest {

    private final ConnectorTableHandle tableHandle;
    private final List<ConnectorColumnHandle> columns;
    private final Optional<ConnectorExpression> filter;
    private final long limit;
    private final long coarseSplitSize;
    private final Optional<ConnectorVectorSearch> vectorSearch;
    private final List<String> requiredPartitions;
    private final boolean partitionsPrunedToEmpty;
    private final boolean countPushdown;
    private final boolean countStarOnly;
    private final boolean aggregatePushdown;
    private final boolean explainOnly;
    private final Set<String> backendCapabilities;
    private final ConnectorScanContext scanContext;

    private ConnectorScanRequest(ConnectorTableHandle tableHandle, List<ConnectorColumnHandle> columns,
            Optional<ConnectorExpression> filter, long limit, long coarseSplitSize, List<String> requiredPartitions,
            boolean partitionsPrunedToEmpty, boolean countPushdown, boolean countStarOnly,
            boolean aggregatePushdown, boolean explainOnly,
            Set<String> backendCapabilities, ConnectorScanContext scanContext,
            Optional<ConnectorVectorSearch> vectorSearch) {
        this.tableHandle = tableHandle;
        this.columns = columns;
        this.filter = filter;
        this.limit = limit;
        this.coarseSplitSize = coarseSplitSize;
        this.vectorSearch = vectorSearch;
        this.requiredPartitions = requiredPartitions;
        this.partitionsPrunedToEmpty = partitionsPrunedToEmpty;
        this.countPushdown = countPushdown;
        this.countStarOnly = countStarOnly;
        this.aggregatePushdown = aggregatePushdown;
        this.explainOnly = explainOnly;
        this.backendCapabilities = backendCapabilities;
        this.scanContext = scanContext;
    }

    /**
     * Starts a request for {@code tableHandle} reading {@code columns} — the two facts every scan has.
     * Everything else has a default that means "the engine is not asking for anything special".
     */
    public static Builder builder(ConnectorTableHandle tableHandle, List<ConnectorColumnHandle> columns) {
        return new Builder(tableHandle, columns);
    }

    /**
     * The table to scan. Already carries whatever earlier pushdown steps put on it
     * ({@code applyFilter} / {@code applyProjection}, an MVCC snapshot pin, a rewrite-group scope).
     */
    public ConnectorTableHandle getTableHandle() {
        return tableHandle;
    }

    /** The columns to read. */
    public List<ConnectorColumnHandle> getColumns() {
        return columns;
    }

    /** The filter remaining after pushdown, or empty when there is none to push. */
    public Optional<ConnectorExpression> getFilter() {
        return filter;
    }

    public Optional<ConnectorVectorSearch> getVectorSearch() {
        return vectorSearch;
    }

    /** The maximum number of rows to return, or {@code -1} for no limit. */
    public long getLimit() {
        return limit;
    }

    /**
     * FE's coarse byte target for native ranges that support BE refinement, or {@code -1} to keep
     * the connector's existing split policy. Connectors still decide eligibility per range, for
     * example excluding Iceberg delete files. This is a planning hint, not a BE authorization gate.
     */
    public long getCoarseSplitSize() {
        return coarseSplitSize;
    }

    /**
     * The partitions the engine's pruning left, as metastore-rendered spec strings
     * (e.g. {@code "pt=1/region=cn"}); EMPTY means "not pruned — scan every partition".
     *
     * <p>Never means "scan nothing": a predicate that prunes everything away is short-circuited by the engine
     * before the connector is asked, except for a predicate-driven connector
     * ({@link ConnectorScanPlanProvider#ignorePartitionPruneShortCircuit}), which is handed scan-all and
     * re-plans from the filter instead.</p>
     */
    public List<String> getRequiredPartitions() {
        return requiredPartitions;
    }

    /**
     * Whether FE pruning ran over a non-empty live partition universe and selected none of it.
     *
     * <p>This is distinct from an empty {@link #getRequiredPartitions()}, whose long-standing SPI
     * meaning is "not restricted, scan all". Predicate-driven connectors may opt out of the engine's
     * zero-partition short circuit because their own snapshot can contain history outside the live
     * metastore universe; they still need this bit to avoid validating or scanning every live partition
     * that the predicate excluded.</p>
     */
    public boolean isPartitionsPrunedToEmpty() {
        return partitionsPrunedToEmpty;
    }

    /**
     * Whether a no-grouping {@code COUNT(*)} is being pushed into this scan, so BE is already in count mode.
     * A connector that can answer the count from metadata (a per-split precomputed row count) should emit it
     * instead of planning ranges that materialize rows; one that cannot ignores this and plans normally.
     */
    public boolean isCountPushdown() {
        return countPushdown;
    }

    /**
     * Whether this scan needs only row cardinality, with no value predicates left in the engine.
     * Unlike metadata count pushdown, this fact also applies to batched and sampled scans. Tuple
     * carrier columns remain in {@link #getColumns()}; they do not require value interpretation.
     */
    public boolean isCountStarOnly() {
        return countStarOnly;
    }

    /** Whether BE expects a no-grouping aggregate, including COUNT(column) or MIN/MAX. */
    public boolean isAggregatePushdown() {
        return aggregatePushdown;
    }

    /**
     * Whether this plan is being built only to be shown ({@code EXPLAIN}), never run.
     *
     * <p>{@code EXPLAIN} plans a scan for real — that is where its {@code inputSplitNum} comes from — so a
     * connector whose planning has a SIDE EFFECT on the source must read this and take a cheaper route. The
     * ADBC connector is one: asking a driver to partition a query executes that query on the source, and an
     * {@code EXPLAIN} that ran the query it was asked to describe would be a surprise the user cannot see.
     * A connector that only lists files or builds a string ignores this and plans identically either way.</p>
     *
     * <p>It is not permission to plan something DIFFERENT from what would run: whatever is planned here is
     * what {@code EXPLAIN} shows the user, so it must still describe the real scan.</p>
     */
    public boolean isExplainOnly() {
        return explainOnly;
    }

    /** Capabilities shared by every backend eligible to execute this scan. */
    public Set<String> getBackendCapabilities() {
        return backendCapabilities;
    }

    public boolean allBackendsSupport(String capability) {
        return backendCapabilities.contains(capability);
    }

    /** Cancellation and progress shared by all batches of this scan. */
    public ConnectorScanContext getScanContext() {
        return scanContext;
    }

    /** This request with the partition set replaced — the batched scan's per-batch request. */
    public ConnectorScanRequest withRequiredPartitions(List<String> partitions) {
        return new ConnectorScanRequest(tableHandle, columns, filter, limit, coarseSplitSize,
                normalizePartitions(partitions), partitionsPrunedToEmpty, countPushdown, countStarOnly,
                aggregatePushdown, explainOnly,
                backendCapabilities, scanContext, vectorSearch);
    }

    private static List<String> normalizePartitions(List<String> partitions) {
        return partitions == null ? Collections.emptyList() : partitions;
    }

    /** Builds a {@link ConnectorScanRequest}; every setter is optional. */
    public static final class Builder {

        private final ConnectorTableHandle tableHandle;
        private final List<ConnectorColumnHandle> columns;
        private Optional<ConnectorExpression> filter = Optional.empty();
        private long limit = -1;
        private long coarseSplitSize = -1;
        private Optional<ConnectorVectorSearch> vectorSearch = Optional.empty();
        private List<String> requiredPartitions = Collections.emptyList();
        private boolean partitionsPrunedToEmpty;
        private boolean countPushdown;
        private boolean countStarOnly;
        private boolean aggregatePushdown;
        private boolean explainOnly;
        private Set<String> backendCapabilities = Collections.emptySet();
        private ConnectorScanContext scanContext = new ConnectorScanContext();

        private Builder(ConnectorTableHandle tableHandle, List<ConnectorColumnHandle> columns) {
            this.tableHandle = Objects.requireNonNull(tableHandle, "tableHandle");
            this.columns = Objects.requireNonNull(columns, "columns");
        }

        public Builder filter(Optional<ConnectorExpression> filter) {
            this.filter = Objects.requireNonNull(filter, "filter");
            return this;
        }

        public Builder vectorSearch(Optional<ConnectorVectorSearch> vectorSearch) {
            this.vectorSearch = Objects.requireNonNull(vectorSearch, "vectorSearch");
            return this;
        }

        public Builder limit(long limit) {
            this.limit = limit;
            return this;
        }

        public Builder coarseSplitSize(long coarseSplitSize) {
            this.coarseSplitSize = coarseSplitSize;
            return this;
        }

        /** {@code null} is accepted and means the same as empty: not pruned, scan every partition. */
        public Builder requiredPartitions(List<String> requiredPartitions) {
            this.requiredPartitions = normalizePartitions(requiredPartitions);
            return this;
        }

        /** Records a genuine FE prune-to-zero when planning must still reach the connector. */
        public Builder partitionsPrunedToEmpty(boolean partitionsPrunedToEmpty) {
            this.partitionsPrunedToEmpty = partitionsPrunedToEmpty;
            return this;
        }

        public Builder countPushdown(boolean countPushdown) {
            this.countPushdown = countPushdown;
            return this;
        }

        /** Records count-only carrier semantics without enabling metadata aggregation. */
        public Builder countStarOnly(boolean countStarOnly) {
            this.countStarOnly = countStarOnly;
            return this;
        }

        /** Records a no-grouping aggregate that the backend will execute in this scan. */
        public Builder aggregatePushdown(boolean aggregatePushdown) {
            this.aggregatePushdown = aggregatePushdown;
            return this;
        }

        /** Defaults to false: a plan that will be run. */
        public Builder explainOnly(boolean explainOnly) {
            this.explainOnly = explainOnly;
            return this;
        }

        /** Capabilities shared by every backend eligible to execute this scan. */
        public Builder backendCapabilities(Set<String> backendCapabilities) {
            this.backendCapabilities = Collections.unmodifiableSet(
                    new java.util.HashSet<>(Objects.requireNonNull(backendCapabilities, "backendCapabilities")));
            return this;
        }

        public Builder scanContext(ConnectorScanContext scanContext) {
            this.scanContext = Objects.requireNonNull(scanContext, "scanContext");
            return this;
        }

        public ConnectorScanRequest build() {
            return new ConnectorScanRequest(tableHandle, columns, filter, limit, coarseSplitSize,
                    requiredPartitions, partitionsPrunedToEmpty, countPushdown, countStarOnly,
                    aggregatePushdown, explainOnly,
                    backendCapabilities, scanContext, vectorSearch);
        }
    }
}
