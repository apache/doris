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

package org.apache.doris.connector.spi.write;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;

import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Plans the write (sink) for a connector table: produces the opaque
 * {@link org.apache.doris.thrift.TDataSink} that BE uses to write data.
 *
 * <p>This is the write-side analogue of
 * {@link org.apache.doris.connector.spi.scan.ConnectorScanPlanProvider}. A
 * connector with write capability returns an implementation from
 * {@link org.apache.doris.connector.spi.Connector#getWritePlanProvider()}; the
 * engine calls {@link #planWrite} when translating a physical table sink, then
 * dispatches the resulting Thrift data sink to BE unchanged.</p>
 */
public interface ConnectorWritePlanProvider {

    /**
     * Returns the statement-pinned data columns for a write target.
     *
     * <p>A connector whose remote schema can evolve concurrently may override this method to resolve the
     * target schema once before analysis. The engine uses the returned columns for omitted-column and
     * explicit-DEFAULT expansion and then keeps the same statement scope through sink planning and commit.
     * {@link Optional#empty()} preserves the cached table-schema behavior for connectors that do not need
     * request-scoped write metadata.</p>
     *
     * @param session the current session
     * @param tableHandle the target table handle
     * @param branchName the named write branch, if any
     * @return pinned write columns, or empty to use the table's cached schema
     */
    default Optional<List<ConnectorColumn>> getWriteColumns(ConnectorSession session,
            ConnectorTableHandle tableHandle, Optional<String> branchName) {
        return Optional.empty();
    }

    /**
     * Builds the data sink for the given bound write request.
     *
     * @param session the current session
     * @param handle  the bound write request (target table, columns, overwrite, context)
     * @return a {@link ConnectorSinkPlan} wrapping the Thrift data sink
     */
    ConnectorSinkPlan planWrite(ConnectorSession session, ConnectorWriteHandle handle);

    /**
     * Appends connector-specific EXPLAIN detail for the write (e.g. the generated INSERT SQL,
     * sink dialect, target format). Write-side analogue of the scan provider's
     * {@code appendExplainInfo}: the engine emits the generic plugin-driven sink line, then calls
     * this so the connector can surface its own write details without the engine knowing the
     * sink dialect.
     *
     * <p>This runs when the plan's EXPLAIN string is generated, which is <i>before</i> the write
     * plan is bound (the sink's {@code planWrite} has not run yet for an EXPLAIN). The connector
     * therefore derives the detail from the {@code handle} and may consult the source for metadata
     * (e.g. remote column names). Default: no extra EXPLAIN info.</p>
     *
     * @param output  the EXPLAIN string being built
     * @param prefix  the current indentation prefix
     * @param session the current session (may be consulted for session-scoped write options)
     * @param handle  the write request (target table handle and write columns)
     */
    default void appendExplainInfo(StringBuilder output, String prefix,
            ConnectorSession session, ConnectorWriteHandle handle) {
        // Default: no extra EXPLAIN info
    }

    /**
     * Declares whether the target has a write-side sort order and, if so, its sort columns, in an
     * engine-neutral form. The engine calls this when translating the table sink: for a non-{@code null}
     * result it builds the Thrift {@code TSortInfo} from the columns (resolving each
     * {@link ConnectorWriteSortColumn#getColumnIndex()} against the bound sink output) and threads it
     * back to {@link #planWrite} via {@link ConnectorWriteHandle#getSortInfo()} so the connector can stamp
     * it onto its opaque sink.
     *
     * <p>The {@code null}-vs-list distinction mirrors a source's {@code isSorted()} gate: {@code null}
     * means the target has <b>no</b> write sort order (no {@code TSortInfo}); a non-{@code null} list
     * means it <b>has</b> one — even an empty list, which yields an empty {@code TSortInfo} (a target
     * sorted only by non-resolvable transforms still requests sorted-write semantics). Depends only on
     * the target table (not the bound write), so it takes the {@link ConnectorTableHandle}: at
     * translation time the full write handle is not yet formed. Default: {@code null} — jdbc / maxcompute
     * keep their byte-identical unsorted sink output.</p>
     *
     * @param session     the current session
     * @param tableHandle the target table handle
     * @return the ordered write-sort columns (possibly empty) if the target has a sort order, or
     *         {@code null} if it has none
     */
    default List<ConnectorWriteSortColumn> getWriteSortColumns(ConnectorSession session,
            ConnectorTableHandle tableHandle) {
        return null;
    }

    /**
     * Resolves write-sort positions against the bind-time target schema. Connectors with stable field
     * identities should override this form; the default preserves existing name/ordinal behavior.
     */
    default List<ConnectorWriteSortColumn> getWriteSortColumns(ConnectorSession session,
            ConnectorTableHandle tableHandle, List<ConnectorColumn> boundTargetColumns) {
        return getWriteSortColumns(session, tableHandle);
    }

    /**
     * Returns an opaque identity for metadata that shapes the physical write plan. The engine captures it
     * while binding the sink and returns it through {@link ConnectorWriteHandle}; connectors can reject the
     * write if a later metadata refresh would make that physical plan stale. Default: {@code null} when the
     * connector has no such metadata fence.
     */
    default String getWriteMetadataIdentity(ConnectorSession session, ConnectorTableHandle tableHandle) {
        return null;
    }

    /**
     * Declares the target's write-time partitioning, in an engine-neutral form, so the engine can reproduce
     * the connector's write distribution (the iceberg merge-write {@code DistributionSpecMerge}) without
     * importing the connector's native partition-spec types. The engine resolves each
     * {@link ConnectorWritePartitionField#getSourceColumnName()} to a bound output expr id locally and builds
     * the distribution from the field tuple + {@link ConnectorWritePartitionSpec#getSpecId()}.
     *
     * <p>{@code null} (not an empty spec) means the target is unpartitioned, mirroring the legacy
     * {@code spec().isPartitioned()} gate — the engine then falls back to its non-partitioned merge
     * distribution. Depends only on the target table (not the bound write), so it takes the
     * {@link ConnectorTableHandle}. Default: {@code null} — jdbc / maxcompute / paimon keep their
     * byte-identical non-partitioned write distribution.</p>
     *
     * @param session     the current session
     * @param tableHandle the target table handle
     * @return the current spec id + ordered partition fields if the target is partitioned, or {@code null}
     *         if it is unpartitioned
     */
    default ConnectorWritePartitionSpec getWritePartitioning(ConnectorSession session,
            ConnectorTableHandle tableHandle) {
        return null;
    }

    /**
     * Returns the table's write distribution, or {@code null} to retain the engine's existing generic
     * distribution rules. FE Core treats an external hash function name and its options as opaque values and
     * transports them to BE, but the named function must be registered in the BE build.
     */
    default ConnectorWriteDistribution getWriteDistribution(ConnectorSession session,
            ConnectorTableHandle tableHandle) {
        return null;
    }

    /**
     * Declares the connector's <b>synthetic write columns</b> for the target — request-scoped hidden
     * columns the engine injects into {@code PluginDrivenExternalTable.getFullSchema()} while a write/DML
     * over this table is in flight, in an engine-neutral form. The engine appends these (converted via
     * its {@code ConnectorColumnConverter}) to the table's full schema only when the request signals it
     * (show-hidden, or the synthetic-write-column ctx flag set for this table during row-level DML), so a
     * synthesized DELETE/UPDATE/MERGE plan can bind slots that reference them.
     *
     * <p>These are the per-row write metadata a connector needs for row-level DML — for iceberg the
     * {@code __DORIS_ICEBERG_ROWID_COL__} STRUCT (file_path / row_position / partition_spec_id /
     * partition_data), declared {@link ConnectorColumn#invisible() invisible} so it never surfaces in
     * SELECT/SHOW. Distinct from the connector's <i>always-present</i> hidden columns (e.g. iceberg v3
     * row-lineage), which are declared through the schema SPI and cached: those live in the schema cache,
     * whereas synthetic write columns are request-scoped and must not be cached. Depends only on the
     * target table (not the bound write), so it takes the {@link ConnectorTableHandle}. Default: empty —
     * a connector without synthetic write columns (jdbc / es / paimon / maxcompute) injects nothing,
     * keeping its byte-identical full schema.</p>
     *
     * @param session     the current session
     * @param tableHandle the target table handle
     * @return the synthetic write columns to inject, or an empty list if the target has none
     */
    default List<ConnectorColumn> getSyntheticWriteColumns(ConnectorSession session,
            ConnectorTableHandle tableHandle) {
        return Collections.emptyList();
    }

    /**
     * The write operations this provider can plan, in one place — the single source of truth for a
     * connector's write capability. Replaces the removed {@code ConnectorWriteOps} boolean methods and
     * the removed INSERT-support capability switch. Default: INSERT only (any write provider can at least
     * append). A connector overrides this to add OVERWRITE / DELETE / UPDATE / MERGE / REWRITE. The engine
     * resolves the provider for the target table handle, so a heterogeneous connector may return a provider
     * whose operation set varies by table. Per-table mode constraints stay in
     * {@link org.apache.doris.connector.spi.ConnectorWriteOps#validateRowLevelDmlMode}. A provider
     * advertising DELETE, UPDATE, or MERGE must also declare its {@link #getRowChangeStyle()}.
     */
    default Set<WriteOperation> supportedOperations() {
        return EnumSet.of(WriteOperation.INSERT);
    }

    /**
     * Returns the physical representation of row-level changes planned by this provider.
     * The engine selects this provider per table handle, so a heterogeneous catalog can
     * use different row-level plans for different tables. Connectors that only insert
     * rows retain {@link ConnectorRowChangeStyle#NONE}.
     */
    default ConnectorRowChangeStyle getRowChangeStyle() {
        return ConnectorRowChangeStyle.NONE;
    }

    /**
     * Whether the row-level sink distribution is required for correctness even with optional
     * DML consistency disabled. A writer that replaces a file or its deletion vector needs all
     * positions from that file on one worker, including for an unpartitioned table.
     */
    default boolean requiresRowLevelWriteDistribution() {
        return false;
    }

    /**
     * Whether a position-based MERGE counts ON matches before selecting a WHEN clause.
     * Such a sink consumes matches without an action for cardinality checking and coalesces
     * duplicate hits for a single unconditional matched DELETE. Other sinks only receive actions.
     */
    default boolean requiresMergeMatchTracking() {
        return false;
    }

    /** Whether a MERGE can change target rows for which there is no matching source row. */
    default boolean supportsMergeNotMatchedBySource() {
        return false;
    }

    /**
     * Fail a selected UPDATE or MERGE assignment when its value cannot be converted to the
     * target type, even when the session allows a failed cast to produce NULL. This applies
     * to the assignment boundary, not to explicit casts inside the user's expression.
     */
    default boolean requiresStrictRowLevelAssignments() {
        return false;
    }

    /**
     * Match struct fields by logical name when assigning a value in UPDATE or MERGE.
     * A positional cast could otherwise exchange two fields that happen to have the same type.
     * This does not authorize adding or dropping fields.
     */
    default boolean matchesRowLevelStructFieldsByName() {
        return false;
    }

    /**
     * Bind a MERGE that needs the source schema against the statement's pinned target. The source
     * columns describe same-name assignments eligible for explicit evolution, in source order.
     * A plain star action supplies an empty list and must leave the schema unchanged. Return the
     * complete output schema in write order and retain any changes for the same data transaction.
     * Planning, including EXPLAIN, must not publish metadata. An empty result means unsupported.
     */
    default Optional<List<ConnectorColumn>> getEvolvedMergeColumns(ConnectorSession session,
            ConnectorTableHandle tableHandle, List<ConnectorColumn> sourceColumns) {
        return Optional.empty();
    }

    /**
     * Returns the connector-owned operation-column encoding for {@link ConnectorRowChangeStyle#CHANGELOG}.
     * A provider declaring another row-change style keeps the empty default.
     */
    default Optional<ConnectorChangelogMode> getChangelogMode() {
        return Optional.empty();
    }

    /** Returns the target primary-key columns used to shape changelog DELETE and MERGE plans. */
    default List<String> getRowLevelPrimaryKeyColumns(ConnectorSession session,
            ConnectorTableHandle tableHandle) {
        return Collections.emptyList();
    }

    /** Performs connector-specific validation before a row-level DML plan is synthesized. */
    default void validateRowLevelDml(ConnectorSession session, ConnectorTableHandle tableHandle,
            ConnectorRowLevelDmlRequest request) {
        // Default: no additional validation.
    }

    /**
     * Column names that must not participate in row-level optimistic-conflict predicates.
     * Connectors use this for synthetic row identity and file-position metadata columns.
     */
    default Set<String> getRowLevelWriteConstraintExcludedColumns() {
        return Collections.emptySet();
    }

    /**
     * Stable transaction-label prefix for a row-level operation. The provider selected for
     * the table supplies it so generic engine planning does not embed a connector name.
     */
    default String getRowLevelDmlLabelPrefix(WriteOperation operation) {
        return "connector_" + operation.name().toLowerCase(java.util.Locale.ROOT);
    }

    /** Whether this connector can write into a named table branch ({@code INSERT INTO t@branch(name)}). Default: no. */
    default boolean supportsWriteBranch() {
        return false;
    }

    /**
     * Whether the connector supports multiple concurrent writers (parallel sink instances). Connectors that
     * do not declare this get GATHER (single-writer) distribution. Formerly a static
     * {@code ConnectorCapability} switch; now this per-provider method is the single source of truth.
     * Default: no.
     */
    default boolean requiresParallelWrite() {
        return false;
    }

    /**
     * Whether the connector maps write data columns positionally against the full table schema (so the sink
     * must project rows to full-schema order with unmentioned columns filled). Formerly a static
     * {@code ConnectorCapability} switch; now this per-provider method is the single source of truth.
     * Default: no.
     */
    default boolean requiresFullSchemaWriteOrder() {
        return false;
    }

    /**
     * Whether dynamic-partition writes must be hash-distributed by partition columns and locally sorted by
     * them before the sink (e.g. MaxCompute Storage API). The required shape is "shuffle by the partition
     * columns, then sort locally inside each writer", so every partition's rows end up contiguous in one
     * writer stream. Formerly a static {@code ConnectorCapability}
     * switch; now this per-provider method is the single source of truth. A connector declaring this must
     * also declare {@link #requiresParallelWrite()} and {@link #requiresFullSchemaWriteOrder()}. Default: no.
     */
    default boolean requiresPartitionLocalSort() {
        return false;
    }

    /**
     * Whether dynamic-partition writes must be hash-distributed by partition columns but <b>not</b> locally
     * sorted by them. A hive-style file writer buffers a separate partition writer per partition value, so —
     * unlike {@link #requiresPartitionLocalSort()} (MaxCompute's streaming Storage-API writer, which closes a
     * partition writer as soon as a different partition value appears and therefore needs the rows grouped by a
     * local sort) — the hash distribution alone keeps each partition's rows on one instance and the output file
     * count at ~one-per-partition, with no sort cost. The engine ({@code PhysicalConnectorTableSink}) picks the
     * matching distribution: {@code requiresPartitionLocalSort} ⇒ hash + a local sort <em>after</em> the
     * shuffle, expressed as a plain {@code OrderSpec} (deliberately <b>not</b>
     * {@code MustLocalSortOrderSpec}, which the enforcer reads as "sort before distributing" and therefore
     * turns into distribution + a merging exchange); {@code requiresPartitionHashWrite} ⇒ hash only. A
     * connector sets at most one of the two hash arms; a
     * connector declaring this should also declare {@link #requiresParallelWrite()} +
     * {@link #requiresFullSchemaWriteOrder()}. Default: no.
     */
    default boolean requiresPartitionHashWrite() {
        return false;
    }

    /**
     * Whether the connector's write path consumes the partition value FROM THE ROW, so a static-partition
     * write must materialize the PARTITION-clause literal into the data column instead of NULL-filling it.
     * Two distinct reasons put a connector here: its data files physically retain the partition column
     * (iceberg), or its files strip the column but the BE derives the partition directory from the row value
     * (hive). Connectors that strip the column AND refill it from an out-of-band static-partition spec
     * (maxcompute) return {@code false} and keep the NULL fill. Formerly a static {@code ConnectorCapability}
     * switch; now this per-provider method is the single source of truth. Default: no.
     */
    default boolean requiresMaterializeStaticPartitionValues() {
        return false;
    }
}
