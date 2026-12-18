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

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;

import com.google.common.collect.ImmutableSet;
import com.google.common.hash.Hashing;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Table;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Set;

/**
 * Opaque table handle for an Iceberg table, carrying the database (namespace)
 * and table name coordinates plus an optional MVCC / time-travel pin (T07).
 *
 * <p>The pin is threaded in by {@code IcebergConnectorMetadata.applySnapshot} (called by the generic
 * {@code PluginDrivenScanNode} before {@code planScan} / {@code getScanNodeProperties}). It mirrors the
 * paimon connector's {@code PaimonTableHandle} scan options, but iceberg pins via typed carriers — the
 * iceberg SDK applies time-travel through {@code TableScan.useSnapshot(id)} / {@code useRef(name)} rather
 * than a {@code Table.copy(properties)} option map:
 * <ul>
 *   <li>{@code snapshotId} ({@code -1} = no concrete snapshot) — {@code FOR VERSION AS OF <id>} /
 *       {@code FOR TIME AS OF}.</li>
 *   <li>{@code ref} ({@code null} = none) — a tag/branch name; the scan pins by REF ({@code useRef}) so a
 *       later commit to the tag/branch is honored (legacy parity).</li>
 *   <li>{@code schemaId} ({@code -1} = latest) — the schema version AS OF the pin, so the field-id dictionary
 *       and {@code getTableSchema(@snapshot)} read the historical schema.</li>
 *   <li>{@code snapshotResolved} distinguishes an unresolved latest read from a query-begin read that
 *       resolved to an empty table; both have {@code snapshotId=-1}, but only the latter is an MVCC boundary.</li>
 *   <li>{@code resolvedEmptyPartitionStyle} preserves the RANGE eligibility observed with that empty boundary,
 *       so a later partition-spec commit cannot change its metadata view.</li>
 * </ul>
 * The handle is immutable: {@link #withSnapshot} returns a NEW handle (the pin is part of the handle
 * identity, so {@link #equals}/{@link #hashCode}/{@link #toString} include it).
 *
 * <p>A handle may also represent a <b>system table</b> (e.g. {@code t$snapshots}); see
 * {@link #forSystemTable}. For a system handle {@link #sysTableName} is the bare sys-table name (no
 * {@code "$"}) and {@link #isSystemTable()} returns true. Unlike paimon's {@code forSystemTable},
 * the snapshot/ref/schema pin is RETAINED on a system handle because iceberg system tables legally
 * time-travel ({@code t$snapshots FOR VERSION AS OF ...}).
 */
public class IcebergTableHandle implements ConnectorTableHandle {

    private static final long serialVersionUID = 1L;

    /** Numeric sentinel shared by no pin and an explicit empty pin; {@link #snapshotResolved} distinguishes them. */
    private static final long NO_PIN = -1L;

    private final String dbName;
    private final String tableName;
    private final long snapshotId;
    private final String ref;
    private final long schemaId;
    private final String schemaFingerprint;
    private final boolean snapshotResolved;
    private final ConnectorMvccPartitionView.Style resolvedEmptyPartitionStyle;

    /**
     * Bare system-table name (no {@code "$"}), lower-cased by the caller
     * ({@code IcebergConnectorMetadata.getSysTableHandle}), or {@code null} for a normal data-table
     * handle. Non-transient: the JNI sys-table read happens on a DESERIALIZED handle, so a deserialized
     * sys handle must still know it is a sys table (and at which snapshot) — otherwise it would silently
     * read the base data table at the latest version. It is part of the handle identity (a
     * {@code t$snapshots} read is a different table than {@code t}), so {@link #equals}/{@link #hashCode}/
     * {@link #toString} include it.
     */
    private final String sysTableName;

    /**
     * Restricts the scan to ONLY these data files (by their RAW iceberg path, {@code dataFile.path()}), or
     * {@code null} for a normal full scan. Set by the {@code rewrite_data_files} engine driver before each
     * per-group {@code INSERT-SELECT} so the group scans exactly its bin-packed files (WS-REWRITE R2). The key
     * is the raw path the rewrite planner records — NOT the scheme-normalized BE path — so a normalization
     * difference can never silently scope to the wrong files. Part of the handle identity (a scoped scan is a
     * different scan than the full scan), so {@link #equals}/{@link #hashCode}/{@link #toString} include it.
     */
    private final Set<String> rewriteFileScope;

    /**
     * Whether this scan runs under Top-N lazy materialization: the engine-wide synthesized row-id column
     * ({@code __DORIS_GLOBAL_ROWID_COL__}) is present, so BE re-fetches the non-projected columns of the
     * surviving rows by row-id. Threaded in by {@code IcebergConnectorMetadata.applyTopnLazyMaterialization}
     * (called by the generic {@code PluginDrivenScanNode} before {@code getScanNodeProperties}). It forces
     * the field-id schema dictionary to span the FULL schema rather than the pruned scan slots, so a lazily
     * re-fetched column still carries its field-id on a schema-evolved native read (legacy
     * {@code IcebergScanNode.createScanRangeLocations} → {@code initSchemaInfoForAllColumn} parity). Part of
     * the handle identity (it changes the BE-facing dictionary), so {@link #equals}/{@link #hashCode}/
     * {@link #toString} include it.
     */
    private final boolean topnLazyMaterialize;

    public IcebergTableHandle(String dbName, String tableName) {
        this(dbName, tableName, NO_PIN, null, NO_PIN, null, false,
                ConnectorMvccPartitionView.Style.UNPARTITIONED, null, null, false);
    }

    private IcebergTableHandle(String dbName, String tableName, long snapshotId, String ref, long schemaId,
            String schemaFingerprint, boolean snapshotResolved,
            ConnectorMvccPartitionView.Style resolvedEmptyPartitionStyle,
            String sysTableName, Set<String> rewriteFileScope, boolean topnLazyMaterialize) {
        this.dbName = dbName;
        this.tableName = tableName;
        this.snapshotId = snapshotId;
        this.ref = ref;
        this.schemaId = schemaId;
        this.schemaFingerprint = schemaFingerprint;
        this.snapshotResolved = snapshotResolved;
        this.resolvedEmptyPartitionStyle = resolvedEmptyPartitionStyle;
        this.sysTableName = sysTableName;
        this.rewriteFileScope = rewriteFileScope;
        this.topnLazyMaterialize = topnLazyMaterialize;
    }

    /**
     * Builds a system-table handle for {@code db.table$sysName} (e.g. {@code t$snapshots}). Unlike
     * paimon's {@code forSystemTable}, the snapshot/ref/schema pin is RETAINED and threaded straight
     * through: iceberg system tables legally time-travel ({@code FOR VERSION/TIME AS OF}), so a pinned
     * sys read must honor the pin (deviation 1). {@code sysName} is the bare lower-cased name (no
     * {@code "$"}); the caller normalizes it.
     */
    public static IcebergTableHandle forSystemTable(String dbName, String tableName, String sysName,
            long snapshotId, String ref, long schemaId) {
        return forSystemTable(dbName, tableName, sysName, snapshotId, ref, schemaId,
                snapshotId >= 0 || ref != null);
    }

    static IcebergTableHandle forSystemTable(String dbName, String tableName, String sysName,
            long snapshotId, String ref, long schemaId, boolean snapshotResolved) {
        return new IcebergTableHandle(dbName, tableName, snapshotId, ref, schemaId, null,
                snapshotResolved, ConnectorMvccPartitionView.Style.UNPARTITIONED, sysName, null, false);
    }

    public String getDbName() {
        return dbName;
    }

    public String getTableName() {
        return tableName;
    }

    /** The pinned snapshot id, or {@code -1} when no snapshot exists or no snapshot-id pin is present. */
    public long getSnapshotId() {
        return snapshotId;
    }

    /** The pinned tag/branch ref name, or {@code null} when there is no ref pin. */
    public String getRef() {
        return ref;
    }

    /** The pinned schema id, or {@code -1} (latest) when there is no pin. */
    public long getSchemaId() {
        return schemaId;
    }

    Schema requireRewriteSchema(Table table) {
        Schema schema = schemaId < 0 ? table.schema() : table.schemas().get((int) schemaId);
        if (schema == null) {
            throw new DorisConnectorException("Rewrite read schema " + schemaId
                    + " is no longer available for iceberg table " + dbName + "." + tableName);
        }
        validateRewriteSchema(schema);
        return schema;
    }

    void validateRewriteSchema(Schema schema) {
        if (schemaFingerprint != null && !schemaFingerprint.equals(fingerprint(schema))) {
            throw new DorisConnectorException("Iceberg rewrite schema " + schemaId + " changed for table "
                    + dbName + "." + tableName + "; retry the rewrite");
        }
    }

    /** Iceberg may reassign a schema ID after the old schema is no longer retained. */
    static String fingerprint(Schema schema) {
        return Hashing.sha256().hashString(SchemaParser.toJson(schema), StandardCharsets.UTF_8).toString();
    }

    /** Whether query-begin snapshot resolution ran, including an explicitly empty table ({@code -1}). */
    public boolean isSnapshotResolved() {
        return snapshotResolved;
    }

    /** Bare system-table name (no {@code "$"}), or {@code null} for a normal data-table handle. */
    public String getSysTableName() {
        return sysTableName;
    }

    /** Whether this handle represents an iceberg system table (e.g. {@code t$snapshots}). */
    public boolean isSystemTable() {
        return sysTableName != null;
    }

    /** Whether this handle selects an Iceberg snapshot or ref that the scan can apply. */
    public boolean hasSnapshotPin() {
        return snapshotId >= 0 || ref != null;
    }

    /** Whether the pin selects an Iceberg snapshot/ref rather than the explicit empty-table state. */
    public boolean hasSnapshotSelection() {
        return snapshotId >= 0 || ref != null;
    }

    /** Whether snapshot resolution observed a table before its first snapshot was committed. */
    public boolean isResolvedEmptySnapshot() {
        return snapshotResolved && snapshotId < 0 && ref == null;
    }

    boolean hasRewriteSnapshot() {
        return schemaFingerprint != null || isResolvedEmptySnapshot();
    }

    /** Partition style captured atomically with a resolved-empty query-begin snapshot. */
    ConnectorMvccPartitionView.Style getResolvedEmptyPartitionStyle() {
        return resolvedEmptyPartitionStyle;
    }

    /**
     * The rewrite file scope (raw iceberg data-file paths the scan is restricted to), or {@code null} for a
     * normal full scan. See {@link #rewriteFileScope} and {@link #withRewriteFileScope}.
     */
    public Set<String> getRewriteFileScope() {
        return rewriteFileScope;
    }

    /** Whether this scan runs under Top-N lazy materialization (see {@link #topnLazyMaterialize}). */
    public boolean isTopnLazyMaterialize() {
        return topnLazyMaterialize;
    }

    /**
     * Returns a copy of this handle carrying the resolved time-travel pin. Mirrors paimon's
     * {@code PaimonTableHandle.withScanOptions}/{@code withBranch} but with iceberg's typed carriers.
     */
    public IcebergTableHandle withSnapshot(long snapshotId, String ref, long schemaId) {
        return withSnapshot(snapshotId, ref, schemaId, ConnectorMvccPartitionView.Style.UNPARTITIONED, null);
    }

    IcebergTableHandle withSnapshot(long snapshotId, String ref, long schemaId,
            ConnectorMvccPartitionView.Style resolvedEmptyPartitionStyle, String schemaFingerprint) {
        // sysTableName, rewriteFileScope and topnLazyMaterialize are preserved: threading a resolved
        // time-travel pin in must not degrade a sys handle (t$snapshots) into a normal data-table handle,
        // drop a rewrite scope, or drop the lazy-materialization signal.
        // A resolved empty table still needs a marker even though useSnapshot(-1) is invalid.
        return new IcebergTableHandle(dbName, tableName, snapshotId, ref, schemaId, schemaFingerprint, true,
                resolvedEmptyPartitionStyle, sysTableName, rewriteFileScope, topnLazyMaterialize);
    }

    /**
     * Returns a copy of this handle whose scan is restricted to {@code rawDataFilePaths} (the RAW iceberg
     * {@code dataFile.path()} of each file in a {@code rewrite_data_files} bin-packed group). The engine
     * rewrite driver applies this before a group's {@code INSERT-SELECT} so the group scans exactly its files
     * (WS-REWRITE R2). The paths are matched against the raw path the iceberg SDK reports for each enumerated
     * file — never the scheme-normalized BE path — so a normalization difference cannot mis-scope the scan.
     * The other carriers (snapshot/ref/schema/sys) are preserved.
     */
    public IcebergTableHandle withRewriteFileScope(Set<String> rawDataFilePaths) {
        return new IcebergTableHandle(dbName, tableName, snapshotId, ref, schemaId, schemaFingerprint, snapshotResolved,
                resolvedEmptyPartitionStyle, sysTableName, ImmutableSet.copyOf(rawDataFilePaths),
                topnLazyMaterialize);
    }

    /**
     * Returns a copy of this handle marked as a Top-N lazy-materialization scan (see
     * {@link #topnLazyMaterialize}). The other carriers (snapshot/ref/schema/sys/rewriteScope) are preserved.
     */
    public IcebergTableHandle withTopnLazyMaterialize(boolean topnLazyMaterialize) {
        return new IcebergTableHandle(dbName, tableName, snapshotId, ref, schemaId, schemaFingerprint, snapshotResolved,
                resolvedEmptyPartitionStyle, sysTableName, rewriteFileScope, topnLazyMaterialize);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof IcebergTableHandle)) {
            return false;
        }
        IcebergTableHandle that = (IcebergTableHandle) o;
        return snapshotId == that.snapshotId
                && schemaId == that.schemaId
                && snapshotResolved == that.snapshotResolved
                && resolvedEmptyPartitionStyle == that.resolvedEmptyPartitionStyle
                && topnLazyMaterialize == that.topnLazyMaterialize
                && Objects.equals(dbName, that.dbName)
                && Objects.equals(tableName, that.tableName)
                && Objects.equals(ref, that.ref)
                && Objects.equals(schemaFingerprint, that.schemaFingerprint)
                && Objects.equals(sysTableName, that.sysTableName)
                && Objects.equals(rewriteFileScope, that.rewriteFileScope);
    }

    @Override
    public int hashCode() {
        return Objects.hash(dbName, tableName, snapshotId, ref, schemaId, schemaFingerprint, snapshotResolved,
                resolvedEmptyPartitionStyle, sysTableName, rewriteFileScope, topnLazyMaterialize);
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("IcebergTableHandle{").append(dbName).append('.').append(tableName);
        if (sysTableName != null) {
            sb.append('$').append(sysTableName);
        }
        if (hasSnapshotPin()) {
            sb.append(", snapshotId=").append(snapshotId).append(", ref=").append(ref)
                    .append(", schemaId=").append(schemaId);
        } else if (snapshotResolved) {
            sb.append(", snapshot=empty");
        }
        if (rewriteFileScope != null) {
            sb.append(", rewriteFileScope=").append(rewriteFileScope.size()).append(" files");
        }
        if (topnLazyMaterialize) {
            sb.append(", topnLazyMaterialize=true");
        }
        return sb.append('}').toString();
    }
}
