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

package org.apache.doris.connector.spi.mvcc;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Immutable description of a point-in-time snapshot taken from an MVCC-capable
 * external table (Iceberg, Paimon, Hudi, ...).
 *
 * <p>Returned by {@code ConnectorMetadata.beginQuerySnapshot} and friends.
 * Used by the engine as the MVCC pin for all subsequent reads of the same
 * table handle within a query.</p>
 *
 * <p>The snapshot object and its properties stay in FE. Data scans receive a connector-specific handle.
 * For partition_values(), a connector may additionally export the two IDs and an opaque fingerprint
 * so the master FE can restore the same version without receiving arbitrary scan options.</p>
 */
public final class ConnectorMvccSnapshot {

    private final long snapshotId;
    private final UUID tableUuid;
    private final ConnectorSnapshotStatistics statistics;
    private final long schemaId;
    private final Map<String, String> properties;
    private final boolean lastModifiedFreshness;
    private final boolean retainSchema;
    private final String partitionValuesFingerprint;

    private ConnectorMvccSnapshot(Builder b) {
        this.snapshotId = b.snapshotId;
        this.tableUuid = b.tableUuid;
        this.statistics = b.statistics;
        this.schemaId = b.schemaId;
        this.properties = b.properties.isEmpty()
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(new HashMap<>(b.properties));
        this.lastModifiedFreshness = b.lastModifiedFreshness;
        this.retainSchema = b.retainSchema;
        this.partitionValuesFingerprint = b.partitionValuesFingerprint;
    }

    /** Estimates accompany the pin but do not participate in its identity. */
    public ConnectorSnapshotStatistics getStatistics() {
        return statistics;
    }

    /** Stable physical table identity across catalog aliases and snapshots, when the connector supplies it. */
    public Optional<UUID> getTableUuid() {
        return Optional.ofNullable(tableUuid);
    }

    /** Connector-assigned snapshot identifier (e.g. Iceberg snapshot id). */
    public long getSnapshotId() {
        return snapshotId;
    }

    /**
     * Schema version of this snapshot (e.g. paimon schemaId). {@code -1} = unknown
     * &rArr; schema-aware reads fall back to the latest schema.
     */
    public long getSchemaId() {
        return schemaId;
    }

    /**
     * Connector-specific metadata carried alongside the snapshot, read back only by the connector that
     * produced it (in {@code applySnapshot}, and in hudi's synthetic-predicate hook). fe-core never reads
     * these entries and never forwards them anywhere. Unmodifiable, never null.
     */
    public Map<String, String> getProperties() {
        return properties;
    }

    /**
     * Whether this table's MTMV freshness is a last-modified TIMESTAMP rather than a snapshot id. When
     * {@code true} the generic model ({@code PluginDrivenMvccExternalTable}) serves the table/partition MTMV
     * snapshots from {@code ConnectorMetadata.getTableFreshness} / {@code getPartitionFreshnessMillis} (fetched
     * on the MTMV refresh path only); when {@code false} (the default, e.g. paimon/iceberg — a snapshot-id
     * connector) it keeps the snapshot-id / pin-timestamp freshness with NO extra metadata call. The flag rides
     * on the query-begin pin so fe-core reads it off the pin it already holds — a snapshot-id connector pays
     * zero extra round-trips.
     */
    public boolean isLastModifiedFreshness() {
        return lastModifiedFreshness;
    }

    /**
     * Whether FE should materialize and publish this latest pin's schema. A schema ID alone is
     * only a connector coordinate: opting in requires the complete published schema to describe
     * that generation. False by default; explicit time travel retains its existing schema path.
     */
    public boolean isSchemaRetained() {
        return retainSchema;
    }

    /**
     * Opts a query-begin snapshot into versioned partition_values() fetches. The fingerprint must
     * distinguish reused snapshot and schema IDs, be stable across FEs and contain no credentials.
     */
    public Optional<String> getPartitionValuesFingerprint() {
        return Optional.ofNullable(partitionValuesFingerprint);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ConnectorMvccSnapshot)) {
            return false;
        }
        ConnectorMvccSnapshot that = (ConnectorMvccSnapshot) o;
        return snapshotId == that.snapshotId
                && Objects.equals(tableUuid, that.tableUuid)
                && schemaId == that.schemaId
                && retainSchema == that.retainSchema
                && lastModifiedFreshness == that.lastModifiedFreshness
                && Objects.equals(partitionValuesFingerprint, that.partitionValuesFingerprint)
                && properties.equals(that.properties);
    }

    @Override
    public int hashCode() {
        return Objects.hash(snapshotId, schemaId, lastModifiedFreshness, retainSchema, partitionValuesFingerprint,
                tableUuid, properties);
    }

    @Override
    public String toString() {
        return "ConnectorMvccSnapshot{snapshotId=" + snapshotId
                + ", tableUuid=" + tableUuid
                + ", schemaId=" + schemaId
                + ", retainSchema=" + retainSchema
                + ", lastModifiedFreshness=" + lastModifiedFreshness
                + ", properties=" + properties + "}";
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {

        private long snapshotId;
        private UUID tableUuid;
        private ConnectorSnapshotStatistics statistics = ConnectorSnapshotStatistics.EMPTY;
        private long schemaId = -1;
        private final Map<String, String> properties = new HashMap<>();
        private boolean lastModifiedFreshness;
        private boolean retainSchema;
        private String partitionValuesFingerprint;

        public Builder partitionValuesFingerprint(String fingerprint) {
            this.partitionValuesFingerprint = Objects.requireNonNull(fingerprint, "fingerprint");
            return this;
        }

        public Builder statistics(ConnectorSnapshotStatistics statistics) {
            this.statistics = Objects.requireNonNull(statistics, "statistics");
            return this;
        }

        public Builder tableUuid(UUID tableUuid) {
            this.tableUuid = tableUuid;
            return this;
        }

        public Builder snapshotId(long snapshotId) {
            this.snapshotId = snapshotId;
            return this;
        }

        /** Marks this table's MTMV freshness as last-modified (see {@link #isLastModifiedFreshness()}). */
        public Builder lastModifiedFreshness(boolean lastModifiedFreshness) {
            this.lastModifiedFreshness = lastModifiedFreshness;
            return this;
        }

        /** Opts this latest pin into FE schema publication; see {@link ConnectorMvccSnapshot#isSchemaRetained()}. */
        public Builder retainSchema(boolean retainSchema) {
            this.retainSchema = retainSchema;
            return this;
        }

        public Builder schemaId(long schemaId) {
            this.schemaId = schemaId;
            return this;
        }

        public Builder property(String key, String value) {
            this.properties.put(
                    Objects.requireNonNull(key, "key"),
                    Objects.requireNonNull(value, "value"));
            return this;
        }

        public Builder properties(Map<String, String> properties) {
            this.properties.putAll(Objects.requireNonNull(properties, "properties"));
            return this;
        }

        public ConnectorMvccSnapshot build() {
            return new ConnectorMvccSnapshot(this);
        }
    }
}
