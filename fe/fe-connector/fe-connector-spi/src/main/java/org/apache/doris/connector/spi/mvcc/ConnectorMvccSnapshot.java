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

/**
 * Immutable description of a point-in-time snapshot taken from an MVCC-capable
 * external table (Iceberg, Paimon, Hudi, ...).
 *
 * <p>Returned by {@code ConnectorMetadata.beginQuerySnapshot} and friends.
 * Used by the engine as the MVCC pin for all subsequent reads of the same
 * table handle within a query.</p>
 *
 * <p>The pin lives entirely inside FE: this type is not serializable and the engine never places it in a
 * scan range. What reaches BE is whatever the connector itself put there — the engine hands the snapshot back
 * to the connector ({@code ConnectorMetadata.applySnapshot}), the connector weaves the version into its own
 * table handle, and its scan plan provider decides what to emit.</p>
 */
public final class ConnectorMvccSnapshot {

    private final long snapshotId;
    private final long schemaId;
    private final long rowCount;
    private final String statisticsVersion;
    private final Map<String, String> properties;
    private final boolean lastModifiedFreshness;
    private final boolean retainSchema;

    private ConnectorMvccSnapshot(Builder b) {
        this.snapshotId = b.snapshotId;
        this.schemaId = b.schemaId;
        this.rowCount = b.rowCount;
        this.statisticsVersion = b.statisticsVersion;
        this.properties = b.properties.isEmpty()
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(new HashMap<>(b.properties));
        this.lastModifiedFreshness = b.lastModifiedFreshness;
        this.retainSchema = b.retainSchema;
    }

    /** Connector-assigned snapshot identifier (e.g. Iceberg snapshot id). */
    public long getSnapshotId() {
        return snapshotId;
    }

    /** Opaque identity of the table, data and schema read by a column analysis, when available. */
    public Optional<String> getStatisticsVersion() {
        return Optional.ofNullable(statisticsVersion);
    }

    /** Estimated rows in this snapshot before scan predicates, or -1 when unavailable. */
    public long getRowCount() {
        return rowCount;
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
                && schemaId == that.schemaId
                && rowCount == that.rowCount
                && Objects.equals(statisticsVersion, that.statisticsVersion)
                && retainSchema == that.retainSchema
                && lastModifiedFreshness == that.lastModifiedFreshness
                && properties.equals(that.properties);
    }

    @Override
    public int hashCode() {
        return Objects.hash(snapshotId, schemaId, rowCount, statisticsVersion,
                lastModifiedFreshness, retainSchema, properties);
    }

    @Override
    public String toString() {
        return "ConnectorMvccSnapshot{snapshotId=" + snapshotId
                + ", schemaId=" + schemaId
                + ", rowCount=" + rowCount
                + ", statisticsVersion=" + statisticsVersion
                + ", retainSchema=" + retainSchema
                + ", lastModifiedFreshness=" + lastModifiedFreshness
                + ", properties=" + properties + "}";
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {

        private long snapshotId;
        private long schemaId = -1;
        private long rowCount = -1;
        private String statisticsVersion;
        private final Map<String, String> properties = new HashMap<>();
        private boolean lastModifiedFreshness;
        private boolean retainSchema;

        /** Tokens must compare equal only for the same table identity, snapshot and schema. */
        public Builder statisticsVersion(String statisticsVersion) {
            this.statisticsVersion = statisticsVersion;
            return this;
        }

        /** Records the table population from the same snapshot as the pin. */
        public Builder rowCount(long rowCount) {
            this.rowCount = rowCount;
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
