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

package org.apache.doris.connector.hive;

import org.apache.doris.connector.hms.HmsPartitionBatchStats;
import org.apache.doris.connector.hms.HmsPartitionInfo;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Opaque table handle for a Hive table, carrying the database and table
 * coordinates, detected table format type, and scan-related metadata
 * populated by {@link HiveConnectorMetadata#getTableHandle}.
 *
 * <p>After {@code applyFilter}, a new handle may carry
 * {@link #getPrunedPartitions()} for partition-pruned scans.</p>
 */
public class HiveTableHandle implements ConnectorTableHandle {

    private static final long serialVersionUID = 1L;

    /** Metastore parameter key marking an ACID table insert-only (vs full-ACID). */
    private static final String TRANSACTIONAL_PROPERTIES = "transactional_properties";
    private static final String INSERT_ONLY = "insert_only";

    private final String dbName;
    private final String tableName;
    private final HiveTableType tableType;

    // Scan-related metadata (populated from HmsTableInfo)
    private final String inputFormat;
    private final String serializationLib;
    private final String location;
    private final List<String> partitionKeyNames;
    private final Map<String, String> partitionKeyTypes;
    private final Map<String, String> partitionKeyHiveTypes;
    private final Map<String, String> sdParameters;
    private final Map<String, String> tableParameters;
    // Whether the table's first column is a STRING, precomputed at handle build time (the metastore table is
    // already loaded there). Reproduces legacy HMSExternalTable.firstColumnIsString, consulted ONLY for the
    // OpenX-JSON read_hive_json_in_one_column read-format branch (see HiveFileFormat.detect).
    private final boolean firstColumnIsString;
    // Preserve source CHAR/VARCHAR semantics before generic string types erase their length.
    private final Set<String> avroStringCoercionColumns;

    // Set after applyFilter for partition pruning
    private final List<HmsPartitionInfo> prunedPartitions;
    private final Map<String, HmsPartitionInfo> prunedPartitionsByName;
    private final HmsPartitionBatchStats pruningBatchStats;

    private HiveTableHandle(Builder builder) {
        this.dbName = builder.dbName;
        this.tableName = builder.tableName;
        this.tableType = builder.tableType;
        this.inputFormat = builder.inputFormat;
        this.serializationLib = builder.serializationLib;
        this.location = builder.location;
        this.partitionKeyNames = builder.partitionKeyNames != null
                ? Collections.unmodifiableList(builder.partitionKeyNames)
                : Collections.emptyList();
        this.partitionKeyTypes = builder.partitionKeyTypes != null
                ? Collections.unmodifiableMap(new HashMap<>(builder.partitionKeyTypes))
                : Collections.emptyMap();
        this.partitionKeyHiveTypes = builder.partitionKeyHiveTypes != null
                && !builder.partitionKeyHiveTypes.isEmpty()
                ? Collections.unmodifiableMap(new HashMap<>(builder.partitionKeyHiveTypes))
                : this.partitionKeyTypes;
        this.sdParameters = builder.sdParameters != null
                ? Collections.unmodifiableMap(builder.sdParameters)
                : Collections.emptyMap();
        this.tableParameters = builder.tableParameters != null
                ? Collections.unmodifiableMap(builder.tableParameters)
                : Collections.emptyMap();
        this.firstColumnIsString = builder.firstColumnIsString;
        this.avroStringCoercionColumns = Set.copyOf(builder.avroStringCoercionColumns);
        this.prunedPartitions = builder.prunedPartitions;
        this.prunedPartitionsByName = builder.prunedPartitionsByName != null
                ? Collections.unmodifiableMap(new HashMap<>(builder.prunedPartitionsByName))
                : Collections.emptyMap();
        this.pruningBatchStats = builder.pruningBatchStats;
    }

    /** Legacy constructor for Phase 1 compatibility (metadata-only). */
    public HiveTableHandle(String dbName, String tableName, HiveTableType tableType) {
        this(new Builder(dbName, tableName, tableType));
    }

    public String getDbName() {
        return dbName;
    }

    public String getTableName() {
        return tableName;
    }

    public HiveTableType getTableType() {
        return tableType;
    }

    public String getInputFormat() {
        return inputFormat;
    }

    public String getSerializationLib() {
        return serializationLib;
    }

    public String getLocation() {
        return location;
    }

    public List<String> getPartitionKeyNames() {
        return partitionKeyNames;
    }

    public Map<String, String> getPartitionKeyTypes() {
        return partitionKeyTypes;
    }

    public Map<String, String> getPartitionKeyHiveTypes() {
        return partitionKeyHiveTypes;
    }

    public Map<String, String> getSdParameters() {
        return sdParameters;
    }

    public Map<String, String> getTableParameters() {
        return tableParameters;
    }

    public Set<String> getAvroStringCoercionColumns() {
        return avroStringCoercionColumns;
    }

    /**
     * Whether the table's first column is a {@code STRING}, the gate legacy {@code HMSExternalTable} applies
     * before reading an OpenX-JSON table as a single CSV column under {@code read_hive_json_in_one_column}.
     */
    public boolean isFirstColumnString() {
        return firstColumnIsString;
    }

    /**
     * Whether the metastore parameters mark this table transactional (ACID), replicating Hive's
     * {@code AcidUtils.isTransactionalTable} (case-insensitive {@code "true"} under the
     * {@code transactional} key, with the upper-cased key as a fallback).
     */
    public boolean isTransactional() {
        return isTransactionalTable(tableParameters);
    }

    /**
     * Whether this table is full-ACID (transactional and <b>not</b> insert-only), i.e. its reads must
     * apply row-level deletes from delete-delta directories. Mirrors Hive's
     * {@code AcidUtils.isFullAcidTable}: transactional and {@code transactional_properties} is not
     * {@code insert_only}.
     */
    public boolean isFullAcid() {
        if (!isTransactional()) {
            return false;
        }
        String props = tableParameters.get(TRANSACTIONAL_PROPERTIES);
        return !INSERT_ONLY.equalsIgnoreCase(props);
    }

    private static boolean isTransactionalTable(Map<String, String> tableParameters) {
        if (tableParameters == null) {
            return false;
        }
        String value = tableParameters.get(HiveConnectorMetadata.CREATE_TRANSACTIONAL);
        if (value == null) {
            value = tableParameters.get(
                    HiveConnectorMetadata.CREATE_TRANSACTIONAL.toUpperCase(Locale.ROOT));
        }
        return "true".equalsIgnoreCase(value);
    }

    public List<HmsPartitionInfo> getPrunedPartitions() {
        return prunedPartitions;
    }

    public Map<String, HmsPartitionInfo> getPrunedPartitionsByName() {
        return prunedPartitionsByName;
    }

    public HmsPartitionBatchStats getPruningBatchStats() {
        return pruningBatchStats;
    }

    /** Returns a builder pre-populated with this handle's state, for creating modified copies. */
    public Builder toBuilder() {
        Builder b = new Builder(dbName, tableName, tableType);
        b.inputFormat = this.inputFormat;
        b.serializationLib = this.serializationLib;
        b.location = this.location;
        b.partitionKeyNames = this.partitionKeyNames;
        b.partitionKeyTypes = this.partitionKeyTypes;
        b.partitionKeyHiveTypes = this.partitionKeyHiveTypes;
        b.sdParameters = this.sdParameters;
        b.tableParameters = this.tableParameters;
        b.firstColumnIsString = this.firstColumnIsString;
        b.avroStringCoercionColumns = this.avroStringCoercionColumns;
        b.prunedPartitions = this.prunedPartitions;
        b.prunedPartitionsByName = this.prunedPartitionsByName;
        b.pruningBatchStats = this.pruningBatchStats;
        return b;
    }

    @Override
    public String toString() {
        return "HiveTableHandle{" + dbName + "." + tableName + ", type=" + tableType + "}";
    }

    /**
     * Builder for constructing HiveTableHandle with scan metadata.
     */
    public static final class Builder {
        private final String dbName;
        private final String tableName;
        private final HiveTableType tableType;
        private String inputFormat;
        private String serializationLib;
        private String location;
        private List<String> partitionKeyNames;
        private Map<String, String> partitionKeyTypes;
        private Map<String, String> partitionKeyHiveTypes;
        private Map<String, String> sdParameters;
        private Map<String, String> tableParameters;
        private boolean firstColumnIsString;
        private Set<String> avroStringCoercionColumns = Collections.emptySet();
        private List<HmsPartitionInfo> prunedPartitions;
        private Map<String, HmsPartitionInfo> prunedPartitionsByName;
        private HmsPartitionBatchStats pruningBatchStats;

        public Builder(String dbName, String tableName, HiveTableType tableType) {
            this.dbName = dbName;
            this.tableName = tableName;
            this.tableType = tableType;
        }

        public Builder inputFormat(String val) {
            this.inputFormat = val;
            return this;
        }

        public Builder serializationLib(String val) {
            this.serializationLib = val;
            return this;
        }

        public Builder location(String val) {
            this.location = val;
            return this;
        }

        public Builder partitionKeyNames(List<String> val) {
            this.partitionKeyNames = val;
            return this;
        }

        public Builder partitionKeyTypes(Map<String, String> val) {
            this.partitionKeyTypes = val;
            return this;
        }

        public Builder partitionKeyHiveTypes(Map<String, String> val) {
            this.partitionKeyHiveTypes = val;
            return this;
        }

        public Builder sdParameters(Map<String, String> val) {
            this.sdParameters = val;
            return this;
        }

        public Builder tableParameters(Map<String, String> val) {
            this.tableParameters = val;
            return this;
        }

        public Builder avroStringCoercionColumns(Set<String> val) {
            this.avroStringCoercionColumns = val;
            return this;
        }

        public Builder firstColumnIsString(boolean val) {
            this.firstColumnIsString = val;
            return this;
        }

        public Builder prunedPartitions(List<HmsPartitionInfo> val) {
            this.prunedPartitions = val;
            return this;
        }

        public Builder prunedPartitionsByName(Map<String, HmsPartitionInfo> val) {
            this.prunedPartitionsByName = val;
            return this;
        }

        public Builder pruningBatchStats(HmsPartitionBatchStats val) {
            this.pruningBatchStats = val;
            return this;
        }

        public HiveTableHandle build() {
            return new HiveTableHandle(this);
        }
    }
}
