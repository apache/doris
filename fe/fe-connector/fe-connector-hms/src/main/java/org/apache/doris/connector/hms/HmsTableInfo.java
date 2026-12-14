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

package org.apache.doris.connector.hms;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.DorisConnectorException;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * HMS table metadata DTO using connector-SPI types.
 *
 * <p>Contains all metadata needed by connector plugins to process
 * a Hive-compatible table without depending on fe-core types.</p>
 */
public final class HmsTableInfo {

    public enum RelationKind {
        TABLE,
        HIVE_VIEW,
        ICEBERG_VIEW
    }

    private static final String TABLE_TYPE_PARAMETER = "table_type";
    private static final String METADATA_LOCATION_PARAMETER = "metadata_location";
    private static final String VIRTUAL_VIEW = "VIRTUAL_VIEW";
    private static final String ICEBERG_TABLE = "ICEBERG";
    private static final String ICEBERG_VIEW = "ICEBERG-VIEW";

    private final String dbName;
    private final String tableName;
    private final String owner;
    private final int createTime;
    private final String tableType;
    private final String location;
    private final String inputFormat;
    private final String outputFormat;
    private final String serializationLib;
    private final String viewOriginalText;
    private final String viewExpandedText;
    private final List<ConnectorColumn> columns;
    private final List<ConnectorColumn> partitionKeys;
    private final Map<String, String> partitionKeyHiveTypes;
    private final List<String> bucketCols;
    private final int numBuckets;
    private final Map<String, String> parameters;
    private final Map<String, String> sdParameters;

    private HmsTableInfo(Builder builder) {
        this.dbName = Objects.requireNonNull(builder.dbName, "dbName");
        this.tableName = Objects.requireNonNull(builder.tableName, "tableName");
        this.owner = builder.owner;
        this.createTime = builder.createTime;
        this.tableType = builder.tableType;
        this.location = builder.location;
        this.inputFormat = builder.inputFormat;
        this.outputFormat = builder.outputFormat;
        this.serializationLib = builder.serializationLib;
        this.viewOriginalText = builder.viewOriginalText;
        this.viewExpandedText = builder.viewExpandedText;
        this.columns = builder.columns == null
                ? Collections.emptyList()
                : Collections.unmodifiableList(builder.columns);
        this.partitionKeys = builder.partitionKeys == null
                ? Collections.emptyList()
                : Collections.unmodifiableList(builder.partitionKeys);
        this.partitionKeyHiveTypes = builder.partitionKeyHiveTypes == null
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(builder.partitionKeyHiveTypes);
        this.bucketCols = builder.bucketCols == null
                ? Collections.emptyList()
                : Collections.unmodifiableList(builder.bucketCols);
        this.numBuckets = builder.numBuckets;
        this.parameters = builder.parameters == null
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(builder.parameters);
        this.sdParameters = builder.sdParameters == null
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(builder.sdParameters);
    }

    public String getDbName() {
        return dbName;
    }

    public String getTableName() {
        return tableName;
    }

    /** HMS owner captured with the table generation. */
    public String getOwner() {
        return owner;
    }

    /** HMS creation time, used as the standard metastore table-incarnation signal. */
    public int getCreateTime() {
        return createTime;
    }

    /** e.g. "MANAGED_TABLE", "EXTERNAL_TABLE", "VIRTUAL_VIEW". */
    public String getTableType() {
        return tableType;
    }

    /**
     * Classifies an existing HMS relation. Iceberg's versioned metadata takes precedence over
     * the optional SQL text it mirrors into the HMS record.
     */
    public RelationKind getRelationKind() {
        String marker = parameters.get(TABLE_TYPE_PARAMETER);
        boolean virtualView = VIRTUAL_VIEW.equalsIgnoreCase(tableType);
        if (ICEBERG_VIEW.equalsIgnoreCase(marker)) {
            if (!virtualView) {
                throw new DorisConnectorException("Conflicting HMS types for " + dbName + "." + tableName
                        + ": " + marker + " requires " + VIRTUAL_VIEW + ", found " + tableType);
            }
            String metadataLocation = parameters.get(METADATA_LOCATION_PARAMETER);
            if (metadataLocation == null || metadataLocation.isBlank()) {
                throw new DorisConnectorException("Iceberg view " + dbName + "." + tableName
                        + " has no HMS " + METADATA_LOCATION_PARAMETER);
            }
            return RelationKind.ICEBERG_VIEW;
        }
        if (ICEBERG_TABLE.equalsIgnoreCase(marker)) {
            if (virtualView) {
                throw new DorisConnectorException("Conflicting HMS types for " + dbName + "." + tableName
                        + ": " + VIRTUAL_VIEW + " carries table_type=" + marker);
            }
            return RelationKind.TABLE;
        }
        if (virtualView || viewOriginalText != null || viewExpandedText != null) {
            return RelationKind.HIVE_VIEW;
        }
        return RelationKind.TABLE;
    }

    /**
     * Whether this entry is a traditional Hive view by its markers alone: a {@code VIRTUAL_VIEW} that carries no
     * Iceberg {@code table_type}. Unlike {@link #getRelationKind} it never throws, so that one malformed entry
     * cannot fail a whole listing; {@link #getRelationKind} still validates a relation when it is opened or dropped.
     */
    public boolean isMarkedHiveView() {
        return isMarkedHiveView(tableType, parameters);
    }

    /** {@link #isMarkedHiveView()} on the raw metastore fields, so a listing need not convert an entry's columns. */
    public static boolean isMarkedHiveView(String tableType, Map<String, String> parameters) {
        String marker = parameters == null ? null : parameters.get(TABLE_TYPE_PARAMETER);
        return VIRTUAL_VIEW.equalsIgnoreCase(tableType)
                && !ICEBERG_VIEW.equalsIgnoreCase(marker) && !ICEBERG_TABLE.equalsIgnoreCase(marker);
    }

    /**
     * Whether the raw metastore fields mark an Iceberg view, by the rule Iceberg's {@code HiveCatalog.listViews}
     * applies: a {@code VIRTUAL_VIEW} whose {@code table_type} is {@code ICEBERG-VIEW}, in any case.
     */
    public static boolean isMarkedIcebergView(String tableType, Map<String, String> parameters) {
        return VIRTUAL_VIEW.equalsIgnoreCase(tableType) && parameters != null
                && ICEBERG_VIEW.equalsIgnoreCase(parameters.get(TABLE_TYPE_PARAMETER));
    }

    public String getLocation() {
        return location;
    }

    public String getInputFormat() {
        return inputFormat;
    }

    public String getOutputFormat() {
        return outputFormat;
    }

    public String getSerializationLib() {
        return serializationLib;
    }

    /**
     * Raw {@code viewOriginalText} of a view ({@code null} for a base table). For a Presto/Trino-authored hive
     * view this carries the {@code "/* Presto View: <base64> *}{@code /"} definition; for a native hive view it
     * is the original CREATE VIEW SQL. Some catalogs also mirror a versioned view representation here.
     */
    public String getViewOriginalText() {
        return viewOriginalText;
    }

    /** Raw {@code viewExpandedText} of a view ({@code null} for a base table); the fully-qualified view SQL. */
    public String getViewExpandedText() {
        return viewExpandedText;
    }

    /** Data columns (excludes partition keys). */
    public List<ConnectorColumn> getColumns() {
        return columns;
    }

    /** Partition key columns. */
    public List<ConnectorColumn> getPartitionKeys() {
        return partitionKeys;
    }

    /** Native Hive type strings for partition keys, before connector type mapping. */
    public Map<String, String> getPartitionKeyHiveTypes() {
        return partitionKeyHiveTypes;
    }

    /** Bucketing columns (empty when the table is not bucketed). */
    public List<String> getBucketCols() {
        return bucketCols;
    }

    /** Bucket count (0 when the table is not bucketed). */
    public int getNumBuckets() {
        return numBuckets;
    }

    public Map<String, String> getParameters() {
        return parameters;
    }

    /** SerDe / StorageDescriptor parameters (field.delim, serialization.format, etc.). */
    public Map<String, String> getSdParameters() {
        return sdParameters;
    }

    @Override
    public String toString() {
        return "HmsTableInfo{" + dbName + "." + tableName
                + ", type=" + tableType + "}";
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Builder for HmsTableInfo.
     */
    public static final class Builder {
        private String dbName;
        private String tableName;
        private String owner;
        private int createTime;
        private String tableType;
        private String location;
        private String inputFormat;
        private String outputFormat;
        private String serializationLib;
        private String viewOriginalText;
        private String viewExpandedText;
        private List<ConnectorColumn> columns;
        private List<ConnectorColumn> partitionKeys;
        private Map<String, String> partitionKeyHiveTypes;
        private List<String> bucketCols;
        private int numBuckets;
        private Map<String, String> parameters;
        private Map<String, String> sdParameters;

        private Builder() {
        }

        public Builder dbName(String val) {
            this.dbName = val;
            return this;
        }

        public Builder tableName(String val) {
            this.tableName = val;
            return this;
        }

        public Builder owner(String val) {
            this.owner = val;
            return this;
        }

        public Builder createTime(int val) {
            this.createTime = val;
            return this;
        }

        public Builder tableType(String val) {
            this.tableType = val;
            return this;
        }

        public Builder location(String val) {
            this.location = val;
            return this;
        }

        public Builder inputFormat(String val) {
            this.inputFormat = val;
            return this;
        }

        public Builder outputFormat(String val) {
            this.outputFormat = val;
            return this;
        }

        public Builder serializationLib(String val) {
            this.serializationLib = val;
            return this;
        }

        public Builder viewOriginalText(String val) {
            this.viewOriginalText = val;
            return this;
        }

        public Builder viewExpandedText(String val) {
            this.viewExpandedText = val;
            return this;
        }

        public Builder columns(List<ConnectorColumn> val) {
            this.columns = val;
            return this;
        }

        public Builder partitionKeys(List<ConnectorColumn> val) {
            this.partitionKeys = val;
            return this;
        }

        public Builder partitionKeyHiveTypes(Map<String, String> val) {
            this.partitionKeyHiveTypes = val;
            return this;
        }

        public Builder bucketCols(List<String> val) {
            this.bucketCols = val;
            return this;
        }

        public Builder numBuckets(int val) {
            this.numBuckets = val;
            return this;
        }

        public Builder parameters(Map<String, String> val) {
            this.parameters = val;
            return this;
        }

        public Builder sdParameters(Map<String, String> val) {
            this.sdParameters = val;
            return this;
        }

        public HmsTableInfo build() {
            return new HmsTableInfo(this);
        }
    }
}
