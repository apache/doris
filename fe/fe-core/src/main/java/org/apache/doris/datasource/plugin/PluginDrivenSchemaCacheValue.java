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

package org.apache.doris.datasource.plugin;

import org.apache.doris.catalog.Column;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.datasource.SchemaCacheValue;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;

/**
 * {@link SchemaCacheValue} for plugin-driven external tables.
 *
 * <p>In addition to the full schema, it caches which columns are partition
 * columns so that {@link PluginDrivenExternalTable#getPartitionColumns()},
 * {@link PluginDrivenExternalTable#isPartitionedTable()} and partition pruning
 * can be served from the schema cache (mirroring {@code MaxComputeSchemaCacheValue}
 * / {@code HMSSchemaCacheValue}) instead of re-fetching the table schema from the
 * connector on every call.</p>
 *
 * <p>Two views of the partition columns are kept:
 * <ul>
 *   <li>{@code partitionColumns} — the Doris {@link Column}s (with the local,
 *       identifier-mapped names) used by {@code getPartitionColumns()} and to derive
 *       partition-column types.</li>
 *   <li>{@code partitionColumnRemoteNames} — the raw remote (e.g. ODPS) partition
 *       column names, aligned by index with {@code partitionColumns}, used to index
 *       the raw-keyed partition-value maps returned by the connector SPI
 *       ({@code ConnectorPartitionInfo.getPartitionValues()}).</li>
 * </ul>
 *
 * <p>It also caches the DISPLAY view of the schema next to the read schema
 * ({@link #getDisplayColumns()}): the same columns with the nullability the source
 * declares rather than the nullability the engine reads them with. Metadata statements
 * use it; everything that executes uses {@link #getSchema()}. See the field comment for
 * why both views are projected together, once per generation.</p>
 */
public class PluginDrivenSchemaCacheValue extends SchemaCacheValue {

    private final List<Column> partitionColumns;
    private final List<String> partitionColumnRemoteNames;
    // The connector's raw table-properties map (e.g. paimon coreOptions: path / file.format /
    // write-only), retained so SHOW CREATE TABLE can render LOCATION + PROPERTIES (D-046). The
    // transient ConnectorTableSchema is not kept on the table, so this is the persisted-via-cache
    // carrier (mirroring how the partition-column views are cached).
    private final Map<String, String> tableProperties;
    // The capabilities the connector declared for THIS table, on top of its connector-wide set. Same
    // rationale as tableProperties: the ConnectorTableSchema is transient, so the schema cache is the
    // carrier. Empty for every connector that does not refine per table.
    private final Set<ConnectorCapability> tableCapabilities;
    private final String writeMetadataIdentity;
    private final ConnectorTableSchema.Delegation delegation;
    // The same columns with the nullability the SOURCE declares (ConnectorColumn.isSourceNullable()) instead
    // of the read nullability, index-aligned with the full schema above. Metadata statements (DESC, SHOW
    // CREATE TABLE, SHOW [FULL] COLUMNS, information_schema.columns, COM_FIELD_LIST) serve THIS view;
    // scans, the optimizer, write binding and the BE descriptor keep serving getSchema(), which stays as
    // nullable as the connector declared it to be read. Projected once per schema generation from the same
    // ConnectorTableSchema, so the two views can never straddle a refresh; entries are shared with the read
    // schema (same Column instance) whenever the connector declares no divergence, and are full copies
    // otherwise. Identical to the read schema for every connector that does not opt in.
    private final List<Column> displayColumns;

    public PluginDrivenSchemaCacheValue(List<Column> schema, List<Column> partitionColumns,
            List<String> partitionColumnRemoteNames) {
        this(schema, partitionColumns, partitionColumnRemoteNames, Collections.emptyMap(),
                Collections.emptySet(), null);
    }

    public PluginDrivenSchemaCacheValue(List<Column> schema, List<Column> partitionColumns,
            List<String> partitionColumnRemoteNames, Map<String, String> tableProperties) {
        this(schema, partitionColumns, partitionColumnRemoteNames, tableProperties, Collections.emptySet(), null);
    }

    public PluginDrivenSchemaCacheValue(List<Column> schema, List<Column> partitionColumns,
            List<String> partitionColumnRemoteNames, Map<String, String> tableProperties,
            Set<ConnectorCapability> tableCapabilities) {
        this(schema, partitionColumns, partitionColumnRemoteNames, tableProperties, tableCapabilities, null);
    }

    public PluginDrivenSchemaCacheValue(List<Column> schema, List<Column> partitionColumns,
            List<String> partitionColumnRemoteNames, Map<String, String> tableProperties,
            Set<ConnectorCapability> tableCapabilities, String writeMetadataIdentity) {
        this(schema, partitionColumns, partitionColumnRemoteNames, tableProperties, tableCapabilities,
                writeMetadataIdentity, schema);
    }

    public PluginDrivenSchemaCacheValue(List<Column> schema, List<Column> partitionColumns,
            List<String> partitionColumnRemoteNames, Map<String, String> tableProperties,
            Set<ConnectorCapability> tableCapabilities, String writeMetadataIdentity,
            List<Column> displayColumns) {
        this(schema, partitionColumns, partitionColumnRemoteNames, tableProperties, tableCapabilities,
                writeMetadataIdentity, displayColumns, null);
    }

    public PluginDrivenSchemaCacheValue(List<Column> schema, List<Column> partitionColumns,
            List<String> partitionColumnRemoteNames, Map<String, String> tableProperties,
            Set<ConnectorCapability> tableCapabilities, String writeMetadataIdentity,
            List<Column> displayColumns, ConnectorTableSchema.Delegation delegation) {
        super(schema);
        this.delegation = delegation;
        this.partitionColumns = partitionColumns;
        this.partitionColumnRemoteNames = partitionColumnRemoteNames;
        this.tableProperties = tableProperties == null ? Collections.emptyMap() : tableProperties;
        this.tableCapabilities = tableCapabilities == null ? Collections.emptySet() : tableCapabilities;
        this.writeMetadataIdentity = writeMetadataIdentity;
        this.displayColumns = displayColumns == null ? schema : displayColumns;
    }

    public List<Column> getPartitionColumns() {
        return partitionColumns;
    }

    public List<String> getPartitionColumnRemoteNames() {
        return partitionColumnRemoteNames;
    }

    public Map<String, String> getTableProperties() {
        return tableProperties;
    }

    public Set<ConnectorCapability> getTableCapabilities() {
        return tableCapabilities;
    }

    public String getDelegatedConnectorType() {
        return delegation == null ? null : delegation.connectorType();
    }

    @Override
    public OptionalLong schemaCacheTtlSecondOverride() {
        return delegation == null ? OptionalLong.empty() : delegation.schemaCacheTtlSecond();
    }

    public String getWriteMetadataIdentity() {
        return writeMetadataIdentity;
    }

    /**
     * The columns as the source declares them, index-aligned with {@link #getSchema()}. Only metadata
     * statements read this; see the field comment for why the two views must come from one generation.
     */
    public List<Column> getDisplayColumns() {
        return displayColumns;
    }

    @Override
    public List<List<Column>> getColumnLists() {
        return Arrays.asList(schema, partitionColumns, displayColumns);
    }
}
