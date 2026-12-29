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


package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;
import org.apache.doris.connector.spi.ddl.ConnectorPartitionField;
import org.apache.doris.connector.spi.ddl.ConnectorPartitionSpec;

import io.delta.kernel.TableManager;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.VariantType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/** Translates an explicit filesystem CREATE request without losing column or layout clauses. */
final class DeltaLakeDdl {
    static final String CLUSTERING_COLUMNS = "delta.clusteringColumns";

    private static final Set<String> BOOLEAN_PROPERTIES = Set.of(
            "delta.appendonly", "delta.enablechangedatafeed", "delta.checkpoint.writestatsasstruct",
            "delta.checkpoint.writestatsasjson", "delta.enabledeletionvectors", "delta.enabletypewidening",
            "delta.enablerowtracking", "delta.enableexpiredlogcleanup", "delta.enableincommittimestamps",
            "delta.enablevariantshredding", "delta.enableicebergcompatv2", "delta.enableicebergcompatv3",
            "delta.enableicebergwritercompatv1", "delta.enableicebergwritercompatv3");

    private DeltaLakeDdl() {
    }

    static DeltaKernelCompat.CreateResult createTable(Engine engine, String path, ConnectorCreateTableRequest request) {
        CreateSpec spec = createSpec(request, false);
        var builder = TableManager.buildCreateTableTransaction(path, spec.schema(), DeltaKernelCompat.ENGINE_INFO);
        return DeltaKernelCompat.createTable(engine, path, builder, spec.layout(), spec.properties(),
                request.getComment(), DeltaLakeCatalogType.FILESYSTEM, DeltaKernelCompat.filesystemCommitSource(path),
                spec.columnMetadata());
    }

    record CreateSpec(StructType schema, DataLayoutSpec layout, Map<String, String> properties,
            Map<String, FieldMetadata> columnMetadata) {
    }

    static CreateSpec createSpec(ConnectorCreateTableRequest request, boolean allowLocation) {
        if (request.getColumns().isEmpty()) {
            throw new DorisConnectorException("Delta Lake CREATE TABLE requires at least one column");
        }
        if (request.getBucketSpec() != null || !request.getSortOrder().isEmpty()) {
            throw new DorisConnectorException("Bucketing and ORDER BY are not supported for Delta Lake CREATE TABLE");
        }
        List<StructField> fields = new ArrayList<>();
        Map<String, StructField> byName = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, FieldMetadata> columnMetadata = new LinkedHashMap<>();
        Map<String, String> generated = new LinkedHashMap<>(request.getGeneratedColumns());
        for (ConnectorColumn column : request.getColumns()) {
            StructField field = toField(column);
            String expression = generated.remove(field.getName());
            if (expression != null) {
                if (expression.isBlank() || column.getDefaultValue() != null || column.getDefaultValueSql() != null
                        || field.getDataType().isNested() || field.getDataType() instanceof VariantType) {
                    throw new DorisConnectorException("Invalid generated Delta Lake column " + field.getName());
                }
                columnMetadata.put(field.getName(),
                        FieldMetadata.builder().putString(DeltaLakeWriteRules.GENERATION, expression).build());
            } else if (column.getDefaultValue() != null || column.getDefaultValueSql() != null) {
                String sql = column.getDefaultValue() == null ? "NULL"
                        : DeltaLakeColumnDefaults.fromDdl(field, column.getDefaultValue());
                columnMetadata.put(field.getName(),
                        FieldMetadata.builder().putString(DeltaLakeColumnDefaults.KEY, sql).build());
            }
            if (byName.put(field.getName(), field) != null) {
                throw new DorisConnectorException("Duplicate Delta Lake column: " + field.getName());
            }
            fields.add(field);
        }
        if (!generated.isEmpty()) {
            throw new DorisConnectorException("Unknown generated Delta Lake columns: " + generated.keySet());
        }
        Map<String, String> supplied = new LinkedHashMap<>(request.getProperties());
        if (allowLocation) {
            supplied.keySet().removeIf("location"::equalsIgnoreCase);
        }
        Map<String, String> properties = validatedProperties(supplied, true);
        String clustering = properties.remove(CLUSTERING_COLUMNS);
        DataLayoutSpec layout = DataLayoutSpec.noDataLayout();
        ConnectorPartitionSpec spec = request.getPartitionSpec();
        if (clustering != null) {
            if (spec != null) {
                throw new DorisConnectorException("Delta Lake clustering requires columns and excludes PARTITION BY");
            }
            layout = DataLayoutSpec.clustered(layoutColumns(clusteringNames(clustering), byName));
        } else if (spec != null) {
            if (spec.hasExplicitPartitionValues() || (spec.getStyle() != ConnectorPartitionSpec.Style.IDENTITY
                    && spec.getStyle() != ConnectorPartitionSpec.Style.LIST)) {
                throw new DorisConnectorException("Delta Lake supports only identity partition columns "
                        + "without explicit partition values");
            }
            List<String> names = new ArrayList<>();
            for (ConnectorPartitionField field : spec.getFields()) {
                if (!"identity".equalsIgnoreCase(field.getTransform()) || !field.getTransformArgs().isEmpty()) {
                    throw new DorisConnectorException("Unsupported Delta Lake partition transform: " + field);
                }
                names.add(field.getColumnName());
            }
            layout = DataLayoutSpec.partitioned(layoutColumns(names, byName));
        }
        return new CreateSpec(new StructType(fields), layout, properties, columnMetadata);
    }

    static StructField toField(ConnectorColumn column) {
        if (column.isAggregated() || column.isAutoInc() || column.getDefaultValueSql() != null
                && (!column.isNullable() || !"NULL".equals(column.getDefaultValueSql()))) {
            throw new DorisConnectorException("Delta Lake column " + column.getName()
                    + " does not support aggregation, AUTO_INCREMENT or a write-time default expression");
        }
        return DeltaLakeTypeMapping.toDeltaField(column.getName(), column.getType(),
                column.isNullable(), column.getComment());
    }

    static Map<String, String> validatedProperties(Map<String, String> properties) {
        return validatedProperties(properties, false);
    }

    private static Map<String, String> validatedProperties(Map<String, String> properties, boolean creating) {
        Map<String, String> result = new LinkedHashMap<>();
        Set<String> seen = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (entry.getKey() == null || entry.getValue() == null) {
                throw new DorisConnectorException("Delta Lake table property names and values must be non-null");
            }
            if (!seen.add(entry.getKey())) {
                throw new DorisConnectorException("Duplicate Delta Lake table property: " + entry.getKey());
            }
            if (creating && CLUSTERING_COLUMNS.equalsIgnoreCase(entry.getKey())) {
                result.put(CLUSTERING_COLUMNS, entry.getValue());
                continue;
            }
            String key = entry.getKey().toLowerCase(Locale.ROOT);
            if ("location".equals(key) || CLUSTERING_COLUMNS.equalsIgnoreCase(key)
                    || "delta.columnmapping.maxcolumnid".equals(key)
                    || key.startsWith("delta.incommittimestampenablement")
                    || key.startsWith("delta.rowtracking.materialized") || key.startsWith("io.unitycatalog.")
                    || key.startsWith("__internal.")) {
                throw new DorisConnectorException("Cannot set reserved Delta Lake table property: " + entry.getKey());
            }
            if (key.startsWith("delta.constraints.")) {
                throw new DorisConnectorException("Unsupported Delta Lake writer feature checkConstraints: "
                        + entry.getKey());
            }
            String property = entry.getKey();
            if (key.startsWith("delta.feature.")) {
                property = "delta.feature." + DeltaLakeWriterFeatureCheck.filesystemFeature(
                        property.substring("delta.feature.".length()));
            }
            if (BOOLEAN_PROPERTIES.contains(key) && !"true".equalsIgnoreCase(entry.getValue())
                    && !"false".equalsIgnoreCase(entry.getValue())) {
                throw new DorisConnectorException("Expected true or false for Delta Lake property " + property);
            }
            result.put(property, entry.getValue());
        }
        return result;
    }

    static String clusteringIdentifier(String name) {
        return name.codePoints().allMatch(c -> Character.isLetterOrDigit(c) || c == '_')
                ? name : "`" + name.replace("`", "``") + "`";
    }

    static List<String> clusteringNames(String value) {
        if (!value.contains("`")) {
            return Arrays.stream(value.split(",", -1)).map(String::trim).toList();
        }
        return DeltaLakeWriteSchema.parseColumns(value, CLUSTERING_COLUMNS).stream().map(column -> {
            if (column.getNames().length != 1) {
                throw new DorisConnectorException("Delta clustering requires top-level columns");
            }
            return column.getNames()[0];
        }).toList();
    }

    static List<Column> layoutColumns(List<String> names, Map<String, StructField> schema) {
        if (names.isEmpty()) {
            throw new DorisConnectorException("Delta Lake data layout requires at least one column");
        }
        List<Column> columns = new ArrayList<>();
        Set<String> seen = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (String name : names) {
            StructField field = schema.get(name);
            if (field == null || !seen.add(name)) {
                throw new DorisConnectorException("Unknown or repeated Delta Lake layout column: " + name);
            }
            DataType type = field.getDataType();
            if (type instanceof ArrayType || type instanceof MapType || type instanceof StructType
                    || type instanceof VariantType) {
                throw new DorisConnectorException("Unsupported Delta layout column type for " + name + ": " + type);
            }
            columns.add(new Column(field.getName()));
        }
        return columns;
    }
}
