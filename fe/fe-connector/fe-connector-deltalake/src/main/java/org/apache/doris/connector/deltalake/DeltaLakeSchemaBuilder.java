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
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.thrift.TColumnType;
import org.apache.doris.thrift.TDeltaLakeColumnMappingMode;
import org.apache.doris.thrift.TDeltaLakeTableSink;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.schema.external.TArrayField;
import org.apache.doris.thrift.schema.external.TField;
import org.apache.doris.thrift.schema.external.TFieldPtr;
import org.apache.doris.thrift.schema.external.TMapField;
import org.apache.doris.thrift.schema.external.TNestedField;
import org.apache.doris.thrift.schema.external.TSchema;
import org.apache.doris.thrift.schema.external.TStructField;

import io.delta.kernel.Snapshot;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.VariantType;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TException;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;

import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

final class DeltaLakeSchemaBuilder {
    static final long TABLE_SCHEMA_ID = 0;
    static final long FILE_SCHEMA_ID = 1;
    private static final String COLUMN_ID = "delta.columnMapping.id";
    private static final String PHYSICAL_NAME = "delta.columnMapping.physicalName";
    private static final String NESTED_IDS = "delta.columnMapping.nested.ids";

    // SHOW CREATE renders this map verbatim. Snapshot configuration can contain arbitrary user
    // properties (including storage tokens); expose Delta table options, never connection properties.
    private static final Set<String> SHOW_TABLE_PROPERTIES = Set.of(
            "delta.appendOnly", "delta.enableChangeDataFeed", "delta.checkpointPolicy",
            "delta.checkpoint.writeStatsAsStruct", "delta.checkpoint.writeStatsAsJson", "delta.enableDeletionVectors",
            "delta.enableTypeWidening", "delta.enableRowTracking", "delta.deletedFileRetentionDuration",
            "delta.checkpointInterval", "delta.logRetentionDuration", "delta.setTransactionRetentionDuration",
            "delta.enableExpiredLogCleanup", "delta.enableInCommitTimestamps", "delta.columnMapping.mode",
            "delta.dataSkippingNumIndexedCols", "delta.dataSkippingStatsColumns", "delta.enableVariantShredding",
            "delta.parquet.compression.codec", "delta.targetFileSize", DeltaLakeIcebergCompat.V2,
            DeltaLakeIcebergCompat.V3, DeltaLakeIcebergCompat.WRITER_V1, DeltaLakeIcebergCompat.WRITER_V3,
            "delta.universalFormat.enabledFormats");

    private DeltaLakeSchemaBuilder() {
    }

    static ConnectorTableSchema build(String table, Snapshot snapshot, DeltaLakeCatalogProperties properties) {
        return build(table, snapshot, properties, null);
    }

    static ConnectorTableSchema build(String table, Snapshot snapshot, DeltaLakeCatalogProperties properties,
            String writeMetadataIdentity) {
        DeltaLakeCollations.checkAccess(snapshot, properties);
        DeltaLakePartitionValues.fields(snapshot);
        List<ConnectorColumn> columns = columns(snapshot, properties.isMapTimestampTz(), properties.isMapVarbinary());
        Map<String, String> tableProperties = new TreeMap<>();
        DeltaLakeCollations.show(snapshot.getSchema(), tableProperties);
        snapshot.getTableProperties().forEach((key, value) -> {
            if (SHOW_TABLE_PROPERTIES.contains(key)) {
                tableProperties.put(key, value);
            }
        });
        // The filesystem resolver owns the table location. SHOW CREATE must be usable at a new name.
        if (!snapshot.getPartitionColumnNames().isEmpty()) {
            tableProperties.put(ConnectorTableSchema.SHOW_PARTITION_CLAUSE_KEY, snapshot.getPartitionColumnNames()
                    .stream().map(name -> "`" + name.replace("`", "``") + "`")
                    .collect(Collectors.joining(", ", "PARTITION BY LIST (", ") ()")));
        }
        snapshot.getClusteringColumnInfos().filter(columnsInfo -> !columnsInfo.isEmpty()).ifPresent(columnsInfo ->
                tableProperties.put(DeltaLakeDdl.CLUSTERING_COLUMNS, columnsInfo.stream()
                        .map(info -> String.join(".", info.getLogicalColumn().getNames()))
                        .collect(Collectors.joining(","))));
        DeltaLakePartitionValues.partitionKeysCsv(snapshot.getPartitionColumnNames())
                .ifPresent(keys -> tableProperties.put(ConnectorTableSchema.PARTITION_COLUMNS_KEY, keys));
        return new ConnectorTableSchema(table, columns, "deltalake", tableProperties,
                Collections.emptySet(), writeMetadataIdentity);
    }

    static List<ConnectorColumn> columns(Snapshot snapshot, boolean mapTimestampTz, boolean mapVarbinary) {
        return columns(snapshot, mapTimestampTz, mapVarbinary, false);
    }

    static List<ConnectorColumn> writeColumns(Snapshot snapshot) {
        // Nereids rejects a cast from a nullable struct child to a required child even when
        // each written value is non-null. Allow it in the expression type and enforce the actual
        // constraints per row in the BE using writeSchema().
        List<ConnectorColumn> columns = columns(snapshot, true, true, true);
        for (int i = 0; i < columns.size(); i++) {
            StructField field = snapshot.getSchema().at(i);
            if (field.getMetadata().contains(DeltaLakeWriteRules.GENERATION)) {
                // The generated value is evaluated over the coerced target row, after initial slot binding.
                columns.set(i, columns.get(i).withDefaultValueSql("NULL"));
            } else if (field.getMetadata().contains(DeltaLakeColumnDefaults.KEY)) {
                columns.set(i, columns.get(i).withDefaultValueSql(DeltaLakeColumnDefaults.forWrite(field)));
            }
        }
        return columns;
    }

    private static List<ConnectorColumn> columns(Snapshot snapshot, boolean mapTimestampTz, boolean mapVarbinary,
            boolean nullableStructFields) {
        List<ConnectorColumn> columns = new ArrayList<>();
        boolean mapped = hasColumnMapping(snapshot);
        for (StructField field : snapshot.getSchema().fields()) {
            String comment = field.getMetadata().contains("comment") ? field.getMetadata().getString("comment") : "";
            // Root names stay remote names, matching partition keys and column handles. The engine
            // owns root-name mapping; only nested field names are normalized by the type mapper.
            ConnectorColumn column = new ConnectorColumn(field.getName(),
                    DeltaLakeTypeMapping.toConnectorType(field.getDataType(),
                            mapTimestampTz, mapVarbinary, nullableStructFields),
                    comment, field.isNullable(), null);
            if (mapped) {
                column = column.withUniqueId(Math.toIntExact(field.getMetadata().getLong(COLUMN_ID)));
            }
            if (field.getDataType() instanceof TimestampType) {
                column = column.withTimeZone();
            }
            columns.add(column);
        }
        return columns;
    }

    static boolean hasColumnMapping(Snapshot snapshot) {
        return columnMappingMode(snapshot) != TDeltaLakeColumnMappingMode.NONE;
    }

    static TDeltaLakeColumnMappingMode columnMappingMode(Snapshot snapshot) {
        return columnMappingMode(snapshot.getTableProperties());
    }

    static TDeltaLakeColumnMappingMode columnMappingMode(Map<String, String> properties) {
        String mode = properties.getOrDefault("delta.columnMapping.mode", "none");
        if ("none".equalsIgnoreCase(mode)) {
            return TDeltaLakeColumnMappingMode.NONE;
        }
        if ("name".equalsIgnoreCase(mode)) {
            return TDeltaLakeColumnMappingMode.NAME;
        }
        if ("id".equalsIgnoreCase(mode)) {
            return TDeltaLakeColumnMappingMode.ID;
        }
        throw new DorisConnectorException("Unknown Delta column mapping mode: " + mode);
    }

    static String encodeMapping(StructType schema, TDeltaLakeColumnMappingMode mode) {
        TFileScanRangeParams carrier = new TFileScanRangeParams();
        carrier.setDeltalakeColumnMappingMode(mode);
        carrier.setCurrentSchemaId(TABLE_SCHEMA_ID);
        carrier.setHistorySchemaInfo(List.of(mappingSchema(schema, false), mappingSchema(schema, true)));
        try {
            byte[] bytes = new TSerializer(new TBinaryProtocol.Factory()).serialize(carrier);
            return Base64.getEncoder().encodeToString(bytes);
        } catch (TException e) {
            throw new DorisConnectorException("Cannot serialize Delta column mapping", e);
        }
    }

    static void applyMapping(TFileScanRangeParams params, String encoded) {
        if (encoded == null) {
            // The none mode sends no schema dictionary and uses the reader's BY_NAME path.
            params.setDeltalakeColumnMappingMode(TDeltaLakeColumnMappingMode.NONE);
            return;
        }
        TFileScanRangeParams carrier = new TFileScanRangeParams();
        try {
            new TDeserializer(new TBinaryProtocol.Factory()).deserialize(carrier, Base64.getDecoder().decode(encoded));
        } catch (TException | IllegalArgumentException e) {
            throw new DorisConnectorException("Cannot deserialize Delta column mapping", e);
        }
        params.setDeltalakeColumnMappingMode(carrier.getDeltalakeColumnMappingMode());
        params.setCurrentSchemaId(carrier.getCurrentSchemaId());
        params.setHistorySchemaInfo(carrier.getHistorySchemaInfo());
    }

    static TSchema mappingSchema(StructType schema, boolean physical) {
        return new ThriftSchema(true, physical, false).build(schema);
    }

    static TSchema writeSchema(StructType schema, TDeltaLakeColumnMappingMode mode) {
        return new ThriftSchema(mode != TDeltaLakeColumnMappingMode.NONE, true, true).build(schema);
    }

    /** V3 rewrites carry the two hidden file fields after the logical row, never as input columns. */
    static void appendTrackingFields(Snapshot base, TDeltaLakeTableSink sink) {
        if (!Boolean.parseBoolean(base.getTableProperties().get(DeltaLakeIcebergCompat.V3))) {
            return;
        }
        TSchema file = sink.getWriteSchema().deepCopy();
        file.getRootField().addToFields(trackingField(sink.getMaterializedRowIdColumnName(),
                DeltaLakeIcebergCompat.ROW_ID));
        file.getRootField().addToFields(trackingField(sink.getMaterializedRowCommitVersionColumnName(),
                DeltaLakeIcebergCompat.ROW_VERSION));
        sink.setWriteSchema(file);
    }

    private static TFieldPtr trackingField(String name, int id) {
        return pointer(new TField().setName(name).setIsOptional(true).setId(id)
                .setType(new TColumnType(TPrimitiveType.BIGINT)));
    }

    private record ThriftSchema(boolean mapped, boolean physical, boolean writing) {
        TSchema build(StructType schema) {
            TSchema result = new TSchema();
            result.setSchemaId(physical ? FILE_SCHEMA_ID : TABLE_SCHEMA_ID);
            result.setRootField(struct(schema));
            return result;
        }

        private TStructField struct(StructType schema) {
            TStructField result = new TStructField();
            result.setFields(new ArrayList<>());
            for (StructField field : schema.fields()) {
                FieldMetadata metadata = field.getMetadata();
                String physicalName = mapped ? metadata.getString(PHYSICAL_NAME) : field.getName();
                TField child = field(field, physical ? physicalName : field.getName().toLowerCase(Locale.ROOT),
                        mapped && metadata.contains(NESTED_IDS) ? metadata.getMetadata(NESTED_IDS)
                                : FieldMetadata.empty(),
                        physicalName);
                if (mapped) {
                    child.setId(Math.toIntExact(metadata.getLong(COLUMN_ID)));
                }
                result.addToFields(pointer(child));
            }
            return result;
        }

        private TField field(StructField field, String name, FieldMetadata nestedIds, String path) {
            TField result = new TField();
            result.setName(name);
            result.setIsOptional(field.isNullable());
            DataType type = field.getDataType();
            if (type instanceof StructType nestedStruct) {
                result.setType(new TColumnType(TPrimitiveType.STRUCT));
                result.setNestedField(TNestedField.struct_field(struct(nestedStruct)));
            } else if (type instanceof ArrayType array) {
                result.setType(new TColumnType(TPrimitiveType.ARRAY));
                TArrayField node = new TArrayField();
                node.setItemField(collectionField(array.getElementField(), nestedIds, path));
                result.setNestedField(TNestedField.array_field(node));
            } else if (type instanceof MapType map) {
                result.setType(new TColumnType(TPrimitiveType.MAP));
                TMapField node = new TMapField();
                node.setKeyField(collectionField(map.getKeyField(), nestedIds, path));
                node.setValueField(collectionField(map.getValueField(), nestedIds, path));
                result.setNestedField(TNestedField.map_field(node));
            } else {
                if (type instanceof VariantType) {
                    result.setType(new TColumnType(TPrimitiveType.VARIANT));
                } else if (writing) {
                    result.setType(writeScalar(type));
                }
                if (type instanceof TimestampType || type instanceof TimestampNTZType) {
                    result.setTimestampIsAdjustedToUtc(type instanceof TimestampType);
                }
            }
            return result;
        }

        private TFieldPtr collectionField(StructField field, FieldMetadata nestedIds, String parentPath) {
            String path = parentPath + "." + field.getName();
            TField result = field(field, field.getName(), nestedIds, path);
            // Delta collection IDs are optional even in id mode. The mapped BE writer requires
            // an explicit wire value; Parquet's -1 sentinel omits the ID from the file footer.
            if (nestedIds.contains(path)) {
                result.setId(Math.toIntExact(nestedIds.getLong(path)));
            } else if (writing && mapped) {
                result.setId(-1);
            }
            return pointer(result);
        }
    }

    private static TColumnType writeScalar(DataType type) {
        if (type instanceof DecimalType decimal) {
            int precision = decimal.getPrecision();
            TPrimitiveType primitive = precision <= 9 ? TPrimitiveType.DECIMAL32
                    : precision <= 18 ? TPrimitiveType.DECIMAL64 : TPrimitiveType.DECIMAL128I;
            TColumnType column = new TColumnType(primitive);
            column.setPrecision(precision);
            column.setScale(decimal.getScale());
            return column;
        }
        String name = DeltaLakeTypeMapping.toConnectorType(type, true, true).getTypeName();
        TColumnType column = new TColumnType(TPrimitiveType.valueOf(name));
        if (type instanceof TimestampType || type instanceof TimestampNTZType) {
            column.setScale(6);
        }
        return column;
    }

    private static TFieldPtr pointer(TField field) {
        TFieldPtr pointer = new TFieldPtr();
        pointer.setFieldPtr(field);
        return pointer;
    }

}
