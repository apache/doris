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

import org.apache.doris.connector.spi.DorisConnectorException;

import io.delta.kernel.Snapshot;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import software.amazon.awssdk.services.glue.model.Column;
import software.amazon.awssdk.services.glue.model.SerDeInfo;
import software.amazon.awssdk.services.glue.model.StorageDescriptor;
import software.amazon.awssdk.services.glue.model.Table;
import software.amazon.awssdk.services.glue.model.TableInput;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/** Builds Glue's Hive-compatible catalog view from the authoritative Delta snapshot. */
final class DeltaLakeGlueTableMetadata {
    private static final Map<String, String> REGISTRATION = Map.of("spark.sql.sources.provider", "delta",
            "table_type", "DELTA", "EXTERNAL", "TRUE");
    private static final String PARQUET = "org.apache.hadoop.hive.ql.io.parquet.";

    private DeltaLakeGlueTableMetadata() {
    }

    static Map<String, String> createParameters(Map<String, String> properties) {
        Map<String, String> result = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        result.putAll(properties);
        REGISTRATION.forEach((name, value) -> {
            String supplied = result.remove(name);
            if (supplied != null && !value.equalsIgnoreCase(supplied)) {
                throw new DorisConnectorException("Cannot override Glue registration parameter " + name);
            }
            result.put(name, value);
        });
        String classification = result.get("classification");
        if (classification != null && !"delta".equalsIgnoreCase(classification)) {
            throw new DorisConnectorException("Cannot override Glue registration parameter classification");
        }
        return result;
    }

    static TableInput create(String name, String path, String comment, Map<String, String> parameters,
            Snapshot snapshot) {
        StorageDescriptor storage = StorageDescriptor.builder().location(path)
                .inputFormat(PARQUET + "MapredParquetInputFormat").outputFormat(PARQUET + "MapredParquetOutputFormat")
                .serdeInfo(SerDeInfo.builder().serializationLibrary(PARQUET + "serde.ParquetHiveSerDe")
                        .parameters(Map.of("path", path, "serialization.format", "1")).build())
                .columns(dataColumns(snapshot)).build();
        return TableInput.builder().name(name).description(comment).tableType("EXTERNAL_TABLE")
                .parameters(parameters).storageDescriptor(storage).partitionKeys(partitionKeys(snapshot)).build();
    }

    static TableInput update(Table previous, Snapshot snapshot) {
        return update(previous, snapshot, Map.of());
    }

    static TableInput update(Table previous, Snapshot snapshot, Map<String, String> oldDeltaProperties) {
        Map<String, String> parameters = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        parameters.putAll(previous.parameters());
        Map<String, String> reserved = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        reserved.putAll(REGISTRATION);
        // Only remove parameters that still match the old Delta value. Glue may own other parameters.
        oldDeltaProperties.forEach((k, v) -> {
            if (!reserved.containsKey(k) && !k.equalsIgnoreCase("classification") && !k.equalsIgnoreCase("location")
                    && !snapshot.getTableProperties().containsKey(k)) {
                parameters.remove(k, v);
            }
        });
        snapshot.getTableProperties().forEach((k, v) -> {
            if (!reserved.containsKey(k) && !k.equalsIgnoreCase("classification") && !k.equalsIgnoreCase("location")) {
                parameters.put(k, v);
            }
        });
        StorageDescriptor storage = previous.storageDescriptor().toBuilder().columns(dataColumns(snapshot)).build();
        return TableInput.builder().name(previous.name()).description(previous.description()).owner(previous.owner())
                .retention(previous.retention()).tableType(previous.tableType()).parameters(parameters)
                .lastAccessTime(previous.lastAccessTime()).lastAnalyzedTime(previous.lastAnalyzedTime())
                .viewOriginalText(previous.viewOriginalText()).viewExpandedText(previous.viewExpandedText())
                .storageDescriptor(storage).partitionKeys(partitionKeys(snapshot)).build();
    }

    private static List<Column> dataColumns(Snapshot snapshot) {
        List<String> partitions = DeltaLakePartitionValues.fields(snapshot).stream()
                .map(StructField::getName).toList();
        return snapshot.getSchema().fields().stream().filter(field -> !partitions.contains(field.getName()))
                .map(DeltaLakeGlueTableMetadata::column).toList();
    }

    private static List<Column> partitionKeys(Snapshot snapshot) {
        return DeltaLakePartitionValues.fields(snapshot).stream()
                .map(DeltaLakeGlueTableMetadata::column).toList();
    }

    private static Column column(StructField field) {
        Column.Builder column = Column.builder().name(field.getName()).type(hiveType(field.getDataType()));
        if (field.getMetadata().contains("comment")) {
            column.comment(field.getMetadata().getString("comment"));
        }
        return column.build();
    }

    private static String hiveType(DataType type) {
        if (type instanceof ArrayType array) {
            return "array<" + hiveType(array.getElementType()) + ">";
        }
        if (type instanceof MapType map) {
            return "map<" + hiveType(map.getKeyType()) + "," + hiveType(map.getValueType()) + ">";
        }
        if (type instanceof StructType struct) {
            return struct.fields().stream()
                    .map(field -> hiveName(field.getName()) + ":" + hiveType(field.getDataType()))
                    .collect(Collectors.joining(",", "struct<", ">"));
        }
        if (type instanceof DecimalType decimal) {
            return "decimal(" + decimal.getPrecision() + "," + decimal.getScale() + ")";
        }
        return switch (DeltaLakeTypeMapping.toConnectorType(type, true, true).getTypeName()) {
            case "BOOLEAN" -> "boolean";
            case "TINYINT" -> "tinyint";
            case "SMALLINT" -> "smallint";
            case "INT" -> "int";
            case "BIGINT" -> "bigint";
            case "FLOAT" -> "float";
            case "DOUBLE" -> "double";
            case "DATE", "DATEV2" -> "date";
            case "TIMESTAMPTZ", "DATETIMEV2" -> "timestamp";
            case "VARBINARY" -> "binary";
            case "STRING", "VARIANT", "VARIANT_COMPUTE_V2" -> "string";
            default -> throw new DorisConnectorException("Unsupported Delta Glue column type: " + type);
        };
    }

    private static String hiveName(String name) {
        return name.matches("[a-zA-Z0-9_]+") ? name : "`" + name.replace("`", "``") + "`";
    }
}
