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
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.GeographyType;
import io.delta.kernel.types.GeometryType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.VariantType;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.EdgeAlgorithm;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type.Repetition;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** An Iceberg view of Delta's existing field IDs. Never renumber a schema to match its current order. */
final class DeltaLakeIcebergSchema {
    private final Schema schema;
    private final PartitionSpec spec;
    private final List<StructField> partitions;

    DeltaLakeIcebergSchema(Snapshot snapshot) {
        schema = new Schema(fields(snapshot.getSchema()));
        PartitionSpec.Builder builder = PartitionSpec.builderFor(schema);
        partitions = DeltaLakePartitionValues.fields(snapshot);
        for (StructField field : partitions) {
            builder.identity(field.getName());
        }
        spec = builder.build();
    }

    Schema schema() {
        return schema;
    }

    PartitionSpec spec() {
        return spec;
    }

    PartitionData partition(Map<String, String> raw) {
        // Both Iceberg compatibility versions require column mapping and physical partition keys.
        Map<String, String> normalized = DeltaLakePartitionValues.normalize(
                partitions, true, raw, Optional.empty(), ignored -> { });
        PartitionData data = new PartitionData(spec.partitionType());
        for (int i = 0; i < partitions.size(); i++) {
            StructField field = partitions.get(i);
            Object value = DeltaKernelCompat.normalizedPartitionLiteral(field.getDataType(),
                    normalized.get(field.getName()));
            if (value instanceof Byte || value instanceof Short) {
                value = ((Number) value).intValue();
            } else if (value instanceof byte[] bytes) {
                value = ByteBuffer.wrap(bytes);
            }
            data.set(i, value);
        }
        return data;
    }

    static List<Types.NestedField> fields(StructType struct) {
        List<Types.NestedField> result = new ArrayList<>();
        for (StructField field : struct.fields()) {
            FieldMetadata metadata = field.getMetadata();
            FieldMetadata ids = metadata.contains(DeltaLakeIcebergCompat.NESTED)
                    ? metadata.getMetadata(DeltaLakeIcebergCompat.NESTED) : FieldMetadata.empty();
            Type type = type(field.getDataType(), ids, metadata.getString(DeltaLakeIcebergCompat.PHYSICAL));
            result.add(Types.NestedField.of(Math.toIntExact(metadata.getLong(DeltaLakeIcebergCompat.ID)),
                    field.isNullable(), field.getName(), type, metadata.getString("comment")));
        }
        return result;
    }

    static void validateFile(Snapshot snapshot, GroupType physical) {
        Set<Integer> ids = new HashSet<>();
        for (var field : physical.getFields()) {
            // V2 does not expose row lineage. Delta rewrites can materialize either or both
            // tracking columns by physical name alone. All projected columns still require IDs.
            if (field.getId() == null && isV2TrackingField(snapshot, field)) {
                continue;
            }
            collectIds(field, true, ids);
        }
        validateFields(snapshot.getSchema(), physical, snapshot.getPartitionColumnNames(), ids);
    }

    private static boolean isV2TrackingField(Snapshot snapshot, org.apache.parquet.schema.Type field) {
        if (!Boolean.parseBoolean(snapshot.getTableProperties().get(DeltaLakeIcebergCompat.V2))
                || !DeltaKernelCompat.rowTrackingEnabled(snapshot) || !field.isPrimitive()
                || field.isRepetition(Repetition.REPEATED)
                || field.asPrimitiveType().getPrimitiveTypeName() != PrimitiveTypeName.INT64) {
            return false;
        }
        var tracking = DeltaKernelCompat.rowTrackingColumns(snapshot);
        return field.getName().equals(tracking.id()) || field.getName().equals(tracking.version());
    }

    private static void collectIds(org.apache.parquet.schema.Type field, boolean required, Set<Integer> ids) {
        // Parquet wrapper groups such as list and key_value need no ID. Check every ID that is
        // actually present, including dropped fields and old physical layouts.
        if (field.getId() == null ? required : field.getId().intValue() < 1 || !ids.add(field.getId().intValue())) {
            throw new DorisConnectorException("Missing or duplicate Parquet field ID in Iceberg export: "
                    + field.getName());
        }
        if (!field.isPrimitive()) {
            for (var child : field.asGroupType().getFields()) {
                collectIds(child, false, ids);
            }
        }
    }

    private static void validateFields(StructType schema, GroupType group, List<String> partitions,
            Set<Integer> present) {
        for (StructField field : schema.fields()) {
            FieldMetadata metadata = field.getMetadata();
            String name = metadata.getString(DeltaLakeIcebergCompat.PHYSICAL);
            if (!group.containsField(name)) {
                if (!field.isNullable() || partitions.contains(field.getName())
                        || present.contains(Math.toIntExact(metadata.getLong(DeltaLakeIcebergCompat.ID)))) {
                    throw new DorisConnectorException("Missing materialized Iceberg field " + name);
                }
                // Optional additions do not exist in older data files.
                continue;
            }
            FieldMetadata ids = metadata.contains(DeltaLakeIcebergCompat.NESTED)
                    ? metadata.getMetadata(DeltaLakeIcebergCompat.NESTED) : FieldMetadata.empty();
            validateType(field.getDataType(), group.getType(name), ids, name,
                    metadata.getLong(DeltaLakeIcebergCompat.ID), present);
        }
    }

    private static void validateType(DataType type, org.apache.parquet.schema.Type file,
            FieldMetadata ids, String path, long expectedId, Set<Integer> present) {
        if (file.getId() == null || file.getId().intValue() != expectedId) {
            throw new DorisConnectorException("Incompatible Iceberg field ID for " + path);
        }
        if (type instanceof StructType struct) {
            validateFields(struct, file.asGroupType(), List.of(), present);
        } else if (type instanceof ArrayType array) {
            var item = file.asGroupType().getType(0).asGroupType().getType(0);
            validateType(array.getElementType(), item, ids, path + ".element", ids.getLong(path + ".element"),
                    present);
        } else if (type instanceof MapType map) {
            GroupType entries = file.asGroupType().getType(0).asGroupType();
            validateType(map.getKeyType(), entries.getType(0), ids, path + ".key", ids.getLong(path + ".key"),
                    present);
            validateType(map.getValueType(), entries.getType(1), ids, path + ".value", ids.getLong(path + ".value"),
                    present);
        } else if ((type instanceof TimestampType || type instanceof TimestampNTZType)
                && file.asPrimitiveType().getPrimitiveTypeName() != PrimitiveTypeName.INT64) {
            throw new DorisConnectorException("Iceberg timestamp requires INT64 at " + path);
        }
    }

    private static Type type(DataType type, FieldMetadata nested, String path) {
        if (type instanceof StructType struct) {
            return Types.StructType.of(fields(struct));
        }
        if (type instanceof ArrayType array) {
            String element = path + ".element";
            int id = Math.toIntExact(nested.getLong(element));
            Type child = type(array.getElementType(), nested, element);
            return array.containsNull() ? Types.ListType.ofOptional(id, child) : Types.ListType.ofRequired(id, child);
        }
        if (type instanceof MapType map) {
            int keyId = Math.toIntExact(nested.getLong(path + ".key"));
            int valueId = Math.toIntExact(nested.getLong(path + ".value"));
            Type key = type(map.getKeyType(), nested, path + ".key");
            Type value = type(map.getValueType(), nested, path + ".value");
            return map.isValueContainsNull() ? Types.MapType.ofOptional(keyId, valueId, key, value)
                    : Types.MapType.ofRequired(keyId, valueId, key, value);
        }
        if (type instanceof BooleanType) {
            return Types.BooleanType.get();
        }
        if (type instanceof ByteType || type instanceof ShortType || type instanceof IntegerType) {
            return Types.IntegerType.get();
        }
        if (type instanceof LongType) {
            return Types.LongType.get();
        }
        if (type instanceof FloatType) {
            return Types.FloatType.get();
        }
        if (type instanceof DoubleType) {
            return Types.DoubleType.get();
        }
        if (type instanceof DecimalType decimal) {
            return Types.DecimalType.of(decimal.getPrecision(), decimal.getScale());
        }
        if (type instanceof DateType) {
            return Types.DateType.get();
        }
        if (type instanceof TimestampType) {
            return Types.TimestampType.withZone();
        }
        if (type instanceof TimestampNTZType) {
            return Types.TimestampType.withoutZone();
        }
        if (type instanceof BinaryType) {
            return Types.BinaryType.get();
        }
        if (type instanceof StringType string && string.isUTF8BinaryCollated()) {
            return Types.StringType.get();
        }
        if (type instanceof VariantType) {
            return Types.VariantType.get();
        }
        if (type instanceof GeometryType geometry) {
            return Types.GeometryType.of(geometry.getCRS());
        }
        if (type instanceof GeographyType geography) {
            return Types.GeographyType.of(geography.getCRS(), EdgeAlgorithm.fromName(geography.getAlgorithm()));
        }
        throw new DorisConnectorException("Cannot export Delta field " + path + " to Iceberg: " + type);
    }
}
