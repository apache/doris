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

import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/** Delta/Iceberg shared-file invariants that must hold before any writer opens a file. */
final class DeltaLakeIcebergCompat {
    static final String V2 = "delta.enableIcebergCompatV2";
    static final String V3 = "delta.enableIcebergCompatV3";
    static final String WRITER_V1 = "delta.enableIcebergWriterCompatV1";
    static final String WRITER_V3 = "delta.enableIcebergWriterCompatV3";
    static final String ID = "delta.columnMapping.id";
    static final String PHYSICAL = "delta.columnMapping.physicalName";
    static final String NESTED = "delta.columnMapping.nested.ids";
    static final int ROW_ID = 2147483540;
    static final int ROW_VERSION = 2147483539;
    private static final Set<String> FEATURES = Set.of("icebergCompatV2", "icebergCompatV3",
            "icebergWriterCompatV1", "icebergWriterCompatV3");

    private DeltaLakeIcebergCompat() {
    }

    static boolean active(Map<String, String> properties) {
        return Boolean.parseBoolean(properties.get(V2)) || Boolean.parseBoolean(properties.get(V3));
    }

    static void validateProtocol(int version, Set<String> features, Map<String, String> properties) {
        for (String feature : FEATURES) {
            if (features.contains(feature) && (version != 7 || !features.contains("columnMapping"))) {
                throw new DorisConnectorException("Delta Lake " + feature + " requires columnMapping and writer 7");
            }
        }
        if (features.contains("icebergWriterCompatV1") && !features.contains("icebergCompatV2")
                || features.contains("icebergWriterCompatV3") && !features.contains("icebergCompatV3")
                || features.contains("icebergCompatV3") && !features.contains("rowTracking")) {
            throw new DorisConnectorException("Missing Delta Lake Iceberg feature dependencies: " + features);
        }
        if (Boolean.parseBoolean(properties.get(WRITER_V1)) && !Boolean.parseBoolean(properties.get(V2))
                || Boolean.parseBoolean(properties.get(WRITER_V3)) && !Boolean.parseBoolean(properties.get(V3))) {
            throw new DorisConnectorException("Iceberg writer compatibility requires the corresponding enabled "
                    + "icebergCompatV2 or icebergCompatV3 table property");
        }
    }

    static void validateMapKeys(StructType current, StructType updated, Map<String, String> properties) {
        if (!Boolean.parseBoolean(properties.get(WRITER_V1)) && !Boolean.parseBoolean(properties.get(WRITER_V3))) {
            return;
        }
        Map<String, DataType> previous = new HashMap<>();
        collectMaps(current, "", previous);
        Map<String, DataType> next = new HashMap<>();
        collectMaps(updated, "", next);
        previous.forEach((id, type) -> {
            if (next.containsKey(id) && !next.get(id).equals(type)) {
                throw new DorisConnectorException("Cannot evolve an Iceberg map key at field ID " + id);
            }
        });
    }

    private static void collectMaps(DataType type, String path, Map<String, DataType> keys) {
        if (type instanceof StructType struct) {
            for (StructField field : struct.fields()) {
                collectMaps(field.getDataType(), field.getMetadata().getLong(ID).toString(), keys);
            }
        } else if (type instanceof ArrayType array) {
            collectMaps(array.getElementType(), path + ".element", keys);
        } else if (type instanceof MapType map) {
            // The nearest mapped ancestor owns the key and value IDs. The parent struct field ID is
            // stable across renames and reorders, including arrays wrapped around this map.
            keys.put(path, map.getKeyType());
            collectMaps(map.getValueType(), path + ".value", keys);
        }
    }

    static void validateMapping(StructType schema, Map<String, String> properties) {
        long limit = Long.parseLong(properties.getOrDefault("delta.columnMapping.maxColumnId", "0"));
        // Iceberg reserves the highest 200 positive IDs for metadata fields.
        if (limit < 1 || limit > Integer.MAX_VALUE - 200L) {
            throw new DorisConnectorException("Invalid Iceberg-compatible Delta maxColumnId: " + limit);
        }
        validateStruct(schema, limit, new HashSet<>());
    }

    private static void validateStruct(StructType schema, long limit, Set<Long> used) {
        Set<String> names = new HashSet<>();
        for (StructField field : schema.fields()) {
            FieldMetadata metadata = field.getMetadata();
            String physical = metadata.getString(PHYSICAL);
            if (physical == null || physical.isEmpty() || !names.add(physical)) {
                throw new DorisConnectorException("Missing or duplicate Delta physical name for " + field.getName());
            }
            claim(metadata.get(ID), field.getName(), limit, used);
            FieldMetadata nested = metadata.contains(NESTED) ? metadata.getMetadata(NESTED) : FieldMetadata.empty();
            validateType(field.getDataType(), nested, physical, limit, used);
        }
    }

    private static void validateType(DataType type, FieldMetadata nested, String path, long limit, Set<Long> used) {
        if (type instanceof StructType struct) {
            validateStruct(struct, limit, used);
        } else if (type instanceof ArrayType array) {
            nested(array.getElementField(), nested, path, limit, used);
        } else if (type instanceof MapType map) {
            nested(map.getKeyField(), nested, path, limit, used);
            nested(map.getValueField(), nested, path, limit, used);
        }
    }

    private static void nested(StructField field, FieldMetadata nested, String parent, long limit, Set<Long> used) {
        String path = parent + "." + field.getName();
        claim(nested.get(path), path, limit, used);
        validateType(field.getDataType(), nested, path, limit, used);
    }

    private static void claim(Object value, String path, long limit, Set<Long> used) {
        if (!(value instanceof Long id) || id <= 0 || id > limit || !used.add(id)) {
            throw new DorisConnectorException("Missing, duplicate or invalid Iceberg field ID at " + path);
        }
    }
}
