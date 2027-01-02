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
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;

import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** The Delta writer-only collation features allow a reader to opt into binary UTF-8 comparisons. */
final class DeltaLakeCollations {
    static final String PREFIX = "deltalake.column_collation.";
    private static final Set<String> CREATABLE = Set.of("SPARK.UTF8_LCASE", "ICU.UNICODE",
            "ICU.UNICODE_CI", "ICU.UNICODE_AI", "ICU.UNICODE_CI_AI");

    private DeltaLakeCollations() {
    }

    static boolean nonBinary(DataType type) {
        return type instanceof StringType string && !string.isUTF8BinaryCollated();
    }

    static boolean isProperty(String name) {
        return name != null && name.regionMatches(true, 0, PREFIX, 0, PREFIX.length());
    }

    static StructType forCreate(StructType schema, Map<String, String> properties) {
        Map<String, StringType> requested = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        var entries = properties.entrySet().iterator();
        while (entries.hasNext()) {
            var entry = entries.next();
            if (isProperty(entry.getKey())) {
                String name = entry.getKey().substring(PREFIX.length());
                String identifier = entry.getValue().toUpperCase(Locale.ROOT);
                if (name.isEmpty() || !CREATABLE.contains(identifier)) {
                    throw new DorisConnectorException("Unsupported Delta column collation " + entry);
                }
                requested.put(name, new StringType(identifier));
                entries.remove();
            }
        }
        if (requested.isEmpty()) {
            return schema;
        }
        // The domain is optional for old preview writers. New tables can track future versions
        // of collation-specific statistics without upgrading their protocol again.
        properties.putIfAbsent("delta.feature.domainMetadata", "supported");
        return DeltaKernelCompat.withCollations(schema, requested);
    }

    static void show(StructType schema, Map<String, String> properties) {
        if (find(schema) != null) {
            DeltaKernelCompat.visitCollations(schema, (name, type) ->
                    properties.put(PREFIX + name, type.getCollationIdentifier().toStringWithoutVersion()));
        }
    }

    static void checkAccess(Snapshot snapshot, DeltaLakeCatalogProperties properties) {
        if (!properties.useBinaryCollation()) {
            StringType type = find(snapshot.getSchema());
            if (type != null) {
                throw new DorisConnectorException("Unsupported Delta Lake type: " + type + ". Set "
                        + DeltaLakeCatalogProperties.COLLATION_MODE
                        + "=utf8_binary to use Doris byte comparisons for collated strings");
            }
        }
    }

    private static StringType find(DataType type) {
        if (nonBinary(type)) {
            return (StringType) type;
        }
        if (type instanceof StructType struct) {
            for (StructField field : struct.fields()) {
                StringType nested = find(field.getDataType());
                if (nested != null) {
                    return nested;
                }
            }
        } else if (type instanceof ArrayType array) {
            return find(array.getElementType());
        } else if (type instanceof MapType map) {
            StringType key = find(map.getKeyType());
            return key == null ? find(map.getValueType()) : key;
        }
        return null;
    }

    static void checkWrite(int writerVersion, Set<String> features, StructType schema,
            Set<String> partitions, boolean checks) {
        if (find(schema) == null) {
            return;
        }
        if (writerVersion != 7 || !(features.contains("collations") || features.contains("collations-preview"))) {
            throw new DorisConnectorException("Delta collations require writer version 7 and a collation feature");
        }
        for (StructField field : schema.fields()) {
            checkKeys(field.getDataType());
            if (partitions.contains(field.getName()) && nonBinary(field.getDataType())) {
                throw new DorisConnectorException("Cannot write a collated Delta partition: " + field.getName());
            }
            // Stored expressions are evaluated according to the table's original collation. A
            // catalog-level comparison choice does not change a table constraint's semantics.
            if (checks || field.getMetadata().contains(DeltaLakeWriteRules.GENERATION)
                    || field.getMetadata().contains(DeltaLakeWriteRules.INVARIANT)) {
                throw new DorisConnectorException("Cannot enforce Delta expressions with non-binary collations");
            }
        }
    }

    private static void checkKeys(DataType type) {
        if (type instanceof MapType map) {
            if (find(map.getKeyType()) != null) {
                throw new DorisConnectorException("Cannot write a collated Delta MAP key");
            }
            checkKeys(map.getValueType());
        } else if (type instanceof StructType struct) {
            for (StructField field : struct.fields()) {
                checkKeys(field.getDataType());
            }
        } else if (type instanceof ArrayType array) {
            checkKeys(array.getElementType());
        }
    }
}
