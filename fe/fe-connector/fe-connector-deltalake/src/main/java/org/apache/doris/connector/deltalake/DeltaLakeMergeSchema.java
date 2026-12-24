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

import io.delta.kernel.Snapshot;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TypeChange;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/** Derive the only top-level changes that an explicitly evolving MERGE may request. */
final class DeltaLakeMergeSchema {
    private static final Set<String> CHANGE_COLUMNS = Set.of("_change_type", "_commit_version", "_commit_timestamp");

    private DeltaLakeMergeSchema() {
    }

    static StructType propose(Snapshot base, List<ConnectorColumn> inputs) {
        StructType current = base.getSchema();
        List<StructField> fields = new ArrayList<>(current.fields());
        Map<String, Integer> existing = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (int i = 0; i < current.length(); i++) {
            if (existing.put(current.at(i).getName(), i) != null) {
                throw new DorisConnectorException("Ambiguous Delta target column: " + current.at(i).getName());
            }
        }
        boolean mapped = DeltaLakeSchemaBuilder.hasColumnMapping(base);
        boolean cdf = DeltaKernelCompat.changeDataFeedEnabled(base);
        Set<String> seen = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (ConnectorColumn input : inputs) {
            String name = input.getName();
            if (name.isBlank() || !seen.add(name)) {
                throw new DorisConnectorException("Empty or duplicate Delta MERGE source column: " + name);
            }
            Integer index = existing.get(name);
            if (index != null && "NULL_TYPE".equalsIgnoreCase(input.getType().getTypeName())) {
                continue;
            }
            DataType incoming = DeltaLakeTypeMapping.toDeltaType(input.getType());
            if (index == null) {
                if (DeltaLakeDeleteScan.ROW_ID.equalsIgnoreCase(name)
                        || cdf && CHANGE_COLUMNS.contains(name.toLowerCase(Locale.ROOT))) {
                    throw new DorisConnectorException("Reserved Delta MERGE column: " + name);
                }
                // There can be old files and unassigned actions even for a non-null source.
                fields.add(new StructField(name, nullableChildren(incoming), true));
                continue;
            }

            StructField target = current.at(index);
            DataType previous = target.getDataType();
            if (fitsExistingType(previous, incoming)) {
                continue;
            }
            if (!DeltaLakeFeatureCheck.supportedWidening(previous, incoming)) {
                throw new DorisConnectorException("Incompatible Delta MERGE types for " + name + ": "
                        + previous + " and " + incoming);
            }
            // Without widening the target type stays fixed. The MERGE projection must enforce
            // checked casts (including overflow) for the values it actually writes.
            if (DeltaKernelCompat.canWiden(base, previous, incoming)) {
                StructField widened = target.withDataType(incoming);
                if (!mapped) {
                    // With IDs, Kernel derives this history itself and rejects client amendments.
                    List<TypeChange> history = new ArrayList<>(target.getTypeChanges());
                    history.add(new TypeChange(previous, incoming));
                    widened = widened.withTypeChanges(history);
                }
                fields.set(index, widened);
            }
        }
        return new StructType(fields);
    }

    // Input fields are resolved by name. Changing their order does not alter the table's
    // schema, IDs or physical order. Only the top-level caller may actually widen a field.
    private static boolean fitsExistingType(DataType target, DataType source) {
        if (target instanceof StructType current && source instanceof StructType incoming) {
            if (current.length() != incoming.length()) {
                return false;
            }
            Map<String, DataType> types = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            for (StructField field : incoming.fields()) {
                if (types.put(field.getName(), field.getDataType()) != null) {
                    return false;
                }
            }
            for (StructField field : current.fields()) {
                DataType input = types.remove(field.getName());
                if (input == null || !fitsExistingType(field.getDataType(), input)) {
                    return false;
                }
            }
            return true;
        }
        if (target instanceof ArrayType current && source instanceof ArrayType incoming) {
            return fitsExistingType(current.getElementType(), incoming.getElementType());
        }
        if (target instanceof MapType current && source instanceof MapType incoming) {
            return fitsExistingType(current.getKeyType(), incoming.getKeyType())
                    && fitsExistingType(current.getValueType(), incoming.getValueType());
        }
        return target.equals(source) || DeltaLakeFeatureCheck.supportedWidening(source, target);
    }

    static void verifyOutput(StructType schema, List<ConnectorColumn> bound) {
        if (schema.length() != bound.size()) {
            throw new DorisConnectorException("Delta MERGE output column count changed after evolution");
        }
        for (int i = 0; i < schema.length(); i++) {
            StructField field = schema.at(i);
            ConnectorColumn column = bound.get(i);
            if (!field.getName().equalsIgnoreCase(column.getName())
                    || !sameShape(field.getDataType(), DeltaLakeTypeMapping.toDeltaType(column.getType()))) {
                throw new DorisConnectorException("Delta MERGE output differs from evolved column " + field.getName());
            }
        }
    }

    private static boolean sameShape(DataType left, DataType right) {
        // StructType.equivalent ignores names. Positional casts between renamed or reordered
        // children could silently swap data. Compare logical names and types without mapping IDs.
        if (left.isNested() && right.isNested()) {
            return DeltaLakeTypeMapping.toConnectorType(left, true, true, true).equals(
                    DeltaLakeTypeMapping.toConnectorType(right, true, true, true));
        }
        return left.equals(right);
    }

    private static DataType nullableChildren(DataType type) {
        if (type instanceof StructType struct) {
            return new StructType(struct.fields().stream()
                    .map(field -> new StructField(field.getName(), nullableChildren(field.getDataType()), true))
                    .toList());
        }
        if (type instanceof ArrayType array) {
            return new ArrayType(nullableChildren(array.getElementType()), true);
        }
        if (type instanceof MapType map) {
            return new MapType(nullableChildren(map.getKeyType()), nullableChildren(map.getValueType()), true);
        }
        return type;
    }
}
