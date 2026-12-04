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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;

import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.JsonSerdeUtil;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/** Rebuilds the ID-preserving recursive type consumed by the Rust read builder. */
final class PaimonRustReadType {
    private PaimonRustReadType() {
    }

    static boolean canProject(RowType rowType, List<ConnectorColumnHandle> columns) {
        for (ConnectorColumnHandle column : columns) {
            PaimonColumnHandle handle = (PaimonColumnHandle) column;
            if (!handle.hasNestedProjection()) {
                continue;
            }
            DataField field = findField(rowType, handle.getName());
            Set<Integer> knownIds = new HashSet<>();
            if (field != null) {
                collectIds(field, knownIds);
            }
            // Empty IDs denote a name-based shape whose ordinals cannot be reconstructed here.
            if (handle.getProjectedFieldIds().isEmpty() || !knownIds.containsAll(handle.getProjectedFieldIds())) {
                return false;
            }
        }
        return true;
    }

    static String toJson(RowType rowType, List<ConnectorColumnHandle> columns, List<String> partitionKeys) {
        List<DataField> fields = new ArrayList<>();
        for (ConnectorColumnHandle column : columns) {
            PaimonColumnHandle handle = (PaimonColumnHandle) column;
            DataField field = findField(rowType, handle.getName());
            // Partition values are materialized by Doris, outside the Arrow stream.
            if (field != null && !partitionKeys.contains(field.name())) {
                fields.add(handle.hasNestedProjection()
                        ? field.newType(project(field.type(), handle.getProjectedFieldIds())) : field);
            }
        }
        return JsonSerdeUtil.toJson(fields);
    }

    private static DataField findField(RowType type, String name) {
        List<DataField> matches = new ArrayList<>();
        type.getFields().stream().filter(field -> field.name().toLowerCase(Locale.ROOT)
                .equals(name.toLowerCase(Locale.ROOT))).forEach(matches::add);
        if (matches.size() > 1) {
            throw new IllegalArgumentException("Ambiguous Paimon column: " + name);
        }
        return matches.isEmpty() ? null : matches.get(0);
    }

    private static void collectIds(DataField field, Set<Integer> ids) {
        ids.add(field.id());
        collectIds(field.type(), ids);
    }

    private static void collectIds(DataType type, Set<Integer> ids) {
        if (type instanceof RowType) {
            ((RowType) type).getFields().forEach(field -> collectIds(field, ids));
        } else if (type instanceof ArrayType) {
            collectIds(((ArrayType) type).getElementType(), ids);
        } else if (type instanceof MapType) {
            collectIds(((MapType) type).getKeyType(), ids);
            collectIds(((MapType) type).getValueType(), ids);
        }
    }

    private static boolean selected(DataField field, Set<Integer> ids) {
        Set<Integer> subtree = new HashSet<>();
        collectIds(field, subtree);
        return subtree.stream().anyMatch(ids::contains);
    }

    private static DataType project(DataType type, Set<Integer> ids) {
        if (type instanceof RowType) {
            RowType row = (RowType) type;
            List<DataField> fields = new ArrayList<>();
            for (DataField field : row.getFields()) {
                if (selected(field, ids)) {
                    fields.add(field.newType(project(field.type(), ids)));
                }
            }
            // A selected constructed field with no selected descendants requests the full subtree.
            return fields.isEmpty() ? row : row.copy(fields);
        } else if (type instanceof ArrayType) {
            ArrayType array = (ArrayType) type;
            return array.newElementType(project(array.getElementType(), ids));
        } else if (type instanceof MapType) {
            MapType map = (MapType) type;
            return map.newKeyValueType(project(map.getKeyType(), ids), project(map.getValueType(), ids));
        }
        return type;
    }
}
