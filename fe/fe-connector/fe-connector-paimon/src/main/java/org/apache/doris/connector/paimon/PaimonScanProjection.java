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

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.pushdown.ConnectorColumnRef;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;

import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/** Physical projection for SDK planning and the wider set of fields needed to evaluate filters. */
final class PaimonScanProjection {
    final int[] projected;
    final Set<String> projectedNames;
    final Set<Integer> readFieldIds;
    final boolean hasBlob;
    final Set<Integer> variantFieldIds;
    final boolean readsTimestamp;
    final boolean needsNanosecondReader;

    // RowIdFetcher reuses the first scan's ranges and reader options. Plan both phases together
    // so pruning a FILE slot cannot remove its companion files or descriptor field ID.
    static List<ConnectorColumnHandle> planningColumns(RowType rowType, List<ConnectorColumnHandle> columns,
            PaimonTableHandle handle) {
        if (handle.getTopnLazyColumns().isEmpty()) {
            return columns;
        }
        List<ConnectorColumnHandle> result = new ArrayList<>(columns);
        List<String> names = rowType.getFieldNames();
        for (String name : handle.getTopnLazyColumns()) {
            int index = names.indexOf(name);
            if (index < 0) {
                throw new DorisConnectorException("Deferred column missing from pinned Paimon schema: " + name);
            }
            result.add(new PaimonColumnHandle(name, index));
        }
        return result;
    }

    PaimonScanProjection(RowType rowType, List<ConnectorColumnHandle> columns,
            Optional<ConnectorExpression> filter, boolean optionsPin) {
        List<String> fieldNames = rowType.getFieldNames().stream()
                .map(String::toLowerCase).collect(Collectors.toList());
        projected = columns.stream().map(PaimonColumnHandle.class::cast)
                .filter(column -> !column.isMetadataColumn())
                .mapToInt(column -> fieldNames.indexOf(column.getName().toLowerCase()))
                .filter(index -> optionsPin || index >= 0)
                .toArray();
        // Dropping a missing column from a pinned schema would shift every subsequent projection.
        if (optionsPin && Arrays.stream(projected).anyMatch(index -> index < 0)) {
            throw new DorisConnectorException("Paimon scan schema does not contain all bound Doris columns.");
        }
        projectedNames = columns.stream().map(PaimonColumnHandle.class::cast)
                .map(column -> column.getName().toLowerCase(Locale.ROOT)).collect(Collectors.toSet());
        hasBlob = rowType.getFields().stream().anyMatch(field ->
                projectedNames.contains(field.name().toLowerCase(Locale.ROOT))
                        && PaimonBlobScanPlanner.containsBlob(field.type()));
        variantFieldIds = Arrays.stream(projected).mapToObj(rowType.getFields()::get)
                .filter(field -> containsVariant(field.type())).map(DataField::id).collect(Collectors.toSet());
        readFieldIds = scanReadFieldIds(rowType, columns, filter);
        readsTimestamp = readsTimestamp(rowType, readFieldIds);
        // Native timestamp conversion can narrow nested or filter-only fields to microseconds.
        needsNanosecondReader = rowType.getFields().stream()
                .anyMatch(field -> readFieldIds.contains(field.id()) && containsNanosecondTimestamp(field.type()));
    }

    static boolean readsTimestamp(RowType rowType, Set<Integer> readFieldIds) {
        return rowType.getFields().stream().anyMatch(field -> readFieldIds.contains(field.id())
                && PaimonScanTableResolver.containsTimestampType(field.type()));
    }

    static boolean containsNanosecondTimestamp(DataType type) {
        if (type instanceof org.apache.paimon.types.TimestampType) {
            return ((org.apache.paimon.types.TimestampType) type).getPrecision() > 6;
        }
        switch (type.getTypeRoot()) {
            case ARRAY:
                return containsNanosecondTimestamp(((ArrayType) type).getElementType());
            case MAP:
                MapType map = (MapType) type;
                return containsNanosecondTimestamp(map.getKeyType())
                        || containsNanosecondTimestamp(map.getValueType());
            case ROW:
                return ((RowType) type).getFields().stream()
                        .anyMatch(field -> containsNanosecondTimestamp(field.type()));
            default:
                return false;
        }
    }

    static boolean containsVariant(DataType type) {
        switch (type.getTypeRoot()) {
            case VARIANT:
                return true;
            case ARRAY:
                return containsVariant(((ArrayType) type).getElementType());
            case MAP:
                MapType map = (MapType) type;
                return containsVariant(map.getKeyType()) || containsVariant(map.getValueType());
            case ROW:
                return ((RowType) type).getFields().stream()
                        .anyMatch(field -> containsVariant(field.type()));
            default:
                return false;
        }
    }

    static Set<Integer> scanReadFieldIds(RowType rowType, List<ConnectorColumnHandle> columns,
            Optional<ConnectorExpression> filter) {
        Set<String> names = columns.stream().filter(PaimonColumnHandle.class::isInstance)
                .map(PaimonColumnHandle.class::cast)
                .filter(column -> !column.isMetadataColumn())
                .map(column -> column.getName().toLowerCase(Locale.ROOT))
                .collect(Collectors.toSet());
        filter.ifPresent(expression -> collectFilterColumnNames(expression, names));
        return rowType.getFields().stream()
                .filter(field -> names.contains(field.name().toLowerCase(Locale.ROOT)))
                .map(DataField::id).collect(Collectors.toSet());
    }

    static void collectFilterColumnNames(ConnectorExpression expression, Set<String> names) {
        if (expression instanceof ConnectorColumnRef) {
            names.add(((ConnectorColumnRef) expression).getColumnName().toLowerCase(Locale.ROOT));
        }
        expression.getChildren().forEach(child -> collectFilterColumnNames(child, names));
    }
}
