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

package org.apache.doris.tablefunction;

import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.thrift.TCell;
import org.apache.doris.thrift.TMetadataTableRequestParams;
import org.apache.doris.thrift.TPartitionValuesMetadataParams;
import org.apache.doris.thrift.TTypeDesc;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/** A partition_values() scan slot bound to the partition schema used to encode its rows. */
final class PartitionValueProjection {
    final int index;
    final String name;
    private final Function<String, TCell> encoder;

    private PartitionValueProjection(int index, Column column) {
        this.index = index;
        this.name = column.getName();
        this.encoder = encoderFor(name, column.getType());
    }

    TCell encode(String value) {
        return value == null ? new TCell().setIsNull(true) : encoder.apply(value);
    }

    static List<TTypeDesc> plan(List<SlotDescriptor> slots, String table) {
        List<TTypeDesc> types = new ArrayList<>(slots.size());
        for (SlotDescriptor slot : slots) {
            // Reject unsupported slots after column pruning, even for an empty or all-NULL table.
            encoderFor(table + "." + slot.getColumn().getName(), slot.getType());
            types.add(slot.getType().toThrift().setIsNullable(slot.getIsNullable()));
        }
        return types;
    }

    static List<PartitionValueProjection> bind(TMetadataTableRequestParams request, List<Column> columns) {
        TPartitionValuesMetadataParams params = request.getPartitionValuesMetadataParams();
        String table = params.getCatalog() + "." + params.getDatabase() + "." + params.getTable();
        List<String> names = request.getColumnsName();
        // Older planning FEs and BEs forward only the column names.
        if (params.isSetProjectedTypes() && params.getProjectedTypesSize() != names.size()) {
            throw new AnalysisException("Mismatched partition_values() projection size for " + table);
        }
        List<PartitionValueProjection> result = new ArrayList<>(names.size());
        for (int i = 0; i < names.size(); i++) {
            String name = names.get(i);
            int index = 0;
            while (index < columns.size() && !columns.get(index).getName().equalsIgnoreCase(name)) {
                index++;
            }
            if (index == columns.size()) {
                throw new AnalysisException("Unknown partition column '" + name + "' in " + table);
            }
            Column column = columns.get(index);
            if (params.isSetProjectedTypes()) {
                TTypeDesc expected = params.getProjectedTypes().get(i);
                // Thrift defaults can acquire presence bits on the BE round trip. Compare the
                // logical type, including length and scale, independently of those bits.
                Type plannedType = Type.fromThrift(expected);
                if (!plannedType.equals(column.getType()) || expected.isIsNullable() != column.isAllowNull()) {
                    throw new AnalysisException("Partition column '" + name + "' changed in " + table
                            + ": expected " + plannedType.toSql()
                            + (expected.isIsNullable() ? " NULL" : " NOT NULL")
                            + ", found " + column.getType().toSql() + (column.isAllowNull() ? " NULL" : " NOT NULL")
                            + ". Retry the query.");
                }
            }
            result.add(new PartitionValueProjection(index, column));
        }
        return result;
    }

    // Keep the TCell field for each type in sync with MetaScanner::_fill_block_with_remote_data.
    private static Function<String, TCell> encoderFor(String name, Type type) {
        switch (type.getPrimitiveType()) {
            case BOOLEAN:
                return value -> new TCell().setBoolVal(Boolean.parseBoolean(value));
            case TINYINT:
            case SMALLINT:
            case INT:
                return value -> new TCell().setIntVal(Integer.parseInt(value));
            case BIGINT:
                return value -> new TCell().setLongVal(Long.parseLong(value));
            case FLOAT:
                return value -> new TCell().setDoubleVal(Float.parseFloat(value));
            case DOUBLE:
                return value -> new TCell().setDoubleVal(Double.parseDouble(value));
            case VARCHAR:
            case CHAR:
            case STRING:
                return value -> new TCell().setStringVal(value);
            case DATEV2:
                return value -> new TCell().setLongVal(TimeUtils.convertStringToDateV2(value));
            case DATETIMEV2:
                int scale = ((ScalarType) type).getScalarScale();
                return value -> new TCell().setLongVal(TimeUtils.convertStringToDateTimeV2(value, scale));
            default:
                throw new AnalysisException("partition_values() does not support partition column '"
                        + name + "' of type " + type.toSql());
        }
    }
}
