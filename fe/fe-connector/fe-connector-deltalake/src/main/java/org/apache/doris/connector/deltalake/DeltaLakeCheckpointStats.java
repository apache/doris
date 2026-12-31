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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.DecimalNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.delta.kernel.Snapshot;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.defaults.internal.data.DefaultJsonRow;
import io.delta.kernel.defaults.internal.data.vector.DefaultGenericVector;
import io.delta.kernel.defaults.internal.data.vector.DefaultStructVector;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;

import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Project the selected AddFiles into the table's checkpoint statistics representation, one batch at a time. */
final class DeltaLakeCheckpointStats {
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    private final Snapshot snapshot;
    private final StructType input;
    private final StructType output;
    private final StructType stats;
    private final StructType jsonStats;
    private final StructType partitions;
    private final List<StructField> partitionFields;
    private final boolean asJson;
    private final boolean asStruct;

    DeltaLakeCheckpointStats(Snapshot snapshot, StructType input, boolean asJson, boolean asStruct) {
        this.snapshot = snapshot;
        this.input = input;
        this.asJson = asJson;
        this.asStruct = asStruct;
        partitionFields = DeltaLakePartitionValues.fields(snapshot);
        boolean mapped = DeltaLakeSchemaBuilder.hasColumnMapping(snapshot);
        partitions = new StructType(partitionFields.stream().map(field -> new StructField(
                DeltaLakePartitionValues.logKey(field, mapped), field.getDataType(), true)).toList());
        stats = DeltaKernelCompat.checkpointStatsSchema(snapshot.getSchema());
        jsonStats = asStruct ? jsonSchema(stats) : null;
        StructType target = new StructType(input.fields().stream()
                .filter(field -> !"stats".equals(field.getName()) && !"stats_parsed".equals(field.getName()))
                .toList());
        if (asJson) {
            target = target.add("stats", StringType.STRING);
        }
        if (asStruct) {
            target = target.add("stats_parsed", stats);
            if (!partitionFields.isEmpty()) {
                target = target.add("partitionValues_parsed", partitions);
            }
        }
        output = target;
    }

    StructType schema() {
        return output;
    }

    ColumnVector project(ColumnVector add, ColumnVector selected) {
        int size = add.getSize();
        boolean[] nulls = new boolean[size];
        ColumnVector[] columns = new ColumnVector[output.length()];
        for (int i = 0; i < output.length(); i++) {
            String name = output.at(i).getName();
            if (!"stats".equals(name) && !"stats_parsed".equals(name) && !"partitionValues_parsed".equals(name)) {
                columns[i] = add.getChild(input.indexOf(name));
            }
        }
        Object[] json = asJson ? new Object[size] : null;
        Object[] parsed = asStruct ? new Object[size] : null;
        Object[][] values = asStruct ? new Object[partitions.length()][size] : null;
        ColumnVector raw = add.getChild(input.indexOf("stats"));
        int structured = input.indexOf("stats_parsed");
        ColumnVector previous = structured < 0 ? null : add.getChild(structured);
        ColumnVector keys = add.getChild(input.indexOf("partitionValues"));
        for (int i = 0; i < size; i++) {
            nulls[i] = !selected.getBoolean(i) || add.isNullAt(i);
            if (nulls[i]) {
                continue;
            }
            if (asJson || asStruct) {
                try {
                    String text = !raw.isNullAt(i) ? raw.getString(i) : null;
                    if (text == null && previous != null && !previous.isNullAt(i)) {
                        text = JSON.writeValueAsString(DeltaKernelCompat.statsObject(previous, i));
                    }
                    if (asJson) {
                        json[i] = text;
                    }
                    if (asStruct && text != null) {
                        ObjectNode node = (ObjectNode) JSON.readTree(text);
                        normalizeBounds(node, stats);
                        parsed[i] = new DefaultJsonRow(node, jsonStats);
                    }
                } catch (JsonProcessingException e) {
                    throw new UncheckedIOException("Cannot encode Delta checkpoint statistics", e);
                }
            }
            if (asStruct && !partitionFields.isEmpty()) {
                Map<String, String> normalized = DeltaLakePartitionValues.normalize(snapshot,
                        DeltaKernelCompat.stringMap(keys.getMap(i)), ZoneOffset.UTC);
                for (int j = 0; j < partitionFields.size(); j++) {
                    StructField field = partitionFields.get(j);
                    Object value = DeltaKernelCompat.normalizedPartitionLiteral(field.getDataType(),
                            normalized.get(field.getName()));
                    values[j][i] = value instanceof BigDecimal decimal
                            ? decimal.setScale(((DecimalType) field.getDataType()).getScale()) : value;
                }
            }
        }
        if (asJson) {
            columns[output.indexOf("stats")] = DefaultGenericVector.fromArray(StringType.STRING, json);
        }
        if (asStruct) {
            columns[output.indexOf("stats_parsed")] = DefaultGenericVector.fromArray(stats, parsed);
            if (!partitionFields.isEmpty()) {
                ColumnVector[] children = new ColumnVector[partitions.length()];
                for (int i = 0; i < children.length; i++) {
                    children[i] = DefaultGenericVector.fromArray(partitions.at(i).getDataType(), values[i]);
                }
                columns[output.indexOf("partitionValues_parsed")] =
                        new DefaultStructVector(size, partitions, Optional.of(nulls), children);
            }
        }
        return new DefaultStructVector(size, output, Optional.of(nulls), columns);
    }

    // DefaultJsonRow parses DATE through java.sql.Date and shifts days in the Gregorian cutover.
    // Feed it epoch-day integers. The output vector keeps the original DATE schema for Parquet.
    private static StructType jsonSchema(StructType schema) {
        return new StructType(schema.fields().stream().map(field -> {
            DataType type = field.getDataType();
            if (type instanceof StructType nested) {
                return new StructField(field.getName(), jsonSchema(nested), true);
            }
            return type instanceof DateType ? new StructField(field.getName(), IntegerType.INTEGER, true) : field;
        }).toList());
    }

    // Parquet's fixed-length decimal writer consumes the unscaled integer. Jackson strips trailing
    // zeroes, so restore the declared scale before a bound such as 1.20 can be written as 0.12.
    private static void normalizeBounds(ObjectNode node, StructType schema) {
        for (StructField field : schema.fields()) {
            String name = field.getName();
            JsonNode value = node.get(name);
            if (value == null || value.isNull()) {
                continue;
            }
            DataType type = field.getDataType();
            if (type instanceof StructType nested) {
                normalizeBounds((ObjectNode) value, nested);
            } else if (type instanceof DateType) {
                node.put(name, Math.toIntExact(LocalDate.parse(value.asText()).toEpochDay()));
            } else if (type instanceof DecimalType decimal && value.isNumber()) {
                BigDecimal bound = value.decimalValue().setScale(decimal.getScale());
                if (bound.precision() > decimal.getPrecision()) {
                    throw new IllegalArgumentException("Delta checkpoint decimal exceeds precision at " + name);
                }
                node.set(name, DecimalNode.valueOf(bound));
            } else if (type instanceof TimestampNTZType && value.isTextual() && value.textValue().length() == 10) {
                // DATE -> TIMESTAMP_NTZ retains the old file's ISO date bounds in the log.
                node.put(name, value.textValue() + "T00:00:00");
            }
        }
    }
}
