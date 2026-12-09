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

import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.thrift.TDeltaLakeCommitData;
import org.apache.doris.thrift.TDeltaLakeTableSink;

import io.delta.kernel.Snapshot;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/** The partition predicate used both for selecting old files and for checking intervening commits. */
record DeltaLakeOverwrite(Mode mode, Map<String, String> staticValues, ZoneId zone) {
    enum Mode {
        WHOLE_TABLE, STATIC_PARTITION, DYNAMIC_PARTITION
    }

    static Mode mode(ConnectorSession session, Snapshot base, boolean explicit) {
        if (explicit) {
            return Mode.STATIC_PARTITION;
        }
        if (base.getPartitionColumnNames().isEmpty()) {
            return Mode.WHOLE_TABLE;
        }
        String setting = session.getProperty("deltalake_partition_overwrite_mode", String.class);
        if (setting == null || "static".equalsIgnoreCase(setting)) {
            return Mode.WHOLE_TABLE;
        }
        if ("dynamic".equalsIgnoreCase(setting)) {
            return Mode.DYNAMIC_PARTITION;
        }
        throw new DorisConnectorException("Invalid deltalake_partition_overwrite_mode: " + setting);
    }

    static DeltaLakeOverwrite from(ConnectorSession session, Snapshot base, TDeltaLakeTableSink sink) {
        Map<String, String> values = new HashMap<>(sink.getStaticPartitionValues());
        sink.getStaticPartitionNullKeys().forEach(key -> values.put(key, null));
        return new DeltaLakeOverwrite(mode(session, base, !values.isEmpty()), Collections.unmodifiableMap(values),
                DeltaLakePartitionValues.sessionZone(session));
    }

    private record Part(int index, StructField field, String physicalName) {
        String canonical(String text, ZoneId zone) {
            String value = DeltaLakePartitionValues.normalizeValue(field, text, zone, ignored -> { });
            if ((field.getDataType() instanceof FloatType || field.getDataType() instanceof DoubleType)
                    && "-0.0".equals(value)) {
                return "0.0";
            }
            return value;
        }

        String written(String text, ZoneId zone) {
            if ("".equals(text) && (field.getDataType() instanceof StringType
                    || field.getDataType() instanceof BinaryType)) {
                return null;
            }
            return canonical(text, zone);
        }

        String logged(Map<String, String> values, ZoneId zone) {
            if (!values.containsKey(physicalName)) {
                throw new DorisConnectorException("Missing Delta partition column " + physicalName);
            }
            return canonical(values.get(physicalName), zone);
        }
    }

    Predicate<Map<String, String>> targets(Snapshot base, Collection<TDeltaLakeCommitData> files) {
        if (mode == Mode.WHOLE_TABLE) {
            return values -> true;
        }
        List<Part> columns = new ArrayList<>();
        List<String> partitions = base.getPartitionColumnNames();
        boolean mapped = DeltaKernelCompat.hasColumnMapping(base);
        for (int i = 0; i < partitions.size(); i++) {
            StructField field = base.getSchema().get(partitions.get(i));
            if (mode == Mode.DYNAMIC_PARTITION || staticValues.containsKey(field.getName())) {
                columns.add(new Part(i, field, DeltaLakePartitionValues.logKey(field, mapped)));
            }
        }
        Set<List<String>> keys = new HashSet<>();
        if (mode == Mode.STATIC_PARTITION) {
            keys.add(columns.stream().map(c -> c.written(staticValues.get(c.field.getName()), zone)).toList());
        }
        for (TDeltaLakeCommitData file : files) {
            List<String> key = columns.stream().map(c -> c.written(file.getPartitionNullMask().get(c.index)
                    ? null : file.getPartitionValues().get(c.index), zone)).toList();
            if (mode == Mode.DYNAMIC_PARTITION) {
                keys.add(key);
            } else if (!keys.contains(key)) {
                throw new DorisConnectorException("Delta output file is outside the static overwrite partition: "
                        + file.getFilePath());
            }
        }
        return values -> keys.contains(columns.stream().map(c -> c.logged(values, zone)).toList());
    }
}
