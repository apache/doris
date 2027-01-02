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

package org.apache.doris.cdcclient.source.reader.mysql.debezium;

import java.io.IOException;
import java.io.SequenceInputStream;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import com.google.common.collect.Maps;
import io.debezium.relational.TableId;

/** Shares the decoder's table map with early filtering and parallel conversion. */
public final class FilteringRowsDeserializer {
    private final Predicate<TableId> included;
    private final Map<Long, TableMapping> mappings = new HashMap<>();

    public FilteringRowsDeserializer(Predicate<TableId> included) {
        this.included = included;
    }

    /**
     * A live view for the original row decoders. Clearing it on ROTATE clears the decisions too.
     */
    public Map<Long, TableMapEventData> tableMapEvents() {
        return Maps.transformValues(mappings, TableMapping::metadata);
    }

    public void updateTableMapping(TableMapEventData metadata) {
        TableId table = new TableId(metadata.getDatabase(), null, metadata.getTable());
        mappings.put(
                metadata.getTableId(), new TableMapping(metadata, table, included.test(table)));
    }

    public TableId includedTable(long tableNumber) {
        TableMapping mapping = mappings.get(tableNumber);
        return mapping != null && mapping.included() ? mapping.table() : null;
    }

    public void clear() {
        mappings.clear();
    }

    public void wrapRowDeserializers(EventDeserializer deserializer) {
        for (EventType type :
                List.of(
                        EventType.WRITE_ROWS,
                        EventType.UPDATE_ROWS,
                        EventType.DELETE_ROWS,
                        EventType.EXT_WRITE_ROWS,
                        EventType.EXT_UPDATE_ROWS,
                        EventType.EXT_DELETE_ROWS)) {
            EventDataDeserializer<?> delegate = deserializer.getEventDataDeserializer(type);
            deserializer.setEventDataDeserializer(type, input -> deserializeRows(delegate, input));
        }
    }

    private EventData deserializeRows(EventDataDeserializer<?> delegate, ByteArrayInputStream input)
            throws IOException {
        byte[] prefix = input.read(6);
        long tableNumber = new ByteArrayInputStream(prefix).readLong(6);
        TableMapping mapping = mappings.get(tableNumber);
        // The outer decoder drains the remaining event block, including the checksum.
        if (mapping != null && !mapping.included()) {
            return new FilteredRowsEventData(mapping.table());
        }
        // Replay the prefix even for unknown tables so the original decoder handles missing
        // metadata.
        return delegate.deserialize(
                new ByteArrayInputStream(
                        new SequenceInputStream(new java.io.ByteArrayInputStream(prefix), input)));
    }

    private record TableMapping(TableMapEventData metadata, TableId table, boolean included) {}

    public record FilteredRowsEventData(TableId table) implements EventData {}
}
