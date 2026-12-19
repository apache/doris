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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import io.debezium.connector.mysql.RowDeserializers;
import io.debezium.relational.TableId;
import org.junit.jupiter.api.Test;

import java.io.EOFException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

class FilteringRowsDeserializerTest {
    private static TableMapEventData table(long id, String name) {
        TableMapEventData metadata = new TableMapEventData();
        metadata.setTableId(id);
        metadata.setDatabase("db");
        metadata.setTable(name);
        return metadata;
    }

    @Test
    void excludedTableSkipsColumnsWithoutConsumingNextBlock() throws Exception {
        var filter = new FilteringRowsDeserializer(t -> false);
        filter.updateTableMapping(table(42, "other"));
        EventDeserializer events = new EventDeserializer();
        filter.wrapRowDeserializers(events);
        for (EventType type : List.of(EventType.WRITE_ROWS, EventType.UPDATE_ROWS,
                EventType.DELETE_ROWS, EventType.EXT_WRITE_ROWS, EventType.EXT_UPDATE_ROWS,
                EventType.EXT_DELETE_ROWS)) {
            EventDataDeserializer<?> decoder = events.getEventDataDeserializer(type);
            var input = new ByteArrayInputStream(new byte[] {42, 0, 0, 0, 0, 0, 9, 8, 7});
            input.enterBlock(8);
            var filtered = assertInstanceOf(FilteringRowsDeserializer.FilteredRowsEventData.class,
                    decoder.deserialize(input));
            assertEquals(new TableId("db", null, "other"), filtered.table());
            assertEquals(2, input.available());
            input.skipToTheEndOfTheBlock();
            assertEquals(7, input.read());
            assertThrows(EOFException.class, () -> decoder.deserialize(new ByteArrayInputStream(new byte[5])));
        }
    }

    @Test
    void tableNumberReuseRotateAndReconnectUpdateTheSameMapping() throws Exception {
        AtomicInteger checks = new AtomicInteger();
        var filter = new FilteringRowsDeserializer(t -> {
            checks.incrementAndGet();
            return "included".equals(t.table());
        });
        var metadata = filter.tableMapEvents();
        EventDeserializer events = new EventDeserializer();
        events.setEventDataDeserializer(EventType.WRITE_ROWS, input -> new WriteRowsEventData());
        filter.wrapRowDeserializers(events);
        EventDataDeserializer<?> decoder = events.getEventDataDeserializer(EventType.WRITE_ROWS);
        byte[] prefix = {42, 0, 0, 0, 0, 0};
        assertInstanceOf(WriteRowsEventData.class, decoder.deserialize(new ByteArrayInputStream(prefix)));
        filter.updateTableMapping(table(42, "other"));
        assertNull(filter.includedTable(42));
        assertInstanceOf(FilteringRowsDeserializer.FilteredRowsEventData.class,
                decoder.deserialize(new ByteArrayInputStream(prefix)));
        filter.updateTableMapping(table(42, "another"));
        var skipped = assertInstanceOf(FilteringRowsDeserializer.FilteredRowsEventData.class,
                decoder.deserialize(new ByteArrayInputStream(prefix)));
        assertEquals(new TableId("db", null, "another"), skipped.table());
        var included = table(42, "included");
        filter.updateTableMapping(included);
        assertSame(included, metadata.get(42L));
        assertEquals(new TableId("db", null, "included"), filter.includedTable(42));
        assertInstanceOf(WriteRowsEventData.class, decoder.deserialize(new ByteArrayInputStream(prefix)));
        assertEquals(3, checks.get());
        metadata.clear();
        assertNull(filter.includedTable(42));
        filter.updateTableMapping(table(42, "other"));
        filter.clear();
        assertTrue(metadata.isEmpty());
        assertInstanceOf(WriteRowsEventData.class, decoder.deserialize(new ByteArrayInputStream(prefix)));
    }

    @Test
    void includedRowsUseOriginalDecoderWithSixByteTableNumber() throws Exception {
        var filter = new FilteringRowsDeserializer(t -> true);
        EventDeserializer events = new EventDeserializer();
        events.setEventDataDeserializer(EventType.WRITE_ROWS,
                new RowDeserializers.WriteRowsDeserializer(filter.tableMapEvents()));
        filter.wrapRowDeserializers(events);
        TableMapEventData table = table(0x01000000002aL, "t");
        table.setColumnTypes(new byte[] {1}); // TINY
        table.setColumnMetadata(new int[] {0});
        filter.updateTableMapping(table);
        var input = new ByteArrayInputStream(new byte[] {42, 0, 0, 0, 0, 1, 0, 0, 1, 1, 0, 9, 0, 10});
        input.enterBlock(input.available());
        var rows = assertInstanceOf(WriteRowsEventData.class,
                events.getEventDataDeserializer(EventType.WRITE_ROWS).deserialize(input));
        assertEquals(table.getTableId(), rows.getTableId());
        assertEquals(2, rows.getRows().size());
        assertEquals(9, rows.getRows().get(0)[0]);
        assertEquals(10, rows.getRows().get(1)[0]);
    }
}
