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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.doris.cdcclient.source.reader.mysql.debezium.MySqlParallelEventProcessor.EventWrapper;

import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer.EventDataWrapper;
import io.debezium.relational.StructGenerator;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchema;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.Serializable;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

@Timeout(10)
class MySqlParallelEventProcessorTest {
    private static final Schema ID = SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();

    private static TableSchema schema(StructGenerator generator) {
        return new TableSchema(new TableId("db", null, "t"), ID, generator, null, ID, generator);
    }

    private static Event event(EventType type, EventData data) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(type);
        return new Event(header, data);
    }

    private static Event insert(int id) {
        WriteRowsEventData data = new WriteRowsEventData();
        data.setRows(List.<Serializable[]>of(new Serializable[] {id}));
        return event(EventType.EXT_WRITE_ROWS, data);
    }

    private static QueryEventData query(String sql) {
        QueryEventData data = new QueryEventData();
        data.setSql(sql);
        return data;
    }

    private static Event ddl() {
        return event(EventType.QUERY, query("ALTER TABLE t ADD a INT, ADD b INT"));
    }

    @Test
    void validatesResourceLimitsBeforeAllocation() {
        for (int threads : List.of(0, 65)) {
            assertThrows(IllegalArgumentException.class, () -> new MySqlParallelEventProcessor(
                    threads, 256, data -> null, event -> {}, failure -> {}));
        }
        for (int capacity : List.of(0, 65537)) {
            assertThrows(IllegalArgumentException.class, () -> new MySqlParallelEventProcessor(
                    4, capacity, data -> null, event -> {}, failure -> {}));
        }
        try (var processor = new MySqlParallelEventProcessor(
                64, 65536, data -> null, event -> {}, failure -> {})) {
            assertFalse(processor.isStopped());
        }
    }

    @Test
    void transactionControlQueriesDoNotWaitForPublication() throws Exception {
        List<Event> queries = List.of(
                event(EventType.QUERY, query("  begin ")),
                event(EventType.QUERY, query("COMMIT")),
                event(EventType.QUERY, query("xa START 'tx'")),
                event(EventType.QUERY, new EventDataWrapper(query("XA END 'tx'"), null)));
        BlockingQueue<EventWrapper> output = new LinkedBlockingQueue<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (var processor = new MySqlParallelEventProcessor(
                2, queries.size(), data -> null, output::add, failure::set)) {
            // Submission must return even while the publisher is not running.
            queries.forEach(processor::submitEvent);
            assertEquals(0, processor.getWorkQueueSize());
            assertEquals(queries.size(), processor.getPublishQueueSize());
            processor.start();
            for (Event query : queries) {
                assertSame(query, output.take().getEvent());
            }
            assertNull(failure.get());
        }
    }

    @Test
    void fullQueueBlocksSubmissionUntilPublicationStarts() throws Exception {
        Event first = insert(1);
        Event second = insert(2);
        CountDownLatch submittingSecond = new CountDownLatch(1);
        BlockingQueue<Event> output = new LinkedBlockingQueue<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        TableSchema table = schema(row -> new Struct(ID).put("id", row[0]));
        try (var processor = new MySqlParallelEventProcessor(2, 1, data -> {
            if (data == second.getData()) {
                submittingSecond.countDown();
            }
            return table;
        }, wrapper -> output.add(wrapper.getEvent()), failure::set)) {
            // Fill the single slot before any consumer can free it.
            processor.submitEvent(first);
            assertEquals(1, processor.getWorkQueueSize());
            assertEquals(1, processor.getPublishQueueSize());
            FutureTask<Void> submission = new FutureTask<>(() -> processor.submitEvent(second), null);
            new Thread(submission).start();
            submittingSecond.await();
            assertThrows(TimeoutException.class, () -> submission.get(200, TimeUnit.MILLISECONDS));
            processor.start();
            submission.get();
            assertSame(first, output.take());
            assertSame(second, output.take());
            assertNull(failure.get());
        }
    }

    @Test
    void converterAndPublisherInheritTheirReaderName() throws Exception {
        for (String reader : List.of("binlog-reader-123", "binlog-reader-456")) {
            AtomicReference<String> converter = new AtomicReference<>();
            BlockingQueue<String> publisher = new LinkedBlockingQueue<>();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            TableSchema table = schema(row -> {
                converter.set(Thread.currentThread().getName());
                return new Struct(ID).put("id", row[0]);
            });
            var factory = new FutureTask<>(() -> new MySqlParallelEventProcessor(2, 1,
                    data -> table, wrapper -> publisher.add(Thread.currentThread().getName()), failure::set));
            new Thread(factory, reader).start();
            try (var processor = factory.get()) {
                processor.start();
                processor.submitEvent(insert(1));
                assertEquals(reader + "-publish", publisher.take());
                assertTrue(converter.get().startsWith(reader + "-convert-"));
                assertNull(failure.get());
            }
        }
    }

    @Test
    void laterWorkerCannotPublishAcrossAnEarlierRowOrHeartbeat() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch second = new CountDownLatch(1);
        TableSchema table = schema(row -> {
            if (row[0].equals(1)) {
                try {
                    release.await();
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            } else {
                second.countDown();
            }
            return new Struct(ID).put("id", row[0]);
        });
        BlockingQueue<EventWrapper> output = new LinkedBlockingQueue<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (var processor = new MySqlParallelEventProcessor(2, 3,
                data -> data instanceof WriteRowsEventData ? table : null, output::add, failure::set)) {
            processor.start();
            Event first = insert(1);
            Event heartbeat = event(EventType.HEARTBEAT, null);
            Event last = insert(2);
            processor.submitEvent(first);
            processor.submitEvent(heartbeat);
            processor.submitEvent(last);
            assertTrue(second.await(5, TimeUnit.SECONDS));
            Awaitility.await().atMost(3, TimeUnit.SECONDS).until(processor::isWaitingForConversion);
            assertTrue(output.isEmpty());
            release.countDown();
            assertSame(first, output.take().getEvent());
            assertSame(heartbeat, output.take().getEvent());
            assertSame(last, output.take().getEvent());
            assertFalse(processor.isWaitingForConversion());
            assertNull(failure.get());
        }
    }

    @Test
    void ddlBindsFollowingRowsToNewSchemaAndPreservesRowErrors() throws Exception {
        IllegalArgumentException badRow = new IllegalArgumentException("bad row");
        TableSchema oldSchema = schema(row -> null);
        TableSchema newSchema = schema(row -> {
            if (row[0].equals(3)) {
                throw badRow;
            }
            return new Struct(ID).put("id", row[0]);
        });
        AtomicReference<TableSchema> current = new AtomicReference<>(oldSchema);
        Event alter = ddl();
        BlockingQueue<EventWrapper> output = new LinkedBlockingQueue<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (var processor = new MySqlParallelEventProcessor(2, 2,
                data -> data instanceof QueryEventData ? null : current.get(), wrapper -> {
                    if (wrapper.getEvent() == alter) {
                        current.set(newSchema);
                    }
                    output.add(wrapper);
                }, failure::set)) {
            processor.start();
            processor.submitEvent(insert(0));
            processor.submitEvent(alter);
            assertSame(newSchema, current.get());
            UpdateRowsEventData data = new UpdateRowsEventData();
            data.setRows(List.of(Map.entry(new Serializable[] {1}, new Serializable[] {2}),
                    Map.entry(new Serializable[] {3}, new Serializable[] {4})));
            processor.submitEvent(event(EventType.UPDATE_ROWS, data));
            assertSame(oldSchema, output.take().getTableSchema());
            assertSame(alter, output.take().getEvent());
            EventWrapper result = output.take();
            assertSame(newSchema, result.getTableSchema());
            assertEquals(1, result.getConvertedRow(0).oldKey().getInt32("id"));
            assertEquals(2, result.getConvertedRow(0).newValue().getInt32("id"));
            assertSame(badRow, result.getConvertedRow(1).error());
            assertNull(failure.get());
        }
    }

    @Test
    void insertAndDeletePreserveTheCorrectRowImage() throws Exception {
        TableSchema table = schema(row -> new Struct(ID).put("id", row[0]));
        BlockingQueue<EventWrapper> output = new LinkedBlockingQueue<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (var processor = new MySqlParallelEventProcessor(
                2, 2, data -> table, output::add, failure::set)) {
            processor.start();
            processor.submitEvent(insert(1));
            DeleteRowsEventData delete = new DeleteRowsEventData();
            delete.setRows(List.of(new Serializable[] {2}, new Serializable[] {3}));
            processor.submitEvent(event(EventType.EXT_DELETE_ROWS, delete));

            var inserted = output.take().getConvertedRow(0);
            assertNull(inserted.oldKey());
            assertNull(inserted.oldValue());
            assertEquals(1, inserted.newValue().getInt32("id"));
            var deleted = output.take();
            assertEquals(2, deleted.getConvertedRow(0).oldValue().getInt32("id"));
            assertEquals(3, deleted.getConvertedRow(1).oldKey().getInt32("id"));
            assertNull(deleted.getConvertedRow(1).newKey());
            assertNull(deleted.getConvertedRow(1).newValue());
            assertNull(failure.get());
        }
    }

    @Test
    void failedDdlUnblocksReaderAndStopsPublication() throws Exception {
        RuntimeException cause = new IllegalStateException("DDL failed");
        BlockingQueue<Throwable> failures = new LinkedBlockingQueue<>();
        try (var processor = new MySqlParallelEventProcessor(2, 1, data -> null, wrapper -> {
            throw cause;
        }, failures::add)) {
            processor.start();
            processor.submitEvent(ddl());
            assertSame(cause, failures.take().getCause());
            processor.submitEvent(insert(1));
        }
    }
}
