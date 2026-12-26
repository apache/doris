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

import org.apache.doris.job.cdc.DataSourceConfigKeys;

import org.apache.kafka.connect.data.Struct;

import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;

import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer.EventDataWrapper;
import io.debezium.relational.TableSchema;
import io.debezium.util.Clock;
import io.debezium.util.Strings;
import io.debezium.util.Threads;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** One binlog reader submits events, workers convert rows and one publisher owns the offset. */
public final class MySqlParallelEventProcessor implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(MySqlParallelEventProcessor.class);
    private static final Duration LOG_INTERVAL = Duration.ofSeconds(10);

    private final int eventParserThreads;
    private final int queueCapacity;
    private final ArrayBlockingQueue<EventWrapper> publishQueue;
    private final ArrayBlockingQueue<EventWrapper> workQueue;
    private final AtomicBoolean stopped = new AtomicBoolean();
    private final List<Thread> threads = new ArrayList<>();
    private final Function<EventData, TableSchema> schemaFor;
    private final Consumer<EventWrapper> publish;
    private final Consumer<Throwable> reportFailure;
    private volatile CompletableFuture<Void> pendingDdl;
    private long nextSequence;
    private volatile CountDownLatch pendingConversion;

    // Only the reader's control loop updates the sampling window.
    private Threads.Timer queueLogTimer;
    private int samples;
    private int conversionWaitSamples;

    public MySqlParallelEventProcessor(
            int eventParserThreads,
            int queueCapacity,
            Function<EventData, TableSchema> schemaFor,
            Consumer<EventWrapper> publish,
            Consumer<Throwable> reportFailure) {
        if (eventParserThreads < 1
                || eventParserThreads > DataSourceConfigKeys.MAX_EVENT_PARSER_THREADS) {
            throw new IllegalArgumentException(
                    "Invalid event_parser_threads: " + eventParserThreads);
        }
        if (queueCapacity < 1
                || queueCapacity > DataSourceConfigKeys.MAX_EVENT_PARSER_QUEUE_CAPACITY) {
            throw new IllegalArgumentException(
                    "Invalid event_parser_queue_capacity: " + queueCapacity);
        }
        this.eventParserThreads = eventParserThreads;
        this.queueCapacity = queueCapacity;
        this.publishQueue = new ArrayBlockingQueue<>(queueCapacity);
        this.workQueue = new ArrayBlockingQueue<>(queueCapacity);
        this.schemaFor = schemaFor;
        this.publish = publish;
        this.reportFailure = reportFailure;
        // The binlog reader thread already carries the job tag. The connector name is shared.
        String name = Thread.currentThread().getName();
        for (int i = 0; i < eventParserThreads; i++) {
            threads.add(new Thread(this::runWorker, name + "-convert-" + i));
        }
        threads.add(new Thread(this::runPublisher, name + "-publish"));
    }

    public void start() {
        threads.forEach(Thread::start);
    }

    public void submitEvent(Event event) {
        if (stopped.get()) {
            return;
        }
        try {
            TableSchema conversionSchema = schemaFor.apply(event.getData());
            EventWrapper wrapper = new EventWrapper(nextSequence++, event, conversionSchema);
            if (wrapper.ddlDone != null) {
                pendingDdl = wrapper.ddlDone;
            }
            // Register order before handing the same reference to a worker.
            enqueue(publishQueue, wrapper);
            if (conversionSchema != null) {
                enqueue(workQueue, wrapper);
            } else if (wrapper.ddlDone != null && !stopped.get()) {
                wrapper.ddlDone.get();
                pendingDdl = null;
            }
        } catch (Throwable failure) {
            // BinaryLogClient logs listener exceptions and continues reading. Report to the reader
            // here.
            stop(failure);
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void enqueue(ArrayBlockingQueue<EventWrapper> queue, EventWrapper event)
            throws InterruptedException {
        // Only a full queue needs a timeout. A reconnect can replace the calling thread.
        while (!stopped.get() && !queue.offer(event, 100, TimeUnit.MILLISECONDS)) {
            // Recheck cancellation while the publisher is backpressured.
        }
    }

    public boolean isStopped() {
        return stopped.get();
    }

    public int getWorkQueueSize() {
        return workQueue.size();
    }

    public int getPublishQueueSize() {
        return publishQueue.size();
    }

    boolean isWaitingForConversion() {
        CountDownLatch latch = pendingConversion;
        return latch != null && latch.getCount() > 0;
    }

    public void sampleAndLogQueues(long serverId, Clock clock) {
        if (queueLogTimer == null) {
            queueLogTimer = Threads.timer(clock, LOG_INTERVAL);
        }
        samples++;
        if (isWaitingForConversion()) {
            conversionWaitSamples++;
        }
        if (queueLogTimer.expired()) {
            LOG.info(
                    "MySQL parallel event queues: server_id={}, workers={}, capacity={},"
                            + " work_queue_size={}, publish_queue_size={}, publish_wait_conversion_pct={}",
                    serverId,
                    eventParserThreads,
                    queueCapacity,
                    getWorkQueueSize(),
                    getPublishQueueSize(),
                    Math.round(1000.0 * conversionWaitSamples / samples) / 10.0);
            samples = 0;
            conversionWaitSamples = 0;
            queueLogTimer = Threads.timer(clock, LOG_INTERVAL);
        }
    }

    private void runWorker() {
        try {
            while (!stopped.get()) {
                EventWrapper wrapper = workQueue.take();
                wrapper.convert();
                wrapper.conversionDone.countDown();
            }
        } catch (Throwable failure) {
            stop(failure);
        }
    }

    private void runPublisher() {
        try {
            while (!stopped.get()) {
                EventWrapper wrapper = publishQueue.take();
                if (wrapper.conversionDone != null) {
                    pendingConversion = wrapper.conversionDone;
                    wrapper.conversionDone.await();
                }
                if (stopped.get()) {
                    return;
                }
                try {
                    publish.accept(wrapper);
                } catch (RuntimeException e) {
                    throw new IllegalStateException(
                            "Failed to publish binlog event "
                                    + wrapper.sequence
                                    + " ("
                                    + wrapper.event.getHeader().getEventType()
                                    + ")",
                            e);
                }
                if (wrapper.ddlDone != null) {
                    wrapper.ddlDone.complete(null);
                }
            }
        } catch (Throwable failure) {
            stop(failure);
        } finally {
            pendingConversion = null;
        }
    }

    private void stop(Throwable failure) {
        if (stopped.compareAndSet(false, true)) {
            CompletableFuture<Void> ddl = pendingDdl;
            if (ddl != null) {
                if (failure == null) {
                    ddl.cancel(false);
                } else {
                    ddl.completeExceptionally(failure);
                }
            }
            for (Thread thread : threads) {
                if (thread != Thread.currentThread()) {
                    thread.interrupt();
                }
            }
            if (failure != null) {
                reportFailure.accept(failure);
            }
        }
    }

    @Override
    public void close() {
        stop(null);
        boolean interrupted = false;
        for (Thread thread : threads) {
            while (thread.isAlive()) {
                try {
                    thread.join();
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        }
        publishQueue.clear();
        workQueue.clear();
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    public static final class EventWrapper {
        private final long sequence;
        private final Event event;
        private final TableSchema schema;
        private final CountDownLatch conversionDone;
        private final CompletableFuture<Void> ddlDone;
        private List<ConvertedRow> dmlResults;

        private EventWrapper(long sequence, Event event, TableSchema schema) {
            this.sequence = sequence;
            this.event = event;
            this.schema = schema;
            this.conversionDone = schema == null ? null : new CountDownLatch(1);
            this.ddlDone = requiresBarrier(event) ? new CompletableFuture<>() : null;
        }

        public Event getEvent() {
            return event;
        }

        public TableSchema getTableSchema() {
            return schema;
        }

        public ConvertedRow getConvertedRow(int rowIndex) {
            return dmlResults.get(rowIndex);
        }

        private static boolean requiresBarrier(Event event) {
            if (event.getHeader().getEventType() != EventType.QUERY) {
                return false;
            }
            EventData data = EventDataWrapper.internal(event.getData());
            if (!(data instanceof QueryEventData query)) {
                return true;
            }
            // Mirror the transaction checks in MySqlStreamingChangeEventSource.handleQueryEvent().
            // Other queries may change the schema before the next row event binds it.
            String sql = query.getSql().trim();
            if (sql.equalsIgnoreCase("BEGIN") || sql.equalsIgnoreCase("COMMIT")) {
                return false;
            }
            String upperCasedStatementBegin = Strings.getBegin(sql, 7).toUpperCase();
            return !upperCasedStatementBegin.startsWith("XA ");
        }

        private void convert() {
            EventData data = event.getData();
            if (data instanceof WriteRowsEventData insert) {
                dmlResults = new ArrayList<>(insert.getRows().size());
                for (Serializable[] row : insert.getRows()) {
                    dmlResults.add(ConvertedRow.convert(schema, null, row));
                }
            } else if (data instanceof UpdateRowsEventData update) {
                dmlResults = new ArrayList<>(update.getRows().size());
                for (Map.Entry<Serializable[], Serializable[]> row : update.getRows()) {
                    dmlResults.add(ConvertedRow.convert(schema, row.getKey(), row.getValue()));
                }
            } else if (data instanceof DeleteRowsEventData delete) {
                dmlResults = new ArrayList<>(delete.getRows().size());
                for (Serializable[] row : delete.getRows()) {
                    dmlResults.add(ConvertedRow.convert(schema, row, null));
                }
            } else {
                throw new IllegalArgumentException(
                        "Unsupported row event: " + event.getHeader().getEventType());
            }
        }
    }

    public record ConvertedRow(
            Struct oldKey,
            Struct newKey,
            Struct oldValue,
            Struct newValue,
            RuntimeException error) {
        static ConvertedRow convert(TableSchema schema, Object[] before, Object[] after) {
            try {
                Struct oldKey = schema.keyFromColumnData(before);
                Struct newKey = schema.keyFromColumnData(after);
                Struct newValue = schema.valueFromColumnData(after);
                Struct oldValue = schema.valueFromColumnData(before);
                return new ConvertedRow(oldKey, newKey, oldValue, newValue, null);
            } catch (RuntimeException e) {
                // The publisher skips rows already processed before restart. For other rows,
                // rethrow in the emitter so the dispatcher applies the same policy as serial mode.
                return new ConvertedRow(null, null, null, null, e);
            }
        }
    }
}
