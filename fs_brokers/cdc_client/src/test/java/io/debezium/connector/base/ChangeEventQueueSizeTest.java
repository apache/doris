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

package io.debezium.connector.base;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.source.SourceRecord;

import io.debezium.pipeline.DataChangeEvent;
import io.debezium.util.LoggingContext;
import io.debezium.util.ObjectSizeCalculator;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

class ChangeEventQueueSizeTest {
    private static DataChangeEvent event(int bytes) {
        return new DataChangeEvent(new SourceRecord(
                Map.of("server", "test"), Map.of("pos", 1L), "topic", Schema.BYTES_SCHEMA, new byte[bytes]));
    }

    private static ChangeEventQueue<DataChangeEvent> queue(long byteLimit) {
        return new ChangeEventQueue.Builder<DataChangeEvent>()
                .pollInterval(Duration.ofMillis(50))
                .maxQueueSize(4)
                .maxBatchSize(1)
                .maxQueueSizeInBytes(byteLimit)
                .loggingContextSupplier(() -> LoggingContext.forConnector("mysql", "test", "queue"))
                .build();
    }

    @Test
    void countsSharedObjectsAgainForEachRecordAndDrainsInOrder() throws InterruptedException {
        ChangeEventQueue<DataChangeEvent> queue = queue(Long.MAX_VALUE);
        DataChangeEvent small = event(32);
        DataChangeEvent large = event(4096);
        long smallSize = ObjectSizeCalculator.getObjectSize(small);
        long largeSize = ObjectSizeCalculator.getObjectSize(large);

        queue.enqueue(small);
        queue.enqueue(large);
        queue.enqueue(small);
        assertEquals(2 * smallSize + largeSize, queue.currentQueueSizeInBytes());
        assertSame(small, queue.poll().get(0));
        assertEquals(smallSize + largeSize, queue.currentQueueSizeInBytes());
        assertSame(large, queue.poll().get(0));
        assertEquals(smallSize, queue.currentQueueSizeInBytes());
        assertSame(small, queue.poll().get(0));
        assertEquals(0, queue.currentQueueSizeInBytes());
    }

    @Test
    void byteLimitBlocksProducerUntilPoll() throws Exception {
        DataChangeEvent record = event(1024);
        long size = ObjectSizeCalculator.getObjectSize(record);
        ChangeEventQueue<DataChangeEvent> queue = queue(size);
        queue.enqueue(record);

        CountDownLatch started = new CountDownLatch(1);
        FutureTask<Void> producer = new FutureTask<>(() -> {
            started.countDown();
            queue.enqueue(record);
            return null;
        });
        new Thread(producer).start();
        try {
            assertTrue(started.await(5, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> producer.get(100, TimeUnit.MILLISECONDS));
            assertSame(record, queue.poll().get(0));
            producer.get(5, TimeUnit.SECONDS);
            assertEquals(size, queue.currentQueueSizeInBytes());
        } finally {
            producer.cancel(true);
        }
    }

    @Test
    void zeroLimitDisablesByteAccounting() throws InterruptedException {
        ChangeEventQueue<DataChangeEvent> queue = queue(0);
        DataChangeEvent record = event(1024);
        queue.enqueue(record);
        assertEquals(0, queue.currentQueueSizeInBytes());
        assertSame(record, queue.poll().get(0));
    }
}
