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

package org.apache.doris.connector.lance;

import org.apache.doris.connector.spi.DorisConnectorException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

class LanceIndexInspectionExecutorTest {
    private static final String FAILURE_CONTEXT = "Failed to load Lance index metadata for db.t";

    @Test
    void expiredQueuedInspectionFreesTheSlotAndNeverRuns() throws Exception {
        ThreadPoolExecutor executor = singleWorker();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            executor.execute(() -> {
                started.countDown();
                await(release);
            });
            Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));
            DorisConnectorException expired = Assertions.assertThrows(DorisConnectorException.class,
                    () -> LanceIndexInspectionExecutor.execute(executor, Duration.ofMillis(20), FAILURE_CONTEXT,
                            () -> Assertions.fail("expired inspection started")));
            Assertions.assertTrue(expired.getMessage().contains("timed out"), expired.getMessage());
            Assertions.assertTrue(executor.getQueue().isEmpty());
            executor.submit(() -> { });
            DorisConnectorException full = Assertions.assertThrows(DorisConnectorException.class,
                    () -> LanceIndexInspectionExecutor.execute(executor, Duration.ofSeconds(1), FAILURE_CONTEXT,
                            () -> Assertions.fail("inspection ran despite full capacity")));
            Assertions.assertTrue(full.getMessage().contains("capacity is exhausted"), full.getMessage());
        } finally {
            release.countDown();
            executor.shutdown();
            Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void timingOutDoesNotInterruptOrReleaseTheRunningInspection() throws Exception {
        ThreadPoolExecutor executor = singleWorker();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        try {
            executor.prestartCoreThread();
            DorisConnectorException expired = Assertions.assertThrows(DorisConnectorException.class,
                    () -> LanceIndexInspectionExecutor.execute(executor, Duration.ofSeconds(1), FAILURE_CONTEXT, () -> {
                        started.countDown();
                        await(release);
                        finished.countDown();
                        return null;
                    }));
            Assertions.assertTrue(expired.getMessage().contains("timed out"), expired.getMessage());
            Assertions.assertEquals(0, started.getCount());
            Assertions.assertEquals(1, finished.getCount());
        } finally {
            release.countDown();
            executor.shutdown();
            Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
        Assertions.assertEquals(0, finished.getCount());
    }

    private static ThreadPoolExecutor singleWorker() {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(1));
    }

    private static void await(CountDownLatch latch) {
        try {
            Assertions.assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            Assertions.fail("inspection worker was interrupted", e);
        }
    }
}
