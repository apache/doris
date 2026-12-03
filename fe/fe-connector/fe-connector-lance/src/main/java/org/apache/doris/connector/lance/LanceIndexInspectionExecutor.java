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

import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/** Bounds native index inspection across the catalogs of this Lance plugin. */
final class LanceIndexInspectionExecutor {
    private static final int MAX_CONCURRENT_READS = 4;
    private static final int MAX_QUEUED_READS = 16;
    private static final Duration WAIT_LIMIT = Duration.ofSeconds(60);
    private static final ThreadPoolExecutor EXECUTOR = newExecutor();

    private LanceIndexInspectionExecutor() {
    }

    private static ThreadPoolExecutor newExecutor() {
        ThreadPoolExecutor executor = new ThreadPoolExecutor(MAX_CONCURRENT_READS, MAX_CONCURRENT_READS,
                60, TimeUnit.SECONDS, new ArrayBlockingQueue<>(MAX_QUEUED_READS), task -> {
                    Thread worker = new Thread(null, task, "lance-index-inspection", 0, false);
                    worker.setDaemon(true);
                    worker.setContextClassLoader(LanceIndexInspectionExecutor.class.getClassLoader());
                    return worker;
                });
        executor.allowCoreThreadTimeOut(true);
        return executor;
    }

    static <T> T execute(String failureContext, Supplier<T> inspection) {
        return execute(EXECUTOR, WAIT_LIMIT, failureContext, inspection);
    }

    static <T> T execute(ThreadPoolExecutor executor, Duration waitLimit, String failureContext,
            Supplier<T> inspection) {
        long deadline = System.nanoTime() + waitLimit.toNanos();
        FutureTask<T> task = new FutureTask<>(() -> {
            if (deadline - System.nanoTime() <= 0) {
                throw timeout(failureContext, waitLimit);
            }
            return inspection.get();
        });
        try {
            executor.execute(task);
        } catch (RejectedExecutionException e) {
            throw new DorisConnectorException(failureContext + ": Lance index inspection capacity is exhausted");
        }
        try {
            return task.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            throw timeout(failureContext, waitLimit);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DorisConnectorException(failureContext + ": interrupted while waiting for index inspection");
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException) {
                throw (RuntimeException) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw new AssertionError(cause);
        } finally {
            // Drop work that has not started. A running JNI call keeps its resources until its worker returns.
            if (task.cancel(false)) {
                executor.remove(task);
            }
        }
    }

    private static DorisConnectorException timeout(String failureContext, Duration waitLimit) {
        return new DorisConnectorException(failureContext + ": Lance index inspection timed out after "
                + waitLimit.toMillis() + " ms");
    }
}
