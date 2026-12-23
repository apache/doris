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

package org.apache.doris.cdcclient.sink;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.doris.cdcclient.common.CdcResourceManager;
import org.apache.doris.cdcclient.common.Env;
import org.apache.doris.cdcclient.exception.StreamLoadException;
import org.apache.doris.job.cdc.request.WriteRecordRequest;

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicInteger;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;

@Isolated
class DorisBatchStreamLoadTest {

    private static WriteRecordRequest request(String taskId) {
        WriteRecordRequest request = new WriteRecordRequest();
        request.setTaskId(taskId);
        request.setTargetDb("db");
        request.setToken("token");
        return request;
    }

    @Test
    void publishTimeoutAcknowledgesTheBatchOnce() throws Exception {
        List<String> labels = new CopyOnWriteArrayList<>();
        String response =
                "{\"Status\":\"Publish Timeout\",\"NumberLoadedRows\":1,"
                        + "\"NumberFilteredRows\":0,\"LoadBytes\":7}";
        JsonNode stats = flushWithResponses(labels, response, response);
        assertEquals(1, labels.size());
        assertEquals(1, stats.get("loadedRows").asLong());
        assertEquals(7, stats.get("loadBytes").asLong());
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                "{\"Status\":\"Fail\",\"Message\":\"rejected\",\"FirstErrorMsg\":\"bad value\"}|bad value",
                "|503"
            })
    void runningLabelDoesNotHideTheFirstError(String first, String expectedReason) {
        List<String> labels = new CopyOnWriteArrayList<>();
        StreamLoadException failure =
                assertThrows(
                        StreamLoadException.class,
                        () ->
                                flushWithResponses(
                                        labels,
                                        first,
                                        "{\"Status\":\"Label Already Exists\","
                                                + "\"ExistingJobStatus\":\"RUNNING\","
                                                + "\"Message\":\"label in use\"}"));
        String reason = ExceptionUtils.getRootCauseMessage(failure);
        assertEquals(4, labels.size());
        assertEquals(1, labels.stream().distinct().count());
        String[] errors = reason.split(", Last error: ");
        assertEquals(2, errors.length, reason);
        assertTrue(
                errors[0].startsWith("StreamLoadException: Target table test_db.t, First error: "),
                reason);
        assertTrue(errors[0].contains(expectedReason), reason);
        assertTrue(errors[1].contains("label in use"), reason);
    }

    @Test
    void identicalErrorsIncludeTheTargetTableAndRowDetailOnce() {
        String response =
                "{\"Status\":\"Fail\",\"Message\":\"[DATA_QUALITY_ERROR]Encountered unqualified data\","
                        + "\"FirstErrorMsg\":\"column(k) is null\",\"ErrorURL\":\"url\"}";
        StreamLoadException failure =
                assertThrows(
                        StreamLoadException.class,
                        () -> flushWithResponses(new CopyOnWriteArrayList<>(), response, response));
        assertEquals(
                "StreamLoadException: Target table test_db.t, stream load error: "
                        + "[DATA_QUALITY_ERROR]Encountered unqualified data, "
                        + "first_error_msg: column(k) is null, see more in url",
                ExceptionUtils.getRootCauseMessage(failure));
    }

    private CompletableFuture<JsonNode> captureCommit(HttpServer server) {
        CompletableFuture<JsonNode> committed = new CompletableFuture<>();
        server.createContext("/api/streaming/commit_offset", exchange -> {
            try (exchange) {
                var commit = new ObjectMapper().readTree(exchange.getRequestBody());
                committed.complete(commit);
                byte[] response = "{\"code\":0}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            }
        });
        return committed;
    }

    private JsonNode flushWithResponses(List<String> labels, String first, String next)
            throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var committed = captureCommit(server);
        server.createContext(
                "/api/test_db/t/_stream_load",
                exchange -> {
                    try {
                        exchange.getRequestBody().readAllBytes();
                        String response = labels.isEmpty() ? first : next;
                        labels.add(exchange.getRequestHeaders().getFirst("label"));
                        if (response == null) {
                            exchange.sendResponseHeaders(503, -1);
                            return;
                        }
                        byte[] body = response.getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(200, body.length);
                        exchange.getResponseBody().write(body);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        Env env = Env.getCurrentEnv();
        int previousPort = URI.create("http://" + env.getBackendHostPort()).getPort();
        try {
            env.setBackendHttpPort(server.getAddress().getPort());
            DorisBatchStreamLoad job = new DorisBatchStreamLoad("1");
            WriteRecordRequest task = request("2");
            task.setTargetDb("test_db");
            task.setDorisUser("test");
            task.setFrontendAddress("127.0.0.1:" + server.getAddress().getPort());
            job.prepareTask(task);
            try {
                job.writeRecord("2", "t", "{\"k\":1}".getBytes(StandardCharsets.UTF_8));
                job.forceFlush("2");
                job.commitOffset("2", Collections.emptyList(), 1, null);
                return committed.get(5, SECONDS);
            } finally {
                job.close();
            }
        } finally {
            env.setBackendHttpPort(previousPort);
            server.stop(0);
        }
    }

    @Test
    void failedWorkerStartCanBeRetriedOnTheSameWriter() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        DorisBatchStreamLoad writer = new DorisBatchStreamLoad("start-failure") {
            @Override
            Thread newWorker() {
                if (attempts.incrementAndGet() == 1) {
                    return new Thread() {
                        @Override
                        public synchronized void start() {
                            throw new OutOfMemoryError("unable to create native thread");
                        }
                    };
                }
                return super.newWorker();
            }
        };
        try {
            assertThrows(OutOfMemoryError.class, () -> writer.prepareTask(request("1")));
            assertTrue(writer.isIdle());
            writer.prepareTask(request("2"));
            assertEquals(2, attempts.get());
            CompletableFuture.runAsync(() -> writer.forceFlush("2")).get(5, SECONDS);
        } finally {
            writer.close();
        }
    }

    @Test
    void lateIdleCallbackCannotRetireAReactivatedWriter() throws Exception {
        CountDownLatch retiring = new CountDownLatch(1);
        CompletableFuture<Void> resume = new CompletableFuture<>();
        CompletableFuture<Boolean> stillIdle = new CompletableFuture<>();
        DorisBatchStreamLoad writer = new DorisBatchStreamLoad("reactivated", idle -> {
            retiring.countDown();
            resume.join();
            stillIdle.complete(idle.isIdle());
        }) {
            @Override
            long idleTimeoutNanos() {
                return java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(50);
            }
        };
        try {
            writer.prepareTask(request("1"));
            assertFalse(retiring.await(150, java.util.concurrent.TimeUnit.MILLISECONDS));
            writer.closeTask("1");
            assertTrue(retiring.await(5, SECONDS));
            writer.prepareTask(request("2"));
            resume.complete(null);
            assertFalse(stillIdle.get(5, SECONDS));
            CompletableFuture.runAsync(() -> writer.forceFlush("2")).get(5, SECONDS);
        } finally {
            resume.complete(null);
            writer.close();
        }
    }

    @Test
    void interruptedWriterStartupDoesNotLeaveALoadThread() throws Exception {
        String jobId = "cancel-during-start";
        FutureTask<Void> start =
                new FutureTask<>(
                        () -> {
                            Thread.currentThread().interrupt();
                            new DorisBatchStreamLoad(jobId).prepareTask(request("11"));
                            return null;
                        });
        new Thread(start).start();
        ExecutionException failure =
                assertThrows(ExecutionException.class, () -> start.get(5, SECONDS));
        assertTrue(failure.getCause().getCause() instanceof InterruptedException);
        String name = "-stream-load-executor-" + jobId + "-";
        await().atMost(5, SECONDS)
                .until(() -> Thread.getAllStackTraces().keySet().stream()
                        .noneMatch(thread -> thread.getName().contains(name)));
    }

    @Test
    void processPressureUsesPendingBytesAcrossTables() {
        CdcResourceManager resources = Env.getCurrentEnv().getCdcResourceManager();
        AtomicInteger flushes = new AtomicInteger();
        DorisBatchStreamLoad job = new DorisBatchStreamLoad("many-tables") {
            @Override
            public void forceFlush(String taskId) {
                flushes.incrementAndGet();
            }
        };
        job.prepareTask(request("12"));
        long limit = resources.getSinkByteLimit();
        resources.addSinkBufferedBytes(limit);
        try {
            byte[] row = new byte[1024 * 1024];
            for (int i = 1; i < 10; i++) {
                job.writeRecord("12", "t" + i, row);
            }
            assertEquals(0, flushes.get());
            job.writeRecord("12", "t10", row);
            assertEquals(1, flushes.get());
        } finally {
            job.close();
            resources.addSinkBufferedBytes(-limit);
        }
        assertEquals(0, resources.getSinkBufferedBytes());
    }

    @Test
    void crossingProcessThresholdFlushesCurrentJobAndCountsRetries() throws Exception {
        Env env = Env.getCurrentEnv();
        CdcResourceManager resources = env.getCdcResourceManager();
        long initialBytes = resources.getSinkByteLimit() - 5;
        List<String> bodies = new CopyOnWriteArrayList<>();
        List<String> labels = new CopyOnWriteArrayList<>();
        CountDownLatch retry = new CountDownLatch(1);
        CountDownLatch respond = new CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/db/b/_stream_load", exchange -> {
            try {
                labels.add(exchange.getRequestHeaders().getFirst("label"));
                bodies.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                if (bodies.size() == 1) {
                    exchange.sendResponseHeaders(503, -1);
                    return;
                }
                retry.countDown();
                if (!respond.await(15, SECONDS)) {
                    throw new IOException("Timed out waiting for response");
                }
                byte[] response = ("{\"Status\":\"Success\",\"NumberLoadedRows\":1,"
                        + "\"NumberFilteredRows\":0,\"LoadBytes\":3}").getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();
        int previousPort = URI.create("http://" + env.getBackendHostPort()).getPort();
        env.setBackendHttpPort(server.getAddress().getPort());
        DorisBatchStreamLoad firstJob = new DorisBatchStreamLoad("1");
        DorisBatchStreamLoad secondJob = new DorisBatchStreamLoad("2");
        firstJob.prepareTask(request("13"));
        secondJob.prepareTask(request("14"));
        resources.addSinkBufferedBytes(initialBytes);
        try {
            firstJob.writeRecord("13", "a", new byte[2]);
            firstJob.writeRecord("13", "a", new byte[2]);
            assertEquals(initialBytes + 5, resources.getSinkBufferedBytes());
            int minimum = Math.toIntExact(resources.getSinkEarlyFlushMinBytes());
            String payload = "x".repeat(minimum - 4);
            CompletableFuture<Void> write =
                    CompletableFuture.runAsync(
                            () -> {
                                secondJob.writeRecord(
                                        "14", "b", "abc".getBytes(StandardCharsets.UTF_8));
                                secondJob.writeRecord(
                                        "14", "b", payload.getBytes(StandardCharsets.UTF_8));
                            });
            assertTrue(retry.await(10, SECONDS));
            assertEquals(
                    List.of(minimum, minimum), bodies.stream().map(String::length).toList());
            assertEquals("abc\n" + payload, bodies.get(0));
            assertEquals(bodies.get(0), bodies.get(1));
            assertTrue(labels.get(0).startsWith("2_14_"));
            assertEquals(labels.get(0), labels.get(1));
            assertEquals(initialBytes + 5 + minimum, resources.getSinkBufferedBytes());
            assertFalse(write.isDone());
            respond.countDown();
            write.get(5, SECONDS);
            assertEquals(initialBytes + 5, resources.getSinkBufferedBytes());
        } finally {
            respond.countDown();
            firstJob.close();
            firstJob.close();
            secondJob.close();
            resources.addSinkBufferedBytes(-initialBytes);
            env.setBackendHttpPort(previousPort);
            server.stop(0);
        }
        assertEquals(0, resources.getSinkBufferedBytes());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closeReleasesPendingBatchesButRetainsInFlightBytes(boolean interruptProducer) throws Exception {
        Env env = Env.getCurrentEnv();
        CdcResourceManager resources = env.getCdcResourceManager();
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch respond = new CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try {
                exchange.getRequestBody().readAllBytes();
                received.countDown();
                if (!respond.await(15, SECONDS)) {
                    throw new IOException("Timed out waiting for response");
                }
                byte[] response = ("{\"Status\":\"Success\",\"NumberLoadedRows\":1,"
                        + "\"NumberFilteredRows\":0,\"LoadBytes\":4}").getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();
        int previousPort = URI.create("http://" + env.getBackendHostPort()).getPort();
        env.setBackendHttpPort(server.getAddress().getPort());
        DorisBatchStreamLoad job = new DorisBatchStreamLoad("3");
        job.prepareTask(request("15"));
        try {
            int inFlight = Math.toIntExact(resources.getSinkEarlyFlushMinBytes());
            job.writeRecord("15", "a", new byte[inFlight]);
            job.bufferFullFlush("15", "db.a");
            assertTrue(received.await(5, SECONDS));
            // Pressure from another job must not turn this small write into a synchronous flush.
            resources.addSinkBufferedBytes(resources.getSinkByteLimit());
            try {
                CompletableFuture.runAsync(() -> job.writeRecord("15", "b", new byte[3]))
                        .get(5, SECONDS);
            } finally {
                resources.addSinkBufferedBytes(-resources.getSinkByteLimit());
            }
            job.bufferFullFlush("15", "db.b");
            job.writeRecord("15", "c", new byte[2]);
            FutureTask<Void> flush = new FutureTask<>(() -> job.forceFlush("15"), null);
            Thread producer = new Thread(flush);
            producer.start();
            // The worker awaits the HTTP response and the one-slot queue holds db.b.
            await().atMost(5, SECONDS).until(() -> producer.getState() == Thread.State.WAITING);
            job.writeRecord("15", "d", new byte[1]);
            assertEquals(inFlight + 6, resources.getSinkBufferedBytes());
            if (interruptProducer) {
                producer.interrupt();
                assertThrows(ExecutionException.class, () -> flush.get(5, SECONDS));
                assertEquals(inFlight + 4, resources.getSinkBufferedBytes());
            }
            job.closeTask("15");
            job.closeTask("15");
            assertThrows(ExecutionException.class, () -> flush.get(5, SECONDS));
            assertEquals(inFlight, resources.getSinkBufferedBytes());
            respond.countDown();
            await().atMost(5, SECONDS).until(() -> resources.getSinkBufferedBytes() == 0);
        } finally {
            respond.countDown();
            job.close();
            env.setBackendHttpPort(previousPort);
            server.stop(0);
        }
    }

    @Test
    void successorWaitsForInFlightLoadAndDropsCancelledBuffers() throws Exception {
        Env env = Env.getCurrentEnv();
        int previousPort = URI.create("http://" + env.getBackendHostPort()).getPort();
        List<String> requests = new CopyOnWriteArrayList<>();
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch respond = new CountDownLatch(1);
        CountDownLatch successorSent = new CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var committed = captureCommit(server);
        // Separate handlers so the server itself cannot serialize overlapping PUTs.
        var handlers = Executors.newCachedThreadPool();
        server.setExecutor(handlers);
        server.createContext("/", exchange -> {
            try {
                String label = exchange.getRequestHeaders().getFirst("label");
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                requests.add(label.substring(0, label.lastIndexOf('_')) + ":" + body);
                if (body.equals("old")) {
                    received.countDown();
                    if (!respond.await(15, SECONDS)) {
                        throw new IOException("Timed out waiting for response");
                    }
                } else {
                    successorSent.countDown();
                }
                byte[] response = ("{\"Status\":\"Success\",\"NumberLoadedRows\":1,"
                        + "\"NumberFilteredRows\":0,\"LoadBytes\":3}").getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        server.start();
        env.setBackendHttpPort(server.getAddress().getPort());
        DorisBatchStreamLoad job = new DorisBatchStreamLoad("23");
        job.prepareTask(request("1"));
        try {
            job.writeRecord("1", "t", "old".getBytes(StandardCharsets.UTF_8));
            job.bufferFullFlush("1", "db.t");
            assertTrue(received.await(5, SECONDS));
            job.writeRecord("1", "t", "discard".getBytes(StandardCharsets.UTF_8));
            job.bufferFullFlush("1", "db.t");
            // Take over during the first PUT, then cancel the second task before it can send.
            job.prepareTask(request("2"));
            job.writeRecord("2", "t", "cancelled".getBytes(StandardCharsets.UTF_8));
            job.bufferFullFlush("2", "db.t");
            job.closeTask("2");
            WriteRecordRequest next = request("3");
            next.setFrontendAddress("127.0.0.1:" + server.getAddress().getPort());
            job.prepareTask(next);
            job.writeRecord("3", "t", "new".getBytes(StandardCharsets.UTF_8));
            job.bufferFullFlush("3", "db.t");
            job.closeTask("1");
            assertThrows(StreamLoadException.class, () -> job.writeRecord("1", "t", new byte[1]));
            assertThrows(StreamLoadException.class, () -> job.forceFlush("1"));
            assertThrows(
                    StreamLoadException.class,
                    () -> job.commitOffset("1", Collections.emptyList(), 1, null));
            assertFalse(committed.isDone());
            assertFalse(successorSent.await(1, SECONDS));
            respond.countDown();
            CompletableFuture.runAsync(() -> job.forceFlush("3")).get(5, SECONDS);
            assertEquals(List.of("23_1:old", "23_3:new"), requests);
            job.commitOffset("3", Collections.emptyList(), 1, null);
            assertEquals(1L, committed.get(5, SECONDS).get("loadedRows").asLong());
            assertEquals(0, env.getCdcResourceManager().getSinkBufferedBytes());
        } finally {
            respond.countDown();
            job.close();
            env.setBackendHttpPort(previousPort);
            server.stop(0);
            handlers.shutdownNow();
        }
    }

    @Test
    void failedLoadReleasesQueuedAndInFlightRecords() throws Exception {
        Env env = Env.getCurrentEnv();
        CdcResourceManager resources = env.getCdcResourceManager();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var committed = captureCommit(server);
        List<String> labels = new CopyOnWriteArrayList<>();
        server.createContext("/", exchange -> {
            try {
                exchange.getRequestBody().readAllBytes();
                labels.add(exchange.getRequestHeaders().getFirst("label"));
                if (labels.size() <= 4) {
                    exchange.sendResponseHeaders(503, -1);
                    return;
                }
                byte[] body = ("{\"Status\":\"Success\",\"NumberLoadedRows\":1,"
                        + "\"NumberFilteredRows\":0,\"LoadBytes\":7}").getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            } finally {
                exchange.close();
            }
        });
        server.start();
        int previousPort = URI.create("http://" + env.getBackendHostPort()).getPort();
        env.setBackendHttpPort(server.getAddress().getPort());
        DorisBatchStreamLoad job = new DorisBatchStreamLoad("4");
        job.prepareTask(request("16"));
        try {
            job.writeRecord("16", "a", new byte[2]);
            job.writeRecord("16", "b", new byte[3]);
            assertThrows(StreamLoadException.class, () -> job.forceFlush("16"));
            assertEquals(4, labels.size());
            assertEquals(1L, labels.stream().distinct().count());
            await().atMost(5, SECONDS).until(() -> resources.getSinkBufferedBytes() == 0);
            job.closeTask("16");
            WriteRecordRequest next = request("17");
            next.setFrontendAddress("127.0.0.1:" + server.getAddress().getPort());
            job.prepareTask(next);
            job.writeRecord("17", "a", new byte[7]);
            CompletableFuture.runAsync(() -> job.forceFlush("17")).get(5, SECONDS);
            assertEquals(5, labels.size());
            assertTrue(labels.get(4).startsWith("4_17_"));
            job.commitOffset("17", Collections.emptyList(), 1, null);
            JsonNode stats = committed.get(5, SECONDS);
            assertEquals(17, stats.get("taskId").asLong());
            assertEquals(1, stats.get("loadedRows").asLong());
            assertEquals(7, stats.get("loadBytes").asLong());
            assertEquals(0, resources.getSinkBufferedBytes());
        } finally {
            job.close();
            env.setBackendHttpPort(previousPort);
            server.stop(0);
        }
    }

    @ParameterizedTest
    @CsvSource(
            delimiter = '|',
            value = {
                "{\"code\":1,\"msg\":\"Error\",\"data\":\"Offset commit rejected\"}|Offset commit rejected",
                "{\"code\":1,\"msg\":\"Offset commit rejected\",\"data\":null}|Offset commit rejected",
                "{\"code\":1,\"msg\":\"\",\"data\":null}|HTTP/1.1 200 OK"
            })
    void commitOffsetPreservesFailureReasonAfterRetries(String response, String expectedReason)
            throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        List<Long> taskIds = new CopyOnWriteArrayList<>();
        server.createContext(
                "/api/streaming/commit_offset",
                exchange -> {
                    try {
                        var commit = new ObjectMapper().readTree(exchange.getRequestBody());
                        taskIds.add(commit.get("taskId").asLong());
                        byte[] body = response.getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(200, body.length);
                        exchange.getResponseBody().write(body);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        try {
            DorisBatchStreamLoad job = new DorisBatchStreamLoad("1");
            WriteRecordRequest task = request("2");
            task.setFrontendAddress("127.0.0.1:" + server.getAddress().getPort());
            job.prepareTask(task);
            try {
                StreamLoadException error = assertThrows(
                        StreamLoadException.class,
                        () -> job.commitOffset("2", Collections.emptyList(), 0, null));
                assertEquals(
                        "StreamLoadException: commit offset failed with: " + expectedReason,
                        ExceptionUtils.getRootCauseMessage(error));
                assertEquals(List.of(2L, 2L, 2L, 2L), taskIds);
            } finally {
                job.close();
            }
        } finally {
            server.stop(0);
        }
    }
}
