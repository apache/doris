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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.doris.cdcclient.common.Env;
import org.apache.doris.cdcclient.exception.StreamLoadException;

import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.sun.net.httpserver.HttpServer;

class DorisBatchStreamLoadTest {

    @Test
    void publishTimeoutAcknowledgesTheBatchOnce() throws Exception {
        List<String> labels = new CopyOnWriteArrayList<>();
        String response =
                "{\"Status\":\"Publish Timeout\",\"NumberLoadedRows\":1,"
                        + "\"NumberFilteredRows\":0,\"LoadBytes\":7}";
        LoadStatistic stats = flushWithResponses(labels, response, response);
        assertEquals(1, labels.size());
        assertEquals(1, stats.getLoadedRows());
        assertEquals(7, stats.getLoadBytes());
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

    private LoadStatistic flushWithResponses(List<String> labels, String first, String next)
            throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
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
            DorisBatchStreamLoad streamLoad = new DorisBatchStreamLoad("1", "test_db");
            try {
                streamLoad.setToken("test-token");
                streamLoad.setDorisUser("test");
                streamLoad.setCurrentTaskId("2");
                streamLoad.writeRecord("test_db", "t", "{\"k\":1}".getBytes(StandardCharsets.UTF_8));
                streamLoad.forceFlush();
                return streamLoad.getLoadStatistic();
            } finally {
                streamLoad.close();
            }
        } finally {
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
        AtomicInteger requests = new AtomicInteger();
        server.createContext(
                "/api/streaming/commit_offset",
                exchange -> {
                    try {
                        exchange.getRequestBody().readAllBytes();
                        requests.incrementAndGet();
                        byte[] body = response.getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(200, body.length);
                        exchange.getResponseBody().write(body);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        try {
            DorisBatchStreamLoad streamLoad = new DorisBatchStreamLoad("1", "test_db");
            try {
                streamLoad.setFrontendAddress("127.0.0.1:" + server.getAddress().getPort());
                streamLoad.setToken("test-token");
                StreamLoadException error = assertThrows(
                        StreamLoadException.class,
                        () -> streamLoad.commitOffset(
                                "2", Collections.emptyList(), 0, new LoadStatistic(), null));
                assertEquals(
                        "StreamLoadException: commit offset failed with: " + expectedReason,
                        ExceptionUtils.getRootCauseMessage(error));
                assertEquals(4, requests.get());
            } finally {
                streamLoad.close();
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void commitOffsetEncodesTableSchemasAsUtf8() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        AtomicReference<String> requestBody = new AtomicReference<>();
        server.createContext(
                "/api/streaming/commit_offset",
                exchange -> {
                    try {
                        requestBody.set(
                                new String(
                                        exchange.getRequestBody().readAllBytes(),
                                        StandardCharsets.UTF_8));
                        byte[] body = "{\"code\":0}".getBytes(StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(200, body.length);
                        exchange.getResponseBody().write(body);
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        try {
            DorisBatchStreamLoad streamLoad = new DorisBatchStreamLoad("1", "test_db");
            try {
                streamLoad.setFrontendAddress("127.0.0.1:" + server.getAddress().getPort());
                streamLoad.setToken("test-token");
                streamLoad.commitOffset(
                        "2",
                        Collections.emptyList(),
                        0,
                        new LoadStatistic(),
                        "{\"table\":\"été\"}");
                assertTrue(requestBody.get().contains("été"));
            } finally {
                streamLoad.close();
            }
        } finally {
            server.stop(0);
        }
    }
}
