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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.DorisConnectorException;

import com.sun.net.httpserver.HttpServer;
import org.apache.iceberg.rest.HTTPClient;
import org.apache.iceberg.rest.RESTClient;
import org.apache.iceberg.rest.auth.AuthSession;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

public class NetworkCheckedRestClientTest {
    @Test
    void realHttpRequestsAndDerivedOAuthClientsCannotRunOutsideTheGuard() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        server.createContext("/v1/config", exchange -> {
            requests.incrementAndGet();
            byte[] response = "{\"defaults\":{},\"overrides\":{}}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            try (java.io.OutputStream output = exchange.getResponseBody()) {
                output.write(response);
            }
        });
        server.start();
        RecordingContext context = new RecordingContext();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        try (RESTClient guarded = NetworkCheckedRestClient.wrap(HTTPClient.builder(Map.of())
                .uri("http://127.0.0.1:" + server.getAddress().getPort()).build(), context)) {
            context.reject = true;
            Assertions.assertThrows(SecurityException.class, () -> getConfig(guarded));
            Assertions.assertEquals(0, requests.get(), "policy rejection must precede the actual HTTP request");
            context.reject = false;
            RESTClient derived = guarded.withAuthSession(AuthSession.EMPTY);
            context.reject = true;
            worker.submit(() -> Assertions.assertThrows(SecurityException.class, () -> getConfig(derived))).get();
            Assertions.assertEquals(0, requests.get());
            context.reject = false;
            Assertions.assertNotNull(worker.submit(() -> getConfig(derived)).get());
            Assertions.assertEquals(1, requests.get());
            Assertions.assertTrue(guarded.equals(guarded));
            Assertions.assertEquals(guarded.hashCode(), guarded.hashCode());
        } finally {
            worker.shutdownNow();
            server.stop(0);
        }
    }

    @Test
    void hookInitializationFailureIsReportedWithoutIssuingARequest() {
        ConnectorContext context = new RecordingContext() {
            @Override
            public <T> T executeNetworkChecked(Callable<T> task) throws Exception {
                throw new java.io.IOException("test install failure");
            }
        };
        try (RESTClient client = NetworkCheckedRestClient.wrap(HTTPClient.builder(Map.of())
                .uri("http://127.0.0.1:1").build(), context)) {
            Assertions.assertThrows(DorisConnectorException.class, () -> getConfig(client));
        } catch (java.io.IOException e) {
            throw new AssertionError(e);
        }
    }

    private static ConfigResponse getConfig(RESTClient client) {
        return client.get("v1/config", Map.of(), ConfigResponse.class, Map.of(), response -> {
            throw new IllegalStateException("unexpected test HTTP failure");
        });
    }

    private static class RecordingContext implements ConnectorContext {
        private volatile boolean reject;

        @Override
        public String getCatalogName() {
            return "test";
        }

        @Override
        public long getCatalogId() {
            return 1;
        }

        @Override
        public <T> T executeNetworkChecked(Callable<T> task) throws Exception {
            if (reject) {
                throw new SecurityException("test endpoint rejected");
            }
            return task.call();
        }
    }
}
