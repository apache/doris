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

package org.apache.doris.datasource.iceberg;

import com.google.auth.oauth2.OAuth2CredentialsWithRefresh;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.sun.net.httpserver.HttpServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.gcp.gcs.GCSFileIO;
import org.apache.iceberg.gcp.gcs.PrefixAwareGcsFileIO;
import org.apache.iceberg.io.DelegateFileIO;
import org.apache.iceberg.io.NativeGcsResolvingFileIO;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class NativeGcsResolvingFileIOLifecycleTest {
    private static final String LOCATION = "gs://fixture-bucket/object";

    @ParameterizedTest
    @ValueSource(strings = {"replace", "close", "initialize"})
    void closeFailureRetiresEveryScopedDelegate(String operation) throws Exception {
        try (NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO()) {
            io.setConf(new Configuration(false));
            io.initialize(ImmutableMap.of());
            RecordingFileIO first = new RecordingFileIO(true);
            RecordingFileIO second = new RecordingFileIO(true);
            RecordingFileIO last = new RecordingFileIO(false);
            Map<String, DelegateFileIO> delegates = new LinkedHashMap<>();
            delegates.put("first", first);
            delegates.put("second", second);
            delegates.put("last", last);
            Field field = NativeGcsResolvingFileIO.class.getDeclaredField("scopedIos");
            field.setAccessible(true);
            field.set(io, delegates);
            RecordingFileIO parent = new RecordingFileIO(true);
            if (!"replace".equals(operation)) {
                Field parentField = ResolvingFileIO.class.getDeclaredField("ioInstances");
                parentField.setAccessible(true);
                parentField.set(io, new HashMap<>(ImmutableMap.of("parent", parent)));
            }
            StorageCredential replacement = StorageCredential.create("gs://fixture-bucket/",
                    ImmutableMap.of("gcs.oauth2.token", "replacement-token", "gcs.project-id", "fixture-project"));
            RuntimeException failure = Assertions.assertThrows(RuntimeException.class, () -> {
                if ("replace".equals(operation)) {
                    io.setCredentials(ImmutableList.of(replacement));
                } else if ("initialize".equals(operation)) {
                    io.initialize(ImmutableMap.of());
                } else {
                    io.close();
                }
            });
            Assertions.assertSame(first.failure, failure);
            Assertions.assertEquals(1, first.closes);
            Assertions.assertEquals(1, second.closes);
            Assertions.assertEquals(1, last.closes);
            Assertions.assertTrue(delegates.isEmpty());
            if ("replace".equals(operation)) {
                Assertions.assertArrayEquals(new Throwable[] {second.failure}, failure.getSuppressed());
                Assertions.assertEquals(ImmutableList.of(replacement), io.credentials());
                Assertions.assertInstanceOf(GCSFileIO.class, delegate(io));
            } else {
                Assertions.assertEquals(1, parent.closes);
                Assertions.assertArrayEquals(new Throwable[] {second.failure, parent.failure}, failure.getSuppressed());
                Assertions.assertThrows(IllegalStateException.class, () -> io.newInputFile(LOCATION));
                io.initialize(ImmutableMap.of("gcs.no-auth", "true", "gcs.project-id", "fixture-project"));
                Assertions.assertInstanceOf(GCSFileIO.class, delegate(io));
            }
        }
    }

    @Test
    void scopedErrorStillClosesParentDelegates() throws Exception {
        try (NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO()) {
            io.initialize(ImmutableMap.of());
            AssertionError failure = new AssertionError("fixture close error");
            GCSFileIO failing = new GCSFileIO() {
                @Override
                public void close() {
                    throw failure;
                }
            };
            RecordingFileIO parent = new RecordingFileIO(false);
            Field scopes = NativeGcsResolvingFileIO.class.getDeclaredField("scopedIos");
            scopes.setAccessible(true);
            scopes.set(io, new HashMap<>(ImmutableMap.of("scope", failing)));
            Field parents = ResolvingFileIO.class.getDeclaredField("ioInstances");
            parents.setAccessible(true);
            parents.set(io, new HashMap<>(ImmutableMap.of("parent", parent)));
            Assertions.assertSame(failure, Assertions.assertThrows(AssertionError.class, io::close));
            Assertions.assertEquals(1, parent.closes);
        }
    }

    @Test
    void nullRefreshEndpointDoesNotCreateRefreshAdapter() throws Exception {
        Map<String, String> properties = new HashMap<>(ImmutableMap.of("gcs.project-id", "fixture-project"));
        properties.put("gcs.oauth2.refresh-credentials-endpoint", null);
        try (NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO()) {
            io.setConf(new Configuration(false));
            io.initialize(properties);
            io.setCredentials(ImmutableList.of(StorageCredential.create("gs://fixture-bucket/", ImmutableMap.of(
                    "gcs.oauth2.token", "fixture-token", "gcs.oauth2.token-expires-at", "4102444800000"))));
            GCSFileIO delegate = (GCSFileIO) delegate(io);
            Assertions.assertEquals(GCSFileIO.class, delegate.getClass());
        }
    }

    @Test
    void blockedRefreshDoesNotBlockReadersOrClose() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/refresh", exchange -> {
            // HttpExchange is not AutoCloseable on this module's Java 8 API surface.
            try {
                entered.countDown();
                try {
                    if (!release.await(15, TimeUnit.SECONDS)) {
                        exchange.sendResponseHeaders(503, -1);
                        return;
                    }
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    return;
                }
                byte[] response = JsonUtil.mapper().writeValueAsBytes(ImmutableMap.of("storage-credentials", ImmutableList.of(
                        ImmutableMap.of("prefix", "gs://fixture-bucket/", "config", ImmutableMap.of("gcs.oauth2.token", "fresh-token",
                                "gcs.oauth2.token-expires-at", "4102444800000")))));
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            } finally {
                exchange.close();
            }
        });
        ExecutorService workers = Executors.newFixedThreadPool(2);
        server.start();
        String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
        PrefixAwareGcsFileIO io = new PrefixAwareGcsFileIO(ImmutableMap.of("gcs.project-id", "fixture-project",
                "uri", endpoint, "gcs.oauth2.refresh-credentials-endpoint", endpoint + "/refresh",
                "gcs.oauth2.token", "fixture-token", "gcs.oauth2.token-expires-at", "4102444800000"),
                "gs://fixture-bucket/");
        try {
            OAuth2CredentialsWithRefresh credentials = (OAuth2CredentialsWithRefresh)
                    io.client().getOptions().getCredentials();
            Future<?> refreshing = workers.submit(() -> {
                credentials.refresh();
                return null;
            });
            Assertions.assertTrue(entered.await(10, TimeUnit.SECONDS));
            Future<?> reading = workers.submit(() -> io.newInputFile(LOCATION, 1));
            Assertions.assertNotNull(reading.get(5, TimeUnit.SECONDS));
            Future<?> closing = workers.submit(io::close);
            closing.get(5, TimeUnit.SECONDS);
            release.countDown();
            ExecutionException failure = Assertions.assertThrows(ExecutionException.class,
                    () -> refreshing.get(10, TimeUnit.SECONDS));
            Assertions.assertInstanceOf(IllegalStateException.class, failure.getCause());
            Assertions.assertEquals("FileIO is closed", failure.getCause().getMessage());
            Assertions.assertThrows(IllegalStateException.class, credentials::refresh);
        } finally {
            release.countDown();
            workers.shutdownNow();
            try {
                Assertions.assertTrue(workers.awaitTermination(15, TimeUnit.SECONDS));
            } finally {
                try {
                    io.close();
                } finally {
                    server.stop(0);
                }
            }
        }
    }

    private DelegateFileIO delegate(NativeGcsResolvingFileIO io) throws Exception {
        Method method = NativeGcsResolvingFileIO.class.getDeclaredMethod("io", String.class);
        method.setAccessible(true);
        return (DelegateFileIO) method.invoke(io, LOCATION);
    }

    private static final class RecordingFileIO extends GCSFileIO {
        private final RuntimeException failure;
        private int closes;

        private RecordingFileIO(boolean fail) {
            failure = fail ? new UncheckedIOException(new IOException("fixture close failure")) : null;
        }

        @Override
        public void close() {
            closes++;
            if (failure != null) {
                throw failure;
            }
        }
    }
}
