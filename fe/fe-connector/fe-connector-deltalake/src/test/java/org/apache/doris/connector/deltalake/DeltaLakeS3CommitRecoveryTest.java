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

package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.delta.kernel.TableManager;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StructType;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Timeout(60)
class DeltaLakeS3CommitRecoveryTest {
    private static final String ZERO = "warehouse/table/_delta_log/00000000000000000000.json";
    private static final String DELETE = "warehouse/table/_delta_log/00000000000000000002.json";

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deleteConditionalPutRetryNeedsTheExactRemoveToRecover(boolean failGet) throws Exception {
        try (var stub = new Store(failGet, DELETE)) {
            Configuration conf = DeltaLakeFileIOWriteTest.s3Configuration(stub.server);
            conf.setInt("fs.s3a.retry.limit", 0);
            conf.setInt("fs.s3a.retry.throttle.limit", 0);
            conf.setInt("fs.s3a.attempts.maximum", 1);
            var context = new RecordingConnectorContext();
            String root = "s3a://warehouse";
            try (var io = new DeltaLakeFileIO(conf, context);
                    var runtime = new DeltaLakeRuntime(DeltaLakeCatalogProperties.of(Map.of("warehouse", root)),
                            context)) {
                var engine = DeltaLakeEngine.create(io);
                String location = root + "/table";
                DeltaKernelCompat.createTable(engine, location, new StructType().add("id", IntegerType.INTEGER),
                        DataLayoutSpec.noDataLayout(), Map.of(), null);
                stub.objects.put("warehouse/table/_delta_log/00000000000000000001.json", (
                        "{\"add\":{\"path\":\"data.parquet\",\"dataChange\":true,\"size\":15,"
                        + "\"modificationTime\":1,\"partitionValues\":{},\"stats\":\"{\\\"numRecords\\\":3}\"}}\n")
                        .getBytes(StandardCharsets.UTF_8));
                var base = TableManager.loadSnapshot(location).build(engine);
                var predicate = new DeltaLakeMetadataDelete(base, ZoneOffset.UTC, ConnectorLiteral.ofBoolean(true));
                var removals = DeltaKernelCompat.metadataDelete(engine, base, predicate, () -> false).orElseThrow();
                var transaction = new DeltaLakeConnectorTransaction(2, runtime, "a-b");
                transaction.beginMetadataDelete(base, removals, null,
                        new DeltaLakeUnityCatalog.WriteStorage(engine, io, Map.of()), null,
                        DeltaLakeStatementScope.ReadFence.NONE, () -> { });
                if (failGet) {
                    var failure = Assertions.assertThrows(DorisConnectorException.class, transaction::commit);
                    Assertions.assertEquals("08007", ((java.sql.SQLException) failure.getCause()).getSQLState());
                } else {
                    transaction.commit();
                    transaction.commit();
                    Assertions.assertEquals(3, transaction.getUpdateCnt());
                }
                Assertions.assertEquals(2, stub.jsonPuts.get());
                String log = new String(stub.objects.get(DELETE), StandardCharsets.UTF_8);
                Assertions.assertTrue(log.contains("\"operation\":\"DELETE\""));
                Assertions.assertTrue(log.contains("\"remove\""));
                Assertions.assertFalse(stub.objects.containsKey(
                        "warehouse/table/_delta_log/00000000000000000003.json"));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void nativeConditionalPutRetryIsRecoveredOrRetainedAsUnknown(boolean failGet) throws Exception {
        try (var stub = new Store(failGet)) {
            Configuration conf = DeltaLakeFileIOWriteTest.s3Configuration(stub.server);
            conf.setInt("fs.s3a.retry.limit", 0);
            conf.setInt("fs.s3a.retry.throttle.limit", 0);
            conf.setInt("fs.s3a.attempts.maximum", 1);
            try (var io = new DeltaLakeFileIO(conf, new RecordingConnectorContext())) {
                var engine = DeltaLakeEngine.create(io);
                String location = "s3a://warehouse/table";
                var schema = new StructType().add("id", IntegerType.INTEGER);
                if (failGet) {
                    var failure = Assertions.assertThrows(DorisConnectorException.class,
                            () -> DeltaKernelCompat.createTable(engine, location, schema,
                                    DataLayoutSpec.noDataLayout(), Map.of(), null));
                    Assertions.assertEquals("08007", ((java.sql.SQLException) failure.getCause()).getSQLState());
                } else {
                    var created = DeltaKernelCompat.createTable(engine, location, schema,
                            DataLayoutSpec.noDataLayout(), Map.of(), null);
                    var cold = TableManager.loadSnapshot(location).build(engine);
                    Assertions.assertEquals(created.id(), DeltaKernelCompat.tableId(cold));
                    Assertions.assertEquals(0, cold.getVersion());
                    Assertions.assertTrue(stub.objects.containsKey("warehouse/table/_delta_log/00000000000000000000.crc"));
                }
                Assertions.assertEquals(2, stub.jsonPuts.get(), "one SDK retry, no Kernel re-publication");
                Assertions.assertTrue(stub.objects.containsKey(ZERO));
                Assertions.assertFalse(stub.objects.containsKey("warehouse/table/_delta_log/00000000000000000001.json"));
            }
        }
    }

    private static final class Store implements AutoCloseable {
        private final Map<String, byte[]> objects = new ConcurrentHashMap<>();
        private final AtomicInteger jsonPuts = new AtomicInteger();
        private final HttpServer server;
        private final boolean failGet;
        private final String ambiguousKey;
        private final String modified = DateTimeFormatter.RFC_1123_DATE_TIME.format(Instant.now().atZone(ZoneOffset.UTC));

        Store(boolean failGet) throws IOException {
            this(failGet, ZERO);
        }

        Store(boolean failGet, String ambiguousKey) throws IOException {
            this.failGet = failGet;
            this.ambiguousKey = ambiguousKey;
            server = DeltaLakeFileIOWriteTest.s3Server(this::handle);
        }

        private void handle(HttpExchange exchange) throws IOException {
            String key = exchange.getRequestURI().getPath().substring(1);
            String method = exchange.getRequestMethod();
            String query = exchange.getRequestURI().getRawQuery();
            if ("GET".equals(method) && query != null
                    && (query.contains("list-type") || query.contains("prefix="))) {
                Map<String, String> params = new TreeMap<>();
                for (String part : query.split("&")) {
                    String[] pair = part.split("=", 2);
                    params.put(URLDecoder.decode(pair[0], StandardCharsets.UTF_8),
                            pair.length == 2 ? URLDecoder.decode(pair[1], StandardCharsets.UTF_8) : "");
                }
                String prefix = params.getOrDefault("prefix", "");
                StringBuilder xml = new StringBuilder("<ListBucketResult><Name>warehouse</Name>"
                        + "<IsTruncated>false</IsTruncated>");
                for (var entry : new TreeMap<>(objects).entrySet()) {
                    String name = entry.getKey().substring("warehouse/".length());
                    if (name.startsWith(prefix) && !name.endsWith("/")) {
                        xml.append("<Contents><Key>").append(name).append("</Key><Size>")
                                .append(entry.getValue().length).append("</Size><LastModified>")
                                .append(Instant.now()).append("</LastModified><ETag>\"stored\"</ETag></Contents>");
                    }
                }
                DeltaLakeFileIOWriteTest.sendXml(exchange, 200, xml.append("</ListBucketResult>").toString());
                return;
            }
            if ("PUT".equals(method)) {
                byte[] bytes = DeltaLakeFileIOWriteTest.s3Payload(exchange);
                if (ambiguousKey.equals(key)) {
                    Assertions.assertEquals("*", exchange.getRequestHeaders().getFirst("If-None-Match"));
                    if (jsonPuts.incrementAndGet() == 1) {
                        objects.put(key, bytes);
                        DeltaLakeFileIOWriteTest.sendXml(exchange, 503, "<Error><Code>SlowDown</Code></Error>");
                    } else {
                        DeltaLakeFileIOWriteTest.sendXml(exchange, 412, "<Error><Code>PreconditionFailed</Code></Error>");
                    }
                    return;
                }
                objects.put(key, bytes);
                exchange.getResponseHeaders().set("ETag", "\"stored\"");
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            if ("DELETE".equals(method)) {
                objects.remove(key);
                exchange.sendResponseHeaders(204, -1);
                return;
            }
            byte[] bytes = objects.get(key);
            if (bytes == null) {
                exchange.sendResponseHeaders(404, -1);
                return;
            }
            exchange.getResponseHeaders().set("ETag", "\"stored\"");
            exchange.getResponseHeaders().set("Last-Modified", modified);
            if ("HEAD".equals(method)) {
                exchange.getResponseHeaders().set("Content-Length", Integer.toString(bytes.length));
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            if (failGet && ambiguousKey.equals(key)) {
                DeltaLakeFileIOWriteTest.sendXml(exchange, 503, "<Error><Code>ServiceUnavailable</Code></Error>");
                return;
            }
            int status = 200;
            String range = exchange.getRequestHeaders().getFirst("Range");
            if (range != null) {
                String[] bounds = range.substring("bytes=".length()).split("-", -1);
                int start = Integer.parseInt(bounds[0]);
                int end = bounds[1].isEmpty() ? bytes.length - 1
                        : Math.min(bytes.length - 1, Integer.parseInt(bounds[1]));
                if (start >= bytes.length) {
                    exchange.getResponseHeaders().set("Content-Range", "bytes */" + bytes.length);
                    exchange.sendResponseHeaders(416, -1);
                    return;
                }
                exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + end + "/" + bytes.length);
                bytes = Arrays.copyOfRange(bytes, start, end + 1);
                status = 206;
            }
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
