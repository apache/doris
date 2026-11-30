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

import org.apache.doris.connector.spi.handle.NamedColumnHandle;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.defaults.engine.DefaultFileSystemClient;
import io.delta.kernel.defaults.engine.DefaultJsonHandler;
import io.delta.kernel.defaults.engine.fileio.FileIO;
import io.delta.kernel.engine.FileSystemClient;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

class DeltaLakeCdfLogTest {
    @TempDir
    Path table;
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int LAST = 128;
    private static final long BASE = 1_700_000_000_000L;

    private static final class CountingEngine extends DefaultEngine {
        final List<String> opens = new ArrayList<>();
        int listings;
        final FileIO io;

        CountingEngine(FileIO io) {
            super(io);
            this.io = io;
        }

        @Override
        public JsonHandler getJsonHandler() {
            return new DefaultJsonHandler(io) {
                @Override
                public CloseableIterator<ColumnarBatch> readJsonFiles(CloseableIterator<FileStatus> files,
                        StructType projection, Optional<Predicate> predicate) throws IOException {
                    return super.readJsonFiles(files.map(file -> {
                        if (file.getPath().endsWith(".json") && !file.getPath().endsWith("checkpoint.json")) {
                            opens.add(DeltaKernelCompat.commitVersion(file) + ":" + projection.fieldNames());
                        }
                        return file;
                    }), projection, predicate);
                }
            };
        }

        @Override
        public FileSystemClient getFileSystemClient() {
            return new DefaultFileSystemClient(io) {
                @Override
                public CloseableIterator<FileStatus> listFrom(String path) throws IOException {
                    listings++;
                    return super.listFrom(path);
                }
            };
        }
    }

    private void seed(int ictStart) throws Exception {
        Map<String, String> props = new HashMap<>(Map.of("delta.enableChangeDataFeed", "true"));
        Map<String, Object> protocol = Map.of("minReaderVersion", 1, "minWriterVersion", 4);
        StructType schema = new StructType().add("id", LongType.LONG);
        JsonNode metadata = null;
        JsonNode protocolAction = null;
        for (int v = 0; v <= LAST; v++) {
            // Equal filesystem times must advance by one millisecond for each pre-ICT commit.
            if (v == 0 || v == ictStart) {
                if (v == ictStart) {
                    props.put("delta.enableInCommitTimestamps", "true");
                    if (v > 0) {
                        props.put("delta.inCommitTimestampEnablementVersion", Integer.toString(v));
                        props.put("delta.inCommitTimestampEnablementTimestamp", Long.toString(BASE + 10L * v));
                    }
                    protocol = Map.of("minReaderVersion", 1, "minWriterVersion", 7,
                            "writerFeatures", List.of("inCommitTimestamp", "changeDataFeed"));
                }
                Path definition = DeltaLakeTestTables.commit(table, v, "clock", schema, List.of(), protocol, props,
                        v == ictStart ? BASE + 10L * v : null, BASE);
                for (String line : Files.readAllLines(definition)) {
                    JsonNode action = JSON.readTree(line);
                    if (action.has("metaData")) {
                        metadata = action.get("metaData");
                    } else if (action.has("protocol")) {
                        protocolAction = action.get("protocol");
                    }
                }
            } else {
                Path f = table.resolve(String.format("_delta_log/%020d.json", v));
                String info = ictStart >= 0 && v >= ictStart
                        ? "{\"commitInfo\":{\"inCommitTimestamp\":" + (BASE + v * 10L) + "}}\n" : "";
                Files.writeString(f, info + "{\"add\":{\"path\":\"" + v + ".parquet\",\"size\":50,"
                        + "\"partitionValues\":{},\"modificationTime\":1000,\"dataChange\":true}}\n");
                Files.setLastModifiedTime(f, FileTime.fromMillis(BASE));
            }
            // As on a Spark table with checksums, the SDK can load schema/protocol independently of change replay.
            Files.writeString(table.resolve(String.format("_delta_log/%020d.crc", v)),
                    JSON.writeValueAsString(Map.of("numMetadata", 1, "numProtocol", 1, "metadata", metadata,
                            "protocol", protocolAction, "tableSizeBytes", 50L * v, "numFiles", v)));
        }
    }

    private void measure(Map<String, String> bounds, long start, long end, int maximumOpens) throws Exception {
        var properties = DeltaLakeCatalogProperties.of(Map.of("warehouse", table.getParent().toString()));
        try (var runtime = new DeltaLakeRuntime(properties, new RecordingConnectorContext(), CountingEngine::new)) {
            var engine = (CountingEngine) runtime.engine;
            var latest = TableManager.loadSnapshot(table.toString()).build(engine);
            var owner = new DeltaLakeTableHandle("db", "clock", latest);
            var session = new TestingConnectorSession("clock");
            Assertions.assertTrue(engine.opens.isEmpty(), engine.opens.toString());
            var pin = DeltaLakeCdfRange.resolve(session, runtime, owner, bounds);
            var resolved = DeltaLakeCdfRange.fromPin(pin);
            Assertions.assertEquals(start, resolved.start());
            Assertions.assertEquals(end, resolved.end());
            System.out.printf("DELTA_CDF_CLOCK bounds=%s interval=%d..%d JSON_opens=%d files=%s%n",
                    bounds, start, end, engine.opens.size(), engine.opens);
            Assertions.assertFalse(engine.opens.isEmpty());
            Assertions.assertTrue(engine.opens.size() <= maximumOpens, engine.opens.toString());
            var probes = engine.opens.stream().filter(x -> x.endsWith(":[commitInfo]")).toList();
            Assertions.assertEquals(probes.size(), probes.stream().distinct().count());
            var changes = owner.asSystemTable(DeltaLakeTableKind.CHANGES).withCdf(resolved);
            int lists = engine.listings;
            int before = engine.opens.size();
            var window = resolved.scanWindow(session, runtime, changes, latest);
            Assertions.assertEquals(end - start + 1, window.commits().size());
            Assertions.assertEquals(lists, engine.listings);
            Assertions.assertEquals(before, engine.opens.size());
            if (start == LAST && end == LAST) {
                Assertions.assertEquals(1, engine.opens.size(), engine.opens.toString());
                var splits = changes.kind().systemTable.planScan(session, runtime, changes,
                        ConnectorScanRequest.builder(changes, List.of(new NamedColumnHandle("id"))).build());
                Assertions.assertEquals(1, splits.size());
                Assertions.assertEquals(before, engine.opens.size(), engine.opens.toString());
                Assertions.assertEquals(lists, engine.listings);
                System.out.println("DELTA_CDF_CLOCK after planning=" + engine.opens);
            }
        }
    }

    @Test
    void latestNonIctByTimestampCostsOneCommitJustLikeVersion() throws Exception {
        seed(-1);
        measure(Map.of("start_timestamp", Instant.ofEpochMilli(BASE + LAST).toString()), LAST, LAST, 1);
        measure(Map.of("start_version", "128"), LAST, LAST, 1);
    }

    @Test
    void searchesIctAndMixedClocksAtInclusiveBoundaries() throws Exception {
        seed(64);
        measure(Map.of("start_timestamp", Instant.ofEpochMilli(BASE + 30).toString(), "end_timestamp",
                Instant.ofEpochMilli(BASE + 32).toString()), 30, 32, 3);
        measure(Map.of("start_timestamp", Instant.ofEpochMilli(BASE + 63).toString(), "end_timestamp",
                Instant.ofEpochMilli(BASE + 640).toString()), 63, 64, 2);
        measure(Map.of("start_timestamp", Instant.ofEpochMilli(BASE + 641).toString(), "end_timestamp",
                Instant.ofEpochMilli(BASE + 651).toString()), 65, 65, 7);
        measure(Map.of("start_timestamp", Instant.ofEpochMilli(BASE + 1280).toString()), LAST, LAST, 1);
        // Copying a pre-ICT log can move its mtime beyond the enablement clock.
        Files.setLastModifiedTime(table.resolve(String.format("_delta_log/%020d.json", 63)),
                FileTime.fromMillis(BASE + 645));
        measure(Map.of("start_version", "64", "end_timestamp", Instant.ofEpochMilli(BASE + 642).toString()),
                64, 64, 8);
    }

    @Test
    void searchesTheAllIctSuffixWithoutReplayingIt() throws Exception {
        seed(0);
        measure(Map.of("start_timestamp", Instant.ofEpochMilli(BASE + 641).toString(), "end_timestamp",
                Instant.ofEpochMilli(BASE + 651).toString()), 65, 65, 9);
        measure(Map.of("start_timestamp", Instant.ofEpochMilli(BASE + 1280).toString()), LAST, LAST, 1);
    }
}
