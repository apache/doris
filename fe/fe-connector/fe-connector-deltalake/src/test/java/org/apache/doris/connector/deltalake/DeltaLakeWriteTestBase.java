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

import org.apache.doris.thrift.TDeltaLakeCommitData;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch;
import io.delta.kernel.exceptions.CommitStateUnknownException;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StructType;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

abstract class DeltaLakeWriteTestBase {
    static final ObjectMapper JSON = new ObjectMapper();
    static final String QUERY = "a-b";
    static final StructType DATA = new StructType().add("id", IntegerType.INTEGER);
    @TempDir
    Path warehouse;
    Path table;
    DeltaLakeRuntime runtime;
    String location;
    final AtomicInteger invalidations = new AtomicInteger();

    @BeforeEach
    void setUp() {
        table = warehouse.resolve("table with spaces");
        location = new org.apache.hadoop.fs.Path("file", null, table.toAbsolutePath().toString()).toString();
        runtime = new DeltaLakeRuntime(DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString())),
                new RecordingConnectorContext());
    }

    @AfterEach
    void tearDown() throws Exception {
        runtime.close();
    }

    Snapshot create() {
        DeltaKernelCompat.createTable(runtime.engine, location, DATA, DataLayoutSpec.noDataLayout(), Map.of(), null);
        return latest();
    }

    Snapshot latest() {
        return TableManager.loadSnapshot(location).build(runtime.engine);
    }

    DeltaLakeConnectorTransaction txn(Snapshot base, String query) {
        return txn(base, query, null);
    }

    DeltaLakeConnectorTransaction txn(Snapshot base, String query, DeltaLakeOverwrite overwrite) {
        DeltaLakeConnectorTransaction transaction = new DeltaLakeConnectorTransaction(1, runtime, query);
        transaction.beginWrite(base, DeltaLakeWriteSchema.from(base), base.getPath(), overwrite,
                invalidations::incrementAndGet);
        return transaction;
    }

    String name(String query, int sequence) {
        return "part-00000-" + query + "-c-d-" + sequence + ".c000.snappy.parquet";
    }

    byte[] serialize(TDeltaLakeCommitData data) throws Exception {
        return new TSerializer(new TBinaryProtocol.Factory()).serialize(data);
    }

    TDeltaLakeCommitData data(String relative, List<String> partition) throws Exception {
        Path file = table.resolve(relative);
        Files.createDirectories(file.getParent());
        var values = VectorUtils.buildColumnVector(List.of(17), IntegerType.INTEGER);
        var batch = new FilteredColumnarBatch(new DefaultColumnarBatch(1, DATA, new ColumnVector[] {values}),
                Optional.empty());
        runtime.engine.getParquetHandler().writeParquetFileAtomically(location + "/" + relative,
                Utils.singletonCloseableIterator(batch));
        return new TDeltaLakeCommitData().setFilePath(location + "/" + relative)
                .setFileSize(Files.size(file)).setModificationTime(Files.getLastModifiedTime(file).toMillis())
                .setRowCount(1).setPartitionValues(partition)
                .setPartitionNullMask(partition.stream().map(value -> false).toList());
    }

    void report(DeltaLakeConnectorTransaction txn, String query, int sequence) throws Exception {
        txn.addCommitData(serialize(data(name(query, sequence), List.of())));
    }

    CommitStateUnknownException unknown(long version) {
        return new CommitStateUnknownException(version, 1, new CommitFailedException(true, true, "injected unknown"));
    }

    Snapshot withCommitter(Snapshot base, Committer committer) {
        return TableManager.loadSnapshot(location).atVersion(base.getVersion()).withCommitter(committer)
                .build(runtime.engine);
    }

    // Simulate a remote writer adding a check to a table whose initial metadata is in v0.
    void addRemoteCheck(long version, String sql) throws IOException {
        ObjectNode protocol = (ObjectNode) actions(0, "protocol").get(0);
        if (protocol.path("minWriterVersion").asInt() == 7) {
            if (!latest().getProtocol().getWriterFeatures().contains("checkConstraints")) {
                protocol.withArray("writerFeatures").add("checkConstraints");
            }
        } else if (protocol.path("minWriterVersion").asInt() < 3) {
            protocol.put("minWriterVersion", 3);
        }
        ObjectNode metadata = (ObjectNode) actions(0, "metaData").get(0);
        metadata.set("configuration", JSON.valueToTree(latest().getTableProperties()));
        ((ObjectNode) metadata.get("configuration")).put("delta.constraints.valid", sql);
        log(version, Map.of("protocol", protocol), Map.of("metaData", metadata));
    }

    Path v2Manifest(long version) throws IOException {
        Path log = table.resolve("_delta_log");
        JsonNode pointer = JSON.readTree(Files.readString(log.resolve("_last_checkpoint")));
        String path = pointer.path("v2Checkpoint").path("path").asText();
        if (pointer.get("version").asLong() != version || !path.startsWith(String.format("%020d.checkpoint.", version))
                || !path.matches("[0-9]{20}[.]checkpoint[.][0-9a-f-]{36}[.](json|parquet)")) {
            throw new IOException("Expected a UUID-named checkpoint for version " + version + ": " + pointer);
        }
        return log.resolve(path);
    }

    Path version(long number) {
        return table.resolve("_delta_log").resolve(String.format("%020d.json", number));
    }

    List<JsonNode> actions(long version, String action) throws IOException {
        List<JsonNode> result = new ArrayList<>();
        for (String line : Files.readAllLines(version(version))) {
            JsonNode row = JSON.readTree(line);
            if (row.has(action)) {
                result.add(row.get(action));
            }
        }
        return result;
    }

    void log(long version, Object... actions) throws IOException {
        StringBuilder text = new StringBuilder();
        for (Object action : actions) {
            text.append(JSON.writeValueAsString(action)).append('\n');
        }
        Files.writeString(version(version), text);
    }
}
