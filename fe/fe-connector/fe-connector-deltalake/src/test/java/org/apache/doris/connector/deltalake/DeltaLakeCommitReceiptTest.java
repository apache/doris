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

import io.delta.kernel.TableManager;
import io.delta.kernel.commit.CatalogCommitter;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.commit.CommitMetadata;
import io.delta.kernel.commit.CommitResponse;
import io.delta.kernel.commit.PublishMetadata;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultJsonHandler;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

class DeltaLakeCommitReceiptTest {
    @TempDir
    Path directory;

    private String info(String id) {
        return "{\"commitInfo\":{\"txnId\":\"" + id + "\"}}\n";
    }

    private String add(String path) {
        return "{\"add\":{\"path\":\"" + path + "\"}}\n";
    }

    @ParameterizedTest
    @CsvSource({"own,OWN", "other,OTHER", "samePath,UNKNOWN", "secondPath,UNKNOWN", "missingId,UNKNOWN", "empty,UNKNOWN",
            "duplicate,UNKNOWN", "badTail,UNKNOWN", "recreated,UNKNOWN", "wrongMetadata,UNKNOWN", "missingAdd,UNKNOWN"})
    void fullyReadsAndChecksTransactionIdentityAndContent(String scenario, String expected) throws Exception {
        String json = switch (scenario) {
            case "own", "recreated" -> info("ours") + add("output");
            case "other" -> info("rival") + add("different");
            case "samePath" -> info("rival") + add("output");
            case "secondPath" -> info("rival") + add("second-output");
            case "missingId" -> "{\"commitInfo\":{}}\n" + add("output");
            case "empty" -> "";
            case "duplicate" -> info("ours") + info("ours") + add("output");
            case "badTail" -> info("ours") + add("output") + "{invalid";
            case "wrongMetadata" -> info("ours") + add("output") + "{\"metaData\":{\"id\":\"other\"}}\n";
            case "missingAdd" -> info("ours") + add("different");
            default -> throw new AssertionError(scenario);
        };
        Path file = Files.writeString(directory.resolve("00000000000000000002.json"), json);
        try (var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            DeltaLakeCommitReceipt.Source source = (engine, version) -> new DeltaLakeCommitReceipt.Located(
                    io.getFileStatus(file.toString()), "recreated".equals(scenario) ? "new-table" : "table");
            var receipt = new DeltaLakeCommitReceipt(source,
                    new DeltaLakeCommitReceipt.Probe("output", null, -1, false,
                            java.util.Set.of("output", "second-output")));
            var result = receipt.verify(DeltaLakeEngine.create(io), 2, "ours", "table");
            Assertions.assertEquals(DeltaLakeCommitReceipt.Verdict.valueOf(expected), result.verdict());
            if ("own".equals(scenario)) {
                Assertions.assertEquals(DeltaLakeCommitReceipt.Verdict.UNKNOWN,
                        receipt.verify(DeltaLakeEngine.create(io), 2, null, "table").verdict());
            }
        }
    }

    private static Stream<Arguments> externalCommitsWithoutTransactionIds() {
        return Stream.of("no-info", "missing-id", "blank-id").flatMap(form -> Stream.of(
                "different-add", "same-add", "second-add", "same-remove", "different-remove",
                "same-create", "different-create", "alter-metadata", "alter-data", "alter-protocol", "alter-txn")
                .map(operation -> Arguments.of(form, operation)));
    }

    @ParameterizedTest
    @MethodSource("externalCommitsWithoutTransactionIds")
    void optionalExternalIdentityIsOtherOnlyWithoutOwnContentSuspicion(String form, String operation) throws Exception {
        String header = switch (form) {
            case "no-info" -> "";
            case "missing-id" -> "{\"commitInfo\":{\"timestamp\":1}}\n";
            case "blank-id" -> info("  ");
            default -> throw new AssertionError(form);
        };
        boolean create = operation.endsWith("create");
        boolean alter = operation.startsWith("alter-");
        boolean remove = operation.endsWith("remove");
        String id = "different-create".equals(operation) ? "foreign-table" : "table";
        String content = switch (operation) {
            case "different-add", "alter-data" -> add("different");
            case "same-add" -> add("output");
            case "second-add" -> add("second-output");
            case "same-remove" -> "{\"remove\":{\"path\":\"old\",\"deletionTimestamp\":7}}\n";
            case "different-remove" -> "{\"remove\":{\"path\":\"different\",\"deletionTimestamp\":7}}\n";
            case "same-create", "different-create", "alter-metadata" -> "{\"metaData\":{\"id\":\"" + id + "\"}}\n";
            case "alter-protocol" -> "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n";
            case "alter-txn" -> "{\"txn\":{\"appId\":\"external\",\"version\":1}}\n";
            default -> throw new AssertionError(operation);
        };
        Path file = Files.writeString(directory.resolve("00000000000000000002.json"), header + content);
        try (var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var probe = create || alter ? DeltaLakeCommitReceipt.Probe.metadata(create)
                    : remove ? new DeltaLakeCommitReceipt.Probe(null, "old", 7, false)
                    : new DeltaLakeCommitReceipt.Probe("output", null, -1, false,
                            java.util.Set.of("output", "second-output"));
            var receipt = new DeltaLakeCommitReceipt((engine, version) -> new DeltaLakeCommitReceipt.Located(
                    io.getFileStatus(file.toString()), id), probe);
            boolean suspect = java.util.Set.of("same-add", "second-add", "same-remove", "same-create", "alter-metadata")
                    .contains(operation);
            var expected = suspect ? DeltaLakeCommitReceipt.Verdict.UNKNOWN : DeltaLakeCommitReceipt.Verdict.OTHER;
            Assertions.assertEquals(expected, receipt.verify(DeltaLakeEngine.create(io), 2, "ours", "table").verdict());
        }
    }

    @ParameterizedTest
    @CsvSource({"ours,OWN", "rival,OTHER", ",UNKNOWN"})
    void sameMillisecondRemovalNeedsTheMatchingTransaction(String logged, String expected) throws Exception {
        Path file = Files.writeString(directory.resolve("00000000000000000002.json"),
                (logged == null ? "" : info(logged)) + "{\"remove\":{\"path\":\"old\",\"deletionTimestamp\":7}}\n");
        try (var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var receipt = new DeltaLakeCommitReceipt((engine, version) -> new DeltaLakeCommitReceipt.Located(
                    io.getFileStatus(file.toString()), "table"),
                    new DeltaLakeCommitReceipt.Probe(null, "old", 7, false));
            Assertions.assertEquals(DeltaLakeCommitReceipt.Verdict.valueOf(expected),
                    receipt.verify(DeltaLakeEngine.create(io), 2, "ours", "table").verdict());
        }
    }

    @Test
    void closingTheLogMustSucceedBeforeOwnershipIsConfirmed() throws Exception {
        Path file = Files.writeString(directory.resolve("00000000000000000002.json"), info("ours") + add("output"));
        try (var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var engine = new DeltaLakeEngine(io) {
                @Override
                public JsonHandler getJsonHandler() {
                    return new DefaultJsonHandler(io) {
                        @Override
                        public CloseableIterator<ColumnarBatch> readJsonFiles(CloseableIterator<FileStatus> files,
                                StructType schema, Optional<Predicate> predicate) throws IOException {
                            var delegate = super.readJsonFiles(files, schema, predicate);
                            return new CloseableIterator<>() {
                                @Override
                                public boolean hasNext() {
                                    return delegate.hasNext();
                                }

                                @Override
                                public ColumnarBatch next() {
                                    return delegate.next();
                                }

                                @Override
                                public void close() throws IOException {
                                    delegate.close();
                                    throw new IOException("Probe close response lost");
                                }
                            };
                        }
                    };
                }
            };
            var receipt = new DeltaLakeCommitReceipt((e, v) -> new DeltaLakeCommitReceipt.Located(
                    io.getFileStatus(file.toString()), "table"),
                    new DeltaLakeCommitReceipt.Probe("output", null, -1, false));
            Assertions.assertEquals(DeltaLakeCommitReceipt.Verdict.UNKNOWN,
                    receipt.verify(engine, 2, "ours", "table").verdict());
        }
    }

    @Test
    void hotCreateDoesNotProbeAndCatalogWrappingPreservesItsContract() throws Exception {
        AtomicInteger probes = new AtomicInteger();
        DeltaLakeCommitReceipt.Source source = (engine, version) -> {
            probes.incrementAndGet();
            throw new IOException("The success path must never probe");
        };
        try (var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext())) {
            var engine = DeltaLakeEngine.create(io);
            var schema = new StructType().add("id", IntegerType.INTEGER);
            String path = directory.resolve("table").toString();
            DeltaKernelCompat.createTable(engine, path, TableManager.buildCreateTableTransaction(path, schema, "test"),
                    DataLayoutSpec.noDataLayout(), Map.of(), null, DeltaLakeCatalogType.FILESYSTEM, source);
            Assertions.assertEquals(0, probes.get());
            Assertions.assertThrows(io.delta.kernel.exceptions.TableAlreadyExistsException.class,
                    () -> DeltaKernelCompat.createTable(engine, path, schema, DataLayoutSpec.noDataLayout(),
                            Map.of(), null));
        }
        AtomicInteger publishes = new AtomicInteger();
        CatalogCommitter original = new CatalogCommitter() {
            @Override
            public Map<String, String> getRequiredTableProperties() {
                return Map.of("required", "value");
            }

            @Override
            public CommitResponse commit(Engine engine, CloseableIterator<Row> actions, CommitMetadata metadata)
                    throws CommitFailedException {
                throw new AssertionError("Not invoked by the delegation test");
            }

            @Override
            public void publish(Engine engine, PublishMetadata metadata) {
                publishes.incrementAndGet();
            }
        };
        var wrapped = new DeltaLakeCommitReceipt.Guard(source, false).wrap(original);
        Assertions.assertInstanceOf(CatalogCommitter.class, wrapped);
        Assertions.assertEquals(original.getRequiredTableProperties(), ((CatalogCommitter) wrapped).getRequiredTableProperties());
        ((CatalogCommitter) wrapped).publish(null, null);
        Assertions.assertEquals(1, publishes.get());
        Assertions.assertEquals(0, probes.get());
    }
}
