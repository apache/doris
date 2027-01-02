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

import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ConnectorSplitSource;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TTableFormatFileDesc;

import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DorisManifestsTable;
import org.apache.iceberg.DorisReadTableMetadata;
import org.apache.iceberg.DorisRelocatedFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.GenericManifestFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestListFile;
import org.apache.iceberg.ManifestWriter;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.UnaryOperator;

class IcebergManifestStreamingFollowupTest {
    @Test
    void encryptedRootedListAvoidsQualifiedHdfsAlias() throws Exception {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            Snapshot old = fixture.current().currentSnapshot();
            fixture.commit(fixture.current(), fixture.current().upgradeToFormatVersion(4));
            fixture.appendPlainFile("second");
            String current = fixture.current().currentSnapshot().manifestListLocation();
            String root = "hdfs://warehouse/table";
            String path = "/metadata/hdfs-" + UUID.randomUUID() + ".avro";
            // Model Hadoop's two spellings of the same object with a second copy of the new ciphertext.
            for (String target : List.of(path, root + path, root + "/" + path)) {
                String source = target.equals(path) ? old.manifestListLocation() : current;
                try (SeekableInputStream in = fixture.io().newInputFile(source).newStream();
                        OutputStream out = fixture.io().newOutputFile(target).create()) {
                    in.transferTo(out);
                }
            }
            Table table = fixture.queryTable(json -> json.replace(old.manifestListLocation(), path)
                    .replace(current, root + path).replace(fixture.current().location(), root));
            Table view = IcebergSnapshotTableOperations.v4ReadTable(table);
            Table selected = IcebergSnapshotTableOperations.forSnapshot(view, () -> view.snapshot(old.snapshotId()));
            Assertions.assertEquals(path, selected.io().newInputFile(
                    DorisRelocatedFiles.manifestList(view.snapshot(old.snapshotId()))).location());
        }
    }

    @Test
    void historyScansShareOnlyTheFrozenSnapshotsList() throws Exception {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture(4)) {
            BaseTable table = (BaseTable) fixture.queryTableWithRelativeManifestList(true);
            TableOperations operations = new StaticTableOperations(
                    DorisReadTableMetadata.copy(table.operations().current()), table.io());
            BaseTable base = (BaseTable) IcebergSnapshotTableOperations.v4ReadTable(new BaseTable(operations, "reader"));
            Table history = DorisReadTableMetadata.forManifestHistory(base,
                    (io, snapshot) -> IcebergV4FileIO.find(io).forSnapshot(snapshot));
            Snapshot first = history.snapshots().iterator().next();
            Snapshot second = history.snapshots().iterator().next();
            Assertions.assertSame(first.dataManifests(history.io()), second.dataManifests(history.io()));
        }
    }

    @Test
    void encryptedHistoryReadsEachProducersOwnList() throws Exception {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            Snapshot legacy = fixture.current().currentSnapshot();
            fixture.commit(fixture.current(), fixture.current().upgradeToFormatVersion(4));
            // An overwrite leaves a file visible only in history, so skipping the old list must fail.
            Table writer = new BaseTable(fixture, "writer");
            String first = writer.location() + "/plain.parquet";
            String second = writer.location() + "/second.parquet";
            writer.newOverwrite().overwriteByRowFilter(Expressions.alwaysTrue()).addFile(DataFiles.builder(writer.spec())
                    .withPath(second).withFileSizeInBytes(100).withRecordCount(1).build()).commit();
            Snapshot current = fixture.current().currentSnapshot();
            Assertions.assertNotNull(legacy.keyId());
            Assertions.assertNotNull(current.keyId());
            Assertions.assertNotEquals(legacy.keyId(), current.keyId());
            String shared = "/metadata/list-" + UUID.randomUUID() + ".avro";
            // Copy the actual ciphertext. Setting the encryption property after writing misses wrong-key reads.
            for (Snapshot snapshot : List.of(legacy, current)) {
                String path = snapshot == legacy ? shared : fixture.current().location() + "/" + shared;
                try (SeekableInputStream in = fixture.io().newInputFile(snapshot.manifestListLocation()).newStream();
                        OutputStream out = fixture.io().newOutputFile(path).create()) {
                    in.transferTo(out);
                }
            }
            RecordingIcebergCatalogOps catalog = new RecordingIcebergCatalogOps();
            UnaryOperator<String> collide = json -> json.replace(legacy.manifestListLocation(), shared)
                    .replace(current.manifestListLocation(), shared);
            catalog.table = fixture.queryTable(collide);
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "hms")),
                    catalog, EncryptedManifestFixture.verifiedContext());
            IcebergTableHandle handle = new IcebergTableHandle("db", "table");
            Assertions.assertEquals(List.of(first), provider.planScan(null, ConnectorScanRequest.builder(
                    handle.withSnapshot(legacy.snapshotId(), null, 0), List.of()).build()).stream()
                    .map(range -> range.getPath().orElseThrow()).toList());
            Assertions.assertEquals(List.of(second), provider.planScan(null, ConnectorScanRequest.builder(
                    handle, List.of()).build()).stream().map(range -> range.getPath().orElseThrow()).toList());
            List<Long> producers = new ArrayList<>();
            IcebergTableHandle lists = IcebergTableHandle.forSystemTable(
                    "db", "table", "all_manifests", -1L, null, -1L);
            try (ConnectorSplitSource source = provider.streamSplits(null, ConnectorScanRequest.builder(
                    lists, List.of(new IcebergColumnHandle("reference_snapshot_id", 1))).build())) {
                while (source.hasNext()) {
                    FileScanTask task = IcebergSystemTableSerialization.deserializeFromBase64(
                            ((IcebergScanRange) source.next()).getSerializedSplit());
                    try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
                        for (StructLike row : rows) {
                            producers.add(row.get(0, Long.class));
                        }
                    }
                }
            }
            Assertions.assertEquals(1, Collections.frequency(producers, legacy.snapshotId()));
            Assertions.assertEquals(2, Collections.frequency(producers, current.snapshotId()));
            // Start history planning cold, independent of the single-snapshot reads above.
            catalog.table = fixture.queryTable(collide);
            Set<String> paths = new HashSet<>();
            IcebergTableHandle files = IcebergTableHandle.forSystemTable(
                    "db", "table", "all_files", -1L, null, -1L);
            for (ConnectorScanRange range : provider.planScan(null, ConnectorScanRequest.builder(
                    files, List.of(new IcebergColumnHandle("file_path", 1))).build())) {
                collectPaths(range, paths);
            }
            Assertions.assertEquals(Set.of(first, second), paths);

            // Model a second collision inside the decoded lists, before the SDK deduplicates entries.
            Table view = IcebergSnapshotTableOperations.v4ReadTable(catalog.table);
            for (Snapshot snapshot : view.snapshots()) {
                Table scoped = IcebergSnapshotTableOperations.forSnapshot(view, () -> snapshot);
                for (ManifestFile file : snapshot.allManifests(scoped.io())) {
                    if (file.addedFilesCount() > 0) {
                        ((GenericManifestFile) file).put(0, "/metadata/shared.avro");
                    }
                }
            }
            Table history = DorisReadTableMetadata.forManifestHistory((BaseTable) view,
                    (io, snapshot) -> IcebergV4FileIO.find(io).forSnapshot(snapshot));
            IllegalArgumentException failure = Assertions.assertThrows(IllegalArgumentException.class, () -> {
                for (Snapshot snapshot : history.snapshots()) {
                    snapshot.allManifests(history.io());
                }
            });
            Assertions.assertTrue(failure.getMessage().contains("Ambiguous legacy and V4 manifest reference"));
        }
    }

    @Test
    void firstProjectedManifestBatchDoesNotReadTheWholeEncryptedList() throws Exception {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture(3, false)) {
            Table writerTable = new BaseTable(fixture, "writer");
            AppendFiles append = writerTable.newFastAppend();
            Random random = new Random(7319);
            Set<String> expectedPaths = new HashSet<>();
            for (int index = 0; index < 512; index++) {
                StringBuilder path = new StringBuilder(writerTable.location()).append("/manifest-").append(index);
                for (int part = 0; part < 128; part++) {
                    path.append(new UUID(random.nextLong(), random.nextLong()));
                }
                path.append(".avro");
                expectedPaths.add(path.toString());
                ManifestWriter<DataFile> manifest = ManifestFiles.write(
                        3, writerTable.spec(), fixture.io().newOutputFile(path.toString()), null);
                try (ManifestWriter<DataFile> output = manifest) {
                    output.add(DataFiles.builder(writerTable.spec())
                            .withPath(writerTable.location() + "/data-" + index + ".parquet")
                            .withFileSizeInBytes(100).withRecordCount(1).build());
                }
                append.appendManifest(manifest.toManifestFile());
            }
            append.commit();
            Table cold = fixture.queryTable();
            TableOperations operations = ((BaseTable) cold).operations();
            String list = cold.currentSnapshot().manifestListLocation();
            AtomicLong opens = new AtomicLong();
            AtomicLong closes = new AtomicLong();
            AtomicLong bytesRead = new AtomicLong();
            AtomicLong listLength = new AtomicLong();
            FileIO observed = (FileIO) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[] {FileIO.class}, (proxy, method, args) -> {
                        Object result;
                        try {
                            result = method.invoke(cold.io(), args);
                        } catch (InvocationTargetException failure) {
                            throw failure.getCause();
                        }
                        if (method.getName().equals("newInputFile") && result instanceof InputFile) {
                            InputFile input = (InputFile) result;
                            if (input.location().equals(list)) {
                                if (args[0] instanceof ManifestListFile) {
                                    listLength.set(input.getLength());
                                }
                                return counted(input, bytesRead, opens, closes);
                            }
                        }
                        return result;
                    });
            Table table = new BaseTable(new StaticTableOperations(operations.current(), observed) {
                @Override
                public EncryptionManager encryption() {
                    return operations.encryption();
                }
            }, "reader");
            RecordingIcebergCatalogOps catalog = new RecordingIcebergCatalogOps();
            catalog.table = table;
            IcebergScanPlanProvider provider = new IcebergScanPlanProvider(
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "hms")),
                    catalog, EncryptedManifestFixture.verifiedContext());
            IcebergTableHandle handle = IcebergTableHandle.forSystemTable(
                    "db", "table", "manifests", -1L, null, -1L);
            ConnectorScanRequest request = ConnectorScanRequest.builder(
                    handle, List.of(new IcebergColumnHandle("path", 1))).build();
            Set<String> paths = new HashSet<>();
            try (ConnectorSplitSource source = provider.streamSplits(null, request)) {
                Assertions.assertTrue(source.hasNext());
                collectPaths(source.next(), paths);
                Assertions.assertTrue(listLength.get() > 0, "The list must use its typed encrypted descriptor");
                Assertions.assertTrue(bytesRead.get() * 4 < listLength.get() * 3,
                        "A projected batch must not materialize all 512 manifest descriptors first: "
                                + bytesRead.get() + " / " + listLength.get());
                while (source.hasNext()) {
                    collectPaths(source.next(), paths);
                }
            }
            // Unique prefixes alone would allow a truncated projection to pass.
            Assertions.assertEquals(expectedPaths, paths, "Streaming must preserve complete manifest paths");
            Assertions.assertEquals(opens.get(), closes.get());
            bytesRead.set(0);
            long firstBatchBytes;
            try (ConnectorSplitSource early = provider.streamSplits(null, request)) {
                Assertions.assertTrue(early.hasNext());
                Set<String> prefix = new HashSet<>();
                collectPaths(early.next(), prefix);
                Assertions.assertTrue(!prefix.isEmpty() && prefix.size() < paths.size());
                Assertions.assertTrue(expectedPaths.containsAll(prefix), "Early close must return complete paths");
                Assertions.assertTrue(opens.get() > closes.get(), "The unread stream must still be open");
                firstBatchBytes = bytesRead.get();
            }
            Assertions.assertEquals(opens.get(), closes.get(), "Early close must release the unread stream");
            Assertions.assertTrue(firstBatchBytes > 0 && firstBatchBytes < listLength.get());
            Assertions.assertEquals(firstBatchBytes, bytesRead.get(), "Closing must not drain the manifest list");
            long before = opens.get();
            IcebergScanFileIO cancellable = new IcebergScanFileIO(observed, () -> {
                if (opens.get() > before) {
                    throw new CancellationException("Cancelled after opening the manifest list");
                }
            });
            Table cancelled = new BaseTable(new StaticTableOperations(operations.current(), cancellable), "cancelled");
            DorisManifestsTable manifests = new DorisManifestsTable(cancelled, cancelled.io(), () -> { });
            try (CloseableIterable<FileScanTask> tasks = manifests.newScan().planFiles();
                    CloseableIterable<StructLike> rows = tasks.iterator().next().asDataTask().rows()) {
                Assertions.assertThrows(CancellationException.class, rows::iterator);
            }
            Assertions.assertEquals(before + 1, opens.get());
            Assertions.assertEquals(opens.get(), closes.get(), "Avro did not take ownership of the cancelled stream");
        }
    }

    private static void collectPaths(ConnectorScanRange range, Set<String> paths) throws IOException {
        TTableFormatFileDesc format = new TTableFormatFileDesc();
        range.populateRangeParams(format, new TFileRangeDesc());
        FileScanTask task = IcebergSystemTableSerialization.deserializeFromBase64(
                format.getIcebergParams().getSerializedSplit());
        try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
            for (StructLike row : rows) {
                Assertions.assertTrue(paths.add(row.get(0, String.class)), "A manifest row must occur once");
            }
        }
    }

    private static InputFile counted(InputFile input, AtomicLong bytesRead, AtomicLong opens,
            AtomicLong closes) {
        return new InputFile() {
            @Override
            public long getLength() {
                return input.getLength();
            }

            @Override
            public SeekableInputStream newStream() {
                SeekableInputStream stream = input.newStream();
                opens.incrementAndGet();
                return new SeekableInputStream() {
                    @Override
                    public long getPos() throws IOException {
                        return stream.getPos();
                    }

                    @Override
                    public void seek(long position) throws IOException {
                        stream.seek(position);
                    }

                    @Override
                    public int read() throws IOException {
                        int value = stream.read();
                        if (value >= 0) {
                            bytesRead.incrementAndGet();
                        }
                        return value;
                    }

                    @Override
                    public int read(byte[] bytes, int offset, int length) throws IOException {
                        int count = stream.read(bytes, offset, length);
                        if (count > 0) {
                            bytesRead.addAndGet(count);
                        }
                        return count;
                    }

                    @Override
                    public void close() throws IOException {
                        closes.incrementAndGet();
                        stream.close();
                    }
                };
            }

            @Override
            public String location() {
                return input.location();
            }

            @Override
            public boolean exists() {
                return input.exists();
            }
        };
    }
}
