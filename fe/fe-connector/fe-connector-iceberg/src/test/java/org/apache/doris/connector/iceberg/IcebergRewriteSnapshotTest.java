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

import org.apache.doris.connector.iceberg.IcebergStatementScopeTest.ScopeSession;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.procedure.ConnectorRewriteGroup;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.thrift.TFileContent;
import org.apache.doris.thrift.TIcebergCommitData;

import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public class IcebergRewriteSnapshotTest {
    private static final TableIdentifier IDENTIFIER = TableIdentifier.of("db", "events");
    private static final String ORIGINAL = "s3://bucket/events/original.parquet";
    private static final String REPLACEMENT = "s3://bucket/events/replacement.parquet";
    private static final String UNRELATED = "s3://bucket/events/unrelated.parquet";

    @Test
    public void groupsShareTheOperationSnapshotAcrossAnUnrelatedAppend() throws Exception {
        Fixture fixture = new Fixture();
        String secondOriginal = "s3://bucket/events/second-original.parquet";
        String secondReplacement = "s3://bucket/events/second-replacement.parquet";
        Table table = fixture.currentTable();
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(secondOriginal)
                .withFormat(FileFormat.PARQUET).withFileSizeInBytes(1024L).withRecordCount(5L).build()).commit();
        long operationSnapshot = table.currentSnapshot().snapshotId();
        fixture.ops.table = table;
        IcebergTableHandle handle = new IcebergTableHandle("db", "events").withSnapshot(
                operationSnapshot, null, table.schema().schemaId());
        IcebergProcedureOps procedures = new IcebergProcedureOps(Collections.emptyMap(), fixture.ops,
                new RecordingConnectorContext());
        List<ConnectorRewriteGroup> groups = procedures.planRewrite(fixture, handle, "rewrite_data_files",
                Map.of("rewrite-all", "true", "max-file-group-size-bytes", "1024"), null, Collections.emptyList());
        Assertions.assertEquals(2, groups.size());

        fixture.begin(operationSnapshot);
        fixture.appendUnrelatedFile();
        fixture.begin(operationSnapshot);
        Set<String> sourceFiles = new HashSet<>();
        groups.forEach(group -> sourceFiles.addAll(group.getDataFilePaths()));
        fixture.transaction.registerRewriteSourceFiles(sourceFiles);
        fixture.addCommitFile(REPLACEMENT, 5L);
        fixture.addCommitFile(secondReplacement, 5L);
        fixture.transaction.commit();

        Assertions.assertEquals(operationSnapshot, fixture.transaction.getStartingSnapshotId());
        Assertions.assertEquals(new HashSet<>(Arrays.asList(REPLACEMENT, secondReplacement, UNRELATED)),
                fixture.currentPaths());
    }

    @Test
    public void rejectsDeleteBetweenReadAndBegin() throws Exception {
        Fixture fixture = new Fixture();
        fixture.deleteOriginalRow();
        fixture.begin(fixture.readSnapshot);
        fixture.addReplacement(5L);
        assertDeleteConflict(fixture.transaction);
        Assertions.assertEquals(Collections.singleton(ORIGINAL), fixture.currentPaths());
    }

    @Test
    public void rejectsDeleteAfterBegin() throws Exception {
        Fixture fixture = new Fixture();
        fixture.begin(fixture.readSnapshot);
        fixture.deleteOriginalRow();
        fixture.addReplacement(5L);
        assertDeleteConflict(fixture.transaction);
        Assertions.assertEquals(Collections.singleton(ORIGINAL), fixture.currentPaths());
    }

    @Test
    public void allowsDeleteAlreadyVisibleToRead() throws Exception {
        Fixture fixture = new Fixture();
        fixture.deleteOriginalRow();
        fixture.begin(fixture.currentSnapshot());
        fixture.addReplacement(4L);
        fixture.transaction.commit();
        Assertions.assertEquals(Collections.singleton(REPLACEMENT), fixture.currentPaths());
        Assertions.assertEquals("4", fixture.currentTable().currentSnapshot().summary().get("total-records"));
    }

    @Test
    public void allowsUnrelatedAppendBetweenReadAndBegin() throws Exception {
        Fixture fixture = new Fixture();
        fixture.appendUnrelatedFile();
        fixture.begin(fixture.readSnapshot);
        Assertions.assertEquals(fixture.readSnapshot, fixture.transaction.getStartingSnapshotId());
        fixture.addReplacement(5L);
        fixture.transaction.commit();
        Assertions.assertEquals(new HashSet<>(Arrays.asList(REPLACEMENT, UNRELATED)), fixture.currentPaths());
    }

    @Test
    public void rewriteUsesTheReadSchemaAfterAnAppendWithANewPartitionSpec() {
        Fixture fixture = new Fixture(new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "p", Types.IntegerType.get())));
        Table table = fixture.currentTable();
        table.updateSchema().renameColumn("p", "payload").commit();
        table.updateSpec().addField("p", Expressions.ref("id")).commit();
        IcebergTableHandle groupHandle = new IcebergTableHandle("db", "events")
                .withSnapshot(fixture.readSnapshot, null, table.schema().schemaId())
                .withRewriteFileScope(Collections.singleton(ORIGINAL));

        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(UNRELATED)
                .withPartitionPath("p=1").withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(128L).withRecordCount(1L).build()).commit();
        fixture.begin(fixture.readSnapshot);

        IcebergScanPlanProvider scans = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), fixture.ops);
        Assertions.assertAll(
                () -> {
                    List<ConnectorScanRange> ranges = scans.planScan(fixture,
                            ConnectorScanRequest.builder(groupHandle, Collections.emptyList()).build());
                    Assertions.assertEquals(1, ranges.size());
                    Assertions.assertEquals(Optional.of(ORIGINAL), ranges.get(0).getPath());
                },
                () -> {
                    fixture.transaction.registerRewriteSourceFiles(Collections.singleton(ORIGINAL));
                    Assertions.assertEquals(1, fixture.transaction.getFilesToDeleteCount());
                });
    }

    @Test
    public void rejectsExpiredRewriteSchemaWithRetainedSnapshot() {
        Fixture fixture = new Fixture();
        Table table = fixture.currentTable();
        // A metadata-only schema can expire even while the read snapshot remains reachable.
        table.updateSchema().renameColumn("id", "payload").commit();
        int readSchemaId = table.schema().schemaId();
        IcebergTableHandle readHandle = new IcebergTableHandle("db", "events")
                .withSnapshot(fixture.readSnapshot, null, readSchemaId);

        table.updateSchema().renameColumn("payload", "renamed_payload").commit();
        table.expireSnapshots().cleanExpiredMetadata(true).cleanExpiredFiles(false).commit();
        fixture.ops.table = fixture.currentTable();
        Assertions.assertNotNull(fixture.ops.table.snapshot(fixture.readSnapshot));
        Assertions.assertNull(fixture.ops.table.schemas().get(readSchemaId));

        IcebergScanPlanProvider scans = new IcebergScanPlanProvider(
                IcebergCatalogProperties.of(Collections.emptyMap()), fixture.ops);
        ConnectorScanRequest ordinaryScan = ConnectorScanRequest.builder(
                readHandle, Collections.emptyList()).build();
        Assertions.assertEquals(1, scans.planScan(fixture, ordinaryScan).size());
        ConnectorScanRequest rewriteScan = ConnectorScanRequest.builder(
                readHandle.withRewriteFileScope(Collections.singleton(ORIGINAL)), Collections.emptyList()).build();
        DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                () -> scans.planScan(fixture, rewriteScan));
        Assertions.assertTrue(failure.getMessage().contains("Rewrite read schema " + readSchemaId
                + " is no longer available"), failure::getMessage);
    }

    @Test
    public void rejectsReusedRewriteSchemaIdWithRetainedSnapshot() {
        Fixture fixture = new Fixture(new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "a", Types.IntegerType.get()),
                Types.NestedField.optional(3, "b", Types.IntegerType.get())));
        Table table = fixture.currentTable();
        table.updateSchema().renameColumn("a", "x").renameColumn("b", "y").commit();
        Schema readSchema = table.schema();
        fixture.ops.table = table;
        IcebergCatalogProperties props = IcebergCatalogProperties.of(Collections.emptyMap());
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergConnectorMetadata metadata = new IcebergConnectorMetadata(fixture.ops, props, context);
        IcebergTableHandle handle = new IcebergTableHandle("db", "events");
        ConnectorMvccSnapshot ordinaryPin = metadata.beginQuerySnapshot(fixture, handle).orElseThrow();
        Assertions.assertTrue(ordinaryPin.getProperties().isEmpty());
        TestStatementScope scope = new TestStatementScope();
        scope.computeIfAbsentForPlanning("doris.rewrite.snapshot", () -> true);
        ConnectorSession rewriteSession = new ScopeSession(fixture.getCatalogId(), "rewrite-pin", scope);
        ConnectorMvccSnapshot pin = metadata.beginQuerySnapshot(rewriteSession, handle).orElseThrow();
        Assertions.assertEquals("true", pin.getProperties().get("doris.rewrite.snapshot"));
        Assertions.assertEquals(ordinaryPin.getSnapshotId(), pin.getSnapshotId());
        Assertions.assertEquals(ordinaryPin.getSchemaId(), pin.getSchemaId());
        IcebergTableHandle pinnedHandle = (IcebergTableHandle) metadata.applySnapshot(fixture, handle, pin);

        table.updateSchema().renameColumn("x", "a").renameColumn("y", "b").commit();
        table.expireSnapshots().cleanExpiredMetadata(true).cleanExpiredFiles(false).commit();
        Assertions.assertNull(table.schemas().get(readSchema.schemaId()));
        table.updateSchema().renameColumn("a", "y").renameColumn("b", "x").commit();
        fixture.ops.table = fixture.currentTable();
        Schema currentSchema = fixture.ops.table.schema();
        Assertions.assertEquals(fixture.readSnapshot, fixture.ops.table.currentSnapshot().snapshotId());
        Assertions.assertEquals(readSchema.schemaId(), currentSchema.schemaId());
        Assertions.assertNotEquals(readSchema.findField("x").fieldId(), currentSchema.findField("x").fieldId());

        IcebergScanPlanProvider scans = new IcebergScanPlanProvider(props, fixture.ops);
        ConnectorScanRequest rewriteScan = ConnectorScanRequest.builder(
                pinnedHandle.withRewriteFileScope(Collections.singleton(ORIGINAL)), Collections.emptyList()).build();
        String expected = "Iceberg rewrite schema " + readSchema.schemaId() + " changed";
        DorisConnectorException scanError = Assertions.assertThrows(DorisConnectorException.class,
                () -> scans.planScan(fixture, rewriteScan));
        Assertions.assertTrue(scanError.getMessage().contains(expected), scanError::getMessage);
        IcebergProcedureOps procedures = new IcebergProcedureOps(Collections.emptyMap(), fixture.ops, context);
        DorisConnectorException planError = Assertions.assertThrows(DorisConnectorException.class,
                () -> procedures.planRewrite(fixture, pinnedHandle, "rewrite_data_files",
                        Map.of("rewrite-all", "true"), null, Collections.emptyList()));
        Assertions.assertTrue(planError.getMessage().contains(expected), planError::getMessage);
    }

    @Test
    public void rejectsNewerReadFromAnotherGroup() {
        Fixture fixture = new Fixture();
        fixture.begin(fixture.readSnapshot);
        fixture.appendUnrelatedFile();
        DorisConnectorException exception = Assertions.assertThrows(DorisConnectorException.class,
                () -> fixture.begin(fixture.currentSnapshot()));
        Assertions.assertTrue(exception.getMessage().contains("does not match starting snapshot"));
        Assertions.assertEquals(fixture.readSnapshot, fixture.transaction.getStartingSnapshotId());
    }

    @Test
    public void rejectsUnresolvedInitialRead() {
        Fixture fixture = new Fixture();
        Assertions.assertThrows(DorisConnectorException.class,
                () -> fixture.transaction.beginWrite(fixture, "db", "events", unresolvedContext()));
        Assertions.assertNull(fixture.transaction.getTransaction());
    }

    @Test
    public void rejectsUnresolvedReadFromAnotherGroup() {
        Fixture fixture = new Fixture();
        fixture.begin(fixture.readSnapshot);
        Assertions.assertThrows(DorisConnectorException.class,
                () -> fixture.transaction.beginWrite(fixture, "db", "events", unresolvedContext()));
    }

    @Test
    public void rejectsExpiredReadSnapshot() {
        Fixture fixture = new Fixture();
        fixture.appendUnrelatedFile();
        fixture.currentTable().expireSnapshots().expireSnapshotId(fixture.readSnapshot).commit();
        DorisConnectorException exception = Assertions.assertThrows(DorisConnectorException.class,
                () -> fixture.begin(fixture.readSnapshot));
        Assertions.assertTrue(exception.getMessage().contains("no longer available"));
    }

    @Test
    public void rejectsReadOutsideCurrentHistory() {
        Fixture fixture = new Fixture();
        fixture.appendUnrelatedFile();
        long abandonedSnapshot = fixture.currentSnapshot();
        fixture.currentTable().manageSnapshots().rollbackTo(fixture.readSnapshot).commit();
        DorisConnectorException exception = Assertions.assertThrows(DorisConnectorException.class,
                () -> fixture.begin(abandonedSnapshot));
        Assertions.assertTrue(exception.getMessage().contains("not an ancestor"));
    }

    @Test
    public void rejectsEmptyReadAfterFirstAppend() {
        Fixture fixture = new Fixture();
        DorisConnectorException exception = Assertions.assertThrows(DorisConnectorException.class,
                () -> fixture.begin(-1L));
        Assertions.assertTrue(exception.getMessage().contains("changed after the statement read an empty snapshot"));
    }

    private static IcebergWriteContext unresolvedContext() {
        return new IcebergWriteContext(WriteOperation.REWRITE, false, Collections.emptyMap(), Optional.empty());
    }

    private static void assertDeleteConflict(IcebergConnectorTransaction transaction) {
        DorisConnectorException exception = Assertions.assertThrows(DorisConnectorException.class, transaction::commit);
        Assertions.assertInstanceOf(ValidationException.class, exception.getCause());
        Assertions.assertTrue(exception.getCause().getMessage().contains("found new delete for replaced data file"),
                exception.toString());
    }

    private static final class Fixture implements ConnectorSession {
        private final InMemoryCatalog catalog = new InMemoryCatalog();
        private final RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        private final IcebergConnectorTransaction transaction =
                new IcebergConnectorTransaction(42L, ops, new RecordingConnectorContext());
        private final long readSnapshot;

        private Fixture() {
            this(new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())));
        }

        private Fixture(Schema schema) {
            catalog.initialize("test", Collections.emptyMap());
            catalog.createNamespace(Namespace.of("db"));
            Table table = catalog.createTable(IDENTIFIER, schema,
                    PartitionSpec.unpartitioned(), Collections.singletonMap("format-version", "2"));
            table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(ORIGINAL)
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(1024L).withRecordCount(5L).build()).commit();
            readSnapshot = table.currentSnapshot().snapshotId();
            ops.table = table;
            transaction.addCommitLocation("s3://bucket/events");
        }

        private Table currentTable() {
            return catalog.loadTable(IDENTIFIER);
        }

        private long currentSnapshot() {
            return currentTable().currentSnapshot().snapshotId();
        }

        private void begin(long snapshotId) {
            ops.table = currentTable();
            transaction.beginWrite(this, "db", "events", new IcebergWriteContext(WriteOperation.REWRITE,
                    false, Collections.emptyMap(), Optional.empty(), snapshotId, true));
        }

        private void deleteOriginalRow() {
            Table table = currentTable();
            table.newRowDelta().addDeletes(FileMetadata.deleteFileBuilder(table.spec()).ofPositionDeletes()
                    .withPath("s3://bucket/events/delete.parquet").withFormat(FileFormat.PARQUET)
                    .withFileSizeInBytes(64L).withRecordCount(1L).withReferencedDataFile(ORIGINAL).build()).commit();
        }

        private void appendUnrelatedFile() {
            Table table = currentTable();
            table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(UNRELATED)
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(128L).withRecordCount(1L).build()).commit();
        }

        private void addReplacement(long recordCount) throws Exception {
            transaction.registerRewriteSourceFiles(Collections.singleton(ORIGINAL));
            addCommitFile(REPLACEMENT, recordCount);
        }

        private void addCommitFile(String path, long recordCount) throws Exception {
            // Only commit metadata is simulated; no physical data file is read or written by this fixture.
            TIcebergCommitData replacement = new TIcebergCommitData();
            replacement.setFilePath(path);
            replacement.setRowCount(recordCount);
            replacement.setFileSize(1024L);
            replacement.setFileContent(TFileContent.DATA);
            transaction.addCommitData(new TSerializer(new TBinaryProtocol.Factory()).serialize(replacement));
        }

        private Set<String> currentPaths() throws Exception {
            Set<String> paths = new HashSet<>();
            try (CloseableIterable<FileScanTask> tasks = currentTable().newScan().planFiles()) {
                for (FileScanTask task : tasks) {
                    paths.add(task.file().path().toString());
                }
            }
            return paths;
        }

        @Override
        public String getQueryId() {
            return "rewrite-snapshot-test";
        }

        @Override
        public String getUser() {
            return "test";
        }

        @Override
        public String getTimeZone() {
            return "UTC";
        }

        @Override
        public String getLocale() {
            return "en_US";
        }

        @Override
        public long getCatalogId() {
            return 42L;
        }

        @Override
        public String getCatalogName() {
            return "test";
        }

        @Override
        public <T> T getProperty(String name, Class<T> type) {
            return null;
        }

        @Override
        public Map<String, String> getCatalogProperties() {
            return Collections.emptyMap();
        }
    }
}
