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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.thrift.TPaimonCommitMessage;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.consumer.ConsumerManager;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.io.DataOutputViewStreamWrapper;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.DelegatedFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.CommitMessageSerializer;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Commit-state handling of {@link PaimonConnectorTransaction}, ported from the branch-4.x
 * {@code PaimonTransactionTest}: a commit whose outcome was lost is reconciled against the snapshots
 * Paimon actually published, a transaction whose outcome stays unknown is never aborted, a failure
 * before the commit started stays abortable, and the commit payloads the BEs report are
 * de-duplicated by their exact content. An overwrite whose writers report no commit data still
 * commits: it replaces its static partition, or the whole table, with nothing.
 *
 * <p>No mocking framework (this module has none by convention). The table is a real on-disk Paimon
 * table, so reconciliation reads real snapshot files; only the committer it hands out is scripted,
 * to fail or to record where a test needs it.
 */
public class PaimonConnectorTransactionTest {

    private static final long TRANSACTION_ID = 12345L;
    private static final DataField ID = new DataField(0, "id", DataTypes.INT());

    @TempDir
    Path warehouse;

    private FileStoreTable table;

    @BeforeEach
    public void createTable() throws Exception {
        org.apache.paimon.fs.Path location =
                new org.apache.paimon.fs.Path("file://" + warehouse + "/db.db/tbl");
        LocalFileIO fileIO = LocalFileIO.create();
        new FileSystemSchemaManager(fileIO, location).createTable(new Schema(
                Collections.singletonList(ID), Collections.emptyList(), Collections.emptyList(),
                Collections.emptyMap(), ""));
        table = FileStoreTableFactory.create(fileIO, location);
    }

    @Test
    public void concurrentObjectStoreAppendsKeepBothSnapshots() throws Exception {
        NonAtomicFileIO io = new NonAtomicFileIO();
        PaimonConnectorTransaction first = preparedAppend(io, 1);
        PaimonConnectorTransaction second = preparedAppend(io, 2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<?> a = pool.submit(first::commit);
            Future<?> b = pool.submit(second::commit);
            a.get(30, TimeUnit.SECONDS);
            b.get(30, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        Snapshot latest = table.latestSnapshot().orElseThrow();
        Assertions.assertEquals(2, latest.id());
        Assertions.assertEquals(2, latest.totalRecordCount());
        ReadBuilder scan = table.newReadBuilder();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = scan.newRead().createReader(scan.newScan().plan())) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        ids.sort(null);
        Assertions.assertEquals(List.of(1, 2), ids);
    }

    private PaimonConnectorTransaction preparedAppend(LocalFileIO io, int id) throws Exception {
        // Each statement resolves its own table instance for the same physical location.
        FileStoreTable target = FileStoreTableFactory.create(io, table.location());
        PaimonConnectorTransaction transaction = boundTransaction(target, TRANSACTION_ID + id);
        try (BatchTableWrite write = target.newBatchWriteBuilder().newWrite()) {
            write.write(GenericRow.of(id));
            transaction.addCommitData(commitFragment(commitPayload(write.prepareCommit())));
        }
        return transaction;
    }

    private static final class NonAtomicFileIO extends LocalFileIO {
        private final transient CountDownLatch publishers = new CountDownLatch(2);

        @Override
        public boolean isObjectStore() {
            return true;
        }

        @Override
        public boolean tryToWriteAtomic(org.apache.paimon.fs.Path path, String content) throws IOException {
            if (!"snapshot-1".equals(path.getName())) {
                return super.tryToWriteAtomic(path, content);
            }
            // Model S3A rename: two publishers can both see an absent key before copying over it.
            if (exists(path)) {
                return false;
            }
            publishers.countDown();
            try {
                publishers.await(1, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
            synchronized (this) {
                writeFile(path, content, true);
            }
            return true;
        }
    }

    @Test
    public void publishedSnapshotReconcilesAsCommitted() throws Exception {
        // The first attempt publishes its snapshot but the response is lost, and the retry fails as
        // well. The snapshot carrying this commit user and transaction id proves the commit landed.
        ScriptedTable target = new ScriptedTable(table);
        target.failingAttempts = 2;
        target.publishOnFirstAttempt = true;
        PaimonConnectorTransaction transaction = boundTransaction(target);
        transaction.addCommitData(commitFragment(commitPayload(0)));

        transaction.commit();

        Assertions.assertEquals(2, target.commitAttempts);
        transaction.rollback();
        Assertions.assertEquals(0, target.aborts, "a committed transaction must keep its files");
    }

    @Test
    public void missingSnapshotLeavesOutcomeUnknown() throws Exception {
        // Both attempts fail and no snapshot carries this transaction: the commit may still land
        // later, so the files must not be aborted.
        ScriptedTable target = new ScriptedTable(table);
        target.failingAttempts = 2;
        PaimonConnectorTransaction transaction = boundTransaction(target);
        transaction.addCommitData(commitFragment(commitPayload(0)));

        DorisConnectorException failure =
                Assertions.assertThrows(DorisConnectorException.class, transaction::commit);

        Assertions.assertEquals("commit attempt 2 failed", failure.getCause().getMessage());
        Assertions.assertEquals("commit attempt 1 failed",
                failure.getCause().getSuppressed()[0].getMessage(),
                "the first failure must be reported together with the retry failure");
        transaction.rollback();
        Assertions.assertEquals(0, target.aborts,
                "a transaction whose outcome is unknown must not abort its files");
    }

    @Test
    public void preCommitFailureCleansUpWithoutEngineRollback() throws Exception {
        ScriptedTable target = new ScriptedTable(table);
        target.newCommitFailures = 1;
        PaimonConnectorTransaction transaction = boundTransaction(target);
        transaction.addCommitData(commitFragment(commitPayload(0)));

        Assertions.assertThrows(DorisConnectorException.class, transaction::commit);

        Assertions.assertEquals(0, target.commitAttempts, "a failed committer open must not be retried");
        Assertions.assertEquals(1, target.aborts,
                "commit must clean up before the engine closes and deregisters the transaction");
        Assertions.assertEquals(1, target.abortedMessages.size());
        Assertions.assertEquals("ABORTED", transaction.getProfileInfo().get("PaimonTransactionState"));
        transaction.rollback();
        Assertions.assertEquals(1, target.aborts, "later rollback must not clean up twice");
    }

    @Test
    public void preCommitFailureDeletesPreparedFiles() throws Exception {
        ScriptedTable target = new ScriptedTable(table);
        target.newCommitFailures = 1;
        target.abortPreparedFiles = true;
        PaimonConnectorTransaction transaction = boundTransaction(target);
        transaction.addCommitData(preparedDataFragment());
        Assertions.assertTrue(dataFileCount() > 0);

        Assertions.assertThrows(DorisConnectorException.class, transaction::commit);

        Assertions.assertEquals(0, dataFileCount(), "unpublished files must be removed without engine rollback");
        Assertions.assertNull(table.snapshotManager().latestSnapshot());
    }

    @Test
    public void unknownCommitOutcomePreservesPreparedFiles() throws Exception {
        ScriptedTable target = new ScriptedTable(table);
        target.failingAttempts = 2;
        target.abortPreparedFiles = true;
        PaimonConnectorTransaction transaction = boundTransaction(target);
        transaction.addCommitData(preparedDataFragment());
        long preparedFiles = dataFileCount();
        Assertions.assertTrue(preparedFiles > 0);

        Assertions.assertThrows(DorisConnectorException.class, transaction::commit);

        Assertions.assertEquals(preparedFiles, dataFileCount(), "an uncertain publication must keep its files");
        Assertions.assertEquals(0, target.aborts);
        Assertions.assertEquals("OUTCOME_UNKNOWN", transaction.getProfileInfo().get("PaimonTransactionState"));
    }

    private byte[] preparedDataFragment() throws Exception {
        try (BatchTableWrite write = table.newBatchWriteBuilder().newWrite()) {
            write.write(GenericRow.of(1));
            return commitFragment(commitPayload(write.prepareCommit()));
        }
    }

    private long dataFileCount() throws Exception {
        try (Stream<Path> files = Files.walk(warehouse)) {
            return files.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".parquet")).count();
        }
    }

    @Test
    public void reportAfterRollbackAbortsFilesWithoutReopeningTransaction() throws Exception {
        ScriptedTable target = new ScriptedTable(table);
        PaimonConnectorTransaction transaction = boundTransaction(target);
        transaction.rollback();

        transaction.addCommitData(commitFragment(commitPayload(0)));

        Assertions.assertEquals(1, target.aborts);
        Assertions.assertEquals(1, target.abortedMessages.size());
        Assertions.assertEquals("ABORTED", transaction.getProfileInfo().get("PaimonTransactionState"));
        Assertions.assertThrows(IllegalStateException.class, transaction::commit);
        Assertions.assertEquals(0, target.commitAttempts);
    }

    @Test
    public void closeFailureAfterCommitDoesNotChangeOutcome() throws Exception {
        ScriptedTable target = new ScriptedTable(table);
        target.closeFailure = new IllegalStateException("committer close failed");
        PaimonConnectorTransaction transaction = boundTransaction(target);
        transaction.addCommitData(commitFragment(commitPayload(0)));

        transaction.commit();

        Assertions.assertEquals(1, target.newCommitCalls, "a committed transaction must not be retried");
        Assertions.assertEquals(1, target.commitAttempts);
        transaction.rollback();
        Assertions.assertEquals(0, target.aborts);
    }

    @Test
    public void commitPayloadDedupUsesExactContent() throws Exception {
        byte[] first = new byte[] {0, 31};
        byte[] sameHash = new byte[] {1, 0};
        Assertions.assertEquals(Arrays.hashCode(first), Arrays.hashCode(sameHash));
        PaimonConnectorTransaction transaction = boundTransaction(new ScriptedTable(table));

        transaction.addCommitData(commitFragment(first));
        transaction.addCommitData(commitFragment(sameHash));
        transaction.addCommitData(commitFragment(Arrays.copyOf(first, first.length)));

        Assertions.assertEquals(2, storedPayloads(transaction),
                "a re-reported payload is dropped, a different payload with the same hash is kept");
    }

    @Test
    public void reReportedPayloadsCommitOnce() throws Exception {
        ScriptedTable target = new ScriptedTable(table);
        PaimonConnectorTransaction transaction = boundTransaction(target);
        byte[] payload = commitPayload(0);

        transaction.addCommitData(commitFragment(payload));
        transaction.addCommitData(commitFragment(Arrays.copyOf(payload, payload.length)));
        transaction.addCommitData(commitFragment(commitPayload(1)));
        transaction.commit();

        Assertions.assertEquals(2, target.committedMessages.size());
    }

    @Test
    public void emptyStaticPartitionOverwriteReplacesThePartitionWithNothing() throws Exception {
        // INSERT OVERWRITE ... PARTITION (p = 'a') of a source with no rows: no writer reports commit data, and
        // the commit still replaces partition 'a' with nothing. (Mutation: return early on empty commit data for
        // an overwrite too -> no snapshot is committed and both rows stay.)
        FileStoreTable partitioned = partitionedTableWithRows();
        PaimonConnectorTransaction transaction =
                overwriteTransaction(partitioned, Collections.singletonMap("p", "a"));

        transaction.commit();

        Assertions.assertEquals(Snapshot.CommitKind.OVERWRITE,
                partitioned.snapshotManager().latestSnapshot().commitKind());
        Assertions.assertEquals(Collections.singletonList("2:b"), rows(partitioned),
                "only the overwritten partition is cleared");
    }

    @Test
    public void emptyOverwriteReplacesTheTableWithNothing() throws Exception {
        FileStoreTable partitioned = partitionedTableWithRows();
        PaimonConnectorTransaction transaction = overwriteTransaction(partitioned, Collections.emptyMap());

        transaction.commit();

        Assertions.assertEquals(Snapshot.CommitKind.OVERWRITE,
                partitioned.snapshotManager().latestSnapshot().commitKind());
        Assertions.assertEquals(Collections.emptyList(), rows(partitioned));
    }

    @Test
    public void commitUserIsNamespacedByDorisCluster() {
        Assertions.assertEquals(
                PaimonConnectorTransaction.commitUser(10001, TRANSACTION_ID),
                PaimonConnectorTransaction.commitUser(10001, TRANSACTION_ID));
        Assertions.assertNotEquals(
                PaimonConnectorTransaction.commitUser(10001, TRANSACTION_ID),
                PaimonConnectorTransaction.commitUser(10002, TRANSACTION_ID));
        RecordingConnectorContext context = new RecordingConnectorContext();
        Assertions.assertEquals(
                PaimonConnectorTransaction.commitUser(context.getClusterId(), TRANSACTION_ID),
                new PaimonConnectorTransaction(TRANSACTION_ID, context).getCommitUser());
    }

    private static PaimonConnectorTransaction boundTransaction(FileStoreTable target) {
        return boundTransaction(target, TRANSACTION_ID);
    }

    private static PaimonConnectorTransaction boundTransaction(FileStoreTable target, long transactionId) {
        PaimonConnectorTransaction transaction =
                new PaimonConnectorTransaction(transactionId, new RecordingConnectorContext());
        transaction.bind(PaimonWriteBinding.create(
                new PaimonTableHandle("db", "tbl", Collections.emptyList(), Collections.emptyList()),
                target, Collections.emptyMap(), plainInsert(), true));
        return transaction;
    }

    /** A table {@code (id INT, p STRING)} partitioned by {@code p}, holding the rows (1, 'a') and (2, 'b'). */
    private FileStoreTable partitionedTableWithRows() throws Exception {
        org.apache.paimon.fs.Path location =
                new org.apache.paimon.fs.Path("file://" + warehouse + "/db.db/partitioned");
        LocalFileIO fileIO = LocalFileIO.create();
        new FileSystemSchemaManager(fileIO, location).createTable(new Schema(
                Arrays.asList(ID, new DataField(1, "p", DataTypes.STRING())), Collections.singletonList("p"),
                Collections.emptyList(), Collections.emptyMap(), ""));
        FileStoreTable partitioned = FileStoreTableFactory.create(fileIO, location);
        BatchWriteBuilder writeBuilder = partitioned.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite()) {
            write.write(GenericRow.of(1, BinaryString.fromString("a")));
            write.write(GenericRow.of(2, BinaryString.fromString("b")));
            List<CommitMessage> messages = write.prepareCommit();
            try (BatchTableCommit commit = writeBuilder.newCommit()) {
                commit.commit(messages);
            }
        }
        return partitioned;
    }

    private static PaimonConnectorTransaction overwriteTransaction(FileStoreTable target,
            Map<String, String> staticPartition) {
        PaimonConnectorTransaction transaction =
                new PaimonConnectorTransaction(TRANSACTION_ID, new RecordingConnectorContext());
        transaction.bind(PaimonWriteBinding.create(
                new PaimonTableHandle("db", "partitioned", target.partitionKeys(), Collections.emptyList()),
                target, Collections.emptyMap(), overwrite(staticPartition), true));
        return transaction;
    }

    /** The rows of the table as {@code id:p}, ordered by id. */
    private static List<String> rows(FileStoreTable target) throws Exception {
        ReadBuilder readBuilder = target.newReadBuilder();
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> rows.add(row.getInt(0) + ":" + row.getString(1)));
        }
        rows.sort(null);
        return rows;
    }

    /** An INSERT OVERWRITE, of the given static partition or, when it is empty, of the whole table. */
    private static ConnectorWriteHandle overwrite(Map<String, String> staticPartition) {
        return new ConnectorWriteHandle() {
            @Override
            public ConnectorTableHandle getTableHandle() {
                return null;
            }

            @Override
            public List<ConnectorColumn> getColumns() {
                return Collections.emptyList();
            }

            @Override
            public boolean isOverwrite() {
                return true;
            }

            @Override
            public Map<String, String> getStaticPartitionSpec() {
                return staticPartition;
            }
        };
    }

    /** An INSERT without a PARTITION clause. */
    private static ConnectorWriteHandle plainInsert() {
        return new ConnectorWriteHandle() {
            @Override
            public ConnectorTableHandle getTableHandle() {
                return null;
            }

            @Override
            public List<ConnectorColumn> getColumns() {
                return Collections.emptyList();
            }

            @Override
            public boolean isOverwrite() {
                return false;
            }

            @Override
            public Map<String, String> getStaticPartitionSpec() {
                return Collections.emptyMap();
            }
        };
    }

    /** A DPCM-framed payload with one empty commit message, as the BE writer reports it. */
    private static byte[] commitPayload(int bucket) throws Exception {
        CommitMessage message = new CommitMessageImpl(BinaryRow.EMPTY_ROW, bucket, 2,
                DataIncrement.emptyIncrement(), CompactIncrement.emptyIncrement());
        return commitPayload(Collections.singletonList(message));
    }

    private static byte[] commitPayload(List<CommitMessage> messages) throws Exception {
        CommitMessageSerializer serializer = new CommitMessageSerializer();
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        serializer.serializeList(messages, new DataOutputViewStreamWrapper(output));
        byte[] serialized = output.toByteArray();
        ByteBuffer framed = ByteBuffer.allocate(12 + serialized.length);
        framed.put(new byte[] {'D', 'P', 'C', 'M'});
        framed.putInt(serializer.getVersion());
        framed.putInt(serialized.length);
        framed.put(serialized);
        return framed.array();
    }

    /** One entry of the connector commit data a BE reports: a binary-protocol TPaimonCommitMessage. */
    private static byte[] commitFragment(byte[] payload) throws Exception {
        return new TSerializer(new TBinaryProtocol.Factory())
                .serialize(new TPaimonCommitMessage().setPayload(payload));
    }

    @SuppressWarnings("unchecked")
    private static int storedPayloads(PaimonConnectorTransaction transaction) throws ReflectiveOperationException {
        Field field = PaimonConnectorTransaction.class.getDeclaredField("commitPayloads");
        field.setAccessible(true);
        return ((List<byte[]>) field.get(transaction)).size();
    }

    /**
     * The real table, except that the committer it opens follows the test's script. Reconciliation
     * still reads the real snapshot manager. The write binding serializes a copy of the real table
     * for the BE writer; the script is transient all the same.
     */
    private static final class ScriptedTable extends DelegatedFileStoreTable {
        transient int newCommitFailures;
        transient int failingAttempts;
        transient boolean publishOnFirstAttempt;
        transient RuntimeException closeFailure;
        transient int newCommitCalls;
        transient int commitAttempts;
        transient int aborts;
        transient boolean abortPreparedFiles;
        transient List<CommitMessage> abortedMessages = new ArrayList<>();
        transient List<CommitMessage> committedMessages = new ArrayList<>();

        ScriptedTable(FileStoreTable real) {
            super(real);
        }

        @Override
        public TableCommitImpl newCommit(String commitUser) {
            newCommitCalls++;
            if (newCommitFailures > 0) {
                newCommitFailures--;
                throw new IllegalStateException("cannot open the Paimon committer");
            }
            return new ScriptedCommit(this, commitUser);
        }

        @Override
        public FileStoreTable copy(Map<String, String> dynamicOptions) {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileStoreTable copy(TableSchema newTableSchema) {
            // The table the BE writer gets carries doris.write.char-padding; the committer keeps this one.
            return wrapped().copy(newTableSchema);
        }

        @Override
        public FileStoreTable copyWithoutTimeTravel(Map<String, String> dynamicOptions) {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileStoreTable copyWithLatestSchema() {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileStoreTable switchToBranch(String branchName) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class ScriptedCommit extends TableCommitImpl {
        private final ScriptedTable target;
        private final String commitUser;

        ScriptedCommit(ScriptedTable target, String commitUser) {
            super(target.wrapped().store().newCommit(commitUser, target.wrapped()), null, null, null, null,
                    new ConsumerManager(target.fileIO(), target.location()),
                    CoreOptions.ExpireExecutionMode.SYNC, target.name(), false, 1);
            this.target = target;
            this.commitUser = commitUser;
        }

        @Override
        public int filterAndCommit(Map<Long, List<CommitMessage>> commitIdentifiersAndMessages) {
            int attempt = ++target.commitAttempts;
            if (attempt > target.failingAttempts) {
                commitIdentifiersAndMessages.values().forEach(target.committedMessages::addAll);
                return commitIdentifiersAndMessages.size();
            }
            if (attempt == 1 && target.publishOnFirstAttempt) {
                try (TableCommitImpl real = target.wrapped().newCommit(commitUser)) {
                    real.ignoreEmptyCommit(false);
                    for (Long identifier : commitIdentifiersAndMessages.keySet()) {
                        real.commit(identifier, Collections.emptyList());
                    }
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }
            throw new IllegalStateException("commit attempt " + attempt + " failed");
        }

        @Override
        public void abort(List<CommitMessage> commitMessages) {
            target.aborts++;
            target.abortedMessages.addAll(commitMessages);
            if (target.abortPreparedFiles) {
                try (TableCommitImpl committer = target.wrapped().newCommit(commitUser)) {
                    committer.abort(commitMessages);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }
        }

        @Override
        public void close() throws Exception {
            super.close();
            if (target.closeFailure != null) {
                throw target.closeFailure;
            }
        }
    }
}
