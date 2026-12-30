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

package org.apache.doris.connector.hive;

import org.apache.doris.connector.hms.HmsClient;
import org.apache.doris.connector.hms.HmsClientException;
import org.apache.doris.connector.hms.HmsDatabaseInfo;
import org.apache.doris.connector.hms.HmsNotificationEvent;
import org.apache.doris.connector.hms.HmsPartitionInfo;
import org.apache.doris.connector.hms.HmsPartitionStatistics;
import org.apache.doris.connector.hms.HmsPartitionWithStatistics;
import org.apache.doris.connector.hms.HmsTableInfo;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.filesystem.DorisInputFile;
import org.apache.doris.filesystem.DorisOutputFile;
import org.apache.doris.filesystem.FileIterator;
import org.apache.doris.filesystem.FileSystem;
import org.apache.doris.filesystem.Location;
import org.apache.doris.filesystem.UploadPartResult;
import org.apache.doris.filesystem.azure.AzureFileSystem;
import org.apache.doris.filesystem.azure.AzureObjStorage;
import org.apache.doris.filesystem.hdfs.DFSFileSystem;
import org.apache.doris.filesystem.spi.ObjFileSystem;
import org.apache.doris.filesystem.spi.ObjStorage;
import org.apache.doris.filesystem.spi.RemoteObject;
import org.apache.doris.filesystem.spi.RemoteObjects;
import org.apache.doris.filesystem.spi.RequestBody;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.THiveLocationParams;
import org.apache.doris.thrift.THivePartitionUpdate;
import org.apache.doris.thrift.TS3MPUPendingUpload;
import org.apache.doris.thrift.TUpdateMode;

import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.thrift.TException;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.stream.Collectors;

/**
 * Unit tests for {@link HiveConnectorTransaction}, exercised offline against a recording {@link HmsClient}
 * fake (no metastore, no Mockito — the connector test convention). These cover the parts of the ported
 * {@code HMSTransaction} whose behaviour a compile cannot verify and where a silent regression corrupts
 * data or drops writes:
 *
 * <ul>
 *   <li><b>Classification / NEW&rarr;APPEND downgrade</b> — the {@code finishInsertTable} state machine and
 *       the {@code partitionExists} probe that saves a partitioned {@code INSERT} from failing when Doris'
 *       cache missed a partition that already exists in HMS (a wrong branch here either double-adds a
 *       partition or loses the rows).</li>
 *   <li><b>transactional write reject (DEC-2)</b> — writing to ANY transactional table (full-ACID AND
 *       insert-only) must be refused; the transactional flag is derived plugin-side from the raw HMS
 *       parameters (an insert-only ACID table would otherwise get plain files — corrupt/invisible data).</li>
 *   <li><b>{@code addCommitData}/{@code getUpdateCnt}</b> — the affected-row count reported back to the
 *       engine is the sum of the BE fragment row counts (D3); an off-by-one here misreports load results.</li>
 *   <li><b>SPI identity</b> — {@code profileLabel()} must stay {@code "HMS"} (D2: maps to the existing
 *       fe-core {@code TransactionType.HMS}; any other value silently degrades to UNKNOWN).</li>
 * </ul>
 *
 * <p>The commit-time object-store work is driven through a fake {@code ObjFileSystem}/{@code ObjStorage}
 * injected via the {@code FakeConnectorContext.getFileSystem(session)} seam behind a non-{@code ObjFileSystem}
 * routing facade (mirroring the engine's {@code SpiSwitchingFileSystem}, so the connector must narrow via
 * {@code forLocation}): multipart-upload <b>complete</b> on commit and <b>abort</b> on rollback (D6/D9), the
 * <b>idempotency</b> of a repeated rollback, and the single batched {@code addPartitions} call (GAP-7 — the
 * 20-at-a-time batching lives in the client, so the committer adds the whole list once). Staged partition
 * writes exercise the Hadoop local filesystem with a recording metastore.</p>
 */
public class HiveConnectorTransactionTest {

    private static final long CATALOG_ID = 0L;
    private static final String DB = "db";
    private static final String TBL = "t";

    private HiveConnectorTransaction newTxn(HmsClient client) {
        return new HiveConnectorTransaction(42L, client, new FakeConnectorContext(
                "test_catalog", CATALOG_ID, Collections.emptyMap()));
    }

    private NameMapping nameMapping() {
        return new NameMapping(CATALOG_ID, DB, TBL, DB, TBL);
    }

    private HiveWriteContext ctx(boolean overwrite) {
        // FILE_S3 keeps the classification path from needing a real staging filesystem (createAndAddPartition
        // then uses the write path directly rather than a target path).
        return new HiveWriteContext(overwrite ? WriteOperation.OVERWRITE : WriteOperation.INSERT, overwrite,
                Collections.emptyMap(), "query-1", TFileType.FILE_S3, "s3://bucket/db/t/_staging");
    }

    private static ConnectorColumn col(String name, String type) {
        return new ConnectorColumn(name, ConnectorType.of(type), "", true, null);
    }

    private static HmsTableInfo table(boolean partitioned, Map<String, String> params) {
        return table(partitioned, params, 10, Collections.singletonList(col("c1", "int")));
    }

    private static HmsTableInfo table(boolean partitioned, Map<String, String> params,
            int createTime, List<ConnectorColumn> columns) {
        return HmsTableInfo.builder()
                .dbName(DB).tableName(TBL).tableType("MANAGED_TABLE")
                .owner("owner").createTime(createTime)
                .location("s3://bucket/db/t")
                .inputFormat("org.apache.hadoop.mapred.TextInputFormat")
                .outputFormat("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat")
                .serializationLib("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe")
                .columns(columns)
                .partitionKeys(partitioned
                        ? Collections.singletonList(col("dt", "string"))
                        : Collections.emptyList())
                .parameters(params == null ? Collections.emptyMap() : params)
                .build();
    }

    private static THivePartitionUpdate pu(String name, TUpdateMode mode, String writePath,
            List<String> fileNames, long fileSize, long rowCount) {
        THivePartitionUpdate u = new THivePartitionUpdate();
        u.setName(name);
        u.setUpdateMode(mode);
        THiveLocationParams loc = new THiveLocationParams();
        loc.setWritePath(writePath);
        loc.setTargetPath(writePath);
        u.setLocation(loc);
        u.setFileNames(fileNames);
        u.setFileSize(fileSize);
        u.setRowCount(rowCount);
        return u;
    }

    private static byte[] serialize(THivePartitionUpdate u) throws TException {
        return new TSerializer(new TBinaryProtocol.Factory()).serialize(u);
    }

    private static THivePartitionUpdate puWithMpu(String name, TUpdateMode mode, String writePath,
            String bucket, String key, String uploadId, Map<Integer, String> etags) {
        THivePartitionUpdate u = pu(name, mode, writePath, Collections.singletonList("f1"), 100, 4);
        TS3MPUPendingUpload mpu = new TS3MPUPendingUpload();
        mpu.setBucket(bucket);
        mpu.setKey(key);
        mpu.setUploadId(uploadId);
        mpu.setEtags(etags);
        u.setS3MpuPendingUploads(new ArrayList<>(Collections.singletonList(mpu)));
        return u;
    }

    // Builds a transaction whose engine FileSystem is the injected fake, borrowed via the context — mirroring
    // production, where storage().getFileSystem(session) hands back the per-catalog SpiSwitchingFileSystem. The
    // concrete fake is wrapped in a non-ObjFileSystem routing facade so the connector MUST call forLocation(...)
    // to narrow to the ObjFileSystem: a regression that casts getFileSystem() directly then fails instanceof.
    private HiveConnectorTransaction newTxnWithFs(HmsClient client, FileSystem concreteFs) {
        return newTxnWithRouter(client, new RoutingFacadeFileSystem(concreteFs));
    }

    private HiveConnectorTransaction newTxnWithRouter(HmsClient client, RoutingFacadeFileSystem borrowed) {
        return new HiveConnectorTransaction(42L, client,
                new FakeConnectorContext("test_catalog", CATALOG_ID, Collections.emptyMap()) {
                    @Override
                    public FileSystem getFileSystem(ConnectorSession session) {
                        return borrowed;
                    }
                });
    }

    // ─────────────────────────────── SPI identity ───────────────────────────────

    @Test
    public void oneLakeOverwritePreservesStagedFilesInRecursiveListings() throws Exception {
        for (String name : Arrays.asList("table_*", "table_{prod}", "table_%2F")) {
            for (boolean oldData : Arrays.asList(false, true)) {
                verifyOneLakeOverwrite(name, oldData, false);
                verifyOneLakeOverwrite(name, oldData, true);
            }
        }
    }

    private void verifyOneLakeOverwrite(String name, boolean oldData, boolean recursiveDirectories) throws Exception {
        String target = "abfss://workspace@onelake.dfs.fabric.microsoft.com/lake.lakehouse/Files/" + name;
        String staging = target + "/.doris_staging";
        String writePath = staging + "/query";
        RecordingAzureStorage storage = new RecordingAzureStorage();
        storage.objects.put(writePath + "/new.parquet", "new");
        storage.objects.put(staging + "/other-query/keep.parquet", "other query");
        storage.objects.put(target + "_sibling/keep.parquet", "other table");
        if (oldData) {
            storage.objects.put(target + "/old.parquet", "old");
            storage.objects.put(target + "/nested/old.parquet", "old nested");
            storage.objects.put(target + "/.doris_staging_backup/old.parquet", "old backup");
        }
        try (AzureFileSystem fs = new AzureFileSystem(storage) {
            @Override
            public Set<String> listDirectories(Location location) throws IOException {
                if (recursiveDirectories && HiveWriteUtils.pathsEqual(target, location.uri())) {
                    // Some providers expose descendant directories as well as descendant files.
                    return Set.of(staging + "/", writePath, staging + "/other-query");
                }
                return super.listDirectories(location);
            }
        }) {
            RecordingHmsClient client = new RecordingHmsClient();
            client.table = HmsTableInfo.builder().dbName(DB).tableName(TBL).tableType("MANAGED_TABLE")
                    .location(target).columns(Collections.singletonList(col("c1", "int")))
                    .partitionKeys(Collections.emptyList()).parameters(Collections.emptyMap()).build();
            HiveConnectorTransaction txn = new HiveConnectorTransaction(42L, client,
                    new FakeConnectorContext("test_catalog", CATALOG_ID, Collections.emptyMap()) {
                        @Override
                        public FileSystem getFileSystem(ConnectorSession session) {
                            return fs;
                        }
                    });
            try {
                // OneLake abfss locations use FILE_HDFS and stage files beneath the target directory.
                txn.beginWrite(null, DB, TBL, new HiveWriteContext(WriteOperation.OVERWRITE, true,
                        Collections.emptyMap(), "query", TFileType.FILE_HDFS, writePath));
                THivePartitionUpdate update = pu("", TUpdateMode.OVERWRITE, writePath,
                        Collections.singletonList("new.parquet"), 3, 1);
                update.getLocation().setTargetPath(target);
                txn.addCommitData(serialize(update));
                Assertions.assertDoesNotThrow(txn::commit,
                        "overwrite must retain its source files until Azure copy-then-delete publishes them");
            } finally {
                txn.close();
            }
        }
        Assertions.assertEquals("new", storage.objects.get(target + "/new.parquet"));
        Assertions.assertFalse(storage.objects.containsKey(writePath + "/new.parquet"));
        Assertions.assertEquals("other query", storage.objects.get(staging + "/other-query/keep.parquet"));
        Assertions.assertEquals("other table", storage.objects.get(target + "_sibling/keep.parquet"));
        Assertions.assertFalse(storage.objects.containsKey(target + "/old.parquet"));
        Assertions.assertFalse(storage.objects.containsKey(target + "/nested/old.parquet"));
        Assertions.assertFalse(storage.objects.containsKey(target + "/.doris_staging_backup/old.parquet"));
    }

    /** In-memory object operations; enumeration and rename behavior come from the real AzureFileSystem. */
    private static final class RecordingAzureStorage extends AzureObjStorage {
        private final Map<String, String> objects = new ConcurrentHashMap<>();

        RecordingAzureStorage() {
            super(Map.of("azure.account_name", "test", "azure.account_key", "test-only"));
        }

        @Override
        public RemoteObjects listObjects(String prefix, String continuationToken) {
            List<String> matching = objects.keySet().stream().filter(key -> key.startsWith(prefix))
                    .filter(key -> continuationToken == null || key.compareTo(continuationToken) > 0)
                    .sorted().collect(Collectors.toList());
            List<String> page = matching.subList(0, Math.min(2, matching.size()));
            List<RemoteObject> entries = page.stream().map(key -> new RemoteObject(
                    new org.apache.hadoop.fs.Path(key).toUri().getPath().substring(1), "", "", 3, 0))
                    .collect(Collectors.toList());
            boolean more = matching.size() > page.size();
            return new RemoteObjects(entries, more, more ? page.get(page.size() - 1) : null);
        }

        @Override
        public RemoteObject headObject(String path) throws IOException {
            if (!objects.containsKey(path)) {
                throw new FileNotFoundException(path);
            }
            return new RemoteObject(path, "", "", objects.get(path).length(), 0);
        }

        @Override
        public void putObject(String path, RequestBody body) throws IOException {
            objects.put(path, new String(body.content().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
        }

        @Override
        public void copyObject(String source, String target) throws IOException {
            headObject(source);
            objects.put(target, objects.get(source));
        }

        @Override
        public void deleteObject(String path) {
            objects.remove(path);
        }
    }

    @Test
    public void overwriteWithRelativeStagingTreatsTargetAsLiteralPath(@TempDir Path warehouse) throws Exception {
        for (String name : Arrays.asList("table_{prod}", "table_*", "table_?", "table_[ab]")) {
            Path parent = Files.createTempDirectory(warehouse, "case");
            Path target = Files.createDirectory(parent.resolve(name));
            Path other = Files.createDirectory(parent.resolve("table_prod"));
            Files.writeString(other.resolve("unrelated.txt"), "unrelated");
            Files.writeString(target.resolve("old.txt"), "old");
            Path staging = Files.createDirectories(target.resolve(".doris_staging/query"));
            Files.writeString(staging.resolve("new.txt"), "new");
            String targetPath = target.toString();
            String writePath = staging.toString();
            RecordingHmsClient client = new RecordingHmsClient();
            client.table = HmsTableInfo.builder().dbName(DB).tableName(TBL).tableType("MANAGED_TABLE")
                    .location(targetPath).columns(Collections.singletonList(col("c1", "int")))
                    .partitionKeys(Collections.emptyList()).parameters(Collections.emptyMap()).build();
            try (DFSFileSystem fs = new DFSFileSystem(Collections.emptyMap())) {
                HiveConnectorTransaction txn = new HiveConnectorTransaction(42L, client,
                        new FakeConnectorContext("test_catalog", CATALOG_ID, Collections.emptyMap()) {
                            @Override
                            public FileSystem getFileSystem(ConnectorSession session) {
                                return fs;
                            }
                        });
                txn.beginWrite(null, DB, TBL, new HiveWriteContext(WriteOperation.OVERWRITE, true,
                        Collections.emptyMap(), "query", TFileType.FILE_HDFS, writePath));
                THivePartitionUpdate update = pu("", TUpdateMode.OVERWRITE, writePath,
                        Collections.singletonList("new.txt"), 3, 1);
                update.getLocation().setTargetPath(targetPath);
                txn.addCommitData(serialize(update));
                txn.commit();
                txn.close();
            }
            Assertions.assertFalse(Files.exists(target.resolve("old.txt")));
            Assertions.assertEquals("new", Files.readString(target.resolve("new.txt")));
            Assertions.assertEquals("unrelated", Files.readString(other.resolve("unrelated.txt")));
        }
    }

    @Test
    public void testProfileLabelAndTransactionId() {
        // D2: the profile label must resolve to the existing fe-core TransactionType.HMS; a drift to "HIVE"
        // (or anything else) would silently map to UNKNOWN and mislabel the transaction in the engine.
        HiveConnectorTransaction txn = newTxn(new RecordingHmsClient());
        Assertions.assertEquals("HMS", txn.profileLabel());
        Assertions.assertEquals(42L, txn.getTransactionId());
    }

    // ─────────────────────────────── addCommitData / getUpdateCnt ───────────────────────────────

    @Test
    public void testGetUpdateCntSumsFragmentRowCounts() throws TException {
        // D3: the affected-row count is the SUM of the BE fragment row counts. Feed three serialized
        // fragments and assert the running total — proves both the TBinaryProtocol round-trip in
        // addCommitData and the accumulation (a wrong reducer here misreports load results to the client).
        HiveConnectorTransaction txn = newTxn(new RecordingHmsClient());
        txn.addCommitData(serialize(pu("dt=a", TUpdateMode.NEW, "s3://b/a", Arrays.asList("f1"), 10, 3)));
        txn.addCommitData(serialize(pu("dt=b", TUpdateMode.NEW, "s3://b/b", Arrays.asList("f2"), 20, 5)));
        txn.addCommitData(serialize(pu("dt=c", TUpdateMode.NEW, "s3://b/c", Arrays.asList("f3"), 30, 7)));
        Assertions.assertEquals(15L, txn.getUpdateCnt());
    }

    @Test
    public void testAddCommitDataRejectsGarbageBytes() {
        // A corrupt commit fragment must surface as a DorisConnectorException (not a raw TException leaking
        // through the SPI), so the engine can fail the load cleanly.
        HiveConnectorTransaction txn = newTxn(new RecordingHmsClient());
        Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.addCommitData(new byte[] {1, 2, 3, 4, 5}));
    }

    // ─────────────────────────────── transactional write reject (DEC-2) ───────────────────────────────

    @Test
    public void testBeginWriteRejectsFullAcidTable() {
        // DEC-2: writing to a full-ACID table (transactional=true, not insert-only) is not supported and must
        // be refused at begin — otherwise the write would silently corrupt the ACID base/delta layout.
        RecordingHmsClient client = new RecordingHmsClient();
        Map<String, String> params = new HashMap<>();
        params.put("transactional", "true");
        client.table = table(false, params);
        HiveConnectorTransaction txn = newTxn(client);
        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.beginWrite(null, DB, TBL, ctx(false)));
        Assertions.assertTrue(ex.getMessage().contains("begin write"),
                "expected the begin-write wrapper message, got: " + ex.getMessage());
    }

    @Test
    public void testBeginWriteRejectsInsertOnlyTransactionalTable() {
        // DEC-2: the write guard now rejects ANY transactional table — full-ACID AND insert-only. An
        // insert-only ACID table would otherwise slip through the narrower full-ACID-only guard and receive
        // plain files (corrupt/invisible data), matching legacy InsertIntoTableCommand's isTransactionalTable
        // reject.
        RecordingHmsClient client = new RecordingHmsClient();
        Map<String, String> params = new HashMap<>();
        params.put("transactional", "true");
        params.put("transactional_properties", "insert_only");
        client.table = table(false, params);
        HiveConnectorTransaction txn = newTxn(client);
        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> txn.beginWrite(null, DB, TBL, ctx(false)));
        Assertions.assertTrue(ex.getMessage().contains("transactional"),
                "expected the transactional-table reject, got: " + ex.getMessage());
    }

    @Test
    public void testBeginWriteAllowsPlainTable() {
        // A plain non-transactional table is the common INSERT case — begin must succeed.
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(false, Collections.emptyMap());
        HiveConnectorTransaction txn = newTxn(client);
        txn.beginWrite(null, DB, TBL, ctx(false)); // must not throw
    }

    @Test
    public void testCommitRejectsSameShapeTableReplacementBeforePublishing() throws TException {
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(false, Collections.emptyMap(), 10,
                Collections.singletonList(col("c1", "int")));
        client.currentNotificationEventId = 10;
        RecordingObjStorage objStorage = new RecordingObjStorage();
        HiveConnectorTransaction txn = newTxnWithFs(client, new RecordingObjFileSystem(objStorage));
        txn.beginWrite(null, DB, TBL, ctx(false));
        // A complete ownership record is required so this test reaches the generation fence instead of the
        // earlier fail-closed multipart validation.
        txn.addCommitData(serialize(puWithMpu("", TUpdateMode.APPEND, "s3://bucket/db/t",
                "bucket", "db/t/f1", "upload-replaced", Collections.singletonMap(1, "etag-1"))));

        // Recreate the table with every digest-visible field unchanged. Only the HMS event stream can
        // distinguish this new object from the table whose schema and location were bound above.
        client.table = table(false, Collections.emptyMap(), 10,
                Collections.singletonList(col("c1", "int")));
        client.notificationEvents = Arrays.asList(
                event(11, "DROP_TABLE"), event(12, "CREATE_TABLE"));
        client.currentNotificationEventId = 12;

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        Assertions.assertTrue(ex.getMessage().contains("metadata changed"));
        Assertions.assertFalse(client.calls.contains("updateTableStatistics:" + DB + "." + TBL),
                "a replacement must be detected before files or HMS statistics are published");
    }

    @Test
    public void testCommitHoldsExclusiveTableLockThroughPublication() throws TException {
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(false, Collections.emptyMap());
        client.currentNotificationEventId = 10;
        RecordingObjStorage objStorage = new RecordingObjStorage();
        HiveConnectorTransaction txn = newTxnWithFs(client, new RecordingObjFileSystem(objStorage));
        txn.beginWrite(null, DB, TBL, ctx(false));
        // Keep multipart validation green so the assertion measures the lock around actual publication.
        txn.addCommitData(serialize(puWithMpu("", TUpdateMode.APPEND, "s3://bucket/db/t",
                "bucket", "db/t/f1", "upload-lock", Collections.singletonMap(1, "etag-1"))));

        txn.commit();

        int acquired = client.calls.indexOf("acquireExclusiveTableLock:" + DB + "." + TBL);
        int published = client.calls.indexOf("updateTableStatistics:" + DB + "." + TBL);
        int released = client.calls.indexOf("releaseLock:77");
        Assertions.assertTrue(acquired >= 0 && acquired < published && published < released,
                "the commit fence must cover every file/HMS publication action; calls=" + client.calls);
    }

    private static HmsNotificationEvent event(long id, String type) {
        return new HmsNotificationEvent(id, type, DB, TBL, "{}", "json-0.2", 0);
    }

    @Test
    public void testCommitRejectsPostPlanSchemaDdlBeforePublishing() throws TException {
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(false, Collections.emptyMap(), 10,
                Arrays.asList(col("a", "int"), col("b", "int")));
        HiveConnectorTransaction txn = newTxn(client);
        txn.beginWrite(null, DB, TBL, ctx(false));
        txn.addCommitData(serialize(pu("", TUpdateMode.APPEND, "s3://bucket/db/t",
                Collections.singletonList("f1"), 100, 4)));

        client.table = table(false, Collections.emptyMap(), 10,
                Arrays.asList(col("b", "int"), col("a", "int")));

        Assertions.assertThrows(DorisConnectorException.class, txn::commit,
                "a schema reorder after sink planning must abort before positional rows are published");
        Assertions.assertFalse(client.calls.contains("updateTableStatistics:" + DB + "." + TBL));
    }

    // ─────────────────────────────── classification / NEW→APPEND downgrade ───────────────────────────────

    @Test
    public void testOverwriteNewConflictAbortsUpload() throws TException {
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Map.of());
        client.partitionExists = probe -> true;
        client.partitions = List.of(new HmsPartitionInfo(List.of("a"), "s3://bucket/db/t/dt=a",
                client.table.getInputFormat(), client.table.getOutputFormat(),
                client.table.getSerializationLib(), Map.of()));
        verifyRejectedNew(client, true);
    }

    @Test
    public void testNewProbeFailureDoesNotCreatePartition() throws TException {
        for (boolean overwrite : List.of(false, true)) {
            for (String reason : List.of("timeout", "permission denied", "service unavailable")) {
                RecordingHmsClient client = new RecordingHmsClient();
                client.table = table(true, Map.of());
                client.probeFailure = new HmsClientException(reason);
                DorisConnectorException failure = verifyRejectedNew(client, overwrite);
                Assertions.assertSame(client.probeFailure, failure.getCause());
                Assertions.assertTrue(failure.getMessage().contains(reason));
            }
        }
    }

    private DorisConnectorException verifyRejectedNew(RecordingHmsClient client, boolean overwrite) throws TException {
        RecordingObjStorage storage = new RecordingObjStorage();
        try (HiveConnectorTransaction txn = newTxnWithFs(client, new RecordingObjFileSystem(storage))) {
            txn.beginWrite(null, DB, TBL, ctx(overwrite));
            txn.addCommitData(serialize(puWithMpu("dt=a", TUpdateMode.NEW, "s3://bucket/db/t/dt=a",
                    "bucket", "db/t/dt=a/f1", "upload-1", Map.of(1, "etag"))));
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit,
                    () -> "HMS " + client.calls + ", storage " + storage.calls);
            Assertions.assertTrue(failure.getMessage().contains("db.t"), failure.getMessage());
            Assertions.assertTrue(failure.getMessage().contains("dt=a"), failure.getMessage());
            Assertions.assertTrue(failure.getMessage().contains(overwrite ? "INSERT OVERWRITE" : "INSERT INTO"));
            Assertions.assertEquals(List.of("abort:s3://bucket/db/t/dt=a/f1:upload-1"), storage.calls);
            Assertions.assertEquals(1, client.probes);
            Assertions.assertEquals(2, Collections.frequency(client.calls, "getTable:db.t"));
            Assertions.assertFalse(client.calls.stream().anyMatch(c -> c.startsWith("getPartitions:")));
            assertNoPublication(client);
            return failure;
        }
    }

    @Test
    public void testMergedOverwriteChecksEveryNewReportRegardlessOfOrder(@TempDir Path root) throws Exception {
        String name = "dt=a/region=__HIVE_DEFAULT_PARTITION__";
        Path target = Files.createDirectories(root.resolve(name));
        Files.writeString(target.resolve("old"), "original");
        for (List<TUpdateMode> modes : List.of(
                List.of(TUpdateMode.NEW, TUpdateMode.OVERWRITE),
                List.of(TUpdateMode.OVERWRITE, TUpdateMode.NEW),
                List.of(TUpdateMode.NEW, TUpdateMode.NEW))) {
            RecordingHmsClient client = partitionedClient(root);
            client.partitionExists = probe -> true;
            Path staging = root.resolve(".staging/mine");
            try (RecordingDfs fs = new RecordingDfs(client.calls);
                    HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
                beginStagedWrite(txn, staging, true);
                stage(txn, staging, root, name, modes.get(0), "1");
                stage(txn, staging, root, name, modes.get(1), "2");
                DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                        txn::commit, modes::toString);
                Assertions.assertTrue(failure.getMessage().contains("already exists in HMS"));
            }
            Assertions.assertEquals(1, client.probes);
            assertNoPublication(client, staging.resolve(name).resolve("query-1_1"),
                    staging.resolve(name).resolve("query-1_2"));
            Assertions.assertFalse(Files.exists(staging.resolve(name).resolve("query-1_1")));
            Assertions.assertFalse(Files.exists(staging.resolve(name).resolve("query-1_2")));
            Assertions.assertEquals("original", Files.readString(target.resolve("old")));
        }
    }

    @ParameterizedTest
    @CsvSource({"APPEND, NEW", "NEW, APPEND", "OVERWRITE, NEW", "NEW, OVERWRITE"})
    public void testMissingPartitionWithMixedReportsCannotBeRecreated(TUpdateMode first, TUpdateMode second,
            @TempDir Path root) throws Exception {
        String name = "dt=a/region=__HIVE_DEFAULT_PARTITION__";
        Path staging = root.resolve(".staging/mine");
        RecordingHmsClient client = partitionedClient(root);
        boolean overwrite = first == TUpdateMode.OVERWRITE || second == TUpdateMode.OVERWRITE;
        try (RecordingDfs fs = new RecordingDfs(client.calls);
                HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            beginStagedWrite(txn, staging, overwrite);
            stage(txn, staging, root, name, first, "1");
            stage(txn, staging, root, name, second, "2");
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit,
                    client.calls::toString);
            Assertions.assertTrue(failure.getMessage().contains(name));
            Assertions.assertTrue(failure.getMessage().contains("missing from HMS"));
            Assertions.assertTrue(failure.getMessage().contains(overwrite ? "INSERT OVERWRITE" : "INSERT INTO"));
        }
        Assertions.assertEquals(1, client.probes);
        assertNoPublication(client, staging.resolve(name).resolve("query-1_1"),
                staging.resolve(name).resolve("query-1_2"));
        Assertions.assertFalse(Files.exists(root.resolve(name)));
        Assertions.assertTrue(Files.exists(staging));
        Assertions.assertFalse(Files.exists(staging.resolve(name).resolve("query-1_1")));
        Assertions.assertFalse(Files.exists(staging.resolve(name).resolve("query-1_2")));
    }

    @ParameterizedTest
    @CsvSource({"APPEND, NEW", "NEW, APPEND"})
    public void testMixedAppendPublishesBothFiles(TUpdateMode first, TUpdateMode second, @TempDir Path root)
            throws Exception {
        String name = "dt=a/region=b";
        Path custom = root.resolve("custom");
        Path target = Files.createDirectories(custom.resolve(name));
        Files.writeString(target.resolve("old"), "original");
        RecordingHmsClient client = partitionedClient(root);
        client.partitionExists = probe -> true;
        registerExistingPartition(client, target);
        Path staging = root.resolve(".staging/mine");
        try (DFSFileSystem fs = new DFSFileSystem(Map.of());
                HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            beginStagedWrite(txn, staging, false);
            stage(txn, staging, first == TUpdateMode.NEW ? root : custom, name, first, "first");
            stage(txn, staging, second == TUpdateMode.NEW ? root : custom, name, second, "second");
            txn.commit();
        }
        Assertions.assertEquals(1, client.probes);
        Assertions.assertFalse(Files.exists(root.resolve(name)));
        Assertions.assertTrue(client.addedPartitions.isEmpty());
        Assertions.assertEquals("original", Files.readString(target.resolve("old")));
        Assertions.assertEquals("first", Files.readString(target.resolve("query-1_first")));
        Assertions.assertEquals("second", Files.readString(target.resolve("query-1_second")));
    }

    @ParameterizedTest
    @CsvSource({"APPEND, NEW, false", "NEW, APPEND, false", "APPEND, NEW, true", "NEW, APPEND, true"})
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testMixedAppendUpdatesStatisticsOnlyAfterBothUploads(TUpdateMode first, TUpdateMode second,
            boolean failSecond) throws TException {
        String dir = "s3://bucket/db/t/dt=a";
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Map.of());
        client.partitionExists = probe -> true;
        client.partitions = List.of(new HmsPartitionInfo(List.of("a"), dir, client.table.getInputFormat(),
                client.table.getOutputFormat(), client.table.getSerializationLib(), Map.of()));
        RecordingObjStorage storage = new RecordingObjStorage(client.calls);
        RuntimeException fault = new IllegalStateException("completion failed");
        if (failSecond) {
            storage.completeFailures = Map.of("id-" + second, fault);
        }
        RoutingFacadeFileSystem router = new RoutingFacadeFileSystem(new RecordingObjFileSystem(storage)) {
            @Override
            public boolean exists(Location location) {
                // Rollback checks for a directory marker before aborting the pending upload.
                Assertions.assertEquals(dir, location.uri());
                return false;
            }
        };
        try (HiveConnectorTransaction txn = newTxnWithRouter(client, router)) {
            txn.beginWrite(null, DB, TBL, ctx(false));
            for (TUpdateMode mode : List.of(first, second)) {
                String file = mode.name();
                THivePartitionUpdate update = puWithMpu("dt=a", mode, dir, "bucket", "db/t/dt=a/" + file,
                        "id-" + file, Map.of(1, "etag-" + file));
                update.setFileNames(List.of(file));
                txn.addCommitData(serialize(update));
            }
            if (failSecond) {
                RuntimeException error = Assertions.assertThrows(RuntimeException.class, txn::commit);
                Assertions.assertSame(fault, error.getCause());
                Assertions.assertTrue(error.getMessage().contains("Failed to complete MPU for " + dir + "/" + second));
                Assertions.assertFalse(client.calls.stream().anyMatch(c -> c.startsWith("update")),
                        client.calls::toString);
            } else {
                txn.commit();
            }
        }
        int stats = client.calls.indexOf("updatePartitionStatistics:db.t:dt=a");
        for (String file : List.of("APPEND", "NEW")) {
            String call = "complete:" + dir + "/" + file + ":id-" + file + ":[1=etag-" + file + "]";
            Assertions.assertEquals(1, Collections.frequency(client.calls, call));
            if (!failSecond) {
                Assertions.assertTrue(client.calls.indexOf(call) < stats, client.calls::toString);
            }
        }
        if (!failSecond) {
            Assertions.assertFalse(client.calls.stream().anyMatch(c -> c.startsWith("abort:")));
        }
        Assertions.assertTrue(client.addedPartitions.isEmpty());
    }

    @Test
    public void testMixedAppendRejectsProbeAndDescriptorFailures() throws TException {
        for (boolean failProbe : List.of(true, false)) {
            RecordingHmsClient client = new RecordingHmsClient();
            client.table = table(true, Map.of());
            client.partitionExists = probe -> true;
            HmsClientException error = new HmsClientException("HMS unavailable");
            if (failProbe) {
                client.probeFailure = error;
            } else {
                client.descriptorFailure = error;
            }
            RecordingObjStorage storage = new RecordingObjStorage();
            try (HiveConnectorTransaction txn = newTxnWithFs(client, new RecordingObjFileSystem(storage))) {
                txn.beginWrite(null, DB, TBL, ctx(false));
                for (TUpdateMode mode : List.of(TUpdateMode.APPEND, TUpdateMode.NEW)) {
                    txn.addCommitData(serialize(puWithMpu("dt=a", mode, "s3://bucket/db/t/dt=a",
                            "bucket", "db/t/dt=a/" + mode, "upload-" + mode, Map.of(1, "etag"))));
                }
                RuntimeException failure = Assertions.assertThrows(RuntimeException.class, txn::commit);
                Assertions.assertSame(error, failProbe ? failure.getCause() : failure);
            }
            Assertions.assertEquals(1, client.probes);
            Assertions.assertEquals(!failProbe, client.calls.contains("getPartitions:[dt=a]"));
            assertNoPublication(client);
            Assertions.assertEquals(2, storage.calls.size());
            Assertions.assertEquals(Set.of("abort:s3://bucket/db/t/dt=a/APPEND:upload-APPEND",
                    "abort:s3://bucket/db/t/dt=a/NEW:upload-NEW"), Set.copyOf(storage.calls));
        }
    }

    @Test
    public void testLastConflictPreventsEveryMoveEvenIfUnlockFails(@TempDir Path root) throws Exception {
        RecordingHmsClient client = partitionedClient(root);
        // The merge order is unspecified. Make the last probe conflict regardless of partition order.
        client.partitionExists = probe -> probe == 2;
        client.unlockFailure = new IllegalStateException("unlock failed");
        Path staging = root.resolve(".staging/mine");
        Path sibling = Files.createDirectories(root.resolve(".staging/other")).resolve("query-1_other");
        Files.writeString(sibling, "other");
        Path unreported = Files.createDirectories(staging.resolve("dt=a/region=b")).resolve("query-1_foreign");
        Files.writeString(unreported, "untouched");
        Path existing = Files.createDirectories(root.resolve("dt=old/region=z"));
        Files.writeString(existing.resolve("old"), "original");
        try (RecordingDfs fs = new RecordingDfs(client.calls);
                HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            beginStagedWrite(txn, staging, true);
            stage(txn, staging, root, "dt=old/region=z", TUpdateMode.OVERWRITE, "replacement");
            stage(txn, staging, root, "dt=a/region=b", TUpdateMode.NEW, "1");
            stage(txn, staging, root, "dt=a/region=c", TUpdateMode.NEW, "2");
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(failure.getMessage().contains("already exists in HMS"));
            Assertions.assertArrayEquals(new Throwable[] {client.unlockFailure}, failure.getSuppressed());
            List<String> afterCommit = List.copyOf(client.calls);
            txn.rollback();
            Assertions.assertEquals(afterCommit, client.calls);
        }
        Assertions.assertEquals(2, client.probes);
        Assertions.assertTrue(client.calls.containsAll(List.of(
                "partitionExists:[a, b]", "partitionExists:[a, c]")), client.calls::toString);
        assertNoPublication(client, staging.resolve("dt=old/region=z/query-1_replacement"),
                staging.resolve("dt=a/region=b/query-1_1"), staging.resolve("dt=a/region=c/query-1_2"));
        Assertions.assertTrue(Files.exists(staging));
        Assertions.assertEquals("untouched", Files.readString(unreported));
        Assertions.assertFalse(Files.exists(staging.resolve("dt=old/region=z/query-1_replacement")));
        Assertions.assertFalse(Files.exists(staging.resolve("dt=a/region=b/query-1_1")));
        Assertions.assertFalse(Files.exists(staging.resolve("dt=a/region=c/query-1_2")));
        int release = client.calls.indexOf("releaseLock:77");
        Assertions.assertTrue(release >= 0);
        Assertions.assertFalse(client.calls.subList(0, release).stream().anyMatch(c -> c.startsWith("delete")));
        Assertions.assertEquals("other", Files.readString(sibling));
        Assertions.assertFalse(Files.exists(root.resolve("dt=a")));
        Assertions.assertEquals("original", Files.readString(existing.resolve("old")));
        Assertions.assertFalse(Files.exists(existing.resolve("query-1_replacement")));
    }

    @Test
    public void testLastConflictAbortsOnlyOwnedUploadsAfterUnlock() throws TException {
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Map.of());
        client.partitionExists = probe -> probe == 2;
        RecordingObjStorage storage = new RecordingObjStorage(client.calls);
        storage.failAbortIds = Set.of("upload-a", "upload-b");
        client.unlockFailure = new IllegalStateException("unlock failed");
        try (HiveConnectorTransaction txn = newTxnWithFs(client, new RecordingObjFileSystem(storage));
                HiveConnectorTransaction other = newTxnWithFs(client, new RecordingObjFileSystem(storage))) {
            txn.beginWrite(null, DB, TBL, ctx(true));
            for (String value : List.of("a", "b")) {
                txn.addCommitData(serialize(puWithMpu("dt=" + value, TUpdateMode.NEW, "s3://bucket/db/t/dt=" + value,
                        "bucket", "db/t/dt=" + value + "/f1", "upload-" + value, Map.of(1, "etag"))));
            }
            other.addCommitData(serialize(puWithMpu("dt=a", TUpdateMode.NEW, "s3://bucket/db/t/dt=a",
                    "bucket", "db/t/dt=a/f1", "other", Map.of(1, "etag"))));
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(failure.getMessage().contains("already exists in HMS"));
            Assertions.assertEquals(2, failure.getSuppressed().length);
            Assertions.assertSame(client.unlockFailure, failure.getSuppressed()[0]);
            Assertions.assertEquals(2, failure.getSuppressed()[1].getCause().getSuppressed().length);
            txn.rollback();
            Assertions.assertEquals(2, client.probes);
            Assertions.assertTrue(client.calls.containsAll(List.of(
                    "partitionExists:[a]", "partitionExists:[b]")), client.calls::toString);
            assertNoPublication(client);
            int release = client.calls.indexOf("releaseLock:77");
            Assertions.assertTrue(release >= 0);
            List<String> afterUnlock = client.calls.subList(release + 1, client.calls.size());
            Assertions.assertEquals(2, afterUnlock.size());
            Assertions.assertEquals(Set.of("abort:s3://bucket/db/t/dt=a/f1:upload-a",
                    "abort:s3://bucket/db/t/dt=b/f1:upload-b"), Set.copyOf(afterUnlock));
            other.rollback();
            Assertions.assertEquals("abort:s3://bucket/db/t/dt=a/f1:other", client.calls.get(client.calls.size() - 1));
        }
    }

    @Test
    public void testDefaultPartitionConflictAfterEmptyStringMiss(@TempDir Path root) throws Exception {
        List<String> keys = List.of("dt", "region");
        String marker = "__HIVE_DEFAULT_PARTITION__";
        String name = HiveWriteUtils.makePartName(keys, Arrays.asList("a", null));
        Assertions.assertEquals("dt=a/region=" + marker, name);
        Assertions.assertEquals(name, HiveWriteUtils.makePartName(keys, List.of("a", "")));
        Assertions.assertEquals(name, HiveWriteUtils.makePartName(keys, List.of("a", marker)));

        RecordingHmsClient client = partitionedClient(root);
        client.unlockFailure = new IllegalStateException("unlock failed after publication");
        Files.createDirectory(root.resolve("dt=a"));
        Path staging = root.resolve(".staging/first");
        try (DFSFileSystem fs = new DFSFileSystem(Map.of());
                HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            beginStagedWrite(txn, staging, true);
            stage(txn, staging, root, name, TUpdateMode.NEW, "1");
            stage(txn, staging, root, name, TUpdateMode.NEW, "1_second");
            txn.commit();
        }
        Assertions.assertEquals(1, client.probes);
        Assertions.assertEquals(1, client.addedPartitions.size());
        Assertions.assertEquals(List.of("a", marker), client.addedPartitions.get(0).getPartitionValues());
        // BE compares raw values even when the empty string and the marker map to the same directory.
        client.partitionExists = probe -> true;
        client.unlockFailure = null;
        client.calls.clear();
        staging = root.resolve(".staging/second");
        try (RecordingDfs fs = new RecordingDfs(client.calls);
                HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            beginStagedWrite(txn, staging, true);
            stage(txn, staging, root, name, TUpdateMode.NEW, "2");
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(failure.getMessage().contains(name));
        }
        Assertions.assertTrue(client.calls.contains("partitionExists:" + List.of("a", marker)), client.calls::toString);
        assertNoPublication(client, staging.resolve(name).resolve("query-1_2"));
        Assertions.assertEquals("1", Files.readString(root.resolve(name).resolve("query-1_1")));
        Assertions.assertEquals("1_second", Files.readString(root.resolve(name).resolve("query-1_1_second")));
    }

    @Test
    public void testAbortRoutesByTableRootWithoutCollapsingUploadIdentities() throws TException {
        String root = "s3://bucket/db/t";
        String name = "dt=cn-shanghai.oss-dls.aliyuncs.com";
        String dir = root + "/" + name;
        String key = "db/t/" + name + "/f1";
        String other = "abfss://bucket@account.dfs.core.windows.net/db/t";
        RecordingObjStorage storage = new RecordingObjStorage();
        RecordingObjStorage nativeStorage = new RecordingObjStorage();
        RoutingFacadeFileSystem router = new RoutingFacadeFileSystem(new RecordingObjFileSystem(storage)) {
            @Override
            public FileSystem forLocation(Location location) {
                if (other.equals(location.uri())) {
                    return new RecordingObjFileSystem(nativeStorage);
                }
                if (!root.equals(location.uri())) {
                    throw new IllegalArgumentException("Unexpected MPU route: " + location);
                }
                return super.forLocation(location);
            }
        };
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Map.of());
        client.lockFailure = new IllegalStateException("lock failed");
        try (HiveConnectorTransaction txn = newTxnWithRouter(client, router)) {
            txn.beginWrite(null, DB, TBL, ctx(true));
            // Vary one identity field at a time. Part ETags are not part of the abort identity.
            for (THivePartitionUpdate update : List.of(
                    puWithMpu(name, TUpdateMode.NEW, dir, "bucket", key, "u1", Map.of(1, "a")),
                    puWithMpu(name, TUpdateMode.NEW, dir, "bucket", key, "u1", Map.of(2, "b")),
                    puWithMpu(name, TUpdateMode.NEW, dir, "bucket", key, "u2", Map.of(1, "a")),
                    puWithMpu(name, TUpdateMode.NEW, dir, "bucket", key + "2", "u1", Map.of(1, "a")),
                    puWithMpu(name, TUpdateMode.NEW, dir, "other", key, "u1", Map.of(1, "a")),
                    puWithMpu("", TUpdateMode.APPEND, root, "bucket", key, "u1", Map.of(1, "a")),
                    puWithMpu(name, TUpdateMode.NEW, other, "bucket", key, "u1", Map.of(1, "a")))) {
                txn.addCommitData(serialize(update));
            }
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertSame(client.lockFailure, failure.getCause());
            Assertions.assertEquals(List.of("abort:s3://bucket/" + key + ":u1"), nativeStorage.calls);
            // The table and partition paths share a route, not an abort identity.
            Assertions.assertEquals(5, storage.calls.size(), storage.calls::toString);
            Assertions.assertEquals(2, Collections.frequency(storage.calls, "abort:s3://bucket/" + key + ":u1"));
            Assertions.assertEquals(Set.of("abort:s3://bucket/" + key + ":u1", "abort:s3://bucket/" + key + ":u2",
                    "abort:s3://bucket/" + key + "2:u1", "abort:s3://other/" + key + ":u1"),
                    Set.copyOf(storage.calls));
            Assertions.assertEquals(0, failure.getSuppressed().length);
        }
    }

    @Test
    public void testLockFailureAbortsPendingUpload() throws TException {
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Map.of());
        client.lockFailure = new IllegalStateException("lock failed");
        RecordingObjStorage storage = new RecordingObjStorage();
        try (HiveConnectorTransaction txn = newTxnWithFs(client, new RecordingObjFileSystem(storage))) {
            txn.beginWrite(null, DB, TBL, ctx(true));
            txn.addCommitData(serialize(puWithMpu("dt=a", TUpdateMode.NEW, "s3://bucket/db/t/dt=a",
                    "bucket", "db/t/dt=a/f1", "upload-1", Map.of(1, "etag"))));
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertSame(client.lockFailure, failure.getCause());
            Assertions.assertFalse(client.calls.contains("releaseLock:77"));
            Assertions.assertEquals(List.of("abort:s3://bucket/db/t/dt=a/f1:upload-1"), storage.calls);
            txn.rollback();
            Assertions.assertEquals(List.of("abort:s3://bucket/db/t/dt=a/f1:upload-1"), storage.calls);
        }
    }

    @Test
    public void testAppendAndOverwriteAtSameLocation(@TempDir Path root) throws Exception {
        String name = "dt=a/region=b";
        Path target = Files.createDirectories(root.resolve(name));
        Files.writeString(target.resolve("old"), "1");
        for (TUpdateMode mode : List.of(TUpdateMode.NEW, TUpdateMode.APPEND, TUpdateMode.OVERWRITE)) {
            RecordingHmsClient client = partitionedClient(root);
            client.partitionExists = probe -> true;
            registerExistingPartition(client, target);
            Path staging = root.resolve(".staging/" + mode);
            boolean overwrite = mode == TUpdateMode.OVERWRITE;
            try (DFSFileSystem fs = new DFSFileSystem(Map.of());
                    HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
                beginStagedWrite(txn, staging, overwrite);
                stage(txn, staging, root, name, mode, mode.toString());
                stage(txn, staging, root, name, mode, mode + "_second");
                txn.commit();
            }
            Assertions.assertEquals(3, Collections.frequency(client.calls, "getTable:db.t"));
            Assertions.assertEquals(mode == TUpdateMode.NEW ? 1 : 0, client.probes);
            Assertions.assertEquals(overwrite ? 0 : 1,
                    client.calls.stream().filter(c -> c.startsWith("getPartitions:")).count());
            Assertions.assertTrue(client.calls.contains("updatePartitionStatistics:db.t:" + name));
            Assertions.assertTrue(client.addedPartitions.isEmpty());
            Assertions.assertEquals(mode.toString(), Files.readString(target.resolve("query-1_" + mode)));
            Assertions.assertEquals(mode + "_second", Files.readString(target.resolve("query-1_" + mode + "_second")));
            Assertions.assertEquals(!overwrite, Files.exists(target.resolve("old")));
            Assertions.assertEquals(!overwrite, Files.exists(target.resolve("query-1_NEW")));
            Assertions.assertEquals(mode == TUpdateMode.APPEND, Files.exists(target.resolve("query-1_APPEND")));
        }
    }

    @Test
    public void testPublishedFileRollbackStillHoldsLock(@TempDir Path root) throws Exception {
        String name = "dt=a/region=b";
        Path target = Files.createDirectories(root.resolve(name));
        Files.writeString(target.resolve("old"), "1");
        RecordingHmsClient client = partitionedClient(root);
        client.failStatistics = true;
        registerExistingPartition(client, target);
        Path staging = root.resolve(".staging/mine");
        try (RecordingDfs fs = new RecordingDfs(client.calls);
                HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            beginStagedWrite(txn, staging, false);
            stage(txn, staging, root, name, TUpdateMode.APPEND, "2");
            RuntimeException failure = Assertions.assertThrows(RuntimeException.class, txn::commit);
            Assertions.assertTrue(failure.getMessage().contains("statistics"), failure.getMessage());
            List<String> afterCommit = List.copyOf(client.calls);
            txn.rollback();
            Assertions.assertEquals(afterCommit, client.calls);
        }
        int update = client.calls.indexOf("updatePartitionStatistics:db.t:" + name);
        int rollback = client.calls.indexOf("deleteFile:" + target.resolve("query-1_2"));
        Assertions.assertTrue(update >= 0 && update < rollback && rollback < client.calls.indexOf("releaseLock:77"),
                client.calls::toString);
        Assertions.assertEquals("1", Files.readString(target.resolve("old")));
        Assertions.assertFalse(Files.exists(target.resolve("query-1_2")));
    }

    @Test
    public void testLastProbeRejectsEntireStagedBatch(@TempDir Path root) throws Exception {
        RecordingHmsClient client = partitionedClient(root);
        client.partitionExists = probe -> probe == 100;
        Path staging = root.resolve(".staging/user/0123456789abcdef0123456789abcdef");
        try (RecordingDfs fs = new RecordingDfs(client.calls);
                HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            beginStagedWrite(txn, staging, true);
            for (int i = 0; i < 100; i++) {
                stage(txn, staging, root, "dt=a/region=" + i, TUpdateMode.NEW, "row");
            }
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(failure.getMessage().contains("already exists in HMS"));
        }
        Assertions.assertEquals(100, client.probes);
        Path[] reported = new Path[100];
        for (int i = 0; i < 100; i++) {
            Path partition = staging.resolve("dt=a/region=" + i);
            reported[i] = partition.resolve("query-1_row");
            Assertions.assertTrue(Files.isDirectory(partition));
            Assertions.assertFalse(Files.exists(reported[i]));
        }
        assertNoPublication(client, reported);
        Assertions.assertFalse(Files.exists(root.resolve("dt=a")));
    }

    @Test
    public void testRollbackRoutesByStagingRootAndChecksHdfsAuthority() throws Exception {
        String root = "hdfs://nn:8020/stage/id";
        String name = "dt=cn-shanghai.oss-dls.aliyuncs.com";
        String dir = root + "/" + name;
        String own = dir + "/query-1_own";
        String other = dir + "/query-1_other";
        List<String> listed = new ArrayList<>();
        List<String> deleted = new ArrayList<>();
        FakeFileSystem entries = new FakeFileSystem().withTree(Map.of(
                own, List.of(FakeFileSystem.file(own, 1, 0)),
                other, List.of(FakeFileSystem.file(other.replace("nn:8020", "other:8020"), 1, 0))));
        FileSystem hdfs = new RoutingFacadeFileSystem(entries) {
            @Override
            public FileIterator list(Location file) throws IOException {
                listed.add(file.uri());
                return super.list(file);
            }

            @Override
            public void delete(Location file, boolean recursive) {
                Assertions.assertFalse(recursive);
                deleted.add(file.uri());
            }
        };
        // Routing the full file URI would mistake the partition value for an OSS-HDFS endpoint.
        RoutingFacadeFileSystem router = new RoutingFacadeFileSystem(new FakeFileSystem()
                .failList(new IOException("No OSS-HDFS adapter"))) {
            @Override
            public FileSystem forLocation(Location location) {
                Assertions.assertEquals(root, location.uri());
                return hdfs;
            }
        };
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Map.of());
        try (HiveConnectorTransaction txn = newTxnWithRouter(client, router)) {
            txn.beginWrite(null, DB, TBL, new HiveWriteContext(WriteOperation.INSERT, false,
                    Map.of(), "query-1", TFileType.FILE_HDFS, root));
            THivePartitionUpdate update = pu(name, TUpdateMode.NEW, dir,
                    List.of("query-1_own", "query-1_other"), 2, 2);
            update.getLocation().setTargetPath("hdfs://nn:8020/table/" + name);
            txn.addCommitData(serialize(update));
            txn.rollback();
        }
        Assertions.assertEquals(List.of(own, other), listed);
        Assertions.assertEquals(List.of(own), deleted);
    }

    @Test
    public void testHdfsFileTypeDoesNotAuthorizeCleanupOnOtherProviders() throws Exception {
        for (String scheme : List.of("abfss", "viewfs")) {
            String root = scheme + "://storage/table";
            String staging = root + "/.staging/user/0123456789abcdef0123456789abcdef";
            RecordingHmsClient client = new RecordingHmsClient();
            client.table = table(true, Map.of());
            try (RecordingDfs fs = new RecordingDfs(client.calls);
                    HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
                txn.beginWrite(null, DB, TBL, new HiveWriteContext(WriteOperation.INSERT, false,
                        Map.of(), "query-1", TFileType.FILE_HDFS, staging));
                THivePartitionUpdate update = pu("dt=a", TUpdateMode.NEW, staging + "/dt=a",
                        List.of("query-1_row"), 3, 1);
                update.getLocation().setTargetPath(root + "/dt=a");
                txn.addCommitData(serialize(update));
                txn.rollback();
            }
            Assertions.assertFalse(client.calls.stream().anyMatch(c -> c.startsWith("delete")));
        }
    }

    @Test
    public void testRollbackDeletesOnlyVerifiedReportsOnce(@TempDir Path root) throws Exception {
        RecordingHmsClient client = partitionedClient(root);
        Path staging = root.resolve(".staging/mine");
        String name = "dt=a/region=b%2Fc";
        Path directory = Files.createDirectories(staging.resolve(name));
        Path target = Files.createDirectories(root.resolve(name));
        Path other = Files.createDirectories(root.resolve(".staging/mine-other").resolve(name));
        Path normalized = Files.createDirectories(staging.resolve("other"));
        String file = "query-1_reported";
        for (Path path : List.of(directory, other, target, normalized)) {
            Files.writeString(path.resolve(file), "row");
        }
        Files.writeString(directory.resolve("query-1_unreported"), "keep");
        Files.writeString(directory.resolve("query-10_other"), "keep");
        Files.createDirectory(directory.resolve("query-1_replaced"));
        Files.writeString(directory.getParent().resolve("outside"), "keep");
        try (RecordingDfs fs = new RecordingDfs(client.calls);
                HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            beginStagedWrite(txn, staging, false);
            for (String destination : List.of(directory.toString(), staging.toString(), ":invalid")) {
                THivePartitionUpdate ambiguous = pu(name, TUpdateMode.NEW, directory.toString(),
                        List.of("query-1_ambiguous"), 3, 1);
                ambiguous.getLocation().setTargetPath(destination);
                txn.addCommitData(serialize(ambiguous));
            }
            Files.writeString(directory.resolve("query-1_ambiguous"), "keep");
            for (Path path : List.of(directory, other, target, directory)) {
                THivePartitionUpdate update = pu(name, TUpdateMode.NEW, path.toString(),
                        List.of(file, "query-10_other", "query-1_bad/../../outside", "/absolute",
                                "query-1_replaced", "query-1_missing"), 3, 1);
                update.getLocation().setTargetPath(target.toString());
                txn.addCommitData(serialize(update));
            }
            THivePartitionUpdate escape = pu("dt=a/region=b/../../other", TUpdateMode.NEW,
                    staging + "/dt=a/region=b/../../other", List.of(file), 3, 1);
            escape.getLocation().setTargetPath(target.toString());
            txn.addCommitData(serialize(escape));
            txn.rollback();
            txn.rollback();
        }
        Assertions.assertEquals(List.of("deleteFile:" + directory.resolve(file)), client.calls.stream()
                .filter(c -> c.startsWith("delete")).collect(Collectors.toList()));
        Assertions.assertFalse(Files.exists(directory.resolve(file)));
        Assertions.assertTrue(Files.exists(target.resolve(file)));
        Assertions.assertTrue(Files.exists(other.resolve(file)));
        Assertions.assertEquals("row", Files.readString(normalized.resolve(file)));
        Assertions.assertTrue(Files.exists(directory.resolve("query-1_unreported")));
        Assertions.assertTrue(Files.exists(directory.resolve("query-1_ambiguous")));
        Assertions.assertTrue(Files.exists(directory.resolve("query-10_other")));
        Assertions.assertTrue(Files.isDirectory(directory.resolve("query-1_replaced")));
        Assertions.assertTrue(Files.exists(directory.getParent().resolve("outside")));
    }

    @ParameterizedTest
    @CsvSource({"list", "delete"})
    public void testCleanupFailurePreservesConflictAndContinues(String operation, @TempDir Path root) throws Exception {
        RecordingHmsClient client = partitionedClient(root);
        client.partitionExists = probe -> true;
        Path staging = root.resolve(".staging/mine");
        String name = "dt=a/region=b";
        Path blocked = staging.resolve(name).resolve("query-1_blocked");
        IOException fault = new IOException(operation + " failed");
        List<String> deleteAttempts = new ArrayList<>();
        try (DFSFileSystem fs = new DFSFileSystem(Map.of()) {
            @Override
            public FileIterator list(Location location) throws IOException {
                Assertions.assertTrue(client.calls.contains("releaseLock:77"));
                if ("list".equals(operation) && location.uri().equals(blocked.toString())) {
                    throw fault;
                }
                return super.list(location);
            }

            @Override
            public void delete(Location location, boolean recursive) throws IOException {
                deleteAttempts.add(location.uri());
                if ("delete".equals(operation) && location.uri().equals(blocked.toString())) {
                    throw fault;
                }
                super.delete(location, recursive);
            }
        }; HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            beginStagedWrite(txn, staging, true);
            stage(txn, staging, root, name, TUpdateMode.NEW, "blocked");
            stage(txn, staging, root, name, TUpdateMode.NEW, "missing");
            Files.delete(staging.resolve(name).resolve("query-1_missing"));
            stage(txn, staging, root, name, TUpdateMode.NEW, "next");
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(error.getMessage().contains("already exists in HMS"));
            Throwable cleanup = error.getSuppressed()[0].getCause();
            Assertions.assertTrue(cleanup.getMessage().contains("failures: 1"));
            Assertions.assertEquals(1, cleanup.getSuppressed().length);
            Assertions.assertTrue(cleanup.getSuppressed()[0].getMessage().contains(blocked.toString()));
            Assertions.assertSame(fault, cleanup.getSuppressed()[0].getCause());
            txn.rollback();
        }
        Path next = staging.resolve(name).resolve("query-1_next");
        Assertions.assertEquals("list".equals(operation) ? List.of(next.toString())
                : List.of(blocked.toString(), next.toString()), deleteAttempts);
        Assertions.assertTrue(Files.exists(blocked));
        Assertions.assertFalse(Files.exists(next));
    }

    @Test
    public void testUnpartitionedStagingAfterLockFailure(@TempDir Path root) throws Exception {
        Path staging = Files.createDirectories(root.resolve(".staging/mine"));
        String id = "138af-47d9";
        String file = id + "_67bef8b2-55ed-4630-8687-a018ceb3a4d3-0.snappy.parquet";
        Path reported = Files.writeString(staging.resolve(file), "x");
        Path unreported = Files.writeString(staging.resolve(id + "_unreported"), "keep");
        Path target = Files.writeString(root.resolve(file), "old");
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = HmsTableInfo.builder().dbName(DB).tableName(TBL).tableType("MANAGED_TABLE")
                .location(root.toString()).columns(List.of(col("c1", "int")))
                .partitionKeys(List.of()).parameters(Map.of()).build();
        client.lockFailure = new IllegalStateException("lock failed");
        try (RecordingDfs fs = new RecordingDfs(client.calls);
                HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            txn.beginWrite(null, DB, TBL, new HiveWriteContext(WriteOperation.INSERT, false,
                    Map.of(), id, TFileType.FILE_HDFS, staging.toString()));
            THivePartitionUpdate update = pu("", TUpdateMode.APPEND, staging.toString(), List.of(file), 1, 1);
            update.getLocation().setTargetPath(root.toString());
            txn.addCommitData(serialize(update));
            Assertions.assertSame(client.lockFailure,
                    Assertions.assertThrows(DorisConnectorException.class, txn::commit).getCause());
        }
        assertNoPublication(client, reported);
        Assertions.assertFalse(Files.exists(reported));
        Assertions.assertEquals("old", Files.readString(target));
        Assertions.assertEquals("keep", Files.readString(unreported));
    }

    @Test
    public void testRollbackBeforeFirstReportLeavesStagingUntouched(@TempDir Path root) throws Exception {
        RecordingHmsClient client = partitionedClient(root);
        Path staging = Files.createDirectories(root.resolve(".staging/mine"));
        Path foreign = Files.writeString(staging.resolve("query-1_foreign"), "untouched");
        try (RecordingDfs fs = new RecordingDfs(client.calls);
                HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            beginStagedWrite(txn, staging, true);
            txn.rollback();
            txn.rollback();
        }
        assertNoPublication(client);
        Assertions.assertEquals("untouched", Files.readString(foreign));
    }

    @Test
    public void testEmptyPartitionedOverwriteDoesNotProbeOrPublish() {
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Map.of());
        try (HiveConnectorTransaction txn = newTxn(client)) {
            txn.beginWrite(null, DB, TBL, ctx(true));
            txn.commit();
        }
        Assertions.assertEquals(0, client.probes);
        assertNoPublication(client);
    }

    private static RecordingHmsClient partitionedClient(Path root) {
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = HmsTableInfo.builder().dbName(DB).tableName(TBL).tableType("MANAGED_TABLE")
                .location(root.toString()).columns(List.of(col("c1", "int")))
                .partitionKeys(List.of(col("dt", "string"), col("region", "string"))).parameters(Map.of()).build();
        return client;
    }

    private static void registerExistingPartition(RecordingHmsClient client, Path target) {
        client.partitions = List.of(new HmsPartitionInfo(List.of("a", "b"), target.toString(),
                client.table.getInputFormat(), client.table.getOutputFormat(),
                client.table.getSerializationLib(), Map.of()));
    }

    private static void beginStagedWrite(HiveConnectorTransaction txn, Path staging, boolean overwrite) {
        txn.beginWrite(null, DB, TBL, new HiveWriteContext(overwrite ? WriteOperation.OVERWRITE : WriteOperation.INSERT,
                overwrite, Map.of(), "query-1", TFileType.FILE_HDFS, staging.toString()));
    }

    private static void stage(HiveConnectorTransaction txn, Path staging, Path root, String name, TUpdateMode mode,
            String value) throws Exception {
        Path source = Files.createDirectories(staging.resolve(name));
        String file = "query-1_" + value;
        Files.writeString(source.resolve(file), value);
        THivePartitionUpdate update = pu(name, mode, source.toString(), List.of(file), value.length(), 1);
        update.getLocation().setTargetPath(root.resolve(name).toString());
        txn.addCommitData(serialize(update));
    }

    private static void assertNoPublication(RecordingHmsClient client, Path... reported) {
        Assertions.assertFalse(client.calls.stream().anyMatch(c -> c.startsWith("rename:") || c.startsWith("complete:")
                || c.startsWith("addPartitions:") || c.startsWith("dropPartition:") || c.startsWith("update")
                || c.equals("mkdir")), client.calls::toString);
        Assertions.assertEquals(Arrays.stream(reported).map(file -> "deleteFile:" + file)
                        .sorted().collect(Collectors.toList()),
                client.calls.stream().filter(c -> c.startsWith("delete")).sorted().collect(Collectors.toList()));
    }

    private static class RecordingDfs extends DFSFileSystem {
        private final List<String> calls;

        RecordingDfs(List<String> calls) {
            super(Map.of());
            this.calls = calls;
        }

        @Override
        public void mkdirs(Location location) throws IOException {
            calls.add("mkdir");
            super.mkdirs(location);
        }

        @Override
        public void delete(Location location, boolean recursive) throws IOException {
            String path = new org.apache.hadoop.fs.Path(location.uri()).toUri().getPath();
            calls.add((recursive ? "deleteDir:" : "deleteFile:") + path);
            super.delete(location, recursive);
        }

        @Override
        public void rename(Location src, Location dst) throws IOException {
            calls.add("rename:" + src);
            super.rename(src, dst);
        }

        @Override
        public void renameDirectory(Location src, Location dst, Runnable whenSrcNotExists) throws IOException {
            calls.add("rename:" + src);
            super.renameDirectory(src, dst, whenSrcNotExists);
        }
    }

    @Test
    public void testPartitionedNewWhenAbsentCreatesPartition() throws TException {
        // A NEW partition that HMS does NOT already have must be created: the existence probe is consulted,
        // and because it is absent we take the create branch — which needs no getPartitions() lookup.
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Collections.emptyMap());
        HiveConnectorTransaction txn = newTxn(client);
        txn.beginWrite(null, DB, TBL, ctx(false));
        txn.addCommitData(serialize(pu("dt=2024-01-01", TUpdateMode.NEW, "s3://bucket/db/t/dt=2024-01-01",
                Arrays.asList("f1"), 100, 4)));

        txn.finishInsertTable(nameMapping());

        Assertions.assertTrue(client.calls.contains("partitionExists:[2024-01-01]"),
                "the NEW-mode branch must probe partition existence; calls=" + client.calls);
        Assertions.assertFalse(client.calls.stream().anyMatch(c -> c.startsWith("getPartitions")),
                "a genuinely-new partition takes the create path, which does not fetch existing partitions; "
                        + "calls=" + client.calls);
    }

    @Test
    public void testPartitionedNewWhenPresentDowngradesToAppend() throws TException {
        // NEW→APPEND downgrade: when Doris' cache missed a partition that HMS actually has, the probe returns
        // true and we must treat the write as an APPEND into the existing partition (getPartitions() is then
        // consulted to build the INSERT_EXISTING action) — instead of trying to ADD a duplicate partition.
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Collections.emptyMap());
        client.partitionExists = probe -> true;
        client.partitions = Collections.singletonList(new HmsPartitionInfo(
                Collections.singletonList("2024-01-01"), "s3://bucket/db/t/dt=2024-01-01",
                "org.apache.hadoop.mapred.TextInputFormat",
                "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe", Collections.emptyMap()));
        HiveConnectorTransaction txn = newTxn(client);
        txn.beginWrite(null, DB, TBL, ctx(false));
        txn.addCommitData(serialize(pu("dt=2024-01-01", TUpdateMode.NEW, "s3://bucket/db/t/dt=2024-01-01",
                Arrays.asList("f1"), 100, 4)));

        txn.finishInsertTable(nameMapping());

        Assertions.assertEquals(1, client.probes);
        Assertions.assertTrue(client.calls.contains("partitionExists:[2024-01-01]"),
                "the downgrade must first probe existence; calls=" + client.calls);
        Assertions.assertTrue(client.calls.stream().anyMatch(c -> c.startsWith("getPartitions")),
                "an existing partition downgrades to APPEND, which fetches the real partition metadata; "
                        + "calls=" + client.calls);
    }

    @Test
    public void testPartitionedAppendFetchesExistingPartition() throws TException {
        // A declared APPEND into a partitioned table goes straight to the INSERT_EXISTING path, which fetches
        // the existing partition (no existence probe needed) — a wrong branch here would try to add it.
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Collections.emptyMap());
        client.partitions = Collections.singletonList(new HmsPartitionInfo(
                Collections.singletonList("2024-01-01"), "s3://bucket/db/t/dt=2024-01-01",
                "org.apache.hadoop.mapred.TextInputFormat",
                "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe", Collections.emptyMap()));
        HiveConnectorTransaction txn = newTxn(client);
        txn.beginWrite(null, DB, TBL, ctx(false));
        txn.addCommitData(serialize(pu("dt=2024-01-01", TUpdateMode.APPEND, "s3://bucket/db/t/dt=2024-01-01",
                Arrays.asList("f1"), 100, 4)));

        txn.finishInsertTable(nameMapping());

        Assertions.assertTrue(client.calls.stream().anyMatch(c -> c.startsWith("getPartitions")),
                "APPEND into a partitioned table must fetch the existing partition; calls=" + client.calls);
        Assertions.assertFalse(client.calls.contains("partitionExists:[2024-01-01]"),
                "a declared APPEND does not need the NEW-mode existence probe; calls=" + client.calls);
    }

    @Test
    public void testDuplicatePartitionValuesFromHmsFailsLoud() throws TException {
        // Fidelity guard, ported from HiveUtil.convertToNamePartitionMap's Collectors.toMap: if HMS returns
        // two partitions with identical values for a batch, the txn must abort LOUDLY rather than silently
        // overwrite one. A silent HashMap overwrite would shrink the name→partition map below the requested
        // count, and the size()-bounded loop would then drop a trailing partition's INSERT_EXISTING action —
        // a silently lost write instead of a failed load. (HEAD's toMap throws IllegalStateException here.)
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Collections.emptyMap());
        HmsPartitionInfo dup = new HmsPartitionInfo(
                Collections.singletonList("2024-01-01"), "s3://bucket/db/t/dt=2024-01-01",
                "org.apache.hadoop.mapred.TextInputFormat",
                "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe", Collections.emptyMap());
        client.partitions = Arrays.asList(dup, dup); // HMS returns the same partition values twice
        HiveConnectorTransaction txn = newTxn(client);
        txn.beginWrite(null, DB, TBL, ctx(false));
        txn.addCommitData(serialize(pu("dt=2024-01-01", TUpdateMode.APPEND, "s3://bucket/db/t/dt=2024-01-01",
                Arrays.asList("f1"), 100, 4)));

        IllegalStateException ex = Assertions.assertThrows(IllegalStateException.class,
                () -> txn.finishInsertTable(nameMapping()));
        Assertions.assertTrue(ex.getMessage().contains("Duplicate key"),
                "expected a fail-loud abort on duplicate partition values, got: " + ex.getMessage());
    }

    // ─────────────────────────────── commit-time object-store MPU (D6) ───────────────────────────────

    @Test
    public void testCommitCompletesMultipartUploads() throws TException {
        // On commit the FE finalizes the multipart uploads that BE staged on the object store (D6). For an
        // unpartitioned APPEND whose write path already equals the table location (no rename needed), the
        // committer must complete the MPU with the s3://bucket/key URI, the upload id, and the part ETags
        // sorted by part number — a missing/mis-ordered completion would leave the written data invisible.
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(false, Collections.emptyMap());
        RecordingObjStorage objStorage = new RecordingObjStorage();
        HiveConnectorTransaction txn = newTxnWithFs(client, new RecordingObjFileSystem(objStorage));
        txn.beginWrite(null, DB, TBL, ctx(false));
        Map<Integer, String> etags = new HashMap<>();
        etags.put(2, "etag-2");
        etags.put(1, "etag-1");
        // writePath == table location "s3://bucket/db/t" -> needRename=false -> objCommit (MPU complete) path.
        txn.addCommitData(serialize(puWithMpu("", TUpdateMode.APPEND, "s3://bucket/db/t",
                "bucket", "db/t/data", "upload-1", etags)));

        txn.commit();
        List<String> afterCommit = List.copyOf(client.calls);
        txn.rollback();
        Assertions.assertEquals(afterCommit, client.calls);
        txn.close();

        Assertions.assertEquals(
                Collections.singletonList("complete:s3://bucket/db/t/data:upload-1:[1=etag-1, 2=etag-2]"),
                objStorage.calls,
                "commit must complete the MPU once with the ETags sorted by part number; calls=" + objStorage.calls);
        Assertions.assertTrue(client.calls.contains("updateTableStatistics:" + DB + "." + TBL),
                "an unpartitioned INSERT_EXISTING must also update the table statistics; calls=" + client.calls);
    }

    @Test
    public void testCommitRejectsBaseBeObjectStoreUpdateWithoutPendingUpload() throws TException {
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(false, Collections.emptyMap());
        HiveConnectorTransaction txn = newTxn(client);
        txn.beginWrite(null, DB, TBL, ctx(false));
        // The base Azure BE reports the file but omits this field because initiation returned no upload ID.
        txn.addCommitData(serialize(pu("", TUpdateMode.APPEND, "s3://bucket/db/t",
                Collections.singletonList("base-be-file"), 100, 4)));

        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class, txn::commit);

        Assertions.assertTrue(ex.getMessage().contains("multipart completion"), ex.getMessage());
        Assertions.assertFalse(client.calls.stream().anyMatch(c -> c.startsWith("updateTableStatistics")),
                "metadata must remain unchanged when the object is still uncommitted");
    }

    @Test
    public void testCommitValidationFailureAbortsEveryValidPendingUpload() throws TException {
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(false, Collections.emptyMap());
        RecordingObjStorage objStorage = new RecordingObjStorage();
        HiveConnectorTransaction txn = newTxnWithFs(client, new RecordingObjFileSystem(objStorage));
        txn.beginWrite(null, DB, TBL, ctx(false));
        txn.addCommitData(serialize(puWithMpu("", TUpdateMode.APPEND, "s3://bucket/db/t",
                "bucket", "db/t/valid", "upload-valid", Collections.singletonMap(1, "etag-1"))));
        THivePartitionUpdate malformed = puWithMpu("", TUpdateMode.APPEND, "s3://bucket/db/t",
                "bucket", "db/t/malformed", "upload-malformed", Collections.singletonMap(1, "etag-1"));
        malformed.unsetLocation();
        txn.addCommitData(serialize(malformed));
        txn.addCommitData(serialize(pu("", TUpdateMode.APPEND, "s3://bucket/db/t",
                Collections.singletonList("missing-completion"), 100, 4)));

        Assertions.assertThrows(DorisConnectorException.class, txn::commit);

        Assertions.assertEquals(Collections.singletonList("abort:s3://bucket/db/t/valid:upload-valid"),
                objStorage.calls,
                "a pre-committer validation failure must abort every valid provider upload it rejects");
        Assertions.assertFalse(client.calls.stream().anyMatch(c -> c.startsWith("updateTableStatistics")),
                "validation failure must not publish HMS metadata");
    }

    @Test
    public void testCommitClassificationFailureAbortsPendingUpload() throws TException {
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(false, Collections.emptyMap());
        RecordingObjStorage objStorage = new RecordingObjStorage();
        HiveConnectorTransaction txn = newTxnWithFs(client, new RecordingObjFileSystem(objStorage));
        txn.beginWrite(null, DB, TBL, ctx(false));
        txn.addCommitData(serialize(puWithMpu("", TUpdateMode.NEW, "s3://bucket/db/t",
                "bucket", "db/t/unclassified", "upload-unclassified",
                Collections.singletonMap(1, "etag-1"))));

        Assertions.assertThrows(RuntimeException.class, txn::commit);

        Assertions.assertEquals(
                Collections.singletonList("abort:s3://bucket/db/t/unclassified:upload-unclassified"),
                objStorage.calls,
                "a classification failure before HmsCommitter creation must abort its provider upload");
        Assertions.assertFalse(client.calls.stream().anyMatch(c -> c.startsWith("updateTableStatistics")),
                "classification failure must not publish HMS metadata");
    }

    @Test
    public void testRejectedHeartbeatReleasesLockBeforeAbortingUpload() throws TException {
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Map.of());
        RecordingObjStorage storage = new RecordingObjStorage(client.calls);
        HiveConnectorTransaction txn = newTxnWithFs(client, new RecordingObjFileSystem(storage));
        txn.beginWrite(null, DB, TBL, ctx(true));
        txn.addCommitData(serialize(puWithMpu("dt=a", TUpdateMode.NEW, "s3://bucket/db/t/dt=a",
                "bucket", "db/t/dt=a/file", "upload", Map.of(1, "etag"))));
        // Close the owned pool to force rejection of both heartbeat scheduling and asynchronous abort.
        txn.close();
        client.calls.clear();
        Assertions.assertThrows(RejectedExecutionException.class, txn::commit);
        Assertions.assertEquals(List.of("acquireExclusiveTableLock:db.t", "releaseLock:77",
                "abort:s3://bucket/db/t/dt=a/file:upload"), client.calls);
    }

    @ParameterizedTest
    @CsvSource({"a, b", "b, a"})
    public void testSecondValidationAbortsByOriginalRoute(String first, String second) throws TException {
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Map.of());
        client.partitionExists = probe -> {
            client.table = table(true, Map.of(), 11, List.of(col("c1", "int")));
            return false;
        };
        String root = "abfss://bucket@account.dfs.core.windows.net/";
        RecordingObjStorage storageA = new RecordingObjStorage();
        RecordingObjStorage storageB = new RecordingObjStorage();
        RoutingFacadeFileSystem router = new RoutingFacadeFileSystem(new RecordingObjFileSystem(storageA)) {
            @Override
            public FileSystem forLocation(Location location) {
                // Give each synthetic native route its own storage to catch swaps as well as duplicate aborts.
                client.calls.add("route:" + location.uri());
                if (location.uri().equals(root + "b")) {
                    return new RecordingObjFileSystem(storageB);
                }
                return super.forLocation(location);
            }
        };
        try (HiveConnectorTransaction txn = newTxnWithRouter(client, router)) {
            txn.beginWrite(null, DB, TBL, ctx(true));
            int part = 0;
            for (String key : List.of(first, second, first)) {
                txn.addCommitData(serialize(puWithMpu("dt=a", TUpdateMode.NEW, root + key,
                        "bucket", key + "/file", "upload-" + key, Map.of(++part, "etag"))));
            }
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(failure.getMessage().contains("metadata changed"), failure.getMessage());
            Assertions.assertEquals(List.of("abort:s3://bucket/a/file:upload-a"), storageA.calls);
            Assertions.assertEquals(List.of("abort:s3://bucket/b/file:upload-b"), storageB.calls);
            txn.rollback();
        }
        assertNoPublication(client);
        Assertions.assertEquals(1, client.probes);
        int release = client.calls.indexOf("releaseLock:77");
        Assertions.assertTrue(release >= 0);
        List<String> afterUnlock = client.calls.subList(release + 1, client.calls.size());
        Assertions.assertEquals(2, afterUnlock.size());
        Assertions.assertEquals(Set.of("route:" + root + "a", "route:" + root + "b"), Set.copyOf(afterUnlock));
        Assertions.assertEquals(List.of("abort:s3://bucket/a/file:upload-a"), storageA.calls);
        Assertions.assertEquals(List.of("abort:s3://bucket/b/file:upload-b"), storageB.calls);
    }

    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    public void testAbortAuthenticationFailureDoesNotStrandOtherUpload() throws TException {
        RecordingHmsClient client = new RecordingHmsClient();
        RecordingObjStorage storage = new RecordingObjStorage();
        AtomicBoolean failFirst = new AtomicBoolean(true);
        FakeConnectorContext context = new FakeConnectorContext("test_catalog", CATALOG_ID, Map.of()) {
            @Override
            public <T> T executeAuthenticated(Callable<T> task) throws Exception {
                if (failFirst.getAndSet(false)) {
                    throw new IOException("auth failed");
                }
                return task.call();
            }

            @Override
            public FileSystem getFileSystem(ConnectorSession session) {
                return new RoutingFacadeFileSystem(new RecordingObjFileSystem(storage));
            }
        };
        try (HiveConnectorTransaction txn = new HiveConnectorTransaction(42L, client, context)) {
            for (String key : List.of("a", "b")) {
                txn.addCommitData(serialize(puWithMpu("", TUpdateMode.APPEND, "s3://bucket/db/t",
                        "bucket", key, "upload-" + key, Map.of(1, "etag"))));
            }
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::rollback);
            Assertions.assertEquals(1, failure.getSuppressed().length);
            Assertions.assertEquals("auth failed", failure.getSuppressed()[0].getCause().getMessage());
            Assertions.assertEquals(1, storage.calls.size());
        }
    }

    @Test
    public void testAbortRoutesByNativeLocationAndReportsResolutionFailures() throws TException {
        RecordingObjStorage storage = new RecordingObjStorage();
        String nativeRoot = "abfss://bucket@account.dfs.core.windows.net/db/t/";
        List<String> routes = Collections.synchronizedList(new ArrayList<>());
        RoutingFacadeFileSystem router = new RoutingFacadeFileSystem(new RecordingObjFileSystem(storage)) {
            @Override
            public FileSystem forLocation(Location location) {
                routes.add(location.uri());
                if (location.uri().equals(nativeRoot + "missing")) {
                    throw new IllegalStateException("no adapter");
                }
                if (location.uri().equals(nativeRoot + "wrong")) {
                    return this;
                }
                if (location.uri().equals(nativeRoot + "valid")) {
                    return super.forLocation(location);
                }
                throw new IllegalArgumentException("unexpected location: " + location);
            }
        };
        try (HiveConnectorTransaction txn = newTxnWithRouter(new RecordingHmsClient(), router)) {
            for (String key : List.of("missing", "wrong", "valid")) {
                txn.addCommitData(serialize(puWithMpu("", TUpdateMode.APPEND, nativeRoot + key,
                        "bucket", "db/t/" + key + "/file", "upload-" + key, Map.of(1, "etag"))));
            }
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::rollback);
            Assertions.assertEquals(Set.of(nativeRoot + "valid", nativeRoot + "missing", nativeRoot + "wrong"),
                    Set.copyOf(routes));
            Assertions.assertEquals(2, failure.getSuppressed().length);
            Map<String, String> errors = Arrays.stream(failure.getSuppressed())
                    .collect(Collectors.toMap(Throwable::getMessage, e -> e.getCause().getMessage()));
            Assertions.assertEquals(Map.of(
                    "Failed to abort MPU for s3://bucket/db/t/missing/file", "no adapter",
                    "Failed to abort MPU for s3://bucket/db/t/wrong/file", "Expected ObjFileSystem for MPU abort at "
                            + nativeRoot + "wrong"), errors);
            Assertions.assertEquals(List.of("abort:s3://bucket/db/t/valid/file:upload-valid"), storage.calls);
        }
    }

    @Test
    public void testAbortFailureCountIsExactButStackSamplesAreBounded() throws TException {
        RecordingObjStorage storage = new RecordingObjStorage();
        storage.failAbortIds = Set.of("a", "b", "c", "d", "e", "f", "g");
        try (HiveConnectorTransaction txn = newTxnWithFs(new RecordingHmsClient(),
                new RecordingObjFileSystem(storage))) {
            for (String id : storage.failAbortIds) {
                txn.addCommitData(serialize(puWithMpu("", TUpdateMode.APPEND, "s3://bucket/db/t",
                        "bucket", "db/t/" + id, id, Map.of(1, "etag"))));
            }
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class, txn::rollback);
            Assertions.assertTrue(error.getMessage().contains("failures: 7"), error::getMessage);
            Assertions.assertEquals(5, error.getSuppressed().length);
            Assertions.assertEquals(7, storage.calls.size());
        }
    }

    @Test
    public void testZeroFileUploadIsAbortedOnRollbackAndRejectedCommit() throws TException {
        THivePartitionUpdate update = puWithMpu("", TUpdateMode.APPEND, "s3://bucket/db/t",
                "bucket", "db/t/f1", "id", Map.of());
        // BE can report only the upload ID when the first part failed.
        update.setFileNames(List.of()).setRowCount(0).setFileSize(0);
        for (boolean commit : List.of(false, true)) {
            RecordingHmsClient client = new RecordingHmsClient();
            client.table = table(false, Map.of());
            RecordingObjStorage storage = new RecordingObjStorage();
            try (HiveConnectorTransaction txn = newTxnWithFs(client, new RecordingObjFileSystem(storage))) {
                txn.beginWrite(null, DB, TBL, ctx(false));
                txn.addCommitData(serialize(update));
                if (commit) {
                    DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
                    Assertions.assertTrue(error.getMessage().contains("0 file(s) but 1 valid multipart"));
                } else {
                    txn.rollback();
                }
                Assertions.assertEquals(List.of("abort:s3://bucket/db/t/f1:id"), storage.calls);
                txn.rollback();
                Assertions.assertEquals(1, storage.calls.size());
            }
        }
    }

    @Test
    public void testExplicitRollbackReportsEveryFailedAbort() throws TException {
        RecordingObjStorage storage = new RecordingObjStorage();
        storage.failAbortIds = Set.of("upload-a", "upload-b");
        try (HiveConnectorTransaction txn = newTxnWithFs(new RecordingHmsClient(),
                new RecordingObjFileSystem(storage))) {
            for (String key : List.of("a", "b", "c")) {
                txn.addCommitData(serialize(puWithMpu("", TUpdateMode.APPEND, "s3://bucket/db/t",
                        "bucket", "db/t/" + key, "upload-" + key, Map.of(1, "etag"))));
            }
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::rollback);
            Assertions.assertEquals(2, failure.getSuppressed().length);
            Assertions.assertEquals(Set.of("Failed to abort MPU for s3://bucket/db/t/a",
                    "Failed to abort MPU for s3://bucket/db/t/b"), Arrays.stream(failure.getSuppressed())
                    .map(Throwable::getMessage).collect(Collectors.toSet()));
            txn.rollback();
            Assertions.assertEquals(3, storage.calls.size());
            Assertions.assertTrue(storage.calls.contains("abort:s3://bucket/db/t/c:upload-c"));
        }
    }

    @Test
    public void testRollbackAbortsPendingMultipartUploads() throws TException {
        // rollback() is NOT a no-op for hive (D9): data files are staged before commit, so a rollback must
        // abort the in-flight object-store multipart uploads — otherwise they linger server-side (leaked /
        // billed). Here the committer was never built (rollback before commit), so the pending uploads are
        // collected straight from the accumulated commit fragments.
        RecordingObjStorage objStorage = new RecordingObjStorage();
        HiveConnectorTransaction txn = newTxnWithFs(new RecordingHmsClient(),
                new RecordingObjFileSystem(objStorage));
        txn.addCommitData(serialize(puWithMpu("", TUpdateMode.APPEND, "s3://bucket/db/t",
                "bucket", "db/t/data", "upload-9", Collections.singletonMap(1, "etag-1"))));

        txn.rollback();
        txn.close();

        Assertions.assertEquals(Collections.singletonList("abort:s3://bucket/db/t/data:upload-9"),
                objStorage.calls,
                "rollback must abort the pending MPU exactly once; calls=" + objStorage.calls);
    }

    @Test
    public void testSecondRollbackIsIdempotent() throws TException {
        // Rollback must be safe to call more than once (the engine may retry cleanup): the second call must
        // neither throw nor re-abort an already-aborted upload (a double abort would error against the store).
        RecordingObjStorage objStorage = new RecordingObjStorage();
        HiveConnectorTransaction txn = newTxnWithFs(new RecordingHmsClient(),
                new RecordingObjFileSystem(objStorage));
        txn.addCommitData(serialize(puWithMpu("", TUpdateMode.APPEND, "s3://bucket/db/t",
                "bucket", "db/t/data", "upload-9", Collections.singletonMap(1, "etag-1"))));

        txn.rollback();
        Assertions.assertDoesNotThrow(txn::rollback, "a second rollback must not throw");
        txn.close();

        Assertions.assertEquals(Collections.singletonList("abort:s3://bucket/db/t/data:upload-9"),
                objStorage.calls,
                "the pending MPU must be aborted exactly once across repeated rollbacks; calls=" + objStorage.calls);
    }

    private HiveConnectorTransaction stagedAddTransaction(RecordingHmsClient client, DFSFileSystem fs,
            Path root, boolean overwrite) {
        client.table = table(true, Map.of());
        HiveConnectorTransaction txn = newTxnWithFs(client, fs);
        beginStagedWrite(txn, root.resolve("stage"), overwrite);
        return txn;
    }

    @Test
    void stagedAddRejectsOccupiedTarget(@TempDir Path root) throws Exception {
        for (String name : List.of("dt=empty", "dt=file", "dt=occupied")) {
            Path target = root.resolve(name);
            if (name.equals("dt=file")) {
                Files.writeString(target, "old");
            } else {
                Files.createDirectory(target);
                if (name.equals("dt=occupied")) {
                    Files.writeString(target.resolve("old"), "old");
                }
            }
            RecordingHmsClient client = new RecordingHmsClient();
            try (DFSFileSystem fs = new DFSFileSystem(Map.of());
                    HiveConnectorTransaction txn = stagedAddTransaction(client, fs, root, false)) {
                stage(txn, root.resolve("stage"), root, name, TUpdateMode.NEW, "new");
                DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
                Assertions.assertTrue(error.getCause().getMessage().contains("already exists"), error.getMessage());
                Assertions.assertTrue(error.getMessage().contains(target.toString()), error.getMessage());
            }
            Assertions.assertTrue(client.addedPartitions.isEmpty());
            Assertions.assertFalse(Files.exists(target.resolve(name)));
        }
        Assertions.assertTrue(Files.isDirectory(root.resolve("dt=empty")));
        Assertions.assertEquals("old", Files.readString(root.resolve("dt=file")));
        Assertions.assertEquals("old", Files.readString(root.resolve("dt=occupied/old")));
    }

    @Test
    void stagedAddRejectsMissingSource(@TempDir Path root) throws Exception {
        RecordingHmsClient client = new RecordingHmsClient();
        try (DFSFileSystem fs = new DFSFileSystem(Map.of());
                HiveConnectorTransaction txn = stagedAddTransaction(client, fs, root, true)) {
            stage(txn, root.resolve("stage"), root, "dt=b", TUpdateMode.NEW, "new");
            Path source = root.resolve("stage/dt=b");
            Files.delete(source.resolve("query-1_new"));
            Files.delete(source);
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(error.getCause().getMessage().contains("does not exist"), error.getMessage());
            Assertions.assertTrue(error.getMessage().contains(source.toString()), error.getMessage());
        }
        Assertions.assertTrue(client.addedPartitions.isEmpty());
        Assertions.assertFalse(Files.exists(root.resolve("dt=b")));
    }

    @Test
    void stagedAddPropagatesLookupFailures(@TempDir Path root) throws Exception {
        record LookupFailure(String name, boolean source, IOException cause, String reason) {
        }

        for (LookupFailure failure : List.of(
                new LookupFailure("dt=E-230-" + "x".repeat(150), true,
                        new IOException("routing failed", new IOException("missing adapter")), "missing adapter"),
                new LookupFailure("dt=source", true, new java.nio.file.AccessDeniedException("denied"), "denied"),
                new LookupFailure("dt=target", false, new java.net.SocketTimeoutException("timed out"), "timed out"),
                new LookupFailure("dt=eof", true, new EOFException(), "java.io.EOFException"),
                new LookupFailure("dt=blank", false, new IOException("  "), "java.io.IOException"))) {
            String name = failure.name();
            Path path = (failure.source() ? root.resolve("stage") : root).resolve(name);
            IOException cause = failure.cause();
            RecordingHmsClient client = new RecordingHmsClient();
            try (DFSFileSystem fs = new DFSFileSystem(Map.of()) {
                @Override
                public boolean exists(Location location) throws IOException {
                    if (location.uri().equals(path.toString())) {
                        throw cause;
                    }
                    return super.exists(location);
                }
            }; HiveConnectorTransaction txn = stagedAddTransaction(client, fs, root, false)) {
                stage(txn, root.resolve("stage"), root, name, TUpdateMode.NEW, "new");
                DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                        txn::commit);
                // The SQL executor reports the deepest cause, not the outer exception.
                Throwable rootCause = error;
                while (rootCause.getCause() != null) {
                    rootCause = rootCause.getCause();
                }
                String message = error.getMessage();
                Assertions.assertTrue(message.contains("partition " + name + " of db.t"), message);
                Assertions.assertTrue(message.contains(root.resolve("stage").resolve(name).toString()), message);
                Assertions.assertTrue(message.contains(root.resolve(name).toString()), message);
                Assertions.assertTrue(rootCause.getMessage().startsWith(failure.reason() + " | "));
                Assertions.assertFalse(rootCause.getMessage().contains("E-230"));
                Assertions.assertSame(cause, error.getSuppressed()[0]);
            }
            Assertions.assertTrue(client.addedPartitions.isEmpty());
            Assertions.assertFalse(Files.exists(root.resolve(name)));
        }
    }

    @Test
    void stagedAddCleansViewfsRootMount(@TempDir Path root) throws Exception {
        String warehouse = "viewfs://default" + root;
        String staging = warehouse + "/stage";
        Path dir = Files.createDirectories(root.resolve("stage/dt=a"));
        Map<String, Integer> parentListings = new HashMap<>();
        List<Path> reported = new ArrayList<>();
        Path neighbor = Files.writeString(dir.resolve("query-1_neighbor"), "keep");
        Path replaced = dir.resolve("query-1_replaced");
        Files.createDirectory(root.resolve("dt=a"));
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Map.of());
        try (DFSFileSystem fs = new DFSFileSystem(Map.of("fs.viewfs.mounttable.default.linkMergeSlash", "file:///")) {
            @Override
            public FileIterator list(Location location) throws IOException {
                if (location.parent().uri().equals(staging)) {
                    parentListings.merge(location.uri(), 1, Integer::sum);
                }
                return super.list(location);
            }
        }; HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            txn.beginWrite(null, DB, TBL, new HiveWriteContext(WriteOperation.INSERT, false,
                    Map.of(), "query-1", TFileType.FILE_HDFS, staging));
            // Different writers can report the same partition in nonconsecutive fragments.
            for (String file : List.of("query-1_first", "query-1_second")) {
                for (String name : List.of("dt=a", "dt=b")) {
                    Path parent = Files.createDirectories(root.resolve("stage").resolve(name));
                    reported.add(Files.writeString(parent.resolve(file), "new"));
                    THivePartitionUpdate update = pu(name, TUpdateMode.NEW, staging + "/" + name,
                            List.of(file), 3, 1);
                    update.getLocation().setTargetPath(warehouse + "/" + name);
                    txn.addCommitData(serialize(update));
                }
            }
            Files.createDirectory(replaced);
            THivePartitionUpdate update = pu("dt=a", TUpdateMode.NEW, staging + "/dt=a",
                    List.of("query-1_replaced"), 3, 1);
            update.getLocation().setTargetPath(warehouse + "/dt=a");
            txn.addCommitData(serialize(update));
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(error.getCause().getMessage().contains("destination already exists"),
                    error.getMessage());
        }
        for (Path file : reported) {
            Assertions.assertFalse(Files.exists(file), file.toString());
        }
        Assertions.assertEquals(Map.of(staging + "/dt=a", 1, staging + "/dt=b", 1), parentListings);
        Assertions.assertEquals("keep", Files.readString(neighbor));
        Assertions.assertTrue(Files.isDirectory(replaced));
        Assertions.assertTrue(client.addedPartitions.isEmpty());
    }

    @ParameterizedTest
    @CsvSource({"viewfs://cluster", "jfs://vol", "oss://bucket.cn-shanghai.oss-dls.aliyuncs.com"})
    void stagedAddLookupFailureCleansReportedFiles(String volume) throws Exception {
        String staging = volume + "/table/.doris_staging/user/stage-id";
        String name = "dt=a";
        String source = staging + "/" + name;
        String file = "query-1_new";
        String staged = source + "/" + file;
        String target = volume + "/table/" + name;
        List<String> deleted = new ArrayList<>();
        String neighbor = source + "/query-1_neighbor";
        FakeFileSystem entries = new FakeFileSystem().withTree(Map.of(
                staged, List.of(FakeFileSystem.file(staged, 1, 0)),
                neighbor, List.of(FakeFileSystem.file(neighbor, 1, 0))));
        AtomicBoolean failFirstLookup = new AtomicBoolean(true);
        RoutingFacadeFileSystem fs = new RoutingFacadeFileSystem(entries) {
            @Override
            public FileSystem forLocation(Location location) {
                Assertions.assertEquals(staging, location.uri());
                return this;
            }

            @Override
            public boolean exists(Location location) throws IOException {
                if (source.equals(location.uri())) {
                    if (failFirstLookup.getAndSet(false)) {
                        throw new java.net.SocketTimeoutException("timed out");
                    }
                    return true;
                }
                return false;
            }

            @Override
            public void delete(Location location, boolean recursive) {
                Assertions.assertFalse(recursive);
                deleted.add(location.uri());
            }
        };
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Map.of());
        try (HiveConnectorTransaction txn = newTxnWithRouter(client, fs)) {
            txn.beginWrite(null, DB, TBL, new HiveWriteContext(WriteOperation.INSERT, false,
                    Map.of(), "query-1", TFileType.FILE_HDFS, staging));
            THivePartitionUpdate update = pu(name, TUpdateMode.NEW, source, List.of(file), 3, 1);
            update.getLocation().setTargetPath(target);
            txn.addCommitData(serialize(update));
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(error.getCause().getMessage().contains("timed out"), error.getMessage());
        }
        Assertions.assertTrue(client.addedPartitions.isEmpty());
        Assertions.assertFalse(failFirstLookup.get());
        Assertions.assertEquals(List.of(staged), deleted);
    }

    @Test
    void stagedAddPreflightOnlyCoversHdfsFileTypes() throws Exception {
        record Scenario(TFileType fileType, String staging, String source, String target) {
        }

        for (Scenario scenario : List.of(
                new Scenario(TFileType.FILE_LOCAL, "file:///tmp/table/.staging/user/id",
                        "file:///tmp/table/.staging/user/id/dt=a", "file:///tmp/table/dt=a"),
                new Scenario(TFileType.FILE_BROKER, "ofs://ns/table/.staging/user/id",
                        "ofs://ns/table/.staging/user/id/dt=a", "ofs://ns/table/dt=a"))) {
            List<String> existsCalls = new ArrayList<>();
            List<String> renames = new ArrayList<>();
            RoutingFacadeFileSystem fs = new RoutingFacadeFileSystem(new FakeFileSystem()) {
                @Override
                public boolean exists(Location location) {
                    existsCalls.add(location.uri());
                    return false;
                }

                @Override
                public void renameDirectory(Location src, Location dst, Runnable whenSrcNotExists) {
                    renames.add(src.uri() + " -> " + dst.uri());
                }
            };
            RecordingHmsClient client = new RecordingHmsClient();
            client.table = table(true, Map.of());
            try (HiveConnectorTransaction txn = newTxnWithRouter(client, fs)) {
                txn.beginWrite(null, DB, TBL, new HiveWriteContext(WriteOperation.INSERT, false,
                        Map.of(), "query-1", scenario.fileType(), scenario.staging()));
                THivePartitionUpdate update = pu("dt=a", TUpdateMode.NEW, scenario.source(),
                        List.of("query-1_row"), 3, 1);
                update.getLocation().setTargetPath(scenario.target());
                txn.addCommitData(serialize(update));
                txn.commit();
            }
            Assertions.assertEquals(1, client.addedPartitions.size(), scenario.fileType().toString());
            Assertions.assertFalse(existsCalls.contains(scenario.source()), existsCalls::toString);
            Assertions.assertFalse(existsCalls.contains(scenario.target()), existsCalls::toString);
            Assertions.assertEquals(List.of(scenario.source() + " -> " + scenario.target()), renames);
        }
    }

    @Test
    void stagedAddInPlaceSkipsPreflight(@TempDir Path root) throws Exception {
        RecordingHmsClient client = new RecordingHmsClient();
        Path staging = root.resolve("stage");
        Path partition = staging.resolve("dt=a");
        List<String> existsCalls = new ArrayList<>();
        try (DFSFileSystem fs = new DFSFileSystem(Map.of()) {
            @Override
            public boolean exists(Location location) throws IOException {
                existsCalls.add(location.uri());
                return super.exists(location);
            }
        }; HiveConnectorTransaction txn = stagedAddTransaction(client, fs, root, false)) {
            THivePartitionUpdate update = pu("dt=a", TUpdateMode.NEW, partition.toString(),
                    List.of("query-1_new"), 3, 1);
            update.getLocation().setTargetPath(partition.toString());
            txn.addCommitData(serialize(update));
            txn.commit();
        }
        Assertions.assertEquals(1, client.addedPartitions.size());
        Assertions.assertFalse(existsCalls.contains(partition.toString()), existsCalls::toString);
    }

    @Test
    void stagedAddChecksWholeBatchBeforeAnyMove(@TempDir Path root) throws Exception {
        RecordingHmsClient client = new RecordingHmsClient();
        Path append = Files.createDirectory(root.resolve("dt=append"));
        Path alter = Files.createDirectory(root.resolve("dt=alter"));
        Files.writeString(alter.resolve("old"), "old");
        client.partitions = List.of(new HmsPartitionInfo(List.of("append"), append.toString(),
                "input", "output", "serde", Map.of()));
        List<String> targets = new ArrayList<>();
        Path staging = root.resolve("stage");
        Path unreported = staging.resolve("dt=new1/query-1_unreported");
        try (RecordingDfs fs = new RecordingDfs(client.calls) {
            @Override
            public boolean exists(Location location) throws IOException {
                Path path = Path.of(location.uri());
                if (root.equals(path.getParent()) && location.fileName().startsWith("dt=new")) {
                    // Partition actions come from a map. Reject the last ADD regardless of iteration order.
                    targets.add(location.uri());
                    return targets.size() == 2;
                }
                return super.exists(location);
            }
        }; HiveConnectorTransaction txn = stagedAddTransaction(client, fs, root, true)) {
            stage(txn, staging, root, "dt=append", TUpdateMode.APPEND, "new");
            stage(txn, staging, root, "dt=alter", TUpdateMode.OVERWRITE, "new");
            stage(txn, staging, root, "dt=new1", TUpdateMode.NEW, "new");
            stage(txn, staging, root, "dt=new2", TUpdateMode.NEW, "new");
            Files.writeString(unreported, "keep");
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertEquals(2, targets.size());
            Assertions.assertEquals(Set.of(root.resolve("dt=new1").toString(), root.resolve("dt=new2").toString()),
                    Set.copyOf(targets));
            Assertions.assertTrue(error.getMessage().contains(targets.get(1)), error.getMessage());
        }
        Path[] reported = List.of("dt=append", "dt=alter", "dt=new1", "dt=new2").stream()
                .map(name -> staging.resolve(name).resolve("query-1_new")).toArray(Path[]::new);
        assertNoPublication(client, reported);
        Assertions.assertEquals("keep", Files.readString(unreported));
        int release = client.calls.indexOf("releaseLock:77");
        Assertions.assertTrue(release >= 0);
        Assertions.assertFalse(client.calls.subList(0, release).stream().anyMatch(c -> c.startsWith("delete")));
        for (Path file : reported) {
            Assertions.assertFalse(Files.exists(file), file::toString);
        }
        Assertions.assertTrue(client.addedPartitions.isEmpty());
        Assertions.assertFalse(Files.exists(root.resolve("dt=new1")));
        Assertions.assertFalse(Files.exists(root.resolve("dt=new2")));
        Assertions.assertTrue(Files.isDirectory(append));
        Assertions.assertFalse(Files.exists(append.resolve("query-1_new")));
        Assertions.assertFalse(Files.exists(alter.resolve("query-1_new")));
        Assertions.assertFalse(Files.exists(root.resolve("_temp_query-1_dt=alter")));
        Assertions.assertEquals("old", Files.readString(alter.resolve("old")));
    }

    @Test
    void stagedAddPublishesWhenTargetIsFree(@TempDir Path root) throws Exception {
        RecordingHmsClient client = new RecordingHmsClient();
        try (DFSFileSystem fs = new DFSFileSystem(Map.of());
                HiveConnectorTransaction txn = stagedAddTransaction(client, fs, root, false)) {
            stage(txn, root.resolve("stage"), root, "dt=b", TUpdateMode.NEW, "new");
            txn.commit();
        }
        Assertions.assertEquals(1, client.addedPartitions.size());
        Assertions.assertEquals(root.resolve("dt=b").toString(), client.addedPartitions.get(0).getLocation());
        Assertions.assertEquals("new", Files.readString(root.resolve("dt=b/query-1_new")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedSourceProbePrunesOnlyTheEmptyPerWriteTree(boolean keepNeighbor, @TempDir Path tableRoot)
            throws Exception {
        Path userRoot = Files.createDirectories(tableRoot.resolve(".doris_staging/user"));
        Path staging = userRoot.resolve("0123456789abcdef0123456789abcdef");
        String name = "dt=a/region=b";
        Path source = staging.resolve(name);
        Path other = Files.writeString(userRoot.resolve("other-write"), "keep");
        RecordingHmsClient client = partitionedClient(tableRoot);
        AtomicBoolean failed = new AtomicBoolean();
        try (DFSFileSystem fs = new DFSFileSystem(Map.of()) {
            @Override
            public boolean exists(Location location) throws IOException {
                if (location.uri().equals(source.toString()) && !failed.getAndSet(true)) {
                    throw new java.net.SocketTimeoutException("source timeout");
                }
                return super.exists(location);
            }
        }; HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            beginStagedWrite(txn, staging, false);
            stage(txn, staging, tableRoot, name, TUpdateMode.NEW, "new");
            if (keepNeighbor) {
                Files.writeString(source.resolve("unreported"), "neighbor");
            }
            Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        }
        Assertions.assertTrue(failed.get());
        Assertions.assertEquals(keepNeighbor, Files.exists(staging));
        Assertions.assertFalse(Files.exists(source.resolve("query-1_new")));
        if (keepNeighbor) {
            Assertions.assertEquals("neighbor", Files.readString(source.resolve("unreported")));
        }
        Assertions.assertEquals("keep", Files.readString(other));
    }

    @Test
    void stagedAddFailureProtectsOnlyTheFailedCtasTable(@TempDir Path root) throws Exception {
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Map.of());
        TestStatementScope scope = new TestStatementScope();
        ConnectorSession session = new ScopeSession(CATALOG_ID, "query-1", scope);
        Path staging = root.resolve("stage");
        Files.createDirectory(root.resolve("dt=a"));
        try (DFSFileSystem fs = new DFSFileSystem(Map.of());
                HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            txn.beginWrite(session, DB, TBL, new HiveWriteContext(WriteOperation.INSERT, false,
                    Map.of(), "query-1", TFileType.FILE_HDFS, staging.toString()));
            stage(txn, staging, root, "dt=a", TUpdateMode.NEW, "new");
            Assertions.assertThrows(DorisConnectorException.class, txn::commit);
        }
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(client,
                HiveCatalogProperties.of(HiveTestProperties.minimalMap()), new FakeConnectorContext(Map.of()));
        HiveTableHandle handle = new HiveTableHandle.Builder(DB, TBL, HiveTableType.HIVE).build();
        client.calls.clear();
        metadata.dropTable(new ScopeSession(CATALOG_ID, "query-1", scope), handle);
        metadata.dropTable(new ScopeSession(CATALOG_ID, "query-2", scope), handle);
        metadata.dropTable(session, new HiveTableHandle.Builder(DB, "other", HiveTableType.HIVE).build());
        Assertions.assertEquals(List.of("metadataOnly:t", "drop:t", "drop:other"), client.calls);
    }

    @Test
    public void testCommitAddsNewPartitionOnce() throws TException {
        // GAP-7: the 20-at-a-time batching moved INTO ThriftHmsClient.addPartitions, so the committer must
        // call addPartitions ONCE with the whole list (not re-batch it). GAP-4: the new partition's storage
        // descriptor (values/location/columns) is rebuilt from the table at commit time. A genuinely-new
        // partition takes the ADD path; on FILE_S3 the write path == target path, so FE completes the deferred
        // multipart upload before adding HMS metadata.
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Collections.emptyMap());
        RecordingObjStorage objStorage = new RecordingObjStorage();
        HiveConnectorTransaction txn = newTxnWithFs(client, new RecordingObjFileSystem(objStorage));
        txn.beginWrite(null, DB, TBL, ctx(false));
        txn.addCommitData(serialize(puWithMpu("dt=2024-01-01", TUpdateMode.NEW,
                "s3://bucket/db/t/dt=2024-01-01", "bucket", "db/t/dt=2024-01-01/f1",
                "upload-1", Collections.singletonMap(1, "etag-1"))));

        txn.commit();
        txn.close();

        Assertions.assertEquals(1, client.addedPartitions.size(),
                "exactly one partition must be added; calls=" + client.calls);
        Assertions.assertEquals(1L, client.calls.stream().filter(c -> c.startsWith("addPartitions:")).count(),
                "addPartitions must be invoked exactly once (batching lives in the client); calls=" + client.calls);
        HmsPartitionWithStatistics added = client.addedPartitions.get(0);
        Assertions.assertEquals(Collections.singletonList("2024-01-01"), added.getPartitionValues());
        Assertions.assertEquals("s3://bucket/db/t/dt=2024-01-01", added.getLocation());
        Assertions.assertEquals(Collections.singletonList("c1"),
                added.getColumns().stream().map(FieldSchema::getName).collect(Collectors.toList()),
                "the new partition's SD columns must be rebuilt from the table schema");
    }

    /**
     * Recording {@link HmsClient} fake: implements the abstract read surface, records the calls the
     * transaction makes, and returns canned metadata. The Phase-3+ write primitives ({@code addPartitions} /
     * statistics / {@code dropPartition}) are recorded too — the committer reaches them once the FS tests
     * drive a full commit.
     */
    private static final class RecordingHmsClient implements HmsClient {
        @Override
        public void dropTableMetadata(String dbName, String tableName) {
            calls.add("metadataOnly:" + tableName);
        }

        @Override
        public void dropTable(String dbName, String tableName) {
            calls.add("drop:" + tableName);
        }

        private final List<String> calls = Collections.synchronizedList(new ArrayList<>());
        private final List<HmsPartitionWithStatistics> addedPartitions = new ArrayList<>();
        private HmsTableInfo table;
        private int probes;
        private IntPredicate partitionExists = probe -> false;
        private RuntimeException lockFailure;
        private RuntimeException unlockFailure;
        private boolean failStatistics;
        private RuntimeException probeFailure;
        private RuntimeException descriptorFailure;
        private List<HmsPartitionInfo> partitions = Collections.emptyList();
        private long currentNotificationEventId;
        private List<HmsNotificationEvent> notificationEvents = Collections.emptyList();

        @Override
        public List<String> listDatabases() {
            return Collections.emptyList();
        }

        @Override
        public HmsDatabaseInfo getDatabase(String dbName) {
            throw new UnsupportedOperationException("getDatabase");
        }

        @Override
        public List<String> listTables(String dbName) {
            return Collections.emptyList();
        }

        @Override
        public boolean tableExists(String dbName, String tableName) {
            return table != null;
        }

        @Override
        public HmsTableInfo getTable(String dbName, String tableName) {
            calls.add("getTable:" + dbName + "." + tableName);
            if (table == null) {
                throw new UnsupportedOperationException("no canned table");
            }
            return table;
        }

        @Override
        public Map<String, String> getDefaultColumnValues(String dbName, String tableName) {
            return Collections.emptyMap();
        }

        @Override
        public List<String> listPartitionNames(String dbName, String tableName, int maxParts) {
            return Collections.emptyList();
        }

        @Override
        public List<HmsPartitionInfo> getPartitions(String dbName, String tableName, List<String> partNames) {
            calls.add("getPartitions:" + partNames);
            if (descriptorFailure != null) {
                throw descriptorFailure;
            }
            return partitions;
        }

        @Override
        public HmsPartitionInfo getPartition(String dbName, String tableName, List<String> values) {
            throw new UnsupportedOperationException("getPartition");
        }

        @Override
        public boolean partitionExists(String dbName, String tableName, List<String> partitionValues) {
            calls.add("partitionExists:" + partitionValues);
            probes++;
            if (probeFailure != null) {
                throw probeFailure;
            }
            return partitionExists.test(probes);
        }

        @Override
        public void addPartitions(String dbName, String tableName, List<HmsPartitionWithStatistics> partitions) {
            calls.add("addPartitions:" + dbName + "." + tableName + ":" + partitions.size());
            addedPartitions.addAll(partitions);
        }

        @Override
        public void updateTableStatistics(String dbName, String tableName,
                Function<HmsPartitionStatistics, HmsPartitionStatistics> update) {
            calls.add("updateTableStatistics:" + dbName + "." + tableName);
        }

        @Override
        public void updatePartitionStatistics(String dbName, String tableName, String partitionName,
                Function<HmsPartitionStatistics, HmsPartitionStatistics> update) {
            calls.add("updatePartitionStatistics:" + dbName + "." + tableName + ":" + partitionName);
            if (failStatistics) {
                throw new IllegalStateException("statistics failed");
            }
        }

        @Override
        public boolean dropPartition(String dbName, String tableName, List<String> partitionValues,
                boolean deleteData) {
            calls.add("dropPartition:" + partitionValues + ":" + deleteData);
            return true;
        }

        @Override
        public long getCurrentNotificationEventId() {
            calls.add("getCurrentNotificationEventId:" + currentNotificationEventId);
            return currentNotificationEventId;
        }

        @Override
        public List<HmsNotificationEvent> getNextNotification(long lastEventId, int maxEvents) {
            calls.add("getNextNotification:" + lastEventId);
            return notificationEvents.stream()
                    .filter(event -> event.getEventId() > lastEventId)
                    .limit(maxEvents)
                    .collect(Collectors.toList());
        }

        @Override
        public long acquireExclusiveTableLock(String queryId, String user, String dbName,
                String tableName, long timeoutMs) {
            calls.add("acquireExclusiveTableLock:" + dbName + "." + tableName);
            if (lockFailure != null) {
                throw lockFailure;
            }
            return 77;
        }

        @Override
        public void releaseLock(long lockId) {
            calls.add("releaseLock:" + lockId);
            if (unlockFailure != null) {
                throw unlockFailure;
            }
        }

        @Override
        public void close() {
        }
    }

    /**
     * Recording {@link ObjStorage} fake capturing both multipart-upload completions and aborts (the two
     * object-store operations the commit/rollback paths reach). Every other operation fails loud so an
     * unexpected code path surfaces immediately rather than silently no-op'ing.
     */
    private static final class RecordingObjStorage implements ObjStorage<Object> {
        private final List<String> calls;
        private Map<String, RuntimeException> completeFailures = Map.of();
        private Set<String> failAbortIds = Set.of();

        RecordingObjStorage() {
            this(Collections.synchronizedList(new ArrayList<>()));
        }

        RecordingObjStorage(List<String> calls) {
            this.calls = calls;
        }

        @Override
        public void completeMultipartUpload(String remotePath, String uploadId, List<UploadPartResult> parts) {
            String partStr = parts.stream().map(p -> p.partNumber() + "=" + p.etag())
                    .collect(Collectors.joining(", ", "[", "]"));
            calls.add("complete:" + remotePath + ":" + uploadId + ":" + partStr);
            RuntimeException failure = completeFailures.get(uploadId);
            if (failure != null) {
                throw failure;
            }
        }

        @Override
        public void abortMultipartUpload(String remotePath, String uploadId) {
            calls.add("abort:" + remotePath + ":" + uploadId);
            if (failAbortIds.contains(uploadId)) {
                throw new IllegalStateException("abort failed");
            }
        }

        @Override
        public Object getClient() {
            throw new UnsupportedOperationException("getClient");
        }

        @Override
        public RemoteObjects listObjects(String remotePath, String continuationToken) {
            throw new UnsupportedOperationException("listObjects");
        }

        @Override
        public RemoteObject headObject(String remotePath) {
            throw new UnsupportedOperationException("headObject");
        }

        @Override
        public void putObject(String remotePath, RequestBody requestBody) {
            throw new UnsupportedOperationException("putObject");
        }

        @Override
        public void deleteObject(String remotePath) {
            throw new UnsupportedOperationException("deleteObject");
        }

        @Override
        public void copyObject(String srcPath, String dstPath) {
            throw new UnsupportedOperationException("copyObject");
        }

        @Override
        public String initiateMultipartUpload(String remotePath) {
            throw new UnsupportedOperationException("initiateMultipartUpload");
        }

        @Override
        public UploadPartResult uploadPart(String remotePath, String uploadId, int partNum, RequestBody body) {
            throw new UnsupportedOperationException("uploadPart");
        }

        @Override
        public void close() {
        }
    }

    /**
     * Fake {@link ObjFileSystem} over a {@link RecordingObjStorage}. {@code ObjFileSystem} already provides
     * {@code exists()}/{@code close()} and the {@code completeMultipartUpload(Map)} overload that converts the
     * ETag map to a sorted part list before delegating to the storage; the remaining core FileSystem methods
     * are not exercised by the MPU tests and fail loud if unexpectedly reached.
     */
    private static final class RecordingObjFileSystem extends ObjFileSystem {
        RecordingObjFileSystem(ObjStorage<?> objStorage) {
            super(objStorage);
        }

        @Override
        public void mkdirs(Location location) {
            throw new UnsupportedOperationException("mkdirs");
        }

        @Override
        public void delete(Location location, boolean recursive) {
            throw new UnsupportedOperationException("delete");
        }

        @Override
        public void rename(Location src, Location dst) {
            throw new UnsupportedOperationException("rename");
        }

        @Override
        public FileIterator list(Location location) {
            throw new UnsupportedOperationException("list");
        }

        @Override
        public DorisInputFile newInputFile(Location location) {
            throw new UnsupportedOperationException("newInputFile");
        }

        @Override
        public DorisOutputFile newOutputFile(Location location) {
            throw new UnsupportedOperationException("newOutputFile");
        }
    }

    /**
     * A non-{@link ObjFileSystem} routing facade mirroring the engine's {@code SpiSwitchingFileSystem}: it is
     * NOT itself an {@code ObjFileSystem}, so the connector must call {@link FileSystem#forLocation} to narrow
     * to the concrete {@code ObjFileSystem} before an MPU (a regression that casts {@code getFileSystem()}
     * directly then fails {@code instanceof} here). Base operations delegate to the wrapped concrete FS;
     * {@code close()} throws to lock in the borrow contract — the connector must never close the engine FS.
     */
    private static class RoutingFacadeFileSystem implements FileSystem {
        private final FileSystem delegate;

        RoutingFacadeFileSystem(FileSystem delegate) {
            this.delegate = delegate;
        }

        @Override
        public FileSystem forLocation(Location location) {
            return delegate;
        }

        @Override
        public boolean exists(Location location) throws IOException {
            return delegate.exists(location);
        }

        @Override
        public void mkdirs(Location location) throws IOException {
            delegate.mkdirs(location);
        }

        @Override
        public void delete(Location location, boolean recursive) throws IOException {
            delegate.delete(location, recursive);
        }

        @Override
        public void rename(Location src, Location dst) throws IOException {
            delegate.rename(src, dst);
        }

        @Override
        public void renameDirectory(Location src, Location dst, Runnable whenSrcNotExists) throws IOException {
            delegate.renameDirectory(src, dst, whenSrcNotExists);
        }

        @Override
        public FileIterator list(Location location) throws IOException {
            return delegate.list(location);
        }

        @Override
        public DorisInputFile newInputFile(Location location) throws IOException {
            return delegate.newInputFile(location);
        }

        @Override
        public DorisOutputFile newOutputFile(Location location) throws IOException {
            return delegate.newOutputFile(location);
        }

        @Override
        public void close() {
            throw new AssertionError("connector must not close the borrowed engine FileSystem");
        }
    }
}
