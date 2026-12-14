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
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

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
import java.util.concurrent.ConcurrentHashMap;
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
        FileSystem borrowed = new RoutingFacadeFileSystem(concreteFs);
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
            assertNoPublication(client);
            return failure;
        }
    }

    @Test
    public void testOverwriteConflictKeepsRowsForEveryPartitionSpec(@TempDir Path root) throws Exception {
        String name = "dt=a/region=b";
        Path target = Files.createDirectories(root.resolve(name));
        Files.writeString(target.resolve("old"), "1");
        Path sibling = Files.createDirectories(root.resolve(".staging/other"));
        Files.writeString(sibling.resolve("query-1_other"), "other");
        for (Map<String, String> spec : List.of(Map.of("dt", "a", "region", "b"), Map.of("dt", "a"),
                Map.<String, String>of())) {
            RecordingHmsClient client = partitionedClient(root);
            client.partitionExists = probe -> true;
            Path staging = root.resolve(".staging/mine");
            try (RecordingDfs fs = new RecordingDfs(client.calls);
                    HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
                beginStagedWrite(txn, staging, true, spec);
                stage(txn, staging, root, name, TUpdateMode.NEW, "2");
                DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
                Assertions.assertTrue(failure.getMessage().contains(name), failure.getMessage());
                Assertions.assertTrue(failure.getMessage().contains("already exists in HMS"));
                int events = client.calls.size();
                txn.rollback();
                Assertions.assertEquals(events, client.calls.size());
            }
            assertNoPublication(client);
            assertCleanupAfterUnlock(client.calls);
            Assertions.assertEquals(1, client.probes);
            Assertions.assertFalse(Files.exists(staging));
            Assertions.assertEquals("other", Files.readString(sibling.resolve("query-1_other")));
            Assertions.assertEquals("1", Files.readString(target.resolve("old")));
            Assertions.assertFalse(Files.exists(target.resolve("query-1_2")));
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
                beginStagedWrite(txn, staging, true, Map.of());
                stage(txn, staging, root, name, modes.get(0), "1");
                stage(txn, staging, root, name, modes.get(1), "2");
                DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                        txn::commit, modes::toString);
                Assertions.assertTrue(failure.getMessage().contains("already exists in HMS"));
            }
            Assertions.assertEquals(1, client.probes);
            assertNoPublication(client);
            assertCleanupAfterUnlock(client.calls);
            Assertions.assertFalse(Files.exists(staging));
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
            beginStagedWrite(txn, staging, overwrite, Map.of());
            stage(txn, staging, root, name, first, "1");
            stage(txn, staging, root, name, second, "2");
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit,
                    client.calls::toString);
            Assertions.assertTrue(failure.getMessage().contains(name));
            Assertions.assertTrue(failure.getMessage().contains("missing from HMS"));
            Assertions.assertTrue(failure.getMessage().contains(overwrite ? "INSERT OVERWRITE" : "INSERT INTO"));
        }
        Assertions.assertEquals(1, client.probes);
        assertNoPublication(client);
        assertCleanupAfterUnlock(client.calls);
        Assertions.assertFalse(Files.exists(root.resolve(name)));
        Assertions.assertFalse(Files.exists(staging));
    }

    @Test
    public void testAppendAndOverwriteAtSameLocation(@TempDir Path root) throws Exception {
        String name = "dt=a/region=b";
        Path target = Files.createDirectories(root.resolve(name));
        Files.writeString(target.resolve("old"), "1");
        for (TUpdateMode mode : List.of(TUpdateMode.NEW, TUpdateMode.APPEND, TUpdateMode.OVERWRITE)) {
            RecordingHmsClient client = partitionedClient(root);
            client.partitionExists = probe -> true;
            client.partitions = List.of(new HmsPartitionInfo(List.of("a", "b"), target.toString(),
                    client.table.getInputFormat(), client.table.getOutputFormat(),
                    client.table.getSerializationLib(), Map.of()));
            Path staging = root.resolve(".staging/" + mode);
            boolean overwrite = mode == TUpdateMode.OVERWRITE;
            try (DFSFileSystem fs = new DFSFileSystem(Map.of());
                    HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
                beginStagedWrite(txn, staging, overwrite, Map.of());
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
    public void testLastConflictPreventsEveryMoveEvenIfUnlockFails(@TempDir Path root) throws Exception {
        RecordingHmsClient client = partitionedClient(root);
        // The merge order is unspecified. Make the last probe conflict regardless of partition order.
        client.partitionExists = probe -> probe == 2;
        client.unlockFailure = new IllegalStateException("unlock failed");
        Path staging = root.resolve(".staging/mine");
        try (RecordingDfs fs = new RecordingDfs(client.calls);
                HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            beginStagedWrite(txn, staging, true, Map.of());
            stage(txn, staging, root, "dt=a/region=b", TUpdateMode.NEW, "1");
            stage(txn, staging, root, "dt=a/region=c", TUpdateMode.NEW, "2");
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(failure.getMessage().contains("already exists in HMS"));
            Assertions.assertArrayEquals(new Throwable[] {client.unlockFailure}, failure.getSuppressed());
        }
        Assertions.assertEquals(2, client.probes);
        assertNoPublication(client);
        assertCleanupAfterUnlock(client.calls);
        Assertions.assertFalse(Files.exists(staging));
        Assertions.assertFalse(Files.exists(root.resolve("dt=a")));
    }

    @Test
    public void testLockFailureCleansStagingAndPreservesCleanupFailure(@TempDir Path root) throws Exception {
        for (boolean failDelete : List.of(false, true)) {
            RecordingHmsClient client = partitionedClient(root);
            client.lockFailure = new IllegalStateException("lock failed");
            Path staging = root.resolve(".staging/mine");
            try (RecordingDfs fs = new RecordingDfs(client.calls);
                    HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
                fs.failDelete = failDelete;
                beginStagedWrite(txn, staging, true, Map.of());
                stage(txn, staging, root, "dt=a/region=b", TUpdateMode.NEW, "1");
                DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
                Assertions.assertSame(client.lockFailure, failure.getCause());
                Assertions.assertEquals(failDelete ? 1 : 0, failure.getSuppressed().length);
                Assertions.assertEquals(failDelete, Files.exists(staging));
                Assertions.assertFalse(client.calls.contains("releaseLock:77"));
                Assertions.assertEquals(0, client.probes);
                assertNoPublication(client);
            }
        }
    }

    @Test
    public void testLastConflictAbortsOnlyOwnedUploadsAfterUnlock() throws TException {
        RecordingHmsClient client = new RecordingHmsClient();
        client.table = table(true, Map.of());
        client.partitionExists = probe -> probe == 2;
        RecordingObjStorage storage = new RecordingObjStorage(client.calls);
        storage.failAbortIds = Set.of("upload-a", "upload-b");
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
            Assertions.assertEquals(1, failure.getSuppressed().length);
            Assertions.assertEquals(2, failure.getSuppressed()[0].getCause().getSuppressed().length);
            txn.rollback();
            Assertions.assertEquals(2, client.probes);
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
            beginStagedWrite(txn, staging, true, Map.of());
            stage(txn, staging, root, name, TUpdateMode.NEW, "1");
            stage(txn, staging, root, name, TUpdateMode.NEW, "1_second");
            txn.commit();
        }
        Assertions.assertEquals(1, client.probes);
        Assertions.assertEquals(1, client.addedPartitions.size());
        Assertions.assertEquals(List.of("a", marker), client.addedPartitions.get(0).getPartitionValues());
        // BE compares the raw empty string against the marker before escaping the directory name.
        client.partitionExists = probe -> true;
        client.unlockFailure = null;
        client.calls.clear();
        staging = root.resolve(".staging/second");
        try (RecordingDfs fs = new RecordingDfs(client.calls);
                HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            beginStagedWrite(txn, staging, true, Map.of());
            stage(txn, staging, root, name, TUpdateMode.NEW, "2");
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
            Assertions.assertTrue(failure.getMessage().contains(name));
        }
        assertNoPublication(client);
        Assertions.assertEquals("1", Files.readString(root.resolve(name).resolve("query-1_1")));
        Assertions.assertEquals("1_second", Files.readString(root.resolve(name).resolve("query-1_1_second")));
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
            Assertions.assertEquals(List.of("abort:s3://bucket/db/t/dt=a/f1:upload-1"), storage.calls);
        }
    }

    @Test
    public void testPublishedFileRollbackStillHoldsLock(@TempDir Path root) throws Exception {
        verifyPublishedFileRollback(root, false);
    }

    @Test
    public void testAbortFailureStillCleansStaging(@TempDir Path root) throws Exception {
        verifyPublishedFileRollback(root, true);
    }

    private void verifyPublishedFileRollback(Path root, boolean failPublishedDelete) throws Exception {
        String name = "dt=a/region=b";
        Path target = Files.createDirectories(root.resolve(name));
        Files.writeString(target.resolve("old"), "1");
        RecordingHmsClient client = partitionedClient(root);
        client.failStatistics = true;
        client.partitions = List.of(new HmsPartitionInfo(List.of("a", "b"), target.toString(),
                client.table.getInputFormat(), client.table.getOutputFormat(),
                client.table.getSerializationLib(), Map.of()));
        Path staging = root.resolve(".staging/mine");
        try (RecordingDfs fs = new RecordingDfs(client.calls);
                HiveConnectorTransaction txn = newTxnWithFs(client, fs)) {
            beginStagedWrite(txn, staging, false, Map.of());
            stage(txn, staging, root, name, TUpdateMode.APPEND, "2");
            fs.failFirstDelete = failPublishedDelete;
            RuntimeException failure = Assertions.assertThrows(RuntimeException.class, txn::commit);
            Assertions.assertTrue(failure.getMessage().contains("statistics"), failure.getMessage());
            if (failPublishedDelete) {
                Assertions.assertTrue(Arrays.stream(failure.getSuppressed())
                        .map(Throwable::getCause)
                        .filter(DorisConnectorException.class::isInstance)
                        .flatMap(cleanup -> Arrays.stream(cleanup.getSuppressed()))
                        .anyMatch(error -> error.getMessage().contains("query-1_2")));
            }
        }
        Assertions.assertFalse(Files.exists(staging));
        int update = client.calls.indexOf("updatePartitionStatistics:db.t:" + name);
        int rollback = client.calls.indexOf("delete");
        Assertions.assertTrue(update >= 0 && update < rollback && rollback < client.calls.indexOf("releaseLock:77"),
                client.calls::toString);
        Assertions.assertEquals("1", Files.readString(target.resolve("old")));
        Assertions.assertEquals(failPublishedDelete, Files.exists(target.resolve("query-1_2")));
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

    private static void beginStagedWrite(HiveConnectorTransaction txn, Path staging, boolean overwrite,
            Map<String, String> spec) {
        txn.beginWrite(null, DB, TBL, new HiveWriteContext(overwrite ? WriteOperation.OVERWRITE : WriteOperation.INSERT,
                overwrite, spec, "query-1", TFileType.FILE_HDFS, staging.toString()));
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

    private static void assertNoPublication(RecordingHmsClient client) {
        Assertions.assertFalse(client.calls.stream().anyMatch(c -> c.startsWith("rename:") || c.startsWith("complete:")
                || c.startsWith("addPartitions:") || c.startsWith("dropPartition:") || c.startsWith("update")
                || c.startsWith("getPartitions:")), client.calls::toString);
    }

    private static void assertCleanupAfterUnlock(List<String> calls) {
        int release = calls.indexOf("releaseLock:77");
        Assertions.assertTrue(release >= 0, calls::toString);
        for (String operation : List.of("exists", "list", "delete")) {
            Assertions.assertTrue(calls.indexOf(operation) > release, calls::toString);
        }
    }

    private static final class RecordingDfs extends DFSFileSystem {
        private final List<String> calls;
        private boolean failDelete;
        private boolean failFirstDelete;

        RecordingDfs(List<String> calls) {
            super(Map.of());
            this.calls = calls;
        }

        @Override
        public boolean exists(Location location) throws IOException {
            calls.add("exists");
            return super.exists(location);
        }

        @Override
        public FileIterator list(Location location) throws IOException {
            calls.add("list");
            return super.list(location);
        }

        @Override
        public void delete(Location location, boolean recursive) throws IOException {
            calls.add("delete");
            if (failDelete || failFirstDelete) {
                failFirstDelete = false;
                throw new IOException("delete failed");
            }
            super.delete(location, recursive);
        }

        @Override
        public void rename(Location src, Location dst) throws IOException {
            calls.add("rename:" + src);
            super.rename(src, dst);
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
        txn.addCommitData(serialize(pu("dt=2024-01-01", TUpdateMode.APPEND, "s3://bucket/db/t/dt=2024-01-01",
                Arrays.asList("f0"), 100, 4)));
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
        private final List<String> calls = Collections.synchronizedList(new ArrayList<>());
        private final List<HmsPartitionWithStatistics> addedPartitions = new ArrayList<>();
        private HmsTableInfo table;
        private int probes;
        private IntPredicate partitionExists = probe -> false;
        private RuntimeException lockFailure;
        private RuntimeException unlockFailure;
        private RuntimeException probeFailure;
        private boolean failStatistics;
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
    private static final class RoutingFacadeFileSystem implements FileSystem {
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
