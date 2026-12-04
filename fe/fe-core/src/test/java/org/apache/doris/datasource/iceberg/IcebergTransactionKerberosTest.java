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

import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.datasource.NameMapping;
import org.apache.doris.datasource.iceberg.cache.ManifestCacheValue;
import org.apache.doris.datasource.metacache.MetaCacheEntry;
import org.apache.doris.nereids.trees.plans.commands.insert.IcebergInsertCommandContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.thrift.TFileContent;
import org.apache.doris.thrift.TIcebergCommitData;

import com.google.common.collect.ImmutableMap;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.security.AccessControlException;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.Progressable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ThreadPools;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.IOException;
import java.net.URI;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public class IcebergTransactionKerberosTest {
    private static final String EXPECTED_USER = "test.iceberg.expected-user";
    private static final ConcurrentLinkedQueue<String> MANIFEST_THREADS = new ConcurrentLinkedQueue<>();

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @BeforeClass
    public static void warmSharedWorkersOutsideCatalogIdentity() throws Exception {
        // Reused SDK workers must not inherit the identity of whichever catalog writes first.
        for (int i = 0; i < ThreadPools.WORKER_THREAD_POOL_SIZE; i++) {
            ThreadPools.getWorkerPool().submit(() -> { }).get(20, TimeUnit.SECONDS);
        }
    }

    @Before
    public void clearManifestObservations() {
        MANIFEST_THREADS.clear();
    }

    @Test
    public void testAppendUsesCatalogIdentityOnManifestWorker() throws Exception {
        try (CatalogFixture fixture = new CatalogFixture()) {
            fixture.insert("first", 1, false);
            Assert.assertEquals("1", fixture.table.currentSnapshot().summary().get("added-records"));
            Assert.assertFalse("The real SDK worker must create at least one manifest", MANIFEST_THREADS.isEmpty());
            Assert.assertTrue(MANIFEST_THREADS.stream().allMatch(name -> name.startsWith("iceberg-worker-pool")));
        }
    }

    @Test
    public void testOverwriteAndEmptyOverwriteKeepCatalogIdentity() throws Exception {
        try (CatalogFixture fixture = new CatalogFixture()) {
            fixture.insert("first", 1, false);
            fixture.insert("replacement", 2, true);
            Assert.assertEquals(1, fixture.files().size());
            Assert.assertEquals(2, fixture.files().get(0).recordCount());
            fixture.insert(null, 0, true);
            Assert.assertTrue(fixture.files().isEmpty());
        }
    }

    @Test
    public void testEmptyOverwriteScansMultipleManifestsWithCatalogIdentity() throws Exception {
        try (CatalogFixture fixture = new CatalogFixture()) {
            fixture.insert("first", 1, false);
            fixture.insert("second", 1, false);
            fixture.authenticator.execute(() -> {
                Assert.assertTrue(fixture.table.currentSnapshot().dataManifests(fixture.table.io()).size() > 1);
                // Cached bytes would hide a parallel manifest read under the wrong identity.
                ManifestFiles.dropCache(fixture.table.io());
                IcebergAuthenticatedFileIO.dropCache(fixture.table.io());
                return null;
            });
            fixture.insert(null, 0, true);
            Assert.assertTrue(fixture.files().isEmpty());
        }
    }

    @Test
    public void testRetainedAuthenticatorSurvivesCurrentCatalogChange() throws Exception {
        try (CatalogFixture fixture = new CatalogFixture()) {
            IcebergTransaction transaction = fixture.beginInsert(false);
            Mockito.when(fixture.ops.getExecutionAuthenticator())
                    .thenThrow(new IllegalStateException("Current catalog authentication changed"));
            fixture.finishInsert(transaction, "retained", 1);
            Assert.assertEquals("1", fixture.table.currentSnapshot().summary().get("total-records"));
        }
    }

    @Test
    public void testRewriteUsesAuthenticatedManifestWriter() throws Exception {
        try (CatalogFixture fixture = new CatalogFixture()) {
            fixture.insert("first", 1, false);
            List<DataFile> original = fixture.files();
            IcebergTransaction transaction = new IcebergTransaction(fixture.ops);
            try (MockedStatic<IcebergUtils> utils = fixture.writableTable()) {
                transaction.beginRewrite(fixture.target, fixture.table);
            }
            transaction.updateRewriteFiles(original);
            transaction.updateIcebergCommitData(Collections.singletonList(fixture.commitData("rewritten", 1)));
            transaction.finishRewrite();
            transaction.commit();
            fixture.authenticator.execute(fixture.table::refresh);
            List<DataFile> files = fixture.files();
            Assert.assertEquals(1, files.size());
            Assert.assertTrue(files.get(0).path().toString().endsWith("/rewritten.parquet"));
        }
    }

    @Test
    public void testConcurrentCatalogsKeepSeparateIdentities() throws Exception {
        ExecutorService writers = Executors.newFixedThreadPool(2);
        try {
            Callable<Long> write = () -> {
                try (CatalogFixture fixture = new CatalogFixture()) {
                    for (int i = 0; i < 3; i++) {
                        fixture.insert("batch-" + i, 1, false);
                    }
                    return fixture.files().stream().mapToLong(DataFile::recordCount).sum();
                }
            };
            Future<Long> first = writers.submit(write);
            Future<Long> second = writers.submit(write);
            Assert.assertEquals(Long.valueOf(3), first.get(60, TimeUnit.SECONDS));
            Assert.assertEquals(Long.valueOf(3), second.get(60, TimeUnit.SECONDS));
        } finally {
            writers.shutdownNow();
            Assert.assertTrue(writers.awaitTermination(20, TimeUnit.SECONDS));
        }
    }

    private final class CatalogFixture implements AutoCloseable {
        private final ExecutionAuthenticator authenticator;
        private final HadoopCatalog catalog;
        private final Table table;
        private final IcebergMetadataOps ops;
        private final IcebergExternalTable target = Mockito.mock(IcebergExternalTable.class);
        private final IcebergRuntimeContext context;
        private final ThreadPoolExecutor scanPool;

        private CatalogFixture() throws Exception {
            String user = "catalog_" + UUID.randomUUID().toString().replace("-", "");
            authenticator = authenticator(user);
            Configuration conf = new Configuration();
            conf.setClass("fs.file.impl", IdentityCheckingFileSystem.class, org.apache.hadoop.fs.FileSystem.class);
            conf.setBoolean("fs.file.impl.disable.cache", true);
            conf.set(EXPECTED_USER, user);
            String warehouse = temporaryFolder.newFolder(UUID.randomUUID().toString()).toURI().toString();
            catalog = new HadoopCatalog();
            catalog.setConf(conf);
            catalog.initialize("catalog", ImmutableMap.of(CatalogProperties.WAREHOUSE_LOCATION, warehouse,
                    CatalogProperties.IO_MANIFEST_CACHE_ENABLED, "true"));
            try {
                table = authenticator.execute(() -> catalog.createTable(TableIdentifier.of("db", "events"),
                        new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                        PartitionSpec.unpartitioned()));
            } catch (Exception failure) {
                catalog.close();
                throw failure;
            }
            scanPool = ThreadPoolManager.newDaemonFixedThreadPoolWithPreAuth(
                    2, 16, "iceberg-authenticated-scan-test", false, authenticator);
            ops = Mockito.mock(IcebergMetadataOps.class);
            Mockito.when(ops.getExecutionAuthenticator()).thenReturn(authenticator);
            Mockito.when(ops.getThreadPoolWithPreAuth()).thenReturn(scanPool);
            @SuppressWarnings("unchecked")
            MetaCacheEntry<IcebergManifestEntryKey, ManifestCacheValue> manifestEntry =
                    Mockito.mock(MetaCacheEntry.class);
            context = new IcebergRuntimeContext(authenticator, ops, scanPool, manifestEntry,
                    null, Collections.emptyMap());
        }

        private MockedStatic<IcebergUtils> writableTable() {
            MockedStatic<IcebergUtils> utils = Mockito.mockStatic(IcebergUtils.class);
            utils.when(() -> IcebergUtils.acquireWritableIcebergTable(target, ops))
                    .thenAnswer(invocation -> new IcebergExternalMetaCache.WritableTableLease(
                            table, ops, context, false, false, () -> { }));
            return utils;
        }

        private IcebergTransaction beginInsert(boolean overwrite) throws Exception {
            IcebergTransaction transaction = new IcebergTransaction(ops);
            IcebergInsertCommandContext insert = new IcebergInsertCommandContext();
            insert.setOverwrite(overwrite);
            try (MockedStatic<IcebergUtils> utils = writableTable()) {
                // Dynamic empty overwrite plans existing manifests; static overwrite uses a row filter.
                transaction.beginInsert(target, table, overwrite ? Optional.of(insert) : Optional.empty(),
                        SessionVariable.ICEBERG_PARTITION_OVERWRITE_MODE_DYNAMIC);
            }
            return transaction;
        }

        private TIcebergCommitData commitData(String name, long records) {
            // DataFile descriptors exercise FE manifest commits without claiming Parquet row-read coverage.
            return new TIcebergCommitData().setFilePath(table.location() + "/data/" + name + ".parquet")
                    .setFileContent(TFileContent.DATA).setRowCount(records).setFileSize(1);
        }

        private void finishInsert(IcebergTransaction transaction, String name, long records) throws Exception {
            if (name != null) {
                transaction.updateIcebergCommitData(Collections.singletonList(commitData(name, records)));
            }
            transaction.finishInsert(NameMapping.createForTest("db", "events"));
            transaction.commit();
            authenticator.execute(table::refresh);
        }

        private void insert(String name, long records, boolean overwrite) throws Exception {
            finishInsert(beginInsert(overwrite), name, records);
        }

        private List<DataFile> files() throws Exception {
            return authenticator.execute(() -> {
                List<DataFile> result = new ArrayList<>();
                try (CloseableIterable<FileScanTask> tasks = table.newScan().planWith(scanPool).planFiles()) {
                    tasks.forEach(task -> result.add(task.file()));
                }
                return result;
            });
        }

        @Override
        public void close() throws Exception {
            try {
                ManifestFiles.dropCache(table.io());
                IcebergAuthenticatedFileIO.dropCache(table.io());
                catalog.close();
            } finally {
                scanPool.shutdownNow();
                Assert.assertTrue(scanPool.awaitTermination(20, TimeUnit.SECONDS));
            }
        }
    }

    private static ExecutionAuthenticator authenticator(String user) {
        UserGroupInformation ugi = UserGroupInformation.createRemoteUser(user);
        return new ExecutionAuthenticator() {
            @Override
            public <T> T execute(Callable<T> task) throws Exception {
                return ugi.doAs((PrivilegedExceptionAction<T>) task::call);
            }

            @Override
            public void execute(Runnable task) throws Exception {
                ugi.doAs((PrivilegedExceptionAction<Void>) () -> {
                    task.run();
                    return null;
                });
            }
        };
    }

    public static class IdentityCheckingFileSystem extends RawLocalFileSystem {
        private String clientUser;

        @Override
        public void initialize(URI uri, Configuration conf) throws IOException {
            super.initialize(uri, conf);
            // HDFS binds its RPC client to the UGI selected when the FileSystem is obtained.
            clientUser = UserGroupInformation.getCurrentUser().getShortUserName();
        }

        @Override
        public FSDataInputStream open(Path path, int bufferSize) throws IOException {
            if (!getConf().get(EXPECTED_USER).equals(clientUser)) {
                throw new AccessControlException("FileSystem reader has the wrong catalog identity: " + clientUser);
            }
            return super.open(path, bufferSize);
        }

        @Override
        public FSDataOutputStream create(Path path, boolean overwrite,
                int bufferSize, short replication, long blockSize, Progressable progress) throws IOException {
            if (!getConf().get(EXPECTED_USER).equals(clientUser)) {
                throw new AccessControlException("FileSystem client has the wrong catalog identity: " + clientUser);
            }
            if (path.getName().matches(".*-m[0-9]+\\.avro")) {
                MANIFEST_THREADS.add(Thread.currentThread().getName());
            }
            return super.create(path, overwrite, bufferSize, replication, blockSize, progress);
        }
    }
}
