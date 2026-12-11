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

package org.apache.doris.datasource.paimon;

import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.common.security.authentication.HadoopAuthenticator;

import org.apache.commons.lang3.SerializationUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.hadoop.HadoopFileIO;
import org.apache.paimon.hive.pool.CachedClientPool;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.security.PrivilegedExceptionAction;
import java.util.concurrent.atomic.AtomicBoolean;

public class PaimonHmsReadCatalogTest {
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void testReadLeavesExplicitAndDefaultWarehousesUntouched() throws Exception {
        HiveConf conf = new HiveConf();
        File defaultWarehouse = new File(folder.getRoot(), "default");
        File explicitWarehouse = new File(folder.getRoot(), "explicit");
        conf.setVar(HiveConf.ConfVars.METASTOREWAREHOUSE, defaultWarehouse.toURI().toString());
        Options options = new Options();
        try (PaimonHmsReadCatalog first = PaimonHmsReadCatalog.create(options, conf, conf, null)) {
            Assert.assertEquals(new Path(defaultWarehouse.toURI()).toString(), first.warehouse());
            Assert.assertFalse(defaultWarehouse.exists());
        }
        options.set(CatalogOptions.WAREHOUSE, explicitWarehouse.toURI().toString());
        try (PaimonHmsReadCatalog second = PaimonHmsReadCatalog.create(options, conf, conf, null)) {
            Assert.assertEquals(new Path(explicitWarehouse.toURI()).toString(), second.warehouse());
            Assert.assertFalse(explicitWarehouse.exists());
        }
    }

    @Test
    public void testRefreshUsesFreshThriftPoolEvenForSameUserAndUri() throws Exception {
        HiveConf conf = new HiveConf();
        conf.setBoolean("hive.metastore.sasl.enabled", true);
        Options options = new Options();
        options.set(CatalogOptions.URI, "thrift://localhost:9083");
        options.set(CatalogOptions.WAREHOUSE, folder.getRoot().toURI().toString());
        try (PaimonHmsReadCatalog first = PaimonHmsReadCatalog.create(options, conf, conf, null);
                PaimonHmsReadCatalog second = PaimonHmsReadCatalog.create(options, conf, conf, null)) {
            CachedClientPool firstClient = Deencapsulation.invoke(first, "clients");
            CachedClientPool secondClient = Deencapsulation.invoke(second, "clients");
            Assert.assertSame(firstClient, Deencapsulation.invoke(first, "clients"));
            Assert.assertNotEquals(Deencapsulation.getField(firstClient, "key"),
                    Deencapsulation.getField(secondClient, "key"));
        }
    }

    @Test
    public void testStorageIdentityDuringHmsLookupAndSnapshotLoading() throws Exception {
        HiveConf conf = new HiveConf();
        Configuration storage = new Configuration(false);
        storage.setClass("fs.hdfs.impl", IdentityFileSystem.class, org.apache.hadoop.fs.FileSystem.class);
        storage.setBoolean("fs.hdfs.impl.disable.cache", true);
        Options options = new Options();
        options.set(CatalogOptions.WAREHOUSE, folder.getRoot().toURI().toString());
        UserGroupInformation reader = UserGroupInformation.createRemoteUser("storage-reader");
        HadoopAuthenticator auth = () -> reader;
        try (PaimonHmsReadCatalog catalog = PaimonHmsReadCatalog.create(options, conf, storage, auth)) {
            Path path = new Path("hdfs://namenode/table");
            FileIO io = catalog.fileIO(path);
            UserGroupInformation metastore = UserGroupInformation.createRemoteUser("metastore-reader");
            metastore.doAs((PrivilegedExceptionAction<Void>) () -> {
                IOException e = Assert.assertThrows(IOException.class, () -> io.exists(path));
                Assert.assertEquals("storage-reader", e.getMessage());
                return null;
            });
            FileStoreTable table = Mockito.mock(FileStoreTable.class);
            Mockito.when(table.fileIO()).thenReturn(io);
            ExecutionAuthenticator fallback = new ExecutionAuthenticator() { };
            Assert.assertEquals(reader, PaimonHmsReadCatalog.fileAuthenticator(table, fallback)
                    .execute(UserGroupInformation::getCurrentUser));
            Assert.assertEquals(HadoopFileIO.class, SerializationUtils.clone(io).getClass());
            Mockito.when(table.fileIO()).thenReturn(catalog.fileIO(new Path(folder.getRoot().toURI())));
            Assert.assertSame(fallback, PaimonHmsReadCatalog.fileAuthenticator(table, fallback));
        }
    }

    @Test
    public void testCachedFilesystemReadsStillRefreshCredentials() throws Exception {
        HiveConf conf = new HiveConf();
        Configuration storage = new Configuration(false);
        storage.setClass("fs.hdfs.impl", CachedFileSystem.class, org.apache.hadoop.fs.FileSystem.class);
        storage.setBoolean("fs.hdfs.impl.disable.cache", true);
        Options options = new Options();
        options.set(CatalogOptions.WAREHOUSE, folder.getRoot().toURI().toString());
        UserGroupInformation reader = UserGroupInformation.createRemoteUser("storage-reader");
        AtomicBoolean expired = new AtomicBoolean(false);
        HadoopAuthenticator authenticator = () -> {
            if (expired.get()) {
                throw new IOException("expired storage credentials");
            }
            return reader;
        };
        try (PaimonHmsReadCatalog catalog = PaimonHmsReadCatalog.create(options, conf, storage, authenticator)) {
            Path path = new Path("hdfs://namenode/table");
            FileIO io = catalog.fileIO(path);
            Assert.assertTrue(io.exists(path));
            expired.set(true);
            Assert.assertEquals("expired storage credentials",
                    Assert.assertThrows(IOException.class, () -> io.exists(path)).getMessage());
        }
    }

    public static final class CachedFileSystem extends RawLocalFileSystem {
        @Override
        public void initialize(URI name, Configuration conf) {
        }

        @Override
        public boolean exists(org.apache.hadoop.fs.Path path) {
            return true;
        }
    }

    public static final class IdentityFileSystem extends RawLocalFileSystem {
        @Override
        public void initialize(URI name, Configuration conf) throws IOException {
            // Stop before any network or disk access, at the point Hadoop binds the filesystem identity.
            throw new IOException(UserGroupInformation.getCurrentUser().getShortUserName());
        }
    }
}
