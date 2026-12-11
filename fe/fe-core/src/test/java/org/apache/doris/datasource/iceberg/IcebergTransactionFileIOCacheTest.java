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

import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.datasource.property.metastore.IcebergRestProperties;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.ManifestWriter;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.apache.iceberg.types.Types;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;

public class IcebergTransactionFileIOCacheTest {
    private static final AtomicInteger MANIFEST_OPENS = new AtomicInteger();

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void testTransactionsReuseAuthenticatedManifestCacheAndInvalidateTogether() throws Exception {
        MANIFEST_OPENS.set(0);
        Configuration conf = new Configuration();
        conf.setClass("fs.file.impl", CountingFileSystem.class, org.apache.hadoop.fs.FileSystem.class);
        conf.setBoolean("fs.file.impl.disable.cache", true);
        HadoopFileIO rawIO = new HadoopFileIO(conf);
        rawIO.initialize(Collections.singletonMap(CatalogProperties.IO_MANIFEST_CACHE_ENABLED, "true"));
        String location = temporaryFolder.newFolder("table").toURI().toString();
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.unpartitioned();
        TableMetadata metadata = TableMetadata.newTableMetadata(schema, spec, location, Collections.emptyMap());
        Table table = new BaseTable(new StaticTableOperations(metadata, rawIO), "events");
        ExecutionAuthenticator authenticator = new ExecutionAuthenticator() { };
        FileIO firstIO = transaction(table, authenticator).newWriteTransaction().table().io();
        FileIO secondIO = transaction(table, authenticator).newWriteTransaction().table().io();
        Assert.assertSame("The SDK cache must be shared by writes with the same raw IO and retained identity",
                firstIO, secondIO);
        Assert.assertSame("Cached read tables must retain their original serializable FileIO", rawIO, table.io());
        Assert.assertNotSame(firstIO,
                transaction(table, new ExecutionAuthenticator() { }).newWriteTransaction().table().io());

        ManifestWriter<DataFile> writer = ManifestFiles.write(2, spec,
                firstIO.newOutputFile(location + "/cache.avro"), 1L);
        try (ManifestWriter<DataFile> ignored = writer) {
            writer.add(DataFiles.builder(spec).withPath(location + "/data.parquet")
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(1).withRecordCount(1).build());
        }
        ManifestFile manifest = writer.toManifestFile();
        readManifest(manifest, firstIO);
        int openedAfterFirstRead = MANIFEST_OPENS.get();
        Assert.assertTrue(openedAfterFirstRead > 0);
        readManifest(manifest, secondIO);
        Assert.assertEquals("The second write must reuse the first write's manifest bytes",
                openedAfterFirstRead, MANIFEST_OPENS.get());

        IcebergExternalMetaCache cache = Mockito.mock(IcebergExternalMetaCache.class);
        Method drop = IcebergExternalMetaCache.class.getDeclaredMethod("dropManifestFileIoCache", FileIO.class);
        drop.setAccessible(true);
        drop.invoke(cache, rawIO);
        readManifest(manifest, secondIO);
        Assert.assertTrue("Invalidating the raw IO must also drop its authenticated cache",
                MANIFEST_OPENS.get() > openedAfterFirstRead);
        Assert.assertSame(firstIO, transaction(table, authenticator).newWriteTransaction().table().io());
    }

    @Test
    public void testNoAuthenticationKeepsTheReadManifestCache() throws Exception {
        MANIFEST_OPENS.set(0);
        Configuration conf = new Configuration();
        conf.setClass("fs.file.impl", CountingFileSystem.class, org.apache.hadoop.fs.FileSystem.class);
        conf.setBoolean("fs.file.impl.disable.cache", true);
        HadoopFileIO rawIO = new HadoopFileIO(conf);
        rawIO.initialize(Collections.singletonMap(CatalogProperties.IO_MANIFEST_CACHE_ENABLED, "true"));
        String location = temporaryFolder.newFolder("no-auth").toURI().toString();
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        PartitionSpec spec = PartitionSpec.unpartitioned();
        TableMetadata metadata = TableMetadata.newTableMetadata(schema, spec, location, Collections.emptyMap());
        Table table = new BaseTable(new StaticTableOperations(metadata, rawIO), "events");
        ManifestWriter<DataFile> writer = ManifestFiles.write(2, spec,
                rawIO.newOutputFile(location + "/cache.avro"), 1L);
        try (ManifestWriter<DataFile> ignored = writer) {
            writer.add(DataFiles.builder(spec).withPath(location + "/data.parquet")
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(1).withRecordCount(1).build());
        }
        ManifestFile manifest = writer.toManifestFile();
        readManifest(manifest, rawIO);
        int openedAfterRead = MANIFEST_OPENS.get();
        Assert.assertTrue(openedAfterRead > 0);
        ExecutionAuthenticator noAuthentication = new IcebergRestProperties(Collections.emptyMap()) { }
                .getExecutionAuthenticator();
        FileIO writeIO = transaction(table, noAuthentication).newWriteTransaction().table().io();
        // A catalog without authentication must not allocate a second SDK cache for the same manifest.
        readManifest(manifest, writeIO);
        Assert.assertEquals(openedAfterRead, MANIFEST_OPENS.get());
        Assert.assertSame(rawIO, writeIO);
        ManifestFiles.dropCache(rawIO);
    }

    @Test
    public void testConfiguredHadoopFileIOKeepsTypedManifestReads() throws Exception {
        CustomHadoopFileIO custom = new CustomHadoopFileIO();
        Table table = customTable(custom);
        FileIO writeIO = transaction(table, new ExecutionAuthenticator() { }).newWriteTransaction().table().io();
        ManifestWriter<DataFile> writer = ManifestFiles.write(2, table.spec(),
                custom.newOutputFile("memory://custom/manifest.avro"), 1L);
        try (ManifestWriter<DataFile> ignored = writer) {
            writer.add(DataFiles.builder(table.spec()).withPath("memory://custom/data.parquet")
                    .withFormat(FileFormat.PARQUET).withFileSizeInBytes(1).withRecordCount(1).build());
        }
        // SDK manifest readers dispatch through the descriptor overload, which a plugin may specialize.
        readManifest(writer.toManifestFile(), writeIO);
        Assert.assertEquals(1, custom.typedReads.get());
        Assert.assertSame(custom, writeIO);
    }

    @Test
    public void testConfiguredHadoopFileIOKeepsBulkDeletion() throws Exception {
        CustomHadoopFileIO custom = new CustomHadoopFileIO();
        for (String path : Arrays.asList("memory://custom/first", "memory://custom/second")) {
            custom.newOutputFile(path).create().close();
        }
        FileIO writeIO = transaction(customTable(custom), new ExecutionAuthenticator() { })
                .newWriteTransaction().table().io();
        // A plugin's bulk endpoint need not support individual deletion through Hadoop paths.
        ((SupportsBulkOperations) writeIO).deleteFiles(
                Arrays.asList("memory://custom/first", "memory://custom/second"));
        Assert.assertEquals(1, custom.bulkDeletes.get());
        Assert.assertFalse(custom.files.fileExists("memory://custom/first"));
        Assert.assertFalse(custom.files.fileExists("memory://custom/second"));
        Assert.assertSame(custom, writeIO);
    }

    private static Table customTable(FileIO fileIO) {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        TableMetadata metadata = TableMetadata.newTableMetadata(schema, PartitionSpec.unpartitioned(),
                "memory://custom/table", Collections.emptyMap());
        return new BaseTable(new StaticTableOperations(metadata, fileIO), "custom_events");
    }

    private static class CustomHadoopFileIO extends HadoopFileIO {
        private final InMemoryFileIO files = new InMemoryFileIO();
        private final AtomicInteger typedReads = new AtomicInteger();
        private final AtomicInteger bulkDeletes = new AtomicInteger();

        private CustomHadoopFileIO() {
            super(new Configuration(false));
        }

        @Override
        public InputFile newInputFile(ManifestFile file) {
            typedReads.incrementAndGet();
            return files.newInputFile(file.path());
        }

        @Override
        public InputFile newInputFile(String path) {
            throw new UnsupportedOperationException("This plugin requires a manifest descriptor");
        }

        @Override
        public InputFile newInputFile(String path, long length) {
            throw new UnsupportedOperationException("This plugin requires a manifest descriptor");
        }

        @Override
        public OutputFile newOutputFile(String path) {
            return files.newOutputFile(path);
        }

        @Override
        public void deleteFiles(Iterable<String> paths) {
            bulkDeletes.incrementAndGet();
            paths.forEach(files::deleteFile);
        }

        @Override
        public void deleteFile(String path) {
            throw new UnsupportedOperationException("This plugin requires bulk deletion");
        }
    }

    private static IcebergTransaction transaction(Table table, ExecutionAuthenticator authenticator) throws Exception {
        IcebergMetadataOps ops = Mockito.mock(IcebergMetadataOps.class);
        Mockito.when(ops.getExecutionAuthenticator()).thenReturn(authenticator);
        IcebergExternalMetaCache.WritableTableLease lease =
                Mockito.mock(IcebergExternalMetaCache.WritableTableLease.class);
        Mockito.when(lease.getAuthenticator()).thenReturn(authenticator);
        IcebergTransaction transaction = new IcebergTransaction(ops);
        FieldUtils.writeField(transaction, "table", table, true);
        FieldUtils.writeField(transaction, "writableTableLease", lease, true);
        return transaction;
    }

    private static void readManifest(ManifestFile manifest, FileIO fileIO) throws IOException {
        try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, fileIO)) {
            Assert.assertTrue(reader.iterator().hasNext());
        }
    }

    public static class CountingFileSystem extends RawLocalFileSystem {
        @Override
        public FSDataInputStream open(Path path, int bufferSize) throws IOException {
            if (path.getName().equals("cache.avro")) {
                MANIFEST_OPENS.incrementAndGet();
            }
            return super.open(path, bufferSize);
        }
    }
}
