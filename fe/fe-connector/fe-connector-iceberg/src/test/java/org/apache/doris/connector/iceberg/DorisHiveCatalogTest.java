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

import org.apache.doris.connector.spi.ConnectorStorageContext;
import org.apache.doris.connector.spi.ResolvedStorage;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopInputFile;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

class DorisHiveCatalogTest {

    @Test
    void selectsFileIOBeforeLoadingTableAndIsolatesManifestReads(@TempDir Path dir) throws Exception {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        TableMetadata table = TableMetadata.newTableMetadata(schema, PartitionSpec.unpartitioned(),
                dir.toUri().toString(), Map.of());
        String metadata = Files.writeString(dir.resolve("v1.metadata.json"), TableMetadataParser.toJson(table))
                .toUri().toString();
        String manifest = Files.writeString(dir.resolve("manifest.avro"), "a").toUri().toString();
        Configuration conf = new Configuration(false);
        Map<String, String> old = Map.of("fs.s3a.session.token", "old", "fs.s3a.endpoint", "old-endpoint");
        old.forEach(conf::set);
        conf.set("dfs.nameservices", "shared");
        ConnectorStorageContext storage = new ConnectorStorageContext() {
            @Override
            public boolean hasMultipleObjectStores() {
                return true;
            }

            @Override
            public Optional<ResolvedStorage> resolveStorage(String location) {
                String binding = location.equals(metadata) ? "OSS" : "COS";
                return Optional.of(new ResolvedStorage(binding, location, Map.of("fs.s3a.endpoint", binding),
                        Map.of(), path -> path));
            }
        };
        Map<String, String> options = new HashMap<>();
        options.put(CatalogProperties.CATALOG_IMPL, DorisHiveCatalog.class.getName());
        options.put(CatalogProperties.WAREHOUSE_LOCATION, dir.toUri().toString());
        Configuration inputConf = LocationAwareFileIO.configure("hms", options, conf, storage, old,
                Map.of("fs.s3a.connection.maximum", "42"));
        try (DorisHiveCatalog catalog = (DorisHiveCatalog) DorisHiveCatalog.build("mixed", options, inputConf)) {
            FileIO io = catalog.newTableOps(TableIdentifier.of("db", "t")).io();
            HadoopInputFile first = (HadoopInputFile) io.newInputFile(metadata);
            HadoopInputFile second = (HadoopInputFile) io.newInputFile(manifest, 1L);
            Assertions.assertEquals("OSS", first.getConf().get("fs.s3a.endpoint"));
            Assertions.assertEquals("COS", second.getConf().get("fs.s3a.endpoint"));
            Assertions.assertEquals("42", second.getConf().get("fs.s3a.connection.maximum"));
            Assertions.assertEquals("shared", second.getConf().get("dfs.nameservices"));
            Assertions.assertNull(second.getConf().get("fs.s3a.session.token"));
            Assertions.assertEquals("old", conf.get("fs.s3a.session.token"));
            Assertions.assertEquals(table.uuid(), TableMetadataParser.read(io, metadata).uuid());
            Assertions.assertSame(first.getConf(), ((HadoopInputFile) io.newInputFile(metadata)).getConf());
        }
        options.put(CatalogProperties.FILE_IO_IMPL, TrackingFileIO.class.getName());
        Assertions.assertSame(conf, LocationAwareFileIO.configure("hms", options, conf, storage, old, Map.of()));
        try (DorisHiveCatalog catalog = (DorisHiveCatalog) DorisHiveCatalog.build("custom", options, conf)) {
            Assertions.assertInstanceOf(TrackingFileIO.class, catalog.newTableOps(TableIdentifier.of("db", "t")).io());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"hadoop", "jdbc", "rest"})
    void sdkRoutesStaticInputsAndKeepsRestVending(String flavor, @TempDir Path dir) throws Exception {
        RecordingConnectorContext storage = new RecordingConnectorContext();
        String location = Files.writeString(dir.resolve("manifest.avro"), "a").toUri().toString();
        storage.resolvedStorage = new ResolvedStorage("COS", location,
                Map.of("fs.s3a.endpoint", "cos"), Map.of(), path -> path);
        Configuration conf = new Configuration(false);
        Map<String, String> options = new HashMap<>();
        Configuration input = LocationAwareFileIO.configure(flavor, options, conf, storage, Map.of(), Map.of());
        try (FileIO io = CatalogUtil.loadFileIO(options.get(CatalogProperties.FILE_IO_IMPL), options, input)) {
            HadoopInputFile file = (HadoopInputFile) io.newInputFile(location, 1L);
            Assertions.assertEquals("cos", file.getConf().get("fs.s3a.endpoint"));
            Assertions.assertEquals(location, storage.resolvedLocation);
        }
        Map<String, String> dynamic = new HashMap<>();
        Assertions.assertSame(conf, LocationAwareFileIO.configure("rest", dynamic, conf, storage, Map.of(),
                Map.of("iceberg.catalog.type", "rest", "iceberg.rest.vended-credentials-enabled", "true")));
        Assertions.assertFalse(dynamic.containsKey(CatalogProperties.FILE_IO_IMPL));
    }

    @Test
    void closesOwnedFileIOOnceAcrossRepeatedRetirement() throws Exception {
        DorisHiveCatalog catalog = new DorisHiveCatalog();
        RecordingFileIO fileIO = new RecordingFileIO();
        Field ownedFileIO = DorisHiveCatalog.class.getDeclaredField("ownedFileIO");
        ownedFileIO.setAccessible(true);
        ownedFileIO.set(catalog, fileIO);

        catalog.close();
        catalog.close();

        Assertions.assertEquals(1, fileIO.closeCount);
    }

    // HiveCatalog#initialize creates the FileIO before the client pool, and an unknown cache key element fails the
    // client pool after that.
    @Test
    void closesFileIOWhenHiveClientPoolInitializationFails() {
        TrackingFileIO.CLOSE_COUNT.set(0);
        Map<String, String> properties = new HashMap<>();
        properties.put(CatalogProperties.FILE_IO_IMPL, TrackingFileIO.class.getName());
        properties.put(CatalogProperties.CLIENT_POOL_CACHE_KEYS, "invalid-key-element");
        DorisHiveCatalog catalog = new DorisHiveCatalog();

        Assertions.assertThrows(IllegalArgumentException.class, () -> catalog.initialize("test", properties));

        Assertions.assertEquals(1, TrackingFileIO.CLOSE_COUNT.get());
    }

    /** Loaded by HiveCatalog through {@code io-impl}, so it is public and counts its closes statically. */
    public static class TrackingFileIO implements FileIO {
        private static final AtomicInteger CLOSE_COUNT = new AtomicInteger();

        @Override
        public InputFile newInputFile(String path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public OutputFile newOutputFile(String path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteFile(String path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
            CLOSE_COUNT.incrementAndGet();
        }
    }

    private static final class RecordingFileIO implements FileIO {
        private int closeCount;

        @Override
        public InputFile newInputFile(String path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public OutputFile newOutputFile(String path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void deleteFile(String path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
            closeCount++;
        }
    }
}
