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

package org.apache.doris.iceberg;

import org.apache.doris.connector.iceberg.IcebergV4FileIO;
import org.apache.doris.jni.spi.DorisPlugin;
import org.apache.doris.jni.spi.JniScanner;
import org.apache.doris.jni.spi.JniScannerFactory;
import org.apache.doris.jni.spi.utils.OffHeap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.NativeGcsResolvingFileIO;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.SerializationUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

/**
 * BE addresses this plugin by name and never by class name, so none of that is checked at compile
 * time: a services file naming a class that moved, or a factory renamed, compiles and then fails as
 * "plugin iceberg has no factory named ..." on the query that needed it. The names asserted here
 * are the deployment contract with the table in BE's jni_plugin_registry.h.
 *
 * <p>The scan test drives the real wire format: it plans a metadata-table scan the way FE does,
 * ships the task across as the same base64 string, and reads the rows back out of it.
 *
 * <p>What it does <em>not</em> check is whether the deployed plugin directory contains everything
 * that scan needed. Surefire puts {@code provided} dependencies on the test classpath, so this
 * whole file still passes with, say, hadoop marked provided and therefore absent from the plugin
 * directory. Only loading the deployed directory through the plugin registry - see the acceptance
 * recipe in the migration notes - can catch that.
 */
public class IcebergPluginTest {

    /**
     * A batch lives in memory BE allocates through a native method BE registers, which no plain JVM
     * can link. Off heap has a switch for exactly this, and it swaps in plain Unsafe allocation.
     */
    @BeforeAll
    public static void allocateBatchesWithoutBe() {
        OffHeap.setTesting();
    }

    private static DorisPlugin loadPlugin() {
        List<DorisPlugin> found = new ArrayList<>();
        for (DorisPlugin plugin : ServiceLoader.load(DorisPlugin.class,
                IcebergPluginTest.class.getClassLoader())) {
            found.add(plugin);
        }
        Assertions.assertEquals(1, found.size(),
                "this module must declare exactly one DorisPlugin in META-INF/services");
        return found.get(0);
    }

    @Test
    public void reconstructsConfiguredS3ClientsWithoutFeGlueClasses() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put("s3.client-factory-impl", "org.apache.doris.connector.iceberg.DorisS3FileIOAwsClientFactory");
        properties.put("client.factory", "org.apache.doris.connector.iceberg.glue.GlueAwsClientFactory");
        properties.put("s3.access-key-id", "storage-test-ak");
        properties.put("s3.secret-access-key", "storage-test-sk");
        properties.put("s3.session-token", "storage-test-token");
        properties.put("client.region", "us-west-2");
        properties.put("http-client.type", "urlconnection");
        properties.put("s3.crt.enabled", "false");
        // This module has no FE connector dependency, including the catalog's metadata factory.
        Assertions.assertThrows(ClassNotFoundException.class,
                () -> Class.forName("org.apache.doris.connector.iceberg.glue.GlueAwsClientFactory"));
        try (S3FileIO original = new S3FileIO()) {
            original.initialize(properties);
            try (S3FileIO restored = IcebergSerializationCompat.deserializeFromBase64(
                    SerializationUtil.serializeToBase64(original))) {
                var sync = restored.client().serviceClientConfiguration().credentialsProvider()
                        .resolveIdentity().join();
                var async = restored.asyncClient().serviceClientConfiguration().credentialsProvider()
                        .resolveIdentity().join();
                Assertions.assertEquals("storage-test-ak", sync.accessKeyId());
                Assertions.assertEquals("storage-test-ak", async.accessKeyId());
                Assertions.assertEquals("storage-test-token",
                        ((software.amazon.awssdk.identity.spi.AwsSessionCredentialsIdentity) sync).sessionToken());
                Assertions.assertEquals("storage-test-token",
                        ((software.amazon.awssdk.identity.spi.AwsSessionCredentialsIdentity) async).sessionToken());
            }
        }
    }

    /** The path the plugin registry takes: services file, plugin class, factory list. */
    @Test
    public void reconstructsNativeGcpFileIoAfterSerialization() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put(S3FileIOProperties.CLIENT_FACTORY,
                "org.apache.doris.connector.iceberg.GcpS3FileIOAwsClientFactory");
        properties.put("provider", "GCP");
        properties.put("s3.endpoint", "https://storage.googleapis.com");
        properties.put("s3.region", "us-central1");
        properties.put("gs.credential_provider_type", "COMPUTE_ENGINE");
        properties.put("gs.impersonation_service_account", "target@project.iam.gserviceaccount.com");
        try (S3FileIO original = new S3FileIO()) {
            original.initialize(properties);
            // Metadata tasks carry this FileIO across to BE, where the first manifest read rebuilds its client.
            String wire = SerializationUtil.serializeToBase64(original);
            try (S3FileIO restored = IcebergSerializationCompat.deserializeFromBase64(wire)) {
                Assertions.assertEquals(properties, restored.properties());
                Assertions.assertNotNull(restored.client());
                Assertions.assertEquals("s3://bucket/manifest.avro",
                        restored.newInputFile("s3://bucket/manifest.avro").location());
            }
        }
    }

    /**
     * WHY: this plugin bundles iceberg-gcp, so an upstream ResolvingFileIO deserialized here would route gs:// to
     * GCSFileIO and ignore the fs.gs.* / fs.s3a.* configuration Doris builds for GCS and the FE bound into the
     * task's Hadoop configuration. MUTATION: dropping the implFromLocation override -> GCSFileIO -> red. (The FE
     * default io-impl is guarded by IcebergCatalogFactoryTest, not here.)
     */
    @Test
    public void keepsGcsOnHadoopFileIoAfterSerialization() throws Exception {
        Configuration conf = new Configuration();
        conf.set("fs.gs.auth.type", "COMPUTE_ENGINE");
        try (NativeGcsResolvingFileIO original = new NativeGcsResolvingFileIO()) {
            original.setConf(conf);
            original.initialize(new HashMap<>());
            String wire = SerializationUtil.serializeToBase64(original);
            try (NativeGcsResolvingFileIO restored = IcebergSerializationCompat.deserializeFromBase64(wire)) {
                Assertions.assertEquals(HadoopFileIO.class, restored.ioClass("gs://bucket/manifest.avro"));
                Assertions.assertEquals(S3FileIO.class, restored.ioClass("s3://bucket/manifest.avro"));
                Assertions.assertEquals("COMPUTE_ENGINE", restored.getConf().get("fs.gs.auth.type"));
            }
        }
    }

    @Test
    public void instantiatesNativeGcsFilesystem() throws Exception {
        Configuration conf = new Configuration();
        conf.set("fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem");
        // This only checks construction. No resources are opened until initialize(), and close()
        // requires the filesystem root that initialize() sets up.
        FileSystem fs = FileSystem.getFileSystemClass("gs", conf).getDeclaredConstructor().newInstance();
        Assertions.assertEquals("com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem",
                fs.getClass().getName());
    }

    @Test
    public void isDiscoverableThroughServiceLoader() {
        Assertions.assertTrue(loadPlugin() instanceof IcebergPlugin);
    }

    /**
     * Not "reader": iceberg data files are read natively, and only the metadata tables come through
     * Java. Renaming this to match the other connectors would leave BE asking for a factory that
     * does not exist.
     */
    @Test
    public void publishesItsScannerUnderThePublishedName() {
        List<String> names = new ArrayList<>();
        for (JniScannerFactory factory : loadPlugin().getScannerFactories()) {
            names.add(factory.getName());
        }
        Assertions.assertEquals(java.util.Collections.singletonList("sys-table"), names);
    }

    /** A plugin declares only the kinds it provides; the rest stay empty rather than throwing. */
    @Test
    public void providesNeitherWritersNorUdfs() {
        Assertions.assertFalse(loadPlugin().getWriterFactories().iterator().hasNext());
        Assertions.assertFalse(loadPlugin().getUdfExecutorFactories().iterator().hasNext());
    }

    /**
     * A task's FileIO reads from wherever the table lives, so every scheme FE can hand down has to
     * resolve to an implementation inside this plugin. hadoop-common carries only file, har, http
     * and viewfs; the rest used to come from BE's system classpath, which a plugin cannot see - a
     * scan of a table on HDFS would end at "No FileSystem for scheme: hdfs".
     *
     * <p>Unlike the closure caveat in this class's javadoc, this test does bite: the artifacts it
     * asserts are compile-scope, so dropping one from the pom drops it from the test classpath too.
     * Which class serves which scheme is FE's choice - see the fe-filesystem property classes, which
     * point cosn and (in some configurations) obs at S3A rather than at a vendor filesystem.
     */
    @Test
    public void resolvesEveryFilesystemSchemeAScanCanArriveOn() throws IOException {
        Configuration conf = new Configuration();
        Map<String, String> expected = new HashMap<>();
        expected.put("hdfs", "org.apache.hadoop.hdfs.DistributedFileSystem");
        expected.put("webhdfs", "org.apache.hadoop.hdfs.web.WebHdfsFileSystem");
        expected.put("s3a", "org.apache.hadoop.fs.s3a.S3AFileSystem");
        expected.put("gs", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem");
        expected.put("obs", "org.apache.hadoop.fs.obs.OBSFileSystem");
        expected.put("abfs", "org.apache.hadoop.fs.azurebfs.AzureBlobFileSystem");
        expected.put("wasb", "org.apache.hadoop.fs.azure.NativeAzureFileSystem");
        expected.put("file", "org.apache.hadoop.fs.LocalFileSystem");
        for (Map.Entry<String, String> scheme : expected.entrySet()) {
            Assertions.assertEquals(scheme.getValue(),
                    FileSystem.getFileSystemClass(scheme.getKey(), conf).getName(),
                    scheme.getKey() + ":// must resolve inside the plugin");
        }
    }

    /**
     * The {@code FileSystem} class in this plugin is the Doris-patched one from hadoop-deps, not
     * hadoop-common's. FE tags every storage map it sends with a per-scheme credential fingerprint
     * ({@code doris.fs.cache.key.<scheme>}) and relies on the cache key honouring it; the vanilla
     * class ignores the property, and since every simple-auth scan in this plugin runs under one
     * UGI per {@code hadoop.username}, two catalogs reaching the same {@code scheme://authority}
     * with different credentials or namenode addresses would then share one cached filesystem.
     *
     * <p>Surefire orders the classpath as the pom declares the dependencies, which is why
     * hadoop-deps is declared ahead of hadoop-common there; in the deployed plugin directory the
     * jar's {@code Doris-Shadows-Classes} manifest entry does the same job. On the vanilla class the
     * first assertion fails: both lookups hit one entry keyed on (scheme, authority, UGI).
     */
    @Test
    public void keysTheFilesystemCacheByTheFingerprintFeSends() throws IOException {
        URI uri = URI.create("file:///");
        FileSystem catalogA = FileSystem.get(uri, withFingerprint("catalog-a"));
        FileSystem catalogB = FileSystem.get(uri, withFingerprint("catalog-b"));
        Assertions.assertNotSame(catalogA, catalogB,
                "two fingerprints must key two cache entries - this plugin is running on hadoop-common's "
                        + "FileSystem, not hadoop-deps' patched copy");
        Assertions.assertSame(catalogA, FileSystem.get(uri, withFingerprint("catalog-a")),
                "the same fingerprint keys the same entry, so the cache still caches");
    }

    private static Configuration withFingerprint(String fingerprint) {
        Configuration conf = new Configuration();
        conf.set("doris.fs.cache.key.file", fingerprint);
        return conf;
    }

    /**
     * End to end over the real wire format: FE serializes an iceberg FileScanTask to base64 and BE
     * hands it back as the {@code serialized_split} parameter. Everything the plugin needs to turn
     * that string into rows - iceberg-core, its avro manifest reader, hadoop for the FileIO the task
     * carries - has to be inside the plugin directory, which is what this asserts by doing it.
     */
    @Test
    public void scansAMetadataTableFromASerializedTask(@TempDir Path warehouse) throws IOException {
        assertScansOneTask(warehouse, MetadataTableType.SNAPSHOTS, "snapshot_id");
    }

    /**
     * The {@code $files} family is the shape that carries a FileIO across: BaseFilesTable.ManifestReadTask
     * keeps {@code table.io()} and reads the manifest through it on this side, so unlike a StaticDataTask it
     * resolves the FileIO class the catalog was configured with. A REST catalog that names
     * {@code io-impl=GCSFileIO} ships that class, whose closure is asserted by IcebergSerializationCompatTest;
     * the FileIO here is hadoop's, because a real GCS table needs credentials no unit test has.
     */
    @Test
    public void scansAFilesMetadataTableFromASerializedTask(@TempDir Path warehouse) throws IOException {
        assertScansOneTask(warehouse, MetadataTableType.FILES, "record_count");
    }

    /**
     * WHY: every GCS-bound catalog whose FE default FileIO is pinned ships {@code NativeGcsResolvingFileIO} inside
     * its {@code $files} tasks, so this plugin must deserialize that class and read the manifest through it.
     * MUTATION: dropping NativeGcsResolvingFileIO (fe-iceberg-common) from the plugin -> ClassNotFoundException
     * -> red.
     */
    @Test
    public void scansAFilesMetadataTableThroughNativeGcsResolvingFileIo(@TempDir Path warehouse) throws IOException {
        Map<String, String> properties = new HashMap<>();
        properties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toUri().toString());
        properties.put(CatalogProperties.FILE_IO_IMPL, NativeGcsResolvingFileIO.class.getName());
        HadoopCatalog catalog = new HadoopCatalog();
        catalog.setConf(new Configuration());
        catalog.initialize("native_gcs", properties);
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        Table table = catalog.createTable(TableIdentifier.of("db", "t"), schema, PartitionSpec.unpartitioned());
        Assertions.assertInstanceOf(NativeGcsResolvingFileIO.class, table.io());
        assertScansOneTask(planOneMetadataTask(table, warehouse, MetadataTableType.FILES, "record_count"),
                MetadataTableType.FILES, "record_count");
    }

    private static void assertScansOneTask(Path warehouse, MetadataTableType type, String projectedColumn)
            throws IOException {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        Table table = new HadoopTables(new Configuration())
                .create(schema, PartitionSpec.unpartitioned(), warehouse.resolve("t").toString());
        assertScansOneTask(planOneMetadataTask(table, warehouse, type, projectedColumn), type, projectedColumn);
    }

    private static void assertScansOneTask(String serializedSplit, MetadataTableType type, String projectedColumn)
            throws IOException {
        Map<String, String> params = new HashMap<>();
        params.put("serialized_split", serializedSplit);
        params.put("required_fields", projectedColumn);
        params.put("required_types", "bigint");
        params.put("time_zone", "UTC");

        JniScanner scanner = loadPlugin().getScannerFactories().iterator().next().create(16, params);
        scanner.open();
        try {
            Assertions.assertNotEquals(0, scanner.getNextBatchMeta(), "the one " + type + " row");
            Assertions.assertEquals(1, scanner.getTable().getNumRows());
            scanner.releaseTable();
            Assertions.assertEquals(0, scanner.getNextBatchMeta(), "0 means end of stream");
        } finally {
            scanner.close();
        }
    }

    @Test
    public void scansV4FilesFromASerializedTask(@TempDir Path warehouse) throws IOException {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
        Table table = new HadoopTables(new Configuration()).create(schema, PartitionSpec.unpartitioned(),
                Map.of(TableProperties.FORMAT_VERSION, "4"), warehouse.resolve("v4").toUri().toString());
        table.newFastAppend().appendFile(DataFiles.builder(table.spec())
                .withPath("data/first.parquet").withFileSizeInBytes(100).withRecordCount(7).build()).commit();
        Table files = MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.FILES);
        TableScan scan = files.newScan().select("record_count");
        try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
            int totalRows = 0;
            for (FileScanTask task : tasks) {
                Map<String, String> params = new HashMap<>();
                params.put("serialized_split", SerializationUtil.serializeToBase64(task));
                params.put("required_fields", "record_count");
                params.put("required_types", "bigint");
                params.put("time_zone", "UTC");
                JniScanner scanner = loadPlugin().getScannerFactories().iterator().next().create(16, params);
                scanner.open();
                try {
                    Assertions.assertNotEquals(0, scanner.getNextBatchMeta());
                    Assertions.assertEquals(7L, scanner.getTable().getColumn(0).getLong(0));
                    totalRows += scanner.getTable().getNumRows();
                    scanner.releaseTable();
                    Assertions.assertEquals(0, scanner.getNextBatchMeta());
                } finally {
                    scanner.close();
                }
            }
            Assertions.assertEquals(1, totalRows, "the Parquet manifest must be opened after deserialization");
        }
    }

    @Test
    public void scansBoundV4ManifestWithoutMetadataJson(@TempDir Path warehouse) throws IOException {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("metadata", Map.of(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toUri().toString()));
        catalog.createNamespace(Namespace.of("db"));
        Table table = catalog.createTable(TableIdentifier.of("db", "table"),
                new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                PartitionSpec.unpartitioned(), Map.of(TableProperties.FORMAT_VERSION, "4",
                        TableProperties.WRITE_METADATA_LOCATION, warehouse.resolve("metadata").toString()));
        table.newFastAppend().appendFile(DataFiles.builder(table.spec())
                .withPath("data/first.parquet").withFileSizeInBytes(100).withRecordCount(7).build()).commit();
        TableMetadata metadata = ((BaseTable) table).operations().current();
        ManifestFile manifest = table.currentSnapshot().dataManifests(table.io()).get(0);
        Assertions.assertTrue(manifest.path().startsWith("/"));
        IcebergV4FileIO io = new IcebergV4FileIO(table.io(), table.location(), metadata).forManifest(manifest);
        Table bound = new BaseTable(new StaticTableOperations(metadata, io), table.name());
        Table files = MetadataTableUtils.createMetadataTableInstance(bound, MetadataTableType.FILES);
        int totalRows = 0;
        try (CloseableIterable<FileScanTask> tasks = files.newScan().select("record_count").planFiles()) {
            for (FileScanTask task : tasks) {
                // Remove the JSON before serialization so even an in-memory delegate cannot carry it to BE.
                table.io().deleteFile(metadata.metadataFileLocation());
                Map<String, String> params = Map.of("serialized_split", SerializationUtil.serializeToBase64(task),
                        "required_fields", "record_count", "required_types", "bigint", "time_zone", "UTC");
                JniScanner scanner = loadPlugin().getScannerFactories().iterator().next().create(16, params);
                scanner.open();
                try {
                    Assertions.assertNotEquals(0, scanner.getNextBatchMeta());
                    Assertions.assertEquals(7L, scanner.getTable().getColumn(0).getLong(0));
                    totalRows += scanner.getTable().getNumRows();
                    scanner.releaseTable();
                    Assertions.assertEquals(0, scanner.getNextBatchMeta());
                } finally {
                    scanner.close();
                }
            }
        }
        Assertions.assertEquals(1, totalRows);
    }

    /**
     * Appends one file to {@code table} and plans one row of its {@code type} metadata table the way
     * IcebergScanPlanProvider.doPlanSystemTableScan does, down to projecting the scan to exactly the
     * requested column - the projection the scanner's positional row reads depend on.
     */
    private static String planOneMetadataTask(Table table, Path warehouse, MetadataTableType type,
            String projectedColumn) throws IOException {
        table.newAppend()
                .appendFile(DataFiles.builder(PartitionSpec.unpartitioned())
                        .withPath(warehouse.resolve("t/data/f.parquet").toString())
                        .withFileSizeInBytes(10)
                        .withRecordCount(1)
                        .build())
                .commit();

        Table metadata = MetadataTableUtils.createMetadataTableInstance(table, type);
        TableScan scan = metadata.newScan()
                .project(new Schema(metadata.schema().findField(projectedColumn)));
        try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
            List<FileScanTask> planned = new ArrayList<>();
            tasks.forEach(planned::add);
            Assertions.assertEquals(1, planned.size(), "one " + type + " row, one task");
            return SerializationUtil.serializeToBase64(planned.get(0));
        }
    }
}
