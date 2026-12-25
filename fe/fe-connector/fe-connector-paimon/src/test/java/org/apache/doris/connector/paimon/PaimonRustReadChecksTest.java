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

import org.apache.doris.thrift.TPaimonTableDesc;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class PaimonRustReadChecksTest extends PaimonReaderTestBase {

    @Test
    public void rustRequiresSessionAndBackendSupport() {
        Assertions.assertTrue(PaimonRustReadChecks.isEnabled(enabledSession(), true));
        Assertions.assertFalse(PaimonRustReadChecks.isEnabled(session(false, true), true));
        Assertions.assertTrue(PaimonRustReadChecks.isEnabled(session(true, false), true));
        Assertions.assertFalse(PaimonRustReadChecks.isEnabled(session(true, true, true), true));
        Assertions.assertFalse(PaimonRustReadChecks.isEnabled(enabledSession(), false));
    }

    @Test
    public void splitEligibilityDependsOnReadModeAndProjectedTypes() throws Exception {
        FileStoreTable table = table(fileLocation("compatible"), Collections.emptyMap(), DataTypes.INT());
        DataSplit split = split(file("data.parquet", table.schema().id(), null));

        Assertions.assertTrue(new PaimonRustReadChecks(table, Collections.emptyMap(),
                false, false, false).canRead(split));
        Assertions.assertFalse(new PaimonRustReadChecks(table, Collections.emptyMap(),
                true, false, false).canRead(split));
        Assertions.assertFalse(new PaimonRustReadChecks(table, Collections.emptyMap(),
                false, true, false).canRead(split));
        Assertions.assertTrue(new PaimonRustReadChecks(table, Collections.emptyMap(),
                false, false, true).canRead(split));
        Assertions.assertFalse(new PaimonRustReadChecks(table, Collections.emptyMap(),
                false, false, true).canRead(split(file("data.orc", table.schema().id(), null))));
    }

    @Test
    public void latestFullConsumesThePinnedSplit() throws Exception {
        FileStoreTable table = table(fileLocation("latest-full"),
                Collections.singletonMap(CoreOptions.SCAN_MODE.key(), "latest-full"), DataTypes.INT());
        DataSplit split = split(file("data.parquet", table.schema().id(), null));

        Assertions.assertTrue(new PaimonRustReadChecks(table, Collections.emptyMap(),
                false, false, false).canRead(split));
    }

    @Test
    public void locationSchemeAndCredentialsStayOnTheVerifiedAllowlist() {
        Assertions.assertTrue(PaimonRustReadChecks.isRustVerifiedLocationScheme("file:///warehouse/t"));
        Assertions.assertTrue(PaimonRustReadChecks.isRustVerifiedLocationScheme("s3://bucket/t"));
        Assertions.assertTrue(PaimonRustReadChecks.isRustVerifiedLocationScheme("relative/path"));
        Assertions.assertFalse(PaimonRustReadChecks.isRustVerifiedLocationScheme("gs://bucket/t"));
        Assertions.assertFalse(PaimonRustReadChecks.isRustVerifiedLocationScheme(null));
    }

    @Test
    public void s3RequiresTranslatableCredentials() throws Exception {
        FileStoreTable table = table("s3://bucket/table", Collections.emptyMap(), DataTypes.INT());
        DataSplit split = split(file("data.parquet", table.schema().id(), null));

        Assertions.assertFalse(new PaimonRustReadChecks(table, Collections.emptyMap(),
                false, false, false).canRead(split));

        Map<String, String> staticKeys = new HashMap<>();
        staticKeys.put("AWS_ACCESS_KEY", "access");
        staticKeys.put("AWS_SECRET_KEY", "secret");
        Assertions.assertTrue(new PaimonRustReadChecks(table, staticKeys,
                false, false, false).canRead(split));

        Map<String, String> anonymous = Collections.singletonMap("AWS_CREDENTIALS_PROVIDER_TYPE", "ANONYMOUS");
        Assertions.assertTrue(new PaimonRustReadChecks(table, anonymous,
                false, false, false).canRead(split));

        Map<String, String> conflicting = new HashMap<>(staticKeys);
        conflicting.put("AWS_CREDENTIALS_PROVIDER_TYPE", "ANONYMOUS");
        Assertions.assertFalse(new PaimonRustReadChecks(table, conflicting,
                false, false, false).canRead(split));

        conflicting = new HashMap<>(staticKeys);
        conflicting.put("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/example");
        Assertions.assertFalse(new PaimonRustReadChecks(table, conflicting,
                false, false, false).canRead(split));

        conflicting = new HashMap<>(staticKeys);
        conflicting.put("AWS_TOKEN", "session-token");
        Assertions.assertFalse(new PaimonRustReadChecks(table, conflicting,
                false, false, false).canRead(split));
    }

    @Test
    public void hdfsRejectsAuthenticationHaAndUnknownFilesystemOptions() {
        Assertions.assertTrue(PaimonRustReadChecks.isRustVerifiedHdfsBackend(Collections.emptyMap()));
        Assertions.assertTrue(PaimonRustReadChecks.isRustVerifiedHdfsBackend(
                Collections.singletonMap("fs.defaultFS", "hdfs://namenode")));
        Assertions.assertFalse(PaimonRustReadChecks.isRustVerifiedHdfsBackend(
                Collections.singletonMap("hadoop.security.authentication", "kerberos")));
        Assertions.assertFalse(PaimonRustReadChecks.isRustVerifiedHdfsBackend(
                Collections.singletonMap("dfs.nameservices", "cluster")));
        Assertions.assertFalse(PaimonRustReadChecks.isRustVerifiedHdfsBackend(
                Collections.singletonMap("dfs.client.failover.proxy.provider.cluster", "provider")));
        Assertions.assertFalse(PaimonRustReadChecks.isRustVerifiedHdfsBackend(
                Collections.singletonMap("hadoop.username", "alice")));
    }

    @Test
    public void orcTimestampLtzAndCrossFilesystemFilesUseJni() throws Exception {
        FileStoreTable table = table(fileLocation("timestamp-ltz"), Collections.emptyMap(),
                DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3));
        PaimonRustReadChecks selector = new PaimonRustReadChecks(table,
                Collections.emptyMap(), false, false, false);

        Assertions.assertFalse(selector.canRead(split(file("data.orc", table.schema().id(), null))));
        Assertions.assertTrue(selector.canRead(split(file("data.parquet", table.schema().id(), null))));
        Assertions.assertFalse(selector.canRead(split(
                file("data.parquet", table.schema().id(), "s3://external/data.parquet"))));
    }

    @Test
    public void externalPathsMustShareTheTableFileSystem() throws Exception {
        FileStoreTable table = table(fileLocation("external"), Collections.emptyMap(), DataTypes.INT());
        PaimonRustReadChecks reader = new PaimonRustReadChecks(table, Collections.emptyMap(),
                false, false, false);
        long id = table.schema().id();
        DataFileMeta external = file("a.parquet", id, fileLocation("other") + "a.parquet");
        Assertions.assertTrue(reader.canRead(split(file("data.parquet", id, null), external)));
        for (String path : List.of("s3://other/a.parquet", "file://other/a.parquet",
                "invalid uri", "relative/a.parquet")) {
            Assertions.assertFalse(reader.canRead(split(external, file("b.parquet", id, path))), path);
        }
    }

    @Test
    public void unsupportedMergeOptionsAreRejectedByEngine() {
        Map<String, String> options = new HashMap<>();
        options.put("fields.v.ignore-delete", "true");
        Assertions.assertTrue(PaimonRustReadChecks.hasRustUnsupportedMergeOption(
                options, CoreOptions.MergeEngine.PARTIAL_UPDATE));
        Assertions.assertTrue(PaimonRustReadChecks.hasRustUnsupportedMergeOption(
                Collections.singletonMap("fields.v.sequence-group", "v"), CoreOptions.MergeEngine.AGGREGATE));
        Assertions.assertFalse(PaimonRustReadChecks.hasRustUnsupportedMergeOption(
                Collections.singletonMap("partial-update.ignore-delete", "true"),
                CoreOptions.MergeEngine.PARTIAL_UPDATE));
    }

    @Test
    public void timestampLtzDetectionTraversesNestedTypes() {
        DataType nested = DataTypes.ARRAY(DataTypes.MAP(DataTypes.STRING(),
                DataTypes.ROW(DataTypes.FIELD(1, "ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)))));
        Assertions.assertTrue(PaimonScanUtils.containsTimestampLtz(nested));
        Assertions.assertFalse(PaimonScanUtils.containsTimestampLtz(
                DataTypes.ROW(DataTypes.FIELD(1, "ts", DataTypes.TIMESTAMP(3)))));
    }

    @Test
    public void year3000CurrentHighPrecisionTimestampUsesJniIncludingNestedFields() throws Exception {
        LocalDateTime year3000 = LocalDateTime.parse("3000-01-02T03:04:05.123456789");
        Assertions.assertEquals(year3000, Timestamp.fromLocalDateTime(year3000).toLocalDateTime());
        FileStoreTable timestamp9 = table(fileLocation("timestamp-9"), Collections.emptyMap(),
                DataTypes.TIMESTAMP(9));
        Assertions.assertFalse(new PaimonRustReadChecks(timestamp9, Collections.emptyMap(),
                false, false, false).canRead(split(file("data.parquet", timestamp9.schema().id(), null))));

        FileStoreTable nestedTimestamp9 = table(fileLocation("nested-timestamp-9"), Collections.emptyMap(),
                DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD(1, "ts", DataTypes.TIMESTAMP(9)))));
        Assertions.assertFalse(new PaimonRustReadChecks(nestedTimestamp9, Collections.emptyMap(),
                false, false, false)
                .canRead(split(file("data.parquet", nestedTimestamp9.schema().id(), null))));

        FileStoreTable timestamp6 = table(fileLocation("timestamp-6"), Collections.emptyMap(),
                DataTypes.TIMESTAMP(6));
        Assertions.assertTrue(new PaimonRustReadChecks(timestamp6, Collections.emptyMap(),
                false, false, false).canRead(split(file("data.parquet", timestamp6.schema().id(), null))));
    }

    @Test
    public void deduplicateIgnoreDeleteRequiresZeroDeletesInEveryFile() throws Exception {
        Path location = new Path(fileLocation("ignore-delete"));
        LocalFileIO fileIO = LocalFileIO.create();
        new FileSystemSchemaManager(fileIO, location).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT().notNull()).column("v", DataTypes.INT())
                .primaryKey("id").option("bucket", "1").option("deletion-vectors.enabled", "false")
                .option("deduplicate.ignore-delete", "true").build());
        FileStoreTable table = FileStoreTableFactory.create(fileIO, location);
        PaimonRustReadChecks reader = new PaimonRustReadChecks(table, Collections.emptyMap(),
                false, false, false);
        long id = table.schema().id();
        DataFileMeta clean = keyedFile("clean.parquet", id, 0L);
        Assertions.assertTrue(reader.canRead(split(clean)));
        // A raw snapshot rejects retracts independently. Use a merge to isolate the ignore-delete check.
        Assertions.assertTrue(reader.canRead(split(false, false, clean, keyedFile("next.parquet", id, 0L))));
        Assertions.assertFalse(reader.canRead(split(false, false, clean, keyedFile("deleted.parquet", id, 1L))));
        Assertions.assertFalse(reader.canRead(split(false, false, clean, keyedFile("unknown.parquet", id, null))));
    }

    @Test
    public void deduplicateMergeOnReadDoesNotRejectAnOtherwiseCompatibleSplit() throws Exception {
        Path location = new Path(fileLocation("deduplicate-mor"));
        LocalFileIO fileIO = LocalFileIO.create();
        new FileSystemSchemaManager(fileIO, location).createTable(Schema.newBuilder()
                .column("id", DataTypes.INT().notNull()).column("v", DataTypes.INT())
                .primaryKey("id").option("bucket", "1").option("write-only", "true")
                .option("file.format", "parquet").option("merge-engine", "deduplicate")
                .option("deletion-vectors.enabled", "true")
                .option("deletion-vectors.merge-on-read", "true").build());
        FileStoreTable table = FileStoreTableFactory.create(fileIO, location);
        PaimonRustReadChecks selector = new PaimonRustReadChecks(table,
                Collections.emptyMap(),
                false, false, false);
        DataFileMeta data = file("data.parquet", table.schema().id(), null);
        Assertions.assertTrue(selector.canRead(split(data)));
        DataFileMeta[] files = {data, data, data, data, data};
        Assertions.assertFalse(selector.canRead(split(files)));
        Assertions.assertTrue(selector.canRead(split(true, files)));
    }

    @Test
    public void rustMetadataKeepsResolvedBranchAndReaderOptionsWithoutTimeTravelSelectors() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BRANCH.key(), "audit");
        options.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), "7");
        options.put(CoreOptions.SCAN_MODE.key(), "from-snapshot");
        options.put(CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "17");
        FileStoreTable table = table(fileLocation("branch-metadata"), options, DataTypes.INT());
        TPaimonTableDesc metadata =
                PaimonTableDescriptor.describeForScan(table, "db", "t", Collections.emptyMap());
        TableSchema schema = JsonSerdeUtil.fromJson(metadata.getSchemaJson(), TableSchema.class);
        Assertions.assertEquals("audit", metadata.getBranch());
        Assertions.assertEquals(table.location().toString(), metadata.getTablePath());
        Assertions.assertEquals("17", schema.options().get(CoreOptions.SCAN_MANIFEST_PARALLELISM.key()));
        Assertions.assertFalse(schema.options().containsKey(CoreOptions.SCAN_SNAPSHOT_ID.key()));
        Assertions.assertFalse(schema.options().containsKey(CoreOptions.SCAN_MODE.key()));
    }

    @Test
    public void exactVectorReadOverridesFastOnlyInTheTransportedSchema() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("vector-index.search-mode", "fast");
        options.put(CoreOptions.BRANCH.key(), "audit");
        options.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), "7");
        FileStoreTable table = table(fileLocation("exact-vector-metadata"), options, DataTypes.INT());
        TPaimonTableDesc original =
                PaimonTableDescriptor.describeForScan(table, "db", "t", Collections.emptyMap());
        TPaimonTableDesc exact =
                PaimonVectorScanPlanner.vectorTableDescriptor(original, false);
        TableSchema schema = JsonSerdeUtil.fromJson(exact.getSchemaJson(), TableSchema.class);
        Assertions.assertEquals("full", schema.options().get("vector-index.search-mode"));
        Assertions.assertEquals("audit", exact.getBranch());
        Assertions.assertEquals(table.schema().id(), schema.id());
        Assertions.assertFalse(schema.options().containsKey(CoreOptions.SCAN_SNAPSHOT_ID.key()));
        Assertions.assertEquals("fast", table.options().get("vector-index.search-mode"));
        TableSchema ordinary = JsonSerdeUtil.fromJson(
                original.getSchemaJson(), TableSchema.class);
        Assertions.assertEquals("fast", ordinary.options().get("vector-index.search-mode"));
        Assertions.assertSame(original, PaimonVectorScanPlanner.vectorTableDescriptor(original, true));
        Assertions.assertEquals(original.getStorageOptions(), exact.getStorageOptions());
    }

    private static DataFileMeta keyedFile(String name, long schemaId, Long deletes) {
        return DataFileMeta.create(name, 1024, 1, BinaryRow.EMPTY_ROW, BinaryRow.EMPTY_ROW,
                SimpleStats.EMPTY_STATS, SimpleStats.EMPTY_STATS, 1, 1, schemaId, 0, deletes, null,
                FileSource.APPEND, Collections.emptyList(), null, Collections.emptyList());
    }

    @Test
    public void incrementalReadsUseOnlyStreamingDataSplits() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("incremental-between", "1,2");
        options.put("incremental-between-scan-mode", "delta");
        FileStoreTable table = table(fileLocation("delta"), options, DataTypes.INT());
        PaimonRustReadChecks reader = new PaimonRustReadChecks(table, Collections.emptyMap(),
                false, true, false);
        DataFileMeta file = file("data.parquet", table.schema().id(), null);
        Assertions.assertTrue(reader.canRead(split(true, file)));
        Assertions.assertFalse(reader.canRead(split(file)));
        Assertions.assertFalse(reader.canPlanVectorSearch());
        TableSchema schema = PaimonScanParams.withoutTimeTravelSelectors(table.schema());
        Assertions.assertFalse(schema.options().containsKey("incremental-between"));
        Assertions.assertFalse(schema.options().containsKey("incremental-between-scan-mode"));
        Assertions.assertEquals("1,2", table.schema().options().get("incremental-between"));
    }
}
