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

package org.apache.doris.analysis;

import org.apache.doris.catalog.Type;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ResultFileSink;
import org.apache.doris.thrift.TFileCompressType;
import org.apache.doris.thrift.TResultFileSinkOptions;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

class OutFileS3ResourceTest extends TestWithFeService {
    private static final String DESTINATION = "s3://example-bucket/exports/part_";

    @Override
    protected void runBeforeAll() throws Exception {
        executeSql("CREATE RESOURCE 'role_store' PROPERTIES ('type'='s3',"
                + "'s3.endpoint'='https://s3.us-east-1.amazonaws.com', 's3.region'='us-east-1',"
                + "'s3.role_arn'='example-role', 's3.external_id'='example-id',"
                + "'s3.bucket'='example-bucket', 's3.root.path'='/exports/', 's3_validity_check'='false')");
        executeSql("CREATE RESOURCE 'space_store' PROPERTIES ('type'='s3',"
                + "'s3.endpoint'='https://s3.us-east-1.amazonaws.com', 's3.bucket'='example-bucket',"
                + "'s3.access_key'='example', 's3.secret_key'='example',"
                + "'s3.root.path'='export archive', 's3_validity_check'='false')");
        executeSql("CREATE RESOURCE 'key_role_store' PROPERTIES ('type'='s3',"
                + "'s3.endpoint'='https://s3.us-east-1.amazonaws.com', 's3.bucket'='example-bucket',"
                + "'s3.access_key'='source', 's3.secret_key'='source-secret', 's3.role_arn'='example-role',"
                + "'s3.root.path'='exports', 's3_validity_check'='false')");
        executeSql("CREATE RESOURCE 'hdfs_store' PROPERTIES ('type'='hdfs', 'fs.defaultFS'='hdfs://nn')");
    }

    private OutFileClause analyze(String path, String format, Map<String, String> properties) throws Exception {
        OutFileClause clause = new OutFileClause(path, format, properties);
        clause.analyze(List.of(new SlotRef(Type.INT, true)), List.of("id"));
        return clause;
    }

    @Test
    void checksResolvedResourceDestination() throws Exception {
        String cloudId = Config.cloud_unique_id;
        var buckets = connectContext.getEnv().getStorageVaultMgr().getInternalBuckets();
        try {
            Config.cloud_unique_id = "test";
            buckets.beginRefresh().accept(Cloud.InstanceInfoPB.newBuilder()
                    .addObjInfo(Cloud.ObjectStoreInfoPB.newBuilder()
                            .setEndpoint("s3.us-east-1.amazonaws.com").setBucket("example-bucket")).build());
            assertRejected(DESTINATION, Map.of("s3.resource", "role_store"),
                    "Direct access to an internal storage bucket");
        } finally {
            buckets.beginRefresh().accept(Cloud.InstanceInfoPB.getDefaultInstance());
            Config.cloud_unique_id = cloudId;
        }
    }

    @Test
    void keepsLiteralObjectKeys() throws Exception {
        Map<String, String> props = Map.of("s3.resource", "space_store");
        String path = "s3://example-bucket/export archive/part %20";
        Assertions.assertEquals(path, analyze(path, "orc", props).toSinkOptions().getFilePath());
        assertRejected("s3://example-bucket/export archive/../other/part", props, "outside the S3 resource");
        assertRejected("s3://example-bucket/export%20archive/part", props, "outside the S3 resource");
    }

    @ParameterizedTest
    @ValueSource(strings = {"ENVIRONMENT", "WEB_IDENTITY_TOKEN_FILE"})
    void acceptsResourceProviderAliases(String mode) throws Exception {
        String name = "alias_" + mode;
        executeSql("CREATE RESOURCE '" + name + "' PROPERTIES ('type'='s3',"
                + "'s3.endpoint'='https://s3.us-east-1.amazonaws.com', 's3.bucket'='example-bucket',"
                + "'s3.access_key'='example', 's3.secret_key'='example', 's3.credentials_provider_type'='" + mode + "',"
                + "'s3.root.path'='exports/archive', 's3_validity_check'='false')");
        Map<String, String> props = Map.of("s3.resource", name);
        String path = "s3://example-bucket/exports/archive/a/part";
        TResultFileSinkOptions options = analyze(path, "orc", props).toSinkOptions();
        Assertions.assertEquals(path, options.getFilePath());
        Assertions.assertEquals("example", options.getBrokerProperties().get("AWS_ACCESS_KEY"));
        Assertions.assertEquals(mode.equals("ENVIRONMENT") ? "ENV" : "WEB_IDENTITY",
                options.getBrokerProperties().get("AWS_CREDENTIALS_PROVIDER_TYPE"));
    }

    @Test
    void neverRedirectsRepeatedSeparators() throws Exception {
        executeSql("CREATE RESOURCE 'double_slash_store' PROPERTIES ('type'='s3',"
                + "'s3.endpoint'='https://s3.us-east-1.amazonaws.com', 's3.bucket'='example-bucket',"
                + "'s3.root.path'='exports//archive', 's3.role_arn'='example-role', 's3_validity_check'='false')");
        Map<String, String> props = Map.of("s3.resource", "double_slash_store");
        assertRejected("s3://example-bucket/exports//archive/part", props, "repeated slashes");
        assertRejected("s3://example-bucket/exports/archive/part", props, "repeated slashes");
        assertRejected("s3://example-bucket/exports/a//part", Map.of("s3.resource", "role_store"),
                "repeated slashes");
    }

    @Test
    void acceptsProcessLocalCredentials() throws Exception {
        executeSql("CREATE RESOURCE 'env_store' PROPERTIES ('type'='s3',"
                + "'s3.endpoint'='https://s3.us-east-1.amazonaws.com', 's3.bucket'='example-bucket',"
                + "'s3.credentials_provider_type'='ENV', 's3_validity_check'='false')");
        TResultFileSinkOptions options = analyze(DESTINATION, "orc", Map.of("s3.resource", "env_store"))
                .toSinkOptions();
        Assertions.assertEquals("ENV", options.getBrokerProperties().get("AWS_CREDENTIALS_PROVIDER_TYPE"));
    }

    @Test
    void keepsInlineCredentialsUnchanged() throws Exception {
        OutFileClause clause = analyze(DESTINATION, "orc", Map.of("s3.endpoint", "https://s3.us-east-1.amazonaws.com",
                "s3.region", "us-east-1", "s3.role_arn", "inline-role"));
        TestSink sink = new TestSink(clause);
        Assertions.assertEquals("inline-role", sink.writerOptions().getBrokerProperties().get("AWS_ROLE_ARN"));
    }

    @Test
    void passesRoleResourceConfigurationToWriters() throws Exception {
        OutFileClause clause = analyze(DESTINATION, "orc", Map.of("s3.resource", "key_role_store"));
        Assertions.assertEquals("source", clause.getBrokerDesc().getBackendConfigProperties().get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("source", clause.toSinkOptions().getBrokerProperties().get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("example-role", clause.toSinkOptions().getBrokerProperties().get("AWS_ROLE_ARN"));
    }

    private static class TestSink extends ResultFileSink {
        TestSink(OutFileClause clause) {
            super(new PlanNodeId(1), clause, new ArrayList<>(List.of("id")));
        }

        TResultFileSinkOptions writerOptions() {
            return toThrift().getResultFileSink().getFileOptions();
        }
    }

    @Test
    void resolvesRoleForOrc() throws Exception {
        OutFileClause clause = analyze(DESTINATION, "orc", Map.of("S3.RESOURCE", "role_store",
                "compress_type", "zstd", "max_file_size", "8MB", "success_file_name", "_SUCCESS"));
        Assertions.assertEquals(StorageBackend.StorageType.S3, clause.getBrokerDesc().getStorageType());
        TResultFileSinkOptions options = clause.toSinkOptions();
        Assertions.assertEquals(DESTINATION, options.getFilePath());
        Assertions.assertEquals(TFileCompressType.ZSTD, options.getOrcCompressionType());
        Assertions.assertEquals(8L << 20, options.getMaxFileSizeBytes());
        Assertions.assertEquals("_SUCCESS", options.getSuccessFileName());
        Assertions.assertEquals("example-role", options.getBrokerProperties().get("AWS_ROLE_ARN"));
        Map<String, String> storage = clause.getBrokerDesc().getBackendConfigProperties();
        Assertions.assertEquals("example-role", storage.get("AWS_ROLE_ARN"));
        Assertions.assertEquals("example-id", storage.get("AWS_EXTERNAL_ID"));
        Assertions.assertEquals("us-east-1", storage.get("AWS_REGION"));
        Assertions.assertFalse(storage.containsKey("s3.resource"));
        Assertions.assertFalse(clause.toSql().contains("example-role"));
        Assertions.assertFalse(clause.toSql().contains("example-id"));
    }

    @Test
    void preservesCsvAndParquetOptions() throws Exception {
        TResultFileSinkOptions csv = analyze(DESTINATION, "csv",
                Map.of("s3.resource", "role_store", "column_separator", "|")).toSinkOptions();
        Assertions.assertEquals("|", csv.getColumnSeparator());
        TResultFileSinkOptions parquet = analyze(DESTINATION, "parquet",
                Map.of("s3.resource", "role_store", "enable_int96_timestamps", "true")).toSinkOptions();
        Assertions.assertTrue(parquet.isEnableInt96Timestamps());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "csv.gz", "data_v1-2"})
    void preservesValidFileSuffixes(String suffix) throws Exception {
        OutFileClause clause = analyze(DESTINATION, "csv", Map.of("s3.resource", "role_store", "file_suffix", suffix));
        Assertions.assertEquals(suffix, clause.toSinkOptions().getFileSuffix());
    }

    @ParameterizedTest
    @ValueSource(strings = {"csv?x", "csv#x", "csv/part", "csv\\part", ".csv", "csv.", "csv..gz"})
    void rejectsInvalidFileSuffixes(String suffix) {
        assertRejected(DESTINATION, Map.of("s3.resource", "role_store", "file_suffix", suffix),
                "Invalid file_suffix for s3.resource");
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3.endpoint", "AWS_ENDPOINT", "access_key", "AWS_SECRET_KEY",
            "s3.role_arn", "provider", "use_path_style", "broker.name", "fs.hdfs.support"})
    void rejectsOverridesAndAliases(String property) {
        assertRejected(DESTINATION, Map.of("s3.resource", "role_store", property, "override"),
                "cannot be combined with s3.resource");
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3://other-bucket/exports/result_", "s3://example-bucket/exports",
            "s3://example-bucket/exports/./part", "s3://example-bucket/exports/a/../part",
            "s3://example-bucket/exports_other/result_", "s3://example-bucket/exports/../result_",
            "s3://example-bucket/exports/result_?query", "s3://example-bucket/exports/result_#fragment"})
    void confinesOutputToResourceDirectory(String path) {
        assertRejected(path, Map.of("s3.resource", "role_store"), "outside the S3 resource");
    }

    @Test
    void rejectsInvalidReferences() {
        assertRejected(DESTINATION, Map.of("s3.resource", " "), "non-empty resource name");
        assertRejected(DESTINATION, Map.of("s3.resource", "missing"), "does not exist");
        assertRejected(DESTINATION, Map.of("s3.resource", "hdfs_store"), "must be an S3 resource");
        assertRejected("hdfs://nn/exports/part_", Map.of("s3.resource", "role_store"), "s3:// destination");
    }

    private void assertRejected(String path, Map<String, String> properties, String expected) {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> analyze(path, "orc", properties));
        Assertions.assertTrue(error.getMessage().contains(expected), error.getMessage());
    }
}
