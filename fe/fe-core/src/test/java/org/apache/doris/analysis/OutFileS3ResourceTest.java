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
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.datasource.property.storage.S3Properties;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ResultFileSink;
import org.apache.doris.thrift.TFileCompressType;
import org.apache.doris.thrift.TResultFileSinkOptions;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider;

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
        clause.analyze(Lists.newArrayList(new SlotRef(Type.INT, true)), Lists.newArrayList("id"));
        return clause;
    }

    @Test
    void keepsLiteralObjectKeys() throws Exception {
        Map<String, String> props = ImmutableMap.of("s3.resource", "space_store");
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
        Map<String, String> props = ImmutableMap.of("s3.resource", name);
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
        Map<String, String> props = ImmutableMap.of("s3.resource", "double_slash_store");
        assertRejected("s3://example-bucket/exports//archive/part", props, "repeated slashes");
        assertRejected("s3://example-bucket/exports/archive/part", props, "repeated slashes");
        assertRejected("s3://example-bucket/exports/a//part", ImmutableMap.of("s3.resource", "role_store"),
                "repeated slashes");
    }

    @ParameterizedTest
    @ValueSource(strings = {"ENV", "SYSTEM_PROPERTIES", "WEB_IDENTITY", "CONTAINER", "ENVIRONMENT"})
    void rejectsIgnoredV1ProvidersWithoutKeys(String mode) throws Exception {
        String name = "unkeyed_" + mode;
        executeSql("CREATE RESOURCE '" + name + "' PROPERTIES ('type'='s3',"
                + "'s3.endpoint'='https://s3.us-east-1.amazonaws.com', 's3.bucket'='example-bucket',"
                + "'s3.credentials_provider_type'='" + mode + "', 's3_validity_check'='false')");
        String previous = Config.aws_credentials_provider_version;
        boolean deleteEnabled = Config.enable_delete_existing_files;
        try {
            Config.aws_credentials_provider_version = "v1";
            Config.enable_delete_existing_files = true;
            assertRejected(DESTINATION, ImmutableMap.of("s3.resource", name), "would use anonymous access");
            assertRejected(DESTINATION, ImmutableMap.of("s3.resource", name, "delete_existing_files", "true"),
                    "would use anonymous access");
            // Static keys take precedence over the configured provider in both FE and BE.
            executeSql("ALTER RESOURCE '" + name + "' PROPERTIES ('s3.access_key'='example',"
                    + "'s3.secret_key'='example')");
            OutFileClause keyed = analyze(DESTINATION, "orc", ImmutableMap.of("s3.resource", name));
            Assertions.assertEquals("example", keyed.toSinkOptions().getBrokerProperties().get("AWS_ACCESS_KEY"));
        } finally {
            Config.aws_credentials_provider_version = previous;
            Config.enable_delete_existing_files = deleteEnabled;
        }
    }

    @Test
    void usesEnvironmentCredentialsInV2() throws Exception {
        executeSql("CREATE RESOURCE 'env_store' PROPERTIES ('type'='s3',"
                + "'s3.endpoint'='https://s3.us-east-1.amazonaws.com', 's3.bucket'='example-bucket',"
                + "'s3.credentials_provider_type'='ENV', 's3_validity_check'='false')");
        String previous = Config.aws_credentials_provider_version;
        try {
            Config.aws_credentials_provider_version = "v2";
            OutFileClause clause = analyze(DESTINATION, "orc", ImmutableMap.of("s3.resource", "env_store"));
            S3Properties binding = (S3Properties) clause.getBrokerDesc().getStorageProperties();
            Assertions.assertInstanceOf(EnvironmentVariableCredentialsProvider.class,
                    binding.getAwsCredentialsProvider());
            Assertions.assertEquals("ENV", clause.toSinkOptions().getBrokerProperties()
                    .get("AWS_CREDENTIALS_PROVIDER_TYPE"));
        } finally {
            Config.aws_credentials_provider_version = previous;
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"DEFAULT", "ANONYMOUS"})
    void preservesV1AnonymousAccess(String mode) throws Exception {
        String name = "anonymous_" + mode;
        executeSql("CREATE RESOURCE '" + name + "' PROPERTIES ('type'='s3',"
                + "'s3.endpoint'='https://s3.us-east-1.amazonaws.com', 's3.bucket'='example-bucket',"
                + "'s3.credentials_provider_type'='" + mode + "', 's3_validity_check'='false')");
        String previous = Config.aws_credentials_provider_version;
        try {
            Config.aws_credentials_provider_version = "v1";
            OutFileClause clause = analyze(DESTINATION, "orc", ImmutableMap.of("s3.resource", name));
            S3Properties binding = (S3Properties) clause.getBrokerDesc().getStorageProperties();
            Assertions.assertTrue(binding.getAwsCredentialsProvider() instanceof AnonymousCredentialsProvider);
        } finally {
            Config.aws_credentials_provider_version = previous;
        }
    }

    @Test
    void rejectsAmbiguousCleanupBeforeDispatch() throws Exception {
        executeSql("CREATE RESOURCE 'standard_uri_store' PROPERTIES ('type'='s3',"
                + "'s3.endpoint'='https://s3.us-east-1.amazonaws.com', 's3.bucket'='example-bucket',"
                + "'force_parsing_by_standard_uri'='true', 'use_path_style'='true', 's3_validity_check'='false')");
        boolean previous = Config.enable_delete_existing_files;
        try {
            Config.enable_delete_existing_files = true;
            assertRejected(DESTINATION, ImmutableMap.of("s3.resource", "standard_uri_store",
                    "delete_existing_files", "true"), "force_parsing_by_standard_uri");
            OutFileClause writeOnly = analyze(DESTINATION, "orc", ImmutableMap.of("s3.resource", "standard_uri_store"));
            Assertions.assertEquals(DESTINATION, writeOnly.toSinkOptions().getFilePath());
        } finally {
            Config.enable_delete_existing_files = previous;
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3.role_arn", "s3.credentials_provider_type", "glue.role_arn",
            "glue.credentials_provider_type", "iceberg.rest.credentials_provider_type"})
    void rejectsDroppedAuthenticationOnCustomEndpoints(String property) throws Exception {
        String name = "custom_" + property.replace('.', '_');
        String value = property.endsWith("role_arn") ? "example-role" : "ENV";
        executeSql("CREATE RESOURCE '" + name + "' PROPERTIES ('type'='s3', 'provider'='S3',"
                + "'s3.endpoint'='https://objects.example.org', 's3.region'='us-east-1', 's3.bucket'='example-bucket',"
                + "'" + property + "'='" + value + "', 's3_validity_check'='false')");
        assertRejected(DESTINATION, ImmutableMap.of("s3.resource", name), "cannot preserve the configured AWS");
    }

    @ParameterizedTest
    @CsvSource({"s3.connection.request.timeout,3s,AWS_REQUEST_TIMEOUT_MS",
            "s3.connection.timeout,-2,AWS_CONNECTION_TIMEOUT_MS", "s3.connection.maximum,2147483648,AWS_MAX_CONNECTIONS",
            "minio.connection.timeout,+1,AWS_CONNECTION_TIMEOUT_MS"})
    void rejectsInvalidWriterOptionsBeforeCleanup(String key, String value, String writerKey) throws Exception {
        String name = "invalid_" + key.replace('.', '_');
        executeSql("CREATE RESOURCE '" + name + "' PROPERTIES ('type'='s3', 's3.bucket'='example-bucket',"
                + "'s3.endpoint'='https://objects.example.org', 's3.region'='us-east-1', 's3_validity_check'='false')");
        executeSql("ALTER RESOURCE '" + name + "' PROPERTIES ('" + key + "'='" + value + "')");
        boolean previous = Config.enable_delete_existing_files;
        try {
            Config.enable_delete_existing_files = true;
            assertRejected(DESTINATION, ImmutableMap.of("s3.resource", name, "delete_existing_files", "true"),
                    "Invalid " + writerKey);
        } finally {
            Config.enable_delete_existing_files = previous;
        }
    }

    @Test
    void acceptsWriterDefaultsAndIntegerLimit() throws Exception {
        executeSql("CREATE RESOURCE 'timeout_store' PROPERTIES ('type'='s3', 's3.bucket'='example-bucket',"
                + "'s3.endpoint'='https://s3.us-east-1.amazonaws.com', 's3.connection.maximum'='0',"
                + "'s3.connection.request.timeout'='-1', 's3.connection.timeout'='2147483647',"
                + "'s3_validity_check'='false')");
        Map<String, String> writer = analyze(DESTINATION, "orc", ImmutableMap.of("s3.resource", "timeout_store"))
                .toSinkOptions().getBrokerProperties();
        Assertions.assertEquals("0", writer.get("AWS_MAX_CONNECTIONS"));
        Assertions.assertEquals("-1", writer.get("AWS_REQUEST_TIMEOUT_MS"));
        Assertions.assertEquals("2147483647", writer.get("AWS_CONNECTION_TIMEOUT_MS"));
    }

    @Test
    void rejectsOssKeyDecodingBeforeCleanup() throws Exception {
        executeSql("CREATE RESOURCE 'oss_store' PROPERTIES ('type'='s3', 's3.bucket'='example-bucket',"
                + "'s3.endpoint'='https://oss-cn-hangzhou.aliyuncs.com', 's3.root.path'='exports',"
                + "'s3.access_key'='example', 's3.secret_key'='example', 's3_validity_check'='false')");
        String authority = "s3://example-bucket.oss-cn-hangzhou.aliyuncs.com/exports/";
        boolean previous = Config.enable_delete_existing_files;
        try {
            Config.enable_delete_existing_files = true;
            Map<String, String> props = ImmutableMap.of("s3.resource", "oss_store", "delete_existing_files", "true");
            assertRejected(authority + "old%2Fyear/part", props, "changed the object key");
            Assertions.assertEquals("s3://example-bucket/exports/old/year/part",
                    analyze(authority + "old/year/part", "csv", props).toSinkOptions().getFilePath());
            String literal = "s3://example-bucket/exports/old%2Fyear/part";
            Assertions.assertEquals(literal, analyze(literal, "csv", props).toSinkOptions().getFilePath());
        } finally {
            Config.enable_delete_existing_files = previous;
        }
    }

    @Test
    void rejectsInputOnlyFormatEvenWithCustomSuffix() {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> analyze(DESTINATION, "json",
                ImmutableMap.of("s3.resource", "role_store", "file_suffix", "csv")));
        Assertions.assertTrue(error.getMessage().contains("Unsupported s3.resource OUTFILE format"), error.getMessage());
    }

    @Test
    void checksGeneratedKeysInUtf8Bytes() throws Exception {
        String prefix = "s3://example-bucket/exports/";
        // The prefix contributes 8 bytes, the writer reserves 45, and csv.snappy adds 10.
        String path = prefix + Strings.repeat("a", 958) + "年";
        Map<String, String> compressed = ImmutableMap.of("s3.resource", "role_store", "compress_type", "snappyblock",
                "file_name_padding", "10");
        Assertions.assertEquals(path, analyze(path, "csv", compressed).toSinkOptions().getFilePath());
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> analyze(path + "x", "csv", compressed));
        Assertions.assertTrue(error.getMessage().contains("1024 UTF-8 bytes"), error.getMessage());
        Map<String, String> custom = ImmutableMap.of("s3.resource", "role_store", "file_suffix", "年");
        Assertions.assertEquals(path, analyze(path, "parquet", custom).toSinkOptions().getFilePath());
        assertRejected(DESTINATION, ImmutableMap.of("s3.resource", "role_store", "file_suffix",
                Strings.repeat("x", 1024)), "1024 UTF-8 bytes");
        Map<String, String> marker = ImmutableMap.of("s3.resource", "role_store", "success_file_name",
                Strings.repeat("m", 55));
        Assertions.assertEquals(path, analyze(path, "orc", marker).toSinkOptions().getFilePath());
        assertRejected(path + "x", marker, "success marker key exceeds");
    }

    @Test
    void pinsBareEndpointAndValidatesBoundPathStyle() throws Exception {
        executeSql("CREATE RESOURCE 'bare_store' PROPERTIES ('type'='s3', 's3.bucket'='example-bucket',"
                + "'s3.endpoint'='objects.example.org:9000', 's3.region'='us-east-1',"
                + "'minio.use_path_style'='TrUe', 's3_validity_check'='false')");
        String previous = Config.s3_client_http_scheme;
        Map<String, String> props = ImmutableMap.of("s3.resource", "bare_store");
        try {
            Config.s3_client_http_scheme = "http";
            OutFileClause clause = analyze(DESTINATION, "orc", props);
            Config.s3_client_http_scheme = "https";
            TestSink sink = new TestSink(clause);
            String endpoint = "http://objects.example.org:9000";
            Assertions.assertEquals(endpoint, clause.getBrokerDesc().getProperties().get("s3.endpoint"));
            Assertions.assertEquals(endpoint, sink.writerOptions().getBrokerProperties().get("AWS_ENDPOINT"));
            Assertions.assertEquals(endpoint, sink.getSuccessFileOptions().getBrokerProperties().get("AWS_ENDPOINT"));
            Assertions.assertEquals("https://objects.example.org:9000",
                    analyze(DESTINATION, "orc", props).toSinkOptions().getBrokerProperties().get("AWS_ENDPOINT"));
            executeSql("ALTER RESOURCE 'bare_store' PROPERTIES ('minio.use_path_style'='0')");
            assertRejected(DESTINATION, props, "Invalid use_path_style");
            // Java equalsIgnoreCase accepts the long s, but the BE only folds ASCII bytes.
            String longS = Character.toString((char) 0x017F);
            executeSql("ALTER RESOURCE 'bare_store' PROPERTIES ('minio.use_path_style'='fal" + longS + "e')");
            assertRejected(DESTINATION, props, "Invalid use_path_style");
        } finally {
            Config.s3_client_http_scheme = previous;
        }
    }

    @Test
    void rejectsUnsupportedEndpointScheme() throws Exception {
        executeSql("CREATE RESOURCE 'scheme_store' PROPERTIES ('type'='s3', 's3.bucket'='example-bucket',"
                + "'s3.endpoint'='ftp://objects.example.org', 's3.region'='us-east-1', 's3_validity_check'='false')");
        assertRejected(DESTINATION, ImmutableMap.of("s3.resource", "scheme_store"), "must use HTTP or HTTPS");
    }

    @Test
    void rejectsRewrittenServiceEndpoint() throws Exception {
        executeSql("CREATE RESOURCE 'private_store' PROPERTIES ('type'='s3', 'fs.s3.support'='true',"
                + "'s3.endpoint'='https://glue-archive.example.org', 's3.region'='us-east-1',"
                + "'s3.bucket'='example-bucket', 's3_validity_check'='false')");
        assertRejected(DESTINATION, ImmutableMap.of("s3.resource", "private_store"), "changed the configured endpoint");
    }

    @Test
    void checksV1RoleAndProfileBeforeCleanup() throws Exception {
        executeSql("CREATE RESOURCE 'glue_role_store' PROPERTIES ('type'='s3', 's3.bucket'='example-bucket',"
                + "'s3.endpoint'='https://s3.us-east-1.amazonaws.com', 'glue.role_arn'='example-role',"
                + "'glue.credentials_provider_type'='DEFAULT', 's3_validity_check'='false')");
        executeSql("CREATE RESOURCE 'profile_store' PROPERTIES ('type'='s3', 's3.bucket'='example-bucket',"
                + "'s3.endpoint'='https://s3.us-east-1.amazonaws.com', 's3.credentials_provider_type'='INSTANCE_PROFILE',"
                + "'s3_validity_check'='false')");
        String version = Config.aws_credentials_provider_version;
        boolean previous = Config.enable_delete_existing_files;
        try {
            Config.aws_credentials_provider_version = "v1";
            Config.enable_delete_existing_files = true;
            OutFileClause role = analyze(DESTINATION, "orc",
                    ImmutableMap.of("s3.resource", "glue_role_store", "delete_existing_files", "true"));
            Map<String, String> writer = role.toSinkOptions().getBrokerProperties();
            Assertions.assertEquals("INSTANCE_PROFILE", writer.get("AWS_CREDENTIALS_PROVIDER_TYPE"));
            Assertions.assertEquals("example-role", writer.get("AWS_ROLE_ARN"));
            assertRejected(DESTINATION, ImmutableMap.of("s3.resource", "profile_store",
                    "delete_existing_files", "true"), "cannot use INSTANCE_PROFILE without a role");
            OutFileClause writeOnly = analyze(DESTINATION, "orc", ImmutableMap.of("s3.resource", "profile_store"));
            Assertions.assertEquals("INSTANCE_PROFILE",
                    writeOnly.toSinkOptions().getBrokerProperties().get("AWS_CREDENTIALS_PROVIDER_TYPE"));
            S3Properties binding = (S3Properties) writeOnly.getBrokerDesc().getStorageProperties();
            Assertions.assertTrue(binding.getAwsCredentialsProvider() instanceof AnonymousCredentialsProvider);
            executeSql("ALTER RESOURCE 'glue_role_store' PROPERTIES ('s3.credentials_provider_type'='ENV')");
            assertRejected(DESTINATION, ImmutableMap.of("s3.resource", "glue_role_store"),
                    "requires INSTANCE_PROFILE");
            Config.aws_credentials_provider_version = "v2";
            OutFileClause replacement = analyze(DESTINATION, "orc",
                    ImmutableMap.of("s3.resource", "profile_store", "delete_existing_files", "true"));
            Assertions.assertTrue(replacement.shouldDeleteExistingFiles());
        } finally {
            Config.aws_credentials_provider_version = version;
            Config.enable_delete_existing_files = previous;
        }
    }

    @Test
    void preservesExplicitS3BindingOnCustomEndpoint() throws Exception {
        executeSql("CREATE RESOURCE 'explicit_store' PROPERTIES ('type'='s3', 'fs.s3.support'='true',"
                + "'s3.endpoint'='https://objects.example.org', 's3.region'='us-east-1', 's3.bucket'='example-bucket',"
                + "'s3.credentials_provider_type'='ENV', 's3.role_arn'='example-role', 's3_validity_check'='false')");
        OutFileClause clause = analyze(DESTINATION, "orc", ImmutableMap.of("s3.resource", "explicit_store"));
        Map<String, String> options = clause.toSinkOptions().getBrokerProperties();
        Assertions.assertEquals("ENV", options.get("AWS_CREDENTIALS_PROVIDER_TYPE"));
        Assertions.assertEquals("example-role", options.get("AWS_ROLE_ARN"));
    }

    @Test
    void keepsInlineCredentialsUnchanged() throws Exception {
        OutFileClause clause = analyze(DESTINATION, "orc",
                ImmutableMap.of("s3.endpoint", "https://s3.us-east-1.amazonaws.com",
                        "s3.region", "us-east-1", "s3.role_arn", "inline-role"));
        TestSink sink = new TestSink(clause);
        Assertions.assertEquals("inline-role", sink.writerOptions().getBrokerProperties().get("AWS_ROLE_ARN"));
    }

    @Test
    void passesRoleResourceConfigurationToWriters() throws Exception {
        OutFileClause clause = analyze(DESTINATION, "orc", ImmutableMap.of("s3.resource", "key_role_store"));
        Assertions.assertEquals("source", clause.getBrokerDesc().getBackendConfigProperties().get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("source", clause.toSinkOptions().getBrokerProperties().get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("example-role", clause.toSinkOptions().getBrokerProperties().get("AWS_ROLE_ARN"));
    }

    private static class TestSink extends ResultFileSink {
        TestSink(OutFileClause clause) {
            super(new PlanNodeId(1), clause, Lists.newArrayList("id"));
        }

        TResultFileSinkOptions writerOptions() {
            return toThrift().getResultFileSink().getFileOptions();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"v1", "v2"})
    void preservesRoleSourceForWriterAndMarker(String version) throws Exception {
        String previous = Config.aws_credentials_provider_version;
        try {
            Config.aws_credentials_provider_version = version;
            TestSink sink = new TestSink(analyze(DESTINATION, "orc",
                    ImmutableMap.of("s3.resource", "role_store", "success_file_name", "_SUCCESS")));
            Map<String, String> writer = sink.writerOptions().getBrokerProperties();
            Assertions.assertEquals("v1".equals(version) ? "INSTANCE_PROFILE" : "DEFAULT",
                    writer.get("AWS_CREDENTIALS_PROVIDER_TYPE"));
            Assertions.assertEquals("example-role", writer.get("AWS_ROLE_ARN"));
            Assertions.assertEquals("example-id", writer.get("AWS_EXTERNAL_ID"));
            Assertions.assertEquals(writer, sink.getSuccessFileOptions().getBrokerProperties());

            OutFileClause keyed = analyze(DESTINATION, "orc", ImmutableMap.of("s3.resource", "key_role_store"));
            Assertions.assertEquals("DEFAULT", keyed.toSinkOptions().getBrokerProperties()
                    .get("AWS_CREDENTIALS_PROVIDER_TYPE"));
        } finally {
            Config.aws_credentials_provider_version = previous;
        }
    }

    @Test
    void resolvesRoleForOrc() throws Exception {
        OutFileClause clause = analyze(DESTINATION, "orc", ImmutableMap.of("S3.RESOURCE", "role_store",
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
                ImmutableMap.of("s3.resource", "role_store", "column_separator", "|")).toSinkOptions();
        Assertions.assertEquals("|", csv.getColumnSeparator());
        TResultFileSinkOptions parquet = analyze(DESTINATION, "parquet",
                ImmutableMap.of("s3.resource", "role_store", "enable_int96_timestamps", "true")).toSinkOptions();
        Assertions.assertTrue(parquet.isEnableInt96Timestamps());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "csv.gz", "data_v1-2"})
    void preservesValidFileSuffixes(String suffix) throws Exception {
        OutFileClause clause = analyze(DESTINATION, "csv",
                ImmutableMap.of("s3.resource", "role_store", "file_suffix", suffix));
        Assertions.assertEquals(suffix, clause.toSinkOptions().getFileSuffix());
    }

    @ParameterizedTest
    @ValueSource(strings = {"csv?x", "csv#x", "csv/part", "csv\\part", ".csv", "csv.", "csv..gz"})
    void rejectsInvalidFileSuffixes(String suffix) {
        assertRejected(DESTINATION, ImmutableMap.of("s3.resource", "role_store", "file_suffix", suffix),
                "Invalid file_suffix for s3.resource");
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3.endpoint", "AWS_ENDPOINT", "access_key", "AWS_SECRET_KEY",
            "s3.role_arn", "provider", "use_path_style", "broker.name", "fs.hdfs.support"})
    void rejectsOverridesAndAliases(String property) {
        assertRejected(DESTINATION, ImmutableMap.of("s3.resource", "role_store", property, "override"),
                "cannot be combined with s3.resource");
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3://other-bucket/exports/result_", "s3://example-bucket/exports",
            "s3://example-bucket/exports/./part", "s3://example-bucket/exports/a/../part",
            "s3://example-bucket/exports_other/result_", "s3://example-bucket/exports/../result_",
            "s3://example-bucket/exports/result_?query", "s3://example-bucket/exports/result_#fragment"})
    void confinesOutputToResourceDirectory(String path) {
        assertRejected(path, ImmutableMap.of("s3.resource", "role_store"), "outside the S3 resource");
    }

    @Test
    void rejectsInvalidReferences() {
        assertRejected(DESTINATION, ImmutableMap.of("s3.resource", " "), "non-empty resource name");
        assertRejected(DESTINATION, ImmutableMap.of("s3.resource", "missing"), "does not exist");
        assertRejected(DESTINATION, ImmutableMap.of("s3.resource", "hdfs_store"), "must be an S3 resource");
        assertRejected("hdfs://nn/exports/part_", ImmutableMap.of("s3.resource", "role_store"), "s3:// destination");
    }

    private void assertRejected(String path, Map<String, String> properties, String expected) {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> analyze(path, "orc", properties));
        Assertions.assertTrue(error.getMessage().contains(expected), error.getMessage());
    }
}
