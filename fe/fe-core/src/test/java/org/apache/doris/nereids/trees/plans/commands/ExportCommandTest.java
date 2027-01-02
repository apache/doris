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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.analysis.BrokerDesc;
import org.apache.doris.analysis.StorageBackend.StorageType;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.property.fileformat.ParquetFileFormatProperties;
import org.apache.doris.load.ExportJob;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Method;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

public class ExportCommandTest extends TestWithFeService {
    @Override
    protected void runBeforeAll() throws Exception {
        createDatabase("export_test");
        connectContext.setDatabase("export_test");
        createTable("CREATE TABLE T1 (id bigint) DUPLICATE KEY(id) "
                + "DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES (\"replication_num\" = \"1\")");
    }

    @ParameterizedTest
    @CsvSource({
            "s3://export-bucket, https://s3.us-east-1.amazonaws.com, us-east-1",
            "oss://export-bucket, https://oss-cn-hangzhou.aliyuncs.com, cn-hangzhou",
            "oss://export-bucket.oss-cn-hangzhou.aliyuncs.com, https://oss-cn-hangzhou.aliyuncs.com, cn-hangzhou",
            "s3://export-bucket.oss-cn-hangzhou.aliyuncs.com, https://oss-cn-hangzhou.aliyuncs.com, cn-hangzhou",
            "cos://export-bucket, https://cos.ap-guangzhou.myqcloud.com, ap-guangzhou",
            "cosn://export-bucket, https://cos.ap-guangzhou.myqcloud.com, ap-guangzhou",
            "obs://export-bucket, https://obs.cn-north-4.myhuaweicloud.com, cn-north-4",
            "bos://export-bucket, https://s3.us-east-1.amazonaws.com, us-east-1",
            "s3a://export-bucket, https://s3.us-east-1.amazonaws.com, us-east-1",
            "s3n://export-bucket, https://s3.us-east-1.amazonaws.com, us-east-1"
    })
    public void testS3CompatibleExportNormalizesPath(String location, String endpoint, String region) throws Exception {
        BrokerDesc broker = new BrokerDesc(null, s3Properties(endpoint, region));
        ExportJob job = generateExportJob(location + "/nested/result_", broker);
        Assertions.assertEquals("s3://export-bucket/nested/result_", job.getExportPath());
        Map<String, String> backendProperties = job.getBrokerDesc().getBackendConfigProperties();
        Assertions.assertEquals(endpoint, backendProperties.get("AWS_ENDPOINT"));
        Assertions.assertEquals(region, backendProperties.get("AWS_REGION"));
        Assertions.assertEquals("test-ak", backendProperties.get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("test-sk", backendProperties.get("AWS_SECRET_KEY"));
    }

    @Test
    void testViewFsMountUsesExportDestination() throws Exception {
        String mount = "fs.viewfs.mounttable.team.reporting.link./warehouse";
        String sql = "export table T1 to 'viewfs://team.reporting/warehouse/out_' with hdfs "
                + "('fs.defaultFS'='viewfs://team', '" + mount + "'='hdfs://nn/reports')";
        ExportCommand command = (ExportCommand) new NereidsParser().parseSingle(sql);
        ExportJob job = generateExportJob(command);
        Assertions.assertEquals("hdfs://nn/reports", job.getBrokerDesc().getBackendConfigProperties().get(mount));
    }

    @Test
    public void testGcsExportNormalizesPathAndPreservesCredentials() throws Exception {
        for (String scheme : new String[] {"gs", "s3"}) {
            for (String provider : new String[] {"DEFAULT", "COMPUTE_ENGINE"}) {
                for (String serviceAccount : new String[] {"", "target@test-project.iam.gserviceaccount.com"}) {
                    Map<String, String> properties = new HashMap<>();
                    properties.put("provider", "GCP");
                    properties.put("s3.endpoint", "https://storage.googleapis.com");
                    properties.put("gs.credential_provider_type", provider);
                    if (!serviceAccount.isEmpty()) {
                        properties.put("gs.impersonation_service_account", serviceAccount);
                    }
                    ExportJob job = generateExportJob(scheme + "://export-bucket/nested/result_",
                            new BrokerDesc(null, properties));
                    Assertions.assertEquals("s3://export-bucket/nested/result_", job.getExportPath());
                    Map<String, String> backendProperties = job.getBrokerDesc().getBackendConfigProperties();
                    Assertions.assertEquals("GCP", backendProperties.get("provider"));
                    Assertions.assertEquals("https://storage.googleapis.com", backendProperties.get("AWS_ENDPOINT"));
                    Assertions.assertEquals(provider, backendProperties.get("gs.credential_provider_type"));
                    Assertions.assertEquals(serviceAccount,
                            backendProperties.getOrDefault("gs.impersonation_service_account", ""));
                }
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
            "http, false", "https, false", "http, true", "https, true",
            "HTTP, false", "HTTPS, false"
    })
    public void testHttpExportPreservesPath(String scheme, boolean usePathStyle) throws Exception {
        Map<String, String> properties = s3Properties("https://s3.us-east-1.amazonaws.com", "us-east-1");
        properties.put("use_path_style", Boolean.toString(usePathStyle));
        String path = scheme + "://s3.us-east-1.amazonaws.com/export-bucket/nested/result_";
        Assertions.assertEquals(path, generateExportJob(path, new BrokerDesc(null, properties)).getExportPath());
    }

    @Test
    public void testNonS3ExportPreservesPath() throws Exception {
        String hdfsPath = "hdfs:/tmp/export_test_";
        Assertions.assertEquals(hdfsPath, generateExportJob(hdfsPath,
                new BrokerDesc(null, ImmutableMap.of("hadoop.username", "doris"))).getExportPath());
        String brokerPath = "oss://export-bucket/nested/result_";
        Assertions.assertEquals(brokerPath, generateExportJob(brokerPath,
                new BrokerDesc("broker", StorageType.BROKER, ImmutableMap.of())).getExportPath());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "webhdfs://127.0.0.1:9870", "swebhdfs://127.0.0.1:9871", "abfss://exports@account.dfs.core.windows.net",
            "wasbs://exports@account.blob.core.windows.net", "gs://export-bucket", "obs://export-bucket",
            "s3a://export-bucket", "ftp://127.0.0.1:21"
    })
    public void testHadoopExportPreservesPathAndDefaultFs(String defaultFs) throws Exception {
        String path = defaultFs + "/tmp/export_test_";
        String sql = "export table T1 to '" + path + "' with hdfs"
                + " ('fs.defaultFS'='" + defaultFs + "', 'hadoop.username'='doris')";
        ExportCommand command = (ExportCommand) new NereidsParser().parseSingle(sql);
        ExportJob job = generateExportJob(command);
        Assertions.assertEquals(path, job.getExportPath());
        Assertions.assertEquals(StorageType.HDFS, job.getBrokerDesc().getStorageType());
        Assertions.assertEquals(defaultFs, job.getBrokerDesc().getBackendConfigProperties().get("fs.defaultFS"));
    }

    @Test
    public void testHadoopExportNormalizesDefaultFsAlias() throws Exception {
        String sql = "export table T1 to 's3a://exports/results/out_' with hdfs "
                + "('FS.DEFAULTFS'=' s3a://exports/ ', 'dfs.replication'='2')";
        ExportJob job = generateExportJob((ExportCommand) new NereidsParser().parseSingle(sql));
        Map<String, String> properties = job.getBrokerDesc().getBackendConfigProperties();
        Assertions.assertEquals("s3a://exports/", properties.get("fs.defaultFS"));
        Assertions.assertEquals("2", properties.get("dfs.replication"));
    }

    @ParameterizedTest
    @CsvSource({
            "s3a://exports-other/results, s3a://exports",
            "s3a://exports/results, gs://exports",
            "webhdfs://nn:9870/results, webhdfs://nn:9871",
            "abfss://a@account/results, abfss://b@account",
            "gs://exports/results, gs://exports/results",
            "ftp://host/results, ftp://host?option=true",
            "ftp://host/results, ftp://host#fragment",
            "gs:///results, gs:///",
            "file://host/results, file://host",
            "unknown://host/results, unknown://host",
            "s3a://exports/results, relative"
    })
    public void rejectsInvalidHadoopExportRoot(String path, String defaultFs) {
        String sql = "export table T1 to '" + path + "' with hdfs ('fs.defaultFS'='" + defaultFs + "')";
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> new NereidsParser().parseSingle(sql));
        Assertions.assertTrue(error.getMessage().contains("Default filesystem"), error::getMessage);
    }

    @ParameterizedTest
    @CsvSource({
            "hdfs, broker.fs.defaultFS",
            "hdfs, oss.hdfs.fs.defaultFS",
            "s3, fs.defaultFS"
    })
    public void limitsHadoopExportRootToDirectHdfsProperties(String storage, String property) {
        String sql = "export table T1 to 's3a://exports/results' with " + storage
                + " ('" + property + "'='s3a://exports')";
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> new NereidsParser().parseSingle(sql));
        Assertions.assertTrue(error.getMessage().contains("Default filesystem"), error::getMessage);
    }

    @Test
    public void rejectsLocalExportWithLegacyOptionEnabled() {
        boolean previous = Config.enable_outfile_to_local;
        try {
            Config.enable_outfile_to_local = true;
            ExportCommand command = new ExportCommand(ImmutableList.of("T1"), ImmutableList.of(), Optional.empty(),
                    "file:///tmp/export_", ImmutableMap.of(), Optional.empty());
            Exception error = Assertions.assertThrows(Exception.class, () -> command.run(connectContext, null));
            Assertions.assertTrue(error.getMessage().contains("requires a remote storage destination"),
                    error.getMessage());
            BrokerDesc local = new BrokerDesc("local", StorageType.LOCAL, null);
            AnalysisException explicit = Assertions.assertThrows(AnalysisException.class,
                    () -> local.getFileLocationForExport("results"));
            Assertions.assertTrue(explicit.getMessage().contains("local disk"), explicit.getMessage());
        } finally {
            Config.enable_outfile_to_local = previous;
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"/results/output_", "/results:/output_", "hdfs:results/output_"})
    public void rejectsUnqualifiedHadoopPathBeforeExport(String path) {
        BrokerDesc hdfs = new BrokerDesc(null, ImmutableMap.of("hadoop.username", "doris"));
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> hdfs.getFileLocationForExport(path));
        Assertions.assertTrue(error.getMessage().contains("remote Hadoop filesystem URI"));
    }

    @Test
    public void testLegacyOssHdfsExportUsesHadoopProperties() throws Exception {
        String sql = "export table T1 to 'oss://export-bucket/results/output_' with s3"
                + " ('oss.hdfs.enabled'='true', 'oss.endpoint'='cn-hangzhou.oss-dls.aliyuncs.com',"
                + " 'oss.access_key'='test-ak', 'oss.secret_key'='test-sk')";
        ExportCommand command = (ExportCommand) new NereidsParser().parseSingle(sql);
        ExportJob job = generateExportJob(command);
        Assertions.assertEquals("oss://export-bucket.cn-hangzhou.oss-dls.aliyuncs.com/results/output_",
                job.getExportPath());
        Map<String, String> backendProperties = job.getBrokerDesc().getBackendConfigProperties();
        Assertions.assertEquals("com.aliyun.jindodata.oss.JindoOssFileSystem", backendProperties.get("fs.oss.impl"));
        Assertions.assertEquals("test-ak", backendProperties.get("fs.oss.accessKeyId"));
    }

    private Map<String, String> s3Properties(String endpoint, String region) {
        Map<String, String> properties = new HashMap<>();
        properties.put("s3.endpoint", endpoint);
        properties.put("s3.region", region);
        properties.put("s3.access_key", "test-ak");
        properties.put("s3.secret_key", "test-sk");
        return properties;
    }

    private ExportJob generateExportJob(String path, BrokerDesc broker) throws Exception {
        ExportCommand command = new ExportCommand(ImmutableList.of("T1"), ImmutableList.of(), Optional.empty(),
                path, ImmutableMap.of(), Optional.of(broker));
        return generateExportJob(command);
    }

    private ExportJob generateExportJob(ExportCommand command) throws Exception {
        // Inspect the job before registration so the test never starts an export task.
        Method method = ExportCommand.class.getDeclaredMethod("generateExportJob",
                ConnectContext.class, Map.class, TableNameInfo.class);
        method.setAccessible(true);
        return (ExportJob) method.invoke(command, connectContext, ImmutableMap.of(),
                new TableNameInfo("internal", "export_test", "T1"));
    }

    @Test
    void testEnableInt96TimestampsProperty() {
        Map<String, String> properties = ImmutableMap.of(
                ParquetFileFormatProperties.ENABLE_INT96_TIMESTAMPS, "false");
        ExportCommand exportCommand = new ExportCommand(
                Collections.singletonList("test_table"), Collections.emptyList(), Optional.empty(),
                "file:///tmp/export", properties, Optional.empty());

        Assertions.assertDoesNotThrow(
                () -> Deencapsulation.invoke(exportCommand, "checkPropertyKey", properties));
    }
}
