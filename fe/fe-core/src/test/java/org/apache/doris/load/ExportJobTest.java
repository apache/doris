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

package org.apache.doris.load;

import org.apache.doris.analysis.BrokerDesc;
import org.apache.doris.analysis.OutFileClause;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.StorageBackend.StorageType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.property.fileformat.ParquetFileFormatProperties;
import org.apache.doris.nereids.glue.LogicalPlanAdapter;
import org.apache.doris.nereids.trees.plans.commands.EmptyCommand;
import org.apache.doris.persist.gson.GsonUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class ExportJobTest {

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    public void testHdfsOutfileRebindsOnlyUserInputs(@TempDir Path dir) throws Exception {
        Files.writeString(dir.resolve("site.xml"), "<configuration>"
                + "<property><name>dfs.operator.option</name><value>operator</value></property>"
                + "<property><name>dfs.nameservices</name><value>ns</value></property>"
                + "<property><name>dfs.ha.namenodes.ns</name><value>nn1,nn2</value></property>"
                + "<property><name>dfs.namenode.rpc-address.ns.nn1</name><value>host1:8020</value></property>"
                + "<property><name>dfs.namenode.rpc-address.ns.nn2</name><value>host2:8020</value></property>"
                + "<property><name>dfs.client.failover.proxy.provider.ns</name><value>operator</value></property>"
                + "</configuration>");
        String previous = System.setProperty("doris.hadoop.config.dir", dir.toString());
        try {
            Map<String, String> inputs = Map.of("fs.defaultFS", "hdfs://ns", "hadoop.config.resources", "site.xml",
                    "dfs.client.use.datanode.hostname", "true", "hadoop.username", "user");
            ExportJob job = new ExportJob(1);
            job.setFormat("parquet");
            job.setMaxFileSize("");
            BrokerDesc desc = new BrokerDesc("HDFS", StorageType.HDFS, inputs);
            Assertions.assertEquals("hdfs://ns/output", desc.getFileLocationForExport("hdfs:///output"));
            job.setBrokerDesc(desc);
            Map<String, String> outfile = Deencapsulation.invoke(job, "convertOutfileProperties");
            Assertions.assertTrue(outfile.entrySet().containsAll(inputs.entrySet()));
            Assertions.assertFalse(outfile.containsKey("dfs.operator.option"));
            Assertions.assertFalse(outfile.containsKey("dfs.nameservices"));
            Assertions.assertFalse(outfile.containsKey("doris.fs.cache.key.hdfs"));
            BrokerDesc rebound = new BrokerDesc(null, outfile);
            Assertions.assertEquals("operator", rebound.getBackendConfigProperties().get("dfs.operator.option"));

            // SQL supplies the service name, but the site's node list cannot be replayed by an older FE.
            Map<String, String> mixed = Map.of("fs.defaultFS", "hdfs://ns", "hadoop.config.resources", "site.xml",
                    "dfs.nameservices", "ns");
            BrokerDesc restored = replayDescriptor(mixed, "hdfs://ns/out_");
            assertLegacyBindingSkipped(restored);
            Assertions.assertEquals(mixed, restored.getProperties());
            Assertions.assertEquals("host1:8020",
                    restored.getBackendConfigProperties().get("dfs.namenode.rpc-address.ns.nn1"));
        } finally {
            if (previous == null) {
                System.clearProperty("doris.hadoop.config.dir");
            } else {
                System.setProperty("doris.hadoop.config.dir", previous);
            }
        }
    }

    @Test
    public void testHadoopExportRebindsRemoteDefaultOnlyWithDestination() {
        String defaultFs = "abfss://exports@account.dfs.core.windows.net";
        String path = defaultFs + "/output/";
        Map<String, String> inputs = Map.of("fs.defaultFS", defaultFs, "hadoop.username", "doris");
        ExportJob job = new ExportJob(1);
        job.setFormat("parquet");
        job.setMaxFileSize("");
        job.setBrokerDesc(new BrokerDesc("HDFS", StorageType.HDFS, inputs, path));
        Map<String, String> outfile = Deencapsulation.invoke(job, "convertOutfileProperties");
        Assertions.assertEquals(defaultFs, outfile.get("fs.defaultFS"));
        Assertions.assertEquals(defaultFs,
                new BrokerDesc(null, outfile, path).getBackendConfigProperties().get("fs.defaultFS"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new BrokerDesc(null, outfile));
    }

    @Test
    public void testHadoopExportRebindsDefaultInferredFromUri() {
        String path = "hdfs://ns/output/";
        ExportJob job = new ExportJob(1);
        job.setFormat("parquet");
        job.setMaxFileSize("");
        job.setBrokerDesc(new BrokerDesc("HDFS", StorageType.HDFS, Map.of("URI", path), path));
        Map<String, String> outfile = Deencapsulation.invoke(job, "convertOutfileProperties");
        BrokerDesc rebound = new BrokerDesc(null, outfile, path);
        Assertions.assertEquals(StorageType.HDFS, rebound.getStorageType());
        Assertions.assertEquals("hdfs://ns", rebound.getBackendConfigProperties().get("fs.defaultFS"));
        Assertions.assertFalse(rebound.getBackendConfigProperties().containsKey("URI"));
    }

    @Test
    public void testHdfsPolicyRejectionDoesNotFallBackToBroker() {
        Map<String, String> raw = Map.of("fs.defaultFS", "hdfs://ns", "dfs.unlisted", "ignored");
        Assertions.assertThrows(IllegalArgumentException.class, () -> new BrokerDesc(null, raw));
        Assertions.assertThrows(IllegalArgumentException.class, () -> new BrokerDesc("HDFS", StorageType.HDFS, raw));
    }

    @Test
    public void testHdfsReplayDefersValidationUntilUse() {
        BrokerDesc restored = GsonUtils.GSON.fromJson(
                "{\"st\":\"HDFS\",\"prop\":{\"fs.defaultFS\":\"hdfs://ns\",\"dfs.retired\":\"legacy\"}}",
                BrokerDesc.class);
        Assertions.assertThrows(IllegalArgumentException.class, restored::getBackendConfigProperties);
    }

    @Test
    public void testRestoredHadoopWriterChecksDestinationRegardlessOfStoredType() {
        BrokerDesc restored = GsonUtils.GSON.fromJson(
                "{\"st\":\"S3\",\"prop\":{\"fs.defaultFS\":\"hdfs://ns\"}}", BrokerDesc.class);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> restored.getFileLocationForExport("output/"));
        Assertions.assertTrue(error.getMessage().contains("remote Hadoop filesystem URI"));
    }

    @Test
    public void testLegacyOssHdfsExportReplayDefersValidationUntilUse() throws Exception {
        // Historical WITH S3 jobs persist the declared type and the unfiltered OSS-HDFS input.
        String json = "{\"state\":\"FINISHED\",\"brokerDesc\":{\"st\":\"S3\",\"nm\":\"S3\",\"prop\":{"
                + "\"oss.hdfs.enabled\":\"true\",\"oss.endpoint\":\"cn-hangzhou.oss-dls.aliyuncs.com\","
                + "\"oss.access_key\":\"test-ak\",\"oss.secret_key\":\"test-sk\","
                + "\"dfs.client.socketcache.capacity\":\"64\"}}}";
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            Text.writeString(out, json);
        }
        ExportJob restored;
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            restored = ExportJob.read(in);
        }
        Assertions.assertEquals(ExportJobState.FINISHED, restored.getState());
        BrokerDesc desc = restored.getBrokerDesc();
        Assertions.assertEquals(StorageType.S3, desc.getStorageType());
        Assertions.assertEquals("64", desc.getProperties().get("dfs.client.socketcache.capacity"));
        IllegalArgumentException error = Assertions.assertThrows(
                IllegalArgumentException.class, desc::getBackendConfigProperties);
        Assertions.assertTrue(error.getMessage().contains("dfs.client.socketcache.capacity"), error.getMessage());
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"oss://export-bucket", "oss://export-bucket/",
            "oss://export-bucket.cn-hangzhou.oss-dls.aliyuncs.com"})
    public void testOssHdfsExportOutfileWriter(String explicitDefault) throws Exception {
        String root = "oss://export-bucket.cn-hangzhou.oss-dls.aliyuncs.com";
        String path = "oss://export-bucket/results/output_";
        Map<String, String> inputs = new HashMap<>(Map.of("oss.hdfs.enabled", "true",
                "oss.endpoint", "cn-hangzhou.oss-dls.aliyuncs.com",
                "oss.access_key", "test-ak", "oss.secret_key", "test-sk"));
        if (explicitDefault != null) {
            inputs.put("oss.hdfs.fs.defaultFS", explicitDefault);
        }
        ExportJob job = new ExportJob(1);
        job.setFormat("parquet");
        job.setMaxFileSize("");
        BrokerDesc desc = new BrokerDesc("S3", StorageType.S3, inputs, path);
        job.setBrokerDesc(desc);
        job.setExportPath(desc.getFileLocationForExport(path));
        Map<String, String> outfile = Deencapsulation.invoke(job, "convertOutfileProperties");
        Assertions.assertFalse(outfile.containsKey("fs.oss.impl"));
        OutFileClause clause = new OutFileClause(job.getExportPath(), job.getFormat(), outfile);
        clause.analyze(List.of(new SlotRef(Type.INT, true)), List.of("id"));
        Assertions.assertEquals(StorageType.HDFS, clause.getBrokerDesc().getStorageType());
        Assertions.assertEquals(root + "/results/output_", clause.toSinkOptions().getFilePath());
        Map<String, String> backend = clause.toSinkOptions().getBrokerProperties();
        Assertions.assertEquals(root, backend.get("fs.defaultFS"));
        Assertions.assertEquals("com.aliyun.jindodata.oss.JindoOssFileSystem", backend.get("fs.oss.impl"));
        Assertions.assertEquals("test-ak", backend.get("fs.oss.accessKeyId"));
        Assertions.assertEquals("test-sk", backend.get("fs.oss.accessKeySecret"));
    }

    @Test
    public void testJuiceFsOutfileInfersProviderFromDestination() throws Exception {
        String path = "jfs://cluster/data/out_";
        String meta = "redis://localhost:6379/0";
        OutFileClause clause = new OutFileClause(path, "parquet", Map.of("hadoop.username", "writer",
                "fs.jfs.impl", "io.juicefs.JuiceFileSystem", "juicefs.meta", meta));
        clause.analyze(List.of(new SlotRef(Type.INT, true)), List.of("id"));
        Assertions.assertEquals("JFS", clause.getBrokerDesc().getStorageAdapter().getSpiProperties().providerName());
        Assertions.assertEquals("jfs://cluster", clause.toSinkOptions().getBrokerProperties().get("fs.defaultFS"));
        Assertions.assertEquals(meta, clause.toSinkOptions().getBrokerProperties().get("juicefs.meta"));
    }

    @Test
    public void testExportWithOnlyBlankDefaultRebindsToHdfs() throws Exception {
        String path = "hdfs://nn/data/out_";
        ExportJob job = new ExportJob(1);
        job.setFormat("parquet");
        job.setMaxFileSize("");
        BrokerDesc desc = new BrokerDesc("HDFS", StorageType.HDFS, Map.of("fs.defaultFS", ""), path);
        job.setExportPath(desc.getFileLocationForExport(path));
        job.setBrokerDesc(desc);
        assertWriterRoot(path, Deencapsulation.invoke(job, "convertOutfileProperties"), "hdfs://nn");
    }

    @Test
    public void testJuiceFsOutfileTrimsDefaultBeforeRouting() throws Exception {
        String meta = "redis://localhost:6379/0";
        OutFileClause clause = new OutFileClause("jfs://cluster/results/output_", "parquet",
                Map.of("fs.defaultFS", "  jfs://cluster  ", "juicefs.meta", meta));
        clause.analyze(List.of(new SlotRef(Type.INT, true)), List.of("id"));
        Assertions.assertEquals(StorageType.HDFS, clause.getBrokerDesc().getStorageType());
        Map<String, String> backend = clause.toSinkOptions().getBrokerProperties();
        Assertions.assertEquals("jfs://cluster", backend.get("fs.defaultFS"));
        Assertions.assertEquals(meta, backend.get("juicefs.meta"));
    }

    @Test
    public void testEnableInt96TimestampsOutfileProperty() {
        ExportJob exportJob = new ExportJob(1);
        exportJob.setFormat("parquet");
        exportJob.setMaxFileSize("");
        exportJob.setBrokerDesc(new BrokerDesc("local"));

        Map<String, String> outfileProperties =
                Deencapsulation.invoke(exportJob, "convertOutfileProperties");
        Assertions.assertFalse(outfileProperties.containsKey(
                ParquetFileFormatProperties.ENABLE_INT96_TIMESTAMPS));

        exportJob.setEnableInt96Timestamps("false");
        outfileProperties = Deencapsulation.invoke(exportJob, "convertOutfileProperties");
        Assertions.assertEquals("false", outfileProperties.get(
                ParquetFileFormatProperties.ENABLE_INT96_TIMESTAMPS));
    }

    @ParameterizedTest
    @ValueSource(strings = {"viewfs:///", "viewfs://cluster", "hdfs://[2001:db8::10]:8020"})
    public void testOutfileAndExportWriterRoot(String root) throws Exception {
        assertOutfileAndExportRoot(root, Map.of("hadoop.username", "etl"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"webhdfs", "swebhdfs"})
    public void testWebHdfsPhysicalHostCase(String scheme) throws Exception {
        Map<String, String> inputs = Map.of("fs.defaultFS", scheme + "://nn.example.org:9870");
        assertOutfileAndExportRoot(scheme + "://NN.EXAMPLE.ORG:9870", inputs);
        String other = scheme + "://NN.EXAMPLE.ORG:9871";
        IllegalArgumentException conflict = Assertions.assertThrows(IllegalArgumentException.class,
                () -> assertWriterRoot(other + "/data/out_", inputs, other));
        Assertions.assertEquals("Unsupported Hadoop property: fs.defaultFS", conflict.getMessage());
    }

    private static void assertOutfileAndExportRoot(String root, Map<String, String> inputs) throws Exception {
        String path = root + (root.endsWith("/") ? "" : "/") + "data/out_";
        assertWriterRoot(path, inputs, root);
        ExportJob job = new ExportJob(1);
        job.setFormat("parquet");
        job.setMaxFileSize("");
        BrokerDesc desc = new BrokerDesc("HDFS", StorageType.HDFS, inputs, path);
        job.setBrokerDesc(desc);
        job.setExportPath(desc.getFileLocationForExport(path));
        assertWriterRoot(job.getExportPath(), Deencapsulation.invoke(job, "convertOutfileProperties"), root);
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    public void testUnqualifiedOutfileRespectsXmlDefault(@TempDir Path dir) throws Exception {
        Files.writeString(dir.resolve("site.xml"), "<configuration><property><name>fs.defaultFS</name>"
                + "<value>viewfs://warehouse</value></property></configuration>");
        String previous = System.setProperty("doris.hadoop.config.dir", dir.toString());
        try {
            Map<String, String> xml = Map.of("hadoop.config.resources", "site.xml");
            assertWriterRoot("viewfs:///data/out_", xml, "viewfs://warehouse");
            String path = "viewfs:/data/out_";
            assertWriterRoot(path, xml, "viewfs://warehouse");
            Files.writeString(dir.resolve("site.xml"), "<configuration><property><name>fs.defaultFS</name>"
                    + "<value>viewfs:///</value></property></configuration>");
            BrokerDesc desc = new BrokerDesc("HDFS", StorageType.HDFS, xml, path);
            String export = desc.getFileLocationForExport(path);
            Assertions.assertEquals("viewfs:///data/out_", export);
            Assertions.assertEquals(export, desc.getFileLocationForExport(export));
            assertWriterRoot(path, xml, "viewfs:///");
            assertWriterRoot(export, xml, "viewfs:///");
        } finally {
            if (previous == null) {
                System.clearProperty("doris.hadoop.config.dir");
            } else {
                System.setProperty("doris.hadoop.config.dir", previous);
            }
        }
    }

    @Test
    public void testEquivalentPhysicalNameNodeDoesNotChangeWriterRoot() throws Exception {
        Map<String, String> inputs = Map.of("fs.defaultFS", "hdfs://nn.example.org:8020");
        for (String root : List.of("hdfs://NN.EXAMPLE.ORG:8020", "hdfs://nn.example.org")) {
            String path = root + "/data/out_";
            BrokerDesc desc = new BrokerDesc("HDFS", StorageType.HDFS, inputs, path);
            Assertions.assertEquals(path, desc.getFileLocationForExport(path));
            assertWriterRoot(path, inputs, root);
        }
        Assertions.assertThrows(AnalysisException.class,
                () -> assertWriterRoot("viewfs://Table/data/out_", Map.of("fs.defaultFS", "viewfs://table"),
                        "viewfs://Table"));
        Assertions.assertThrows(AnalysisException.class,
                () -> assertWriterRoot("hdfs://nn.example.org:8021/data/out_", inputs, "hdfs://nn.example.org:8021"));
        Map<String, String> logical = Map.of("fs.defaultFS", "hdfs://ns", "dfs.nameservices", "ns",
                "dfs.ha.namenodes.ns", "a,b", "dfs.namenode.rpc-address.ns.a", "a:8020",
                "dfs.namenode.rpc-address.ns.b", "b:8020", "dfs.client.failover.proxy.provider.ns",
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider");
        AnalysisException conflict = Assertions.assertThrows(AnalysisException.class,
                () -> assertWriterRoot("hdfs://NS/data/out_", logical, "hdfs://NS"));
        Assertions.assertTrue(conflict.getMessage().contains("conflicts with fs.defaultFS"));
        for (String scheme : List.of("webhdfs", "swebhdfs")) {
            String path = scheme + "://NS/data/out_";
            Map<String, String> web = new HashMap<>(logical);
            web.put("fs.defaultFS", scheme + "://ns");
            BrokerDesc desc = new BrokerDesc("HDFS", StorageType.HDFS, web, path);
            IllegalArgumentException mismatch = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> desc.getFileLocationForExport(path));
            Assertions.assertEquals("Output filesystem conflicts with fs.defaultFS", mismatch.getMessage());
        }
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    public void testExportJournalSkipsLegacyXmlBinding(@TempDir Path dir) throws Exception {
        Files.writeString(dir.resolve("site.xml"), "<configuration><property><name>fs.defaultFS</name>"
                + "<value>hdfs://ns</value></property></configuration>");
        String previous = System.setProperty("doris.hadoop.config.dir", dir.toString());
        try {
            Map<String, String> xml = Map.of("hadoop.config.resources", "site.xml");
            BrokerDesc hdfs = replayDescriptor(xml, "hdfs://ns/out_");
            assertLegacyBindingSkipped(hdfs);
            Assertions.assertEquals(xml, hdfs.getProperties());
            Assertions.assertFalse(hdfs.getProperties().containsKey("fs.defaultFS"));
            Assertions.assertEquals("hdfs://ns", hdfs.getBackendConfigProperties().get("fs.defaultFS"));
            BrokerDesc jfs = replayDescriptor(Map.of("juicefs.meta", "redis://localhost:6379/0"), "jfs://vol/out_");
            Assertions.assertEquals("jfs://vol", jfs.getProperties().get("uri"));
            Assertions.assertEquals("JFS", jfs.getStorageAdapter().getSpiProperties().providerName());
            Map<String, String> oss = Map.of("oss.hdfs.enabled", "true", "oss.hdfs.hadoop.config.resources",
                    "site.xml", "oss.endpoint", "cn-hangzhou.oss-dls.aliyuncs.com",
                    "oss.access_key", "test-ak", "oss.secret_key", "test-sk");
            BrokerDesc s3 = new BrokerDesc("S3", StorageType.S3, oss, "oss://bucket/out_");
            BrokerDesc restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(s3), BrokerDesc.class);
            assertLegacyBindingSkipped(restored);
            Assertions.assertEquals(oss, restored.getProperties());
            Assertions.assertEquals("OSS_HDFS", restored.getStorageAdapter().getSpiProperties().providerName());
        } finally {
            if (previous == null) {
                System.clearProperty("doris.hadoop.config.dir");
            } else {
                System.setProperty("doris.hadoop.config.dir", previous);
            }
        }
    }

    private static void assertLegacyBindingSkipped(BrokerDesc restored) {
        // A non-broker descriptor with an empty prop skips eager binding even without the HDFS plugin.
        Assertions.assertEquals(GsonUtils.GSON.toJsonTree(Map.of()),
                GsonUtils.GSON.toJsonTree(restored).getAsJsonObject().getAsJsonObject("prop"));
    }

    private static BrokerDesc replayDescriptor(Map<String, String> inputs, String path) {
        BrokerDesc desc = new BrokerDesc("HDFS", StorageType.HDFS, inputs, path);
        return GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(desc), BrokerDesc.class);
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    public void testExportWritersUseCleanupMountAfterSiteChange(@TempDir Path dir) throws Exception {
        String key = "fs.viewfs.mounttable.export.link./data";
        String uri = "viewfs://export/data/out_";
        Path site = dir.resolve("export.xml");
        String xml = "<configuration><property><name>" + key
                + "</name><value>hdfs://old/data</value></property></configuration>";
        Files.writeString(site, xml);
        String previous = System.setProperty("doris.hadoop.config.dir", dir.toString());
        try {
            Map<String, String> props = Map.of("hadoop.config.resources", "export.xml", "fs.defaultFS",
                    "viewfs://export", "dfs.replication", "2");
            BrokerDesc cleanup = new BrokerDesc("HDFS", StorageType.HDFS, props, uri);
            ExportJob job = new ExportJob(1);
            job.setFormat("parquet");
            job.setMaxFileSize("");
            job.setBrokerDesc(cleanup);
            Map<String, String> inputs = Deencapsulation.invoke(job, "convertOutfileProperties");
            Assertions.assertFalse(inputs.containsKey(key));
            Assertions.assertFalse(GsonUtils.GSON.toJson(cleanup).contains("hdfs://old/data"));
            Files.writeString(site, xml.replace("old", "new"));
            Assertions.assertEquals("hdfs://old/data", cleanup.getBackendConfigProperties().get(key));
            for (int task = 0; task < 2; task++) {
                LogicalPlanAdapter plan = Deencapsulation.invoke(job, "generateLogicalPlanAdapter", new EmptyCommand());
                OutFileClause writer = new OutFileClause(uri, "parquet", inputs,
                        plan.getStatementContext().getExportStorageSnapshot());
                writer.analyze(List.of(new SlotRef(Type.INT, true)), List.of("id"));
                Map<String, String> conf = writer.toSinkOptions().getBrokerProperties();
                Assertions.assertEquals("hdfs://old/data", conf.get(key));
                Assertions.assertEquals("2", conf.get("dfs.replication"));
                Assertions.assertEquals("viewfs://export", conf.get("fs.defaultFS"));
            }
            BrokerDesc next = new BrokerDesc("HDFS", StorageType.HDFS, props, uri);
            Assertions.assertEquals("hdfs://new/data", next.getBackendConfigProperties().get(key));
            Map<String, String> invalid = new HashMap<>(inputs);
            invalid.put("fs.unlisted", "unsupported");
            OutFileClause writer = new OutFileClause(uri, "parquet", invalid, cleanup.getExportStorageSnapshot());
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> writer.analyze(List.of(new SlotRef(Type.INT, true)), List.of("id")));
        } finally {
            if (previous == null) {
                System.clearProperty("doris.hadoop.config.dir");
            } else {
                System.setProperty("doris.hadoop.config.dir", previous);
            }
        }
    }

    @Test
    public void testWriterChecksExplicitDefaultBeforeRebinding() throws Exception {
        String path = "hdfs://nn/data/out_";
        Map<String, String> inputs = Map.of("fs.defaultFS", "hdfs://nn/data");
        assertWriterRoot(path, inputs, "hdfs://nn");
        Map<String, String> different = Map.of("fs.defaultFS", "hdfs://other/data");
        BrokerDesc desc = new BrokerDesc("HDFS", StorageType.HDFS, different, path);
        IllegalArgumentException export = Assertions.assertThrows(IllegalArgumentException.class,
                () -> desc.getFileLocationForExport(path));
        Assertions.assertTrue(export.getMessage().contains("conflicts with fs.defaultFS"), export.getMessage());
        AnalysisException outfile = Assertions.assertThrows(AnalysisException.class,
                () -> assertWriterRoot(path, different, "hdfs://nn"));
        Assertions.assertTrue(outfile.getMessage().contains("conflicts with fs.defaultFS"), outfile.getMessage());
    }

    private static void assertWriterRoot(String path, Map<String, String> inputs, String expected) throws Exception {
        OutFileClause clause = new OutFileClause(path, "parquet", inputs);
        clause.analyze(List.of(new SlotRef(Type.INT, true)), List.of("id"));
        Assertions.assertEquals(expected, clause.toSinkOptions().getBrokerProperties().get("fs.defaultFS"));
        String prefix = expected.endsWith("/") ? expected : expected + "/";
        Assertions.assertEquals(prefix + "data/out_", clause.toSinkOptions().getFilePath());
    }
}
