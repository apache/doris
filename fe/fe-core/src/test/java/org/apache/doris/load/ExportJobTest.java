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
import org.apache.doris.analysis.StorageBackend.StorageType;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.property.fileformat.ParquetFileFormatProperties;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.nio.file.Files;
import java.nio.file.Path;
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
        BrokerDesc restored = new BrokerDesc("HDFS");
        restored.setStorageType(StorageType.HDFS);
        restored.setProperties(Map.of("fs.defaultFS", "hdfs://ns", "dfs.retired", "legacy"));
        Assertions.assertDoesNotThrow(restored::gsonPostProcess);
        Assertions.assertThrows(IllegalArgumentException.class, restored::getBackendConfigProperties);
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
}
