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

package org.apache.doris.planner;

import org.apache.doris.common.AnalysisException;
import org.apache.doris.datasource.storage.StorageAdapter;
import org.apache.doris.thrift.TTVFTableSink;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class TVFTableSinkTest {
    private static TTVFTableSink bind(String path, Map<String, String> properties) throws AnalysisException {
        Map<String, String> input = new HashMap<>(properties);
        input.put("file_path", path);
        TVFTableSink sink = new TVFTableSink(new PlanNodeId(1), "hdfs", input, List.of());
        sink.bindDataSink();
        TTVFTableSink writer = sink.toThrift().getTvfTableSink();
        Assertions.assertEquals(writer.getProperties(), writer.getHadoopConfig());
        return writer;
    }

    @Test
    void preservesOutputPrefixWhenInferringDefault() throws Exception {
        String path = "hdfs://nn:8020/team reports/output_";
        TTVFTableSink sink = bind(path, Map.of("hadoop.username", "etl"));
        Assertions.assertEquals(path, sink.getFilePath());
        Assertions.assertEquals("hdfs://nn:8020", sink.getProperties().get("fs.defaultFS"));
    }

    @Test
    void bindsTypedNamesCaseInsensitivelyAndChecksTheirValues() throws Exception {
        String path = "hdfs://nn:8020/output_";
        TTVFTableSink sink = bind(path, Map.of("HADOOP.USERNAME", "etl", "FS.DEFAULTFS", "hdfs://nn:8020"));
        Assertions.assertEquals("etl", sink.getProperties().get("hadoop.username"));
        Assertions.assertEquals("hdfs://nn:8020", sink.getProperties().get("fs.defaultFS"));
        Assertions.assertFalse(sink.getProperties().containsKey("HADOOP.USERNAME"));
        Assertions.assertEquals("hdfs://nn:8020", bind(path, Map.of("FS.DEFAULTFS", "  "))
                .getProperties().get("fs.defaultFS"));
        Assertions.assertThrows(AnalysisException.class, () -> bind(path, Map.of("FS.DEFAULTFS", "file:///")));
        Assertions.assertThrows(AnalysisException.class, () -> bind(path, Map.of("HADOOP.UNLISTED", "unused")));
    }

    @Test
    void keepsHaIdentifiersCaseSensitive() throws Exception {
        TTVFTableSink sink = bind("hdfs://MyNS/output_", Map.of(
                "HADOOP.USERNAME", "etl", "dfs.nameservices", "MyNS", "dfs.ha.namenodes.MyNS", "NodeA,NodeB",
                "dfs.namenode.rpc-address.MyNS.NodeA", "  nn1:8020  ",
                "dfs.namenode.rpc-address.MyNS.NodeB", "nn2:8020",
                "dfs.client.failover.proxy.provider.MyNS",
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider"));
        Assertions.assertEquals("nn1:8020", sink.getProperties().get("dfs.namenode.rpc-address.MyNS.NodeA"));
        Assertions.assertFalse(sink.getProperties().containsKey("dfs.namenode.rpc-address.myns.nodea"));
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    void authoritylessPathKeepsXmlDefault(@TempDir Path dir) throws Exception {
        Files.writeString(dir.resolve("site.xml"), "<configuration><property><name>fs.defaultFS</name>"
                + "<value>viewfs:///</value></property></configuration>");
        String previous = System.setProperty("doris.hadoop.config.dir", dir.toString());
        try {
            TTVFTableSink relative = bind("warehouse/output_", Map.of("hadoop.config.resources", "site.xml"));
            Assertions.assertEquals("viewfs:///", relative.getProperties().get("fs.defaultFS"));

            String path = "viewfs:///warehouse/output_";
            TTVFTableSink sink = bind(path, Map.of("hadoop.config.resources", "site.xml"));
            Assertions.assertEquals(path, sink.getFilePath());
            Assertions.assertEquals("viewfs:///", sink.getProperties().get("fs.defaultFS"));

            TTVFTableSink singleSlash = bind("viewfs:/warehouse/output_",
                    Map.of("hadoop.config.resources", "site.xml"));
            Assertions.assertEquals(path, singleSlash.getFilePath());
            Assertions.assertEquals("viewfs:///", singleSlash.getProperties().get("fs.defaultFS"));

            Files.writeString(dir.resolve("named.xml"), "<configuration><property><name>fs.defaultFS</name>"
                    + "<value>viewfs://Table</value></property></configuration>");
            Map<String, String> props = Map.of("hadoop.config.resources", "named.xml");
            TTVFTableSink configured = bind(path, props);
            Assertions.assertEquals("viewfs://Table/warehouse/output_", configured.getFilePath());
            Files.writeString(dir.resolve("named.xml"), "<configuration><property><name>fs.defaultFS</name>"
                    + "<value>viewfs://Table/prefix</value></property></configuration>");
            Map<String, String> input = new HashMap<>(props);
            input.put("file_path", path);
            TVFTableSink plan = new TVFTableSink(new PlanNodeId(1), "hdfs", input, List.of());
            plan.bindDataSink();
            TTVFTableSink named = plan.toThrift().getTvfTableSink();
            Assertions.assertEquals("viewfs://Table/warehouse/output_", named.getFilePath());
            Assertions.assertEquals("viewfs://Table", named.getProperties().get("fs.defaultFS"));
            Files.delete(dir.resolve("named.xml"));
            StorageAdapter cleanup = plan.getStorageAdapter();
            Assertions.assertEquals("viewfs://Table/prefix",
                    cleanup.getBackendConfigProperties().get("fs.defaultFS"));
            Assertions.assertEquals(named.getFilePath(), cleanup.validateAndNormalizeUri(plan.getFilePath()));
        } finally {
            if (previous == null) {
                System.clearProperty("doris.hadoop.config.dir");
            } else {
                System.setProperty("doris.hadoop.config.dir", previous);
            }
        }
    }

    @Test
    void nativeS3WithSharedHadoopConfigUsesSameStoreForCleanup() throws Exception {
        String path = "s3://bucket/data/out_";
        TVFTableSink plan = new TVFTableSink(new PlanNodeId(1), "s3", Map.of(
                "file_path", path, "delete_existing_files", "true", "hadoop.config.resources", "site.xml",
                "s3.endpoint", "s3.us-west-2.amazonaws.com", "s3.region", "us-west-2",
                "s3.access_key", "ak", "s3.secret_key", "sk"), List.of());
        plan.bindDataSink();
        TTVFTableSink writer = plan.toThrift().getTvfTableSink();
        Assertions.assertEquals(path, writer.getFilePath());
        Assertions.assertEquals("us-west-2", writer.getProperties().get("AWS_REGION"));
        StorageAdapter cleanup = plan.getStorageAdapter();
        Assertions.assertEquals("S3", cleanup.getSpiProperties().providerName());
        Assertions.assertEquals(path, cleanup.validateAndNormalizeUri(plan.getFilePath()));
    }

    @Test
    void rejectsConflictingTvfInputs() {
        Assertions.assertThrows(AnalysisException.class, () -> bind("hdfs://ns/data/out_",
                Map.of("fs.defaultFS", "hdfs://ns", "FS.DEFAULTFS", "hdfs://other")));
    }
}
