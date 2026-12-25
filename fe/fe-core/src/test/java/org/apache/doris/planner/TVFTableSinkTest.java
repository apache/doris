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
import org.apache.doris.filesystem.FileSystemUtil;
import org.apache.doris.thrift.TTVFTableSink;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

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
        TTVFTableSink sink = bind(path, Map.of("HADOOP.USERNAME", "etl", "FS.DEFAULTFS", "hdfs://nn:8020/base"));
        Assertions.assertEquals("etl", sink.getProperties().get("hadoop.username"));
        Assertions.assertEquals("hdfs://nn:8020", sink.getProperties().get("fs.defaultFS"));
        Assertions.assertFalse(sink.getProperties().containsKey("HADOOP.USERNAME"));
        Assertions.assertEquals("etl", bind(path, Map.of("Hadoop.User.Name", "etl"))
                .getProperties().get("hadoop.username"));
        Assertions.assertEquals("preferred", bind(path, Map.of("hadoop.username", "preferred",
                "Hadoop.User.Name", "legacy")).getProperties().get("hadoop.username"));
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
            String path = "viewfs:///warehouse/output_";
            TTVFTableSink sink = bind(path, Map.of("hadoop.config.resources", "site.xml"));
            Assertions.assertEquals(path, sink.getFilePath());
            Assertions.assertEquals("viewfs:///", sink.getProperties().get("fs.defaultFS"));
        } finally {
            if (previous == null) {
                System.clearProperty("doris.hadoop.config.dir");
            } else {
                System.setProperty("doris.hadoop.config.dir", previous);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
            "hdfs://nn, data/out_, hdfs://nn",
            "hdfs://nn/data, hdfs://nn/data/out_, hdfs://nn",
            "hdfs://nn/data/, hdfs://nn/data/out_, hdfs://nn",
            "viewfs://reports/data, viewfs://reports/data/out_, viewfs://reports",
            "jfs://volume/data, jfs://volume/data/out_, jfs://volume",
            "hdfs://nn, data/part:/out_, hdfs://nn",
            "hdfs://nn/base, /data/out_, hdfs://nn",
            "hdfs://[2001:db8::10]:8020, data/report #1_%, hdfs://[2001:db8::10]:8020",
            "viewfs:///, data/out_, viewfs:///",
            "viewfs://reports, //data/out_, viewfs://reports",
            "jfs://volume, data/out_, jfs://volume",
            "oss://bucket, oss://bucket/data/report #1_%, oss://bucket.cn-shanghai.oss-dls.aliyuncs.com",
            "oss://bucket, data/report #1_%, oss://bucket.cn-shanghai.oss-dls.aliyuncs.com"
    })
    void resolvesWriterPathAgainstRoot(String defaultFs, String path, String expectedRoot) throws Exception {
        Map<String, String> props = new HashMap<>();
        if (defaultFs.startsWith("oss:")) {
            props.put("oss.hdfs.fs.defaultFS", defaultFs);
            props.put("oss.endpoint", "cn-shanghai.oss-dls.aliyuncs.com");
            props.put("oss.access_key", "test-ak");
            props.put("oss.secret_key", "test-sk");
        } else {
            props.put("fs.defaultFS", defaultFs);
        }
        TTVFTableSink sink = bind(path, props);
        String root = expectedRoot.endsWith("/") ? expectedRoot : expectedRoot + "/";
        Assertions.assertEquals(root + path.substring(path.indexOf("data/")), sink.getFilePath());
        Assertions.assertEquals(expectedRoot, sink.getProperties().get("fs.defaultFS"));
        StorageAdapter cleanup = StorageAdapter.ofTvfSink("hdfs", props, path);
        String resolved = cleanup.normalizeSinkPath(path, cleanup.getBackendConfigProperties());
        String parent = path.substring(path.indexOf("data/"), path.lastIndexOf('/') + 1);
        Assertions.assertEquals(root + parent, FileSystemUtil.extractParentDirectory(resolved));
        Assertions.assertEquals(sink.getFilePath(), resolved);
    }

    @Test
    void preservesDistinctNodeIdsAndRejectsAmbiguousTypedKeys() throws Exception {
        String path = "hdfs://ns/data/out_";
        TTVFTableSink sink = bind(path, Map.of(
                "dfs.nameservices", "ns", "dfs.ha.namenodes.ns", "NN,nn",
                "dfs.namenode.rpc-address.ns.NN", "node1:8020",
                "dfs.namenode.rpc-address.ns.nn", "node2:8020",
                "dfs.client.failover.proxy.provider.ns",
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider"));
        Assertions.assertEquals("node1:8020", sink.getProperties().get("dfs.namenode.rpc-address.ns.NN"));
        Assertions.assertEquals("node2:8020", sink.getProperties().get("dfs.namenode.rpc-address.ns.nn"));
        Assertions.assertThrows(AnalysisException.class, () -> bind(path,
                Map.of("fs.defaultFS", "hdfs://ns", "FS.DEFAULTFS", "hdfs://other")));
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    void qualifiesUnnamedPathWithNamedSiteDefault(@TempDir Path dir) throws Exception {
        Files.writeString(dir.resolve("site.xml"), "<configuration><property><name>fs.defaultFS</name>"
                + "<value>viewfs://warehouse</value></property></configuration>");
        String previous = System.setProperty("doris.hadoop.config.dir", dir.toString());
        try {
            String path = "viewfs:///data/output_";
            Map<String, String> props = Map.of("hadoop.config.resources", "site.xml");
            TTVFTableSink sink = bind(path, props);
            Assertions.assertEquals("viewfs://warehouse", sink.getProperties().get("fs.defaultFS"));
            Assertions.assertEquals("viewfs://warehouse/data/output_", sink.getFilePath());
            StorageAdapter cleanup = StorageAdapter.ofTvfSink("hdfs", props, path);
            Assertions.assertEquals(sink.getFilePath(),
                    cleanup.normalizeSinkPath(path, cleanup.getBackendConfigProperties()));
        } finally {
            if (previous == null) {
                System.clearProperty("doris.hadoop.config.dir");
            } else {
                System.setProperty("doris.hadoop.config.dir", previous);
            }
        }
    }

    @Test
    void rejectsDifferentAuthoritiesBeforeCleanup() {
        for (String path : List.of("hdfs://other/data/out_", "hdfs://nn:8020/data/out_")) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> bind(path,
                    Map.of("FS.DEFAULTFS", "hdfs://nn/base", "delete_existing_files", "true")));
            Assertions.assertTrue(error.getMessage().contains("conflicts with fs.defaultFS"), error.getMessage());
        }
    }

    @Test
    void rejectsRootCleanupOnlyWhenRequested() throws Exception {
        Map<String, String> delete = Map.of("fs.defaultFS", "hdfs://nn", "delete_existing_files", "true");
        for (String path : List.of("out_", "/out_", "hdfs://nn/out_", "hdfs://nn/", "hdfs://nn",
                "hdfs://nn//out_", "hdfs://nn/./out_", "hdfs://nn/data/../out_")) {
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, () -> bind(path, delete), path);
            Assertions.assertTrue(error.getMessage().contains("non-root output directory"), error.getMessage());
        }
        Assertions.assertEquals("hdfs://nn/out_", bind("out_", Map.of("fs.defaultFS", "hdfs://nn")).getFilePath());
        Assertions.assertEquals("hdfs://nn/data/", bind("data/", delete).getFilePath());
    }

    @Test
    void defaultsToUnnamedViewFsMountTable() throws Exception {
        TTVFTableSink sink = bind("viewfs:///data/out_", Map.of());
        Assertions.assertEquals("viewfs:///", sink.getProperties().get("fs.defaultFS"));
        Assertions.assertEquals("viewfs:///data/out_", sink.getFilePath());
    }
}
