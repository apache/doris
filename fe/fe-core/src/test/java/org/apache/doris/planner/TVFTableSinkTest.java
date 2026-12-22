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

import org.apache.doris.analysis.OutFileClause;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.UserException;
import org.apache.doris.filesystem.FileSystemUtil;
import org.apache.doris.filesystem.properties.HadoopClientOptions;
import org.apache.doris.thrift.TTVFTableSink;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class TVFTableSinkTest {
    @ParameterizedTest
    @CsvSource({
            "viewfs:///data/out_, viewfs:///",
            "viewfs://warehouse/data/out_, viewfs://warehouse",
            "hdfs://nn:8020/data/out_, hdfs://nn:8020",
            "jfs://volume/data/out_, jfs://volume"
    })
    void derivesDefaultFsForBothWriters(String path, String expected) throws AnalysisException {
        TVFTableSink sink = new TVFTableSink(new PlanNodeId(0), "hdfs",
                Map.of("file_path", path, "format", "csv", "dfs.replication", "2"), List.of());
        sink.bindDataSink();

        TTVFTableSink thrift = sink.toThrift().getTvfTableSink();
        Assertions.assertEquals(path, thrift.getFilePath());
        Assertions.assertEquals(expected, thrift.getProperties().get("fs.defaultFS"));
        Assertions.assertEquals(expected, thrift.getHadoopConfig().get("fs.defaultFS"));
        Assertions.assertEquals("2", thrift.getProperties().get("dfs.replication"));
    }

    @ParameterizedTest
    @CsvSource({
            "hdfs://nn:8020, data/out_, hdfs://nn:8020",
            "hdfs://nn:8020/, ///data/out_, hdfs://nn:8020/",
            "hdfs://nn:8020/base, data/out_, hdfs://nn:8020",
            "hdfs://nn:8020/base/, /data/out_, hdfs://nn:8020",
            "viewfs:///, ///data/out_, viewfs:///",
            "viewfs://reporting/base, data/out_, viewfs://reporting",
            "viewfs://reporting/base/, //data/out_, viewfs://reporting",
            "viewfs:///base, data/out_, viewfs:///",
            "viewfs:/base/, /data/out_, viewfs:///",
            "hdfs://[2001:db8::10]:8020, data/out_, hdfs://[2001:db8::10]:8020",
            "hdfs://[2001:db8::10]:8020/base/, data/out_, hdfs://[2001:db8::10]:8020",
            "hdfs://[2001:db8::10]:8020/base, /data/out_, hdfs://[2001:db8::10]:8020",
            "hdfs://[2001:db8::10]:8020, //data/out_, hdfs://[2001:db8::10]:8020",
            "hdfs://[2001:db8::10]:8020/base/, ///data/report #1_%, hdfs://[2001:db8::10]:8020",
            "hdfs://[2001:db8::10]:8020, /data/report #1_%, hdfs://[2001:db8::10]:8020",
            "jfs://volume, data/out_, jfs://volume",
            "jfs://volume, /data/out_, jfs://volume",
            "jfs://volume/, /data/out_, jfs://volume/",
            "viewfs:///, data/out_, viewfs:///",
            "viewfs:///, /data/out_, viewfs:///",
            "oss://bucket, data/out_, oss://bucket.cn-shanghai.oss-dls.aliyuncs.com",
            "oss://bucket.cn-shanghai.oss-dls.aliyuncs.com, data/report #1_%, "
                    + "oss://bucket.cn-shanghai.oss-dls.aliyuncs.com",
            "oss://bucket, /data/out_, oss://bucket.cn-shanghai.oss-dls.aliyuncs.com",
            "oss://bucket, oss://bucket/data/out_, oss://bucket.cn-shanghai.oss-dls.aliyuncs.com",
            "oss://bucket.cn-shanghai.oss-dls.aliyuncs.com, /data/my report_, "
                    + "oss://bucket.cn-shanghai.oss-dls.aliyuncs.com",
            "oss://bucket, oss://bucket/data/report #1_%, oss://bucket.cn-shanghai.oss-dls.aliyuncs.com"
    })
    void writerPathMatchesResolvedFileSystem(String root, String path, String expectedRoot) throws AnalysisException {
        Map<String, String> props = new HashMap<>(Map.of("file_path", path, "format", "csv"));
        if (root.startsWith("oss:")) {
            props.put("oss.hdfs.fs.defaultFS", root);
            props.put("oss.hdfs.endpoint", "cn-shanghai.oss-dls.aliyuncs.com");
            props.put("oss.hdfs.access_key", "ak");
            props.put("oss.hdfs.secret_key", "sk");
        } else {
            props.put("fs.defaultFS", root);
        }
        TVFTableSink sink = new TVFTableSink(new PlanNodeId(0), "hdfs", props, List.of());
        sink.bindDataSink();

        TTVFTableSink thrift = sink.toThrift().getTvfTableSink();
        Assertions.assertEquals(expectedRoot, thrift.getProperties().get("fs.defaultFS"));
        Assertions.assertEquals(expectedRoot, thrift.getHadoopConfig().get("fs.defaultFS"));
        // The native writer strips the filesystem root, then ensures a leading slash.
        String prefix = expectedRoot.endsWith("/") ? expectedRoot : expectedRoot + "/";
        String fileName = path.substring(path.lastIndexOf('/') + 1);
        Assertions.assertEquals(prefix + "data/" + fileName, thrift.getFilePath());
        Assertions.assertEquals(prefix + "data/", FileSystemUtil.extractParentDirectory(thrift.getFilePath()));
    }

    @ParameterizedTest
    @CsvSource({
            "hdfs://[2001:db8::10]:8020, data/out_",
            "hdfs://[2001:db8::10]:8020, //data/out_",
            "viewfs://reporting, data/out_",
            "viewfs://, //data/out_"
    })
    void cleanupIgnoresDirectoryInDefaultFilesystem(String root, String path) {
        Map<String, String> properties = new HashMap<>(Map.of("fs.defaultFS", root + "/base/"));
        String resolved = TVFTableSink.normalizeSinkPath(
                TVFTableSink.bindRemoteStorage("hdfs", properties, path), path);
        Assertions.assertEquals(root + "/data/", FileSystemUtil.extractParentDirectory(resolved));
    }

    @ParameterizedTest
    @CsvSource({
            "team%2Freporting, team/reporting",
            "team%2FlinkNfly.prod, team/linkNfly.prod",
            "team%2ElinkNfly.prod, team.linkNfly.prod",
            "team.linkNfly.prod%2Farchive, team.linkNfly.prod/archive"
    })
    void selectsDecodedViewFsTableForRelativeWrites(String encoded, String table) throws AnalysisException {
        String root = "viewfs://" + encoded;
        String mount = "fs.viewfs.mounttable." + table + ".link./warehouse";
        String target = "hdfs://nn/reports,2026";
        String path = "warehouse/child/out_";
        Map<String, String> props = HadoopClientOptions.forStatement(Map.of(
                "fs.defaultFS", root + "/base", "file_path", path, "format", "csv", mount, target));
        TVFTableSink sink = new TVFTableSink(new PlanNodeId(0), "hdfs", props, List.of());
        sink.bindDataSink();
        TTVFTableSink thrift = sink.toThrift().getTvfTableSink();
        Assertions.assertEquals(root, thrift.getHadoopConfig().get("fs.defaultFS"));
        Assertions.assertEquals(root + "/" + path, thrift.getFilePath());
        Assertions.assertEquals(target, thrift.getHadoopConfig().get(mount));
        String cleanup = TVFTableSink.normalizeSinkPath(
                TVFTableSink.bindRemoteStorage("hdfs", new HashMap<>(props), path), path);
        URI parent = new org.apache.hadoop.fs.Path(FileSystemUtil.extractParentDirectory(cleanup)).toUri();
        Assertions.assertEquals("/warehouse/child", parent.getPath());
        Assertions.assertEquals(table, URI.create(root).resolve(parent).getAuthority());
        String qualified = thrift.getFilePath();
        Assertions.assertEquals(cleanup, TVFTableSink.normalizeSinkPath(
                TVFTableSink.bindRemoteStorage("hdfs", new HashMap<>(props), qualified), qualified));
    }

    @Test
    void preservesColonInRelativeJfsDirectory() throws AnalysisException {
        TVFTableSink sink = new TVFTableSink(new PlanNodeId(0), "hdfs",
                Map.of("fs.defaultFS", "jfs://volume", "file_path", "snapshot:2026-12-18/out_", "format", "csv"),
                List.of());
        sink.bindDataSink();

        TTVFTableSink thrift = sink.toThrift().getTvfTableSink();
        Assertions.assertEquals("jfs://volume/snapshot:2026-12-18/out_", thrift.getFilePath());
        Assertions.assertEquals("jfs://volume", thrift.getHadoopConfig().get("fs.defaultFS"));
    }

    @ParameterizedTest
    @CsvSource({
            "'', Property 'uri' is required.",
            "file:/data/out_, Unsupported schema: file",
            "file:///data/out_, Unsupported schema: file"
    })
    void defaultFsDoesNotOverrideInvalidPaths(String path, String expectedError) {
        TVFTableSink sink = new TVFTableSink(new PlanNodeId(0), "hdfs",
                Map.of("fs.defaultFS", "jfs://volume", "file_path", path, "format", "csv"), List.of());
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, sink::bindDataSink);
        Assertions.assertTrue(error.getMessage().contains(expectedError), error::getMessage);
    }

    @Test
    void qualifiedViewFsWriteUsesDestinationForBothWriters() throws AnalysisException {
        String root = "viewfs://team.linkNfly.prod";
        String mount = "fs.viewfs.mounttable.team.linkNfly.prod.link./warehouse";
        Map<String, String> props = HadoopClientOptions.forStatement(Map.of(
                "fs.defaultFS", "viewfs://team", "file_path", root + "/warehouse/out_", "format", "csv",
                mount, "hdfs://nn/reports,2026"));
        TVFTableSink sink = new TVFTableSink(new PlanNodeId(0), "hdfs", props, List.of());
        sink.bindDataSink();
        TTVFTableSink thrift = sink.toThrift().getTvfTableSink();
        Assertions.assertEquals(root, thrift.getHadoopConfig().get("fs.defaultFS"));
        Assertions.assertEquals(root, thrift.getProperties().get("fs.defaultFS"));
        Assertions.assertEquals(props.get(mount), thrift.getHadoopConfig().get(mount));
    }

    @Test
    void preservesEscapedViewFsConnectionRoot() throws AnalysisException {
        String root = "viewfs://team%25reporting";
        String path = "warehouse/child/out_";
        String mount = "fs.viewfs.mounttable.team%reporting.link./warehouse";
        Map<String, String> props = Map.of("fs.defaultFS", root + "/base", "file_path", path, "format", "csv",
                mount, "hdfs://nn:8020/reports");
        TVFTableSink sink = new TVFTableSink(new PlanNodeId(0), "hdfs", props, List.of());
        sink.bindDataSink();

        TTVFTableSink thrift = sink.toThrift().getTvfTableSink();
        Assertions.assertEquals(root, thrift.getProperties().get("fs.defaultFS"));
        Assertions.assertEquals(root, thrift.getHadoopConfig().get("fs.defaultFS"));
        Assertions.assertEquals("team%reporting", URI.create(thrift.getHadoopConfig().get("fs.defaultFS"))
                .getAuthority());
        Assertions.assertEquals(props.get(mount), thrift.getHadoopConfig().get(mount));
        Assertions.assertEquals(root + "/" + path, thrift.getFilePath());
        String cleanup = TVFTableSink.normalizeSinkPath(
                TVFTableSink.bindRemoteStorage("hdfs", new HashMap<>(props), path), path);
        Assertions.assertEquals("viewfs://team%reporting/warehouse/child/",
                FileSystemUtil.extractParentDirectory(cleanup));
    }

    @Test
    void outfileKeepsMountUntilDestinationIsBound() throws UserException {
        String mount = "fs.viewfs.mounttable.team.reporting.link./warehouse";
        Map<String, String> options = HadoopClientOptions.forStatement(Map.of(
                "fs.defaultFS", "viewfs://team", mount, "hdfs://nn:8020/reports"));
        OutFileClause outfile = new OutFileClause("viewfs://team.reporting/warehouse/child/out_", "csv", options);
        outfile.analyze(List.of(), List.of());
        Map<String, String> backend = outfile.getBrokerDesc().getBackendConfigProperties();
        Assertions.assertEquals("viewfs://team.reporting", backend.get("fs.defaultFS"));
        Assertions.assertEquals("hdfs://nn:8020/reports", backend.get(mount));
    }

    @Test
    void outfileKeepsDefaultViewFsMountTable() throws UserException {
        OutFileClause outfile = new OutFileClause("viewfs:///data/out_", "csv",
                Map.of("hadoop.username", "doris", "dfs.replication", "2"));
        outfile.analyze(List.of(), List.of());

        Map<String, String> backend = outfile.getBrokerDesc().getBackendConfigProperties();
        Assertions.assertEquals("viewfs:///", backend.get("fs.defaultFS"));
        Assertions.assertEquals("2", backend.get("dfs.replication"));
    }
}
