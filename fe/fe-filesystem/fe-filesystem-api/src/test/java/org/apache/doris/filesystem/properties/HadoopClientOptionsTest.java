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

package org.apache.doris.filesystem.properties;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;

class HadoopClientOptionsTest {
    @Test
    void selectsStatementOptionsWithoutChangingInput() {
        Map<String, String> input = Map.of("format", "parquet", "broker.dfs.replication", "2",
                "fs.client.unspecified", "unused", "dfs.client.socket-timeout", "3000");
        Assertions.assertEquals(Map.of("format", "parquet", "broker.dfs.replication", "2",
                "dfs.client.socket-timeout", "3000"), HadoopClientOptions.forStatement(input));
        Assertions.assertEquals(4, input.size());
    }

    @Test
    void validatesImplementationsAndProviders() {
        Assertions.assertTrue(HadoopClientOptions.isHdfsOption("fs.hdfs.impl",
                "org.apache.hadoop.hdfs.DistributedFileSystem"));
        Assertions.assertTrue(HadoopClientOptions.isHdfsOption("dfs.client.failover.proxy.provider.ns",
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> HadoopClientOptions.isHdfsOption("fs.hdfs.impl", "test.Unconfigured"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> HadoopClientOptions.isHdfsOption("dfs.client.failover.proxy.provider.ns", "test.Unconfigured"));
        Assertions.assertFalse(HadoopClientOptions.isHdfsOption("dfs.replication ", "2"));
    }

    @Test
    void keepsViewFsOverloadSettingsOutOfStatements() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> HadoopClientOptions.forStatement(
                Map.of("fs.hdfs.impl", "org.apache.hadoop.fs.viewfs.ViewFileSystemOverloadScheme")));
        Assertions.assertEquals(Map.of(), HadoopClientOptions.forStatement(Map.of(
                "fs.viewfs.overload.scheme.target.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem",
                "fs.viewfs.mount.links.as.symlinks", "false")));
    }

    @ParameterizedTest
    @CsvSource({
            "link-cluster.homedir, /users",
            "cluster.link-west.homedir, /users",
            "cluster.one.link./data, 'hdfs://nn/data,2026'",
            "cluster.linkFallback, 'hdfs://nn/fallback,2026'",
            "cluster.linkMergeSlash, 'hdfs://nn/root,2026'",
            "cluster.linkRegex.^/warehouse/(?<dir>[^/]+), hdfs://nn/data/${dir}",
            "cluster.linkRegex.^/warehouse/(.*), hdfs://nn/data/$1",
            "cluster.linkMerge./data, 'hdfs://one/data,,hdfs://two/data,'",
            "cluster.linkNfly.minReplication=2./data, 'hdfs://one/data,hdfs://two/data'"
    })
    void preservesViewFsMountSyntax(String suffix, String value) {
        String key = "fs.viewfs.mounttable." + suffix;
        Map<String, String> input = Map.of(key, value);
        Assertions.assertEquals(input, HadoopClientOptions.forStatement(input));
        Assertions.assertTrue(HadoopClientOptions.isHdfsOption(key, value));
    }

    @ParameterizedTest
    @CsvSource({
            "cluster.link./data.homedir, relative",
            "cluster.linkRegex.^/warehouse/(.*), relative/$1",
            "cluster.linkNfly.minReplication=2./data, 'hdfs://one/data,relative'",
            "cluster.linkNfly.minReplication=2./data, ',,'",
            "cluster.linkMerge./data, 'hdfs://one/data,,relative,'",
            "cluster.linkFallback, relative",
            "cluster.linkMergeSlash, relative"
    })
    void rejectsInvalidViewFsTargets(String suffix, String value) {
        String key = "fs.viewfs.mounttable." + suffix;
        Assertions.assertThrows(IllegalArgumentException.class, () -> HadoopClientOptions.isHdfsOption(key, value));
    }

    @Test
    void usesViewFsAuthorityToSeparateTableAndEntry() {
        Map<String, String> input = Map.of(
                "fs.defaultFS", "viewfs://team.linkNfly.prod/",
                "fs.viewfs.mounttable.team.linkNfly.prod.link./warehouse", "hdfs://nn/data,2026",
                "fs.viewfs.mounttable.team.linkNfly.prod.homedir", "/users");
        Assertions.assertEquals(input, HadoopClientOptions.forStatement(input));
    }

    @Test
    void usesCanonicalDefaultFsWhenCheckingStatementMounts() {
        String table = "team.linkNfly.prod";
        String key = "fs.viewfs.mounttable." + table + ".link./warehouse";
        String target = "hdfs://nn/data,2026";
        String root = "viewfs://" + table + "/";
        Map<String, String> selected = HadoopClientOptions.forStatement(Map.of(
                "file_path", "/warehouse/out_", "FS.DEFAULTFS", root, "hadoop.username", "alice", key, target));
        Assertions.assertEquals(root, selected.get("fs.defaultFS"));
        Assertions.assertEquals(target, selected.get(key));
        Assertions.assertEquals(target, HadoopClientOptions.forStatement(Map.of(
                "BROKER.FS.DEFAULTFS", root, "broker." + key, target)).get("broker." + key));
    }

    @Test
    void rejectsInvalidListEvenWhenTheTableNameLooksLikeARegexLink() {
        String key = "fs.viewfs.mounttable.team.linkRegex.prod.linkMerge./warehouse";
        Map<String, String> options = HadoopClientOptions.forStatement(Map.of(
                "Fs.DefaultFS", "viewfs://team.linkRegex.prod/", key, "hdfs://one/data,relative"));
        Assertions.assertEquals("hdfs://one/data,relative", options.get(key));
        Assertions.assertThrows(IllegalArgumentException.class, () -> HadoopClientOptions.isHdfsOption(
                key, options.get(key), HadoopClientOptions.viewFsTable(options)));
        Assertions.assertThrows(IllegalArgumentException.class, () -> HadoopClientOptions.forStatement(Map.of(
                "fs.defaultFS", "viewfs://reporting/", key, "relative")));
    }

    @Test
    void multiRootLoadDoesNotReplaceTheSharedDefault() {
        Map<String, String> options = HadoopClientOptions.forStatement(Map.of("fs.defaultFS", "viewfs://shared"));
        HadoopClientOptions.bindViewFsRoot(options, List.of("viewfs://Team/one", "viewfs://team/two"));
        Assertions.assertEquals("viewfs://shared", options.get("fs.defaultFS"));
        HadoopClientOptions.bindViewFsRoot(options, List.of("viewfs://Team/one", "/two"));
        Assertions.assertEquals("viewfs://shared", options.get("fs.defaultFS"));
    }

    @Test
    void checksEachMountTarget() {
        String key = "fs.viewfs.mounttable.cluster.one.linkMerge./warehouse";
        Assertions.assertTrue(HadoopClientOptions.isHdfsOption(key, "hdfs://one/data,hdfs://two/data"));
        Assertions.assertTrue(HadoopClientOptions.isHdfsOption("fs.viewfs.mounttable.cluster.homedir", "/users"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> HadoopClientOptions.isHdfsOption(key, "hdfs://one/data,relative"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"_HADOOP_CONFIG_DIR_", "broker.hadoop.config.resources", "fs.test.support",
            "fs.local.support", "fs.http.support"})
    void keepsStatementRoutingFieldsReserved(String key) {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> HadoopClientOptions.forStatement(Map.of(key, "true")));
    }

    @Test
    void canonicalizesTypedAliasesAndPreservesRawOptionCase() {
        Map<String, String> selected = HadoopClientOptions.forStatement(Map.of(
                "BROKER.HADOOP.USERNAME", "alice", "FS.OSS.ACCESSKEYID", "key",
                "fs.viewfs.mounttable.Default.link./Warehouse", "hdfs://nn/data"));
        Assertions.assertEquals(Map.of("broker.hadoop.username", "alice", "fs.oss.accessKeyId", "key",
                "fs.viewfs.mounttable.Default.link./Warehouse", "hdfs://nn/data"), selected);
    }

    @ParameterizedTest
    @ValueSource(strings = {"viewfs:///", "viewfs://cluster/"})
    void acceptsDefaultAndNamedViewFsMountTables(String defaultFs) {
        Map<String, String> input = Map.of("fs.defaultFS", defaultFs);
        Assertions.assertEquals(input, HadoopClientOptions.forStatement(input));
    }

    @ParameterizedTest
    @ValueSource(strings = {"hdfs:///", "jfs:///", "oss:///", " hdfs:/// "})
    void requiresAuthorityForOtherDefaultFilesystems(String defaultFs) {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> HadoopClientOptions.forStatement(Map.of("fs.defaultFS", defaultFs)));
    }

    @ParameterizedTest
    @CsvSource({
            "fs.defaultFS, fs.defaultFS, hdfs://nn:8020",
            "BROKER.FS.DEFAULTFS, broker.fs.defaultFS, viewfs://Reporting/",
            "oss.hdfs.fs.defaultFS, oss.hdfs.fs.defaultFS, oss://bucket"
    })
    void trimsTypedDefaultFilesystems(String key, String expectedKey, String root) {
        Map<String, String> input = Map.of(key, " " + root + " ", "file_path", "data/out_ ");
        Assertions.assertEquals(Map.of(expectedKey, root, "file_path", "data/out_ "),
                HadoopClientOptions.forStatement(input));
    }

    @Test
    void selectsViewFsTableFromPaddedDefaultFilesystem() {
        Assertions.assertEquals("Reporting", HadoopClientOptions.viewFsTable(
                Map.of("FS.DEFAULTFS", " viewfs://Reporting/ ")));
    }

    @Test
    void requiresQualifiedDefaultFilesystem() {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> HadoopClientOptions.forStatement(Map.of("fs.defaultFS", "relative")));
        Map<String, String> input = Map.of("fs.defaultFS", "hdfs://cluster");
        Assertions.assertEquals(input, HadoopClientOptions.forStatement(input));
    }
}
