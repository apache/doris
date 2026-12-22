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

package org.apache.doris.filesystem.hdfs.properties;

import org.apache.doris.filesystem.hdfs.HdfsConfigBuilder;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class HdfsPropertiesTest {
    private static final String CONFIG_DIR = "doris.hadoop.config.dir";
    private String previousDir;
    @TempDir
    Path tmp;

    @BeforeEach
    void configureDirectory() {
        previousDir = System.setProperty(CONFIG_DIR, tmp.toString());
    }

    @AfterEach
    void restoreDirectory() {
        if (previousDir == null) {
            System.clearProperty(CONFIG_DIR);
        } else {
            System.setProperty(CONFIG_DIR, previousDir);
        }
    }

    private Map<String, String> resolve(Map<String, String> raw) {
        HdfsProperties props = new HdfsProperties(raw);
        props.initNormalizeAndCheckProps();
        return props.getBackendConfigProperties();
    }

    @Test
    void kerberosAuthParamsAreTranslatedToHadoopKeys() {
        Map<String, String> raw = new HashMap<>();
        raw.put("fs.defaultFS", "hdfs://ns");
        raw.put("hdfs.authentication.type", "kerberos");
        raw.put("hdfs.authentication.kerberos.principal", "doris/host@REALM");
        raw.put("hdfs.authentication.kerberos.keytab", "/etc/security/doris.keytab");

        Map<String, String> resolved = resolve(raw);

        Assertions.assertEquals("kerberos", resolved.get("hadoop.security.authentication"));
        Assertions.assertEquals("doris/host@REALM", resolved.get("hadoop.kerberos.principal"));
        Assertions.assertEquals("/etc/security/doris.keytab", resolved.get("hadoop.kerberos.keytab"));
        Assertions.assertTrue(HdfsConfigBuilder.isKerberosEnabled(resolved));
    }

    @Test
    void simpleAuthInjectsFallbackDefault() {
        Map<String, String> raw = new HashMap<>();
        raw.put("fs.defaultFS", "hdfs://ns");

        Map<String, String> resolved = resolve(raw);

        Assertions.assertEquals("true", resolved.get("ipc.client.fallback-to-simple-auth-allowed"));
        Assertions.assertFalse(HdfsConfigBuilder.isKerberosEnabled(resolved));
    }

    @Test
    void emptyNameserviceListRemainsCompatibleAtRuntime() {
        Map<String, String> raw = new HashMap<>();
        raw.put("dfs.nameservices", ",");

        Assertions.assertDoesNotThrow(() -> resolve(raw));
    }

    @Test
    void nameserviceListWithTrailingEmptyEntryRemainsCompatible() {
        Map<String, String> raw = new HashMap<>();
        raw.put("dfs.nameservices", "ns1,");
        raw.put("dfs.ha.namenodes.ns1", "nn1,nn2");
        raw.put("dfs.namenode.rpc-address.ns1.nn1", "host1:8020");
        raw.put("dfs.namenode.rpc-address.ns1.nn2", "host2:8020");
        raw.put("dfs.client.failover.proxy.provider.ns1",
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider");

        Assertions.assertDoesNotThrow(() -> resolve(raw));
    }

    @Test
    void rejectsUndeclaredHadoopPropertiesBeforeCreatingAFileSystem() {
        for (String key : new String[] {"fs.unlisted", "dfs.unlisted", "hadoop.unlisted", "juicefs.unlisted",
                "FS.Unlisted", "fs.hdfs.impl", "fs.viewfs.mounttable.ns.link./data", "dfs.ha.namenodes.unknown"}) {
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> resolve(Map.of("fs.defaultFS", "hdfs://ns", key, "private-value")), key);
            Assertions.assertEquals("Unsupported Hadoop property: " + key, error.getMessage());
        }
    }

    @Test
    void userOverriddenHadoopKeysArePreserved() {
        Map<String, String> raw = new HashMap<>();
        raw.put("fs.defaultFS", "hdfs://ns");
        raw.put("dfs.client.use.datanode.hostname", "true");
        raw.put("hadoop.rpc.protection", "privacy");

        Map<String, String> resolved = resolve(raw);

        Assertions.assertEquals("true", resolved.get("dfs.client.use.datanode.hostname"));
        Assertions.assertEquals("privacy", resolved.get("hadoop.rpc.protection"));
    }

    @Test
    void xmlResourcesAreLoadedFromOperatorConfigDir() throws Exception {
        Path site = tmp.resolve("my-hdfs-site.xml");
        Files.write(site, ("<?xml version=\"1.0\"?><configuration>"
                + "<property><name>dfs.custom.key</name><value>v1</value></property>"
                + "</configuration>").getBytes());

        Map<String, String> raw = new HashMap<>();
        raw.put("fs.defaultFS", "hdfs://ns");
        raw.put("hadoop.config.resources", "my-hdfs-site.xml");

        Map<String, String> resolved = resolve(raw);

        Assertions.assertEquals("v1", resolved.get("dfs.custom.key"));
    }

    @Test
    void xmlResourcesRequireAnOperatorControlledDirectory() throws Exception {
        Path root = Files.createDirectory(tmp.resolve("conf"));
        System.setProperty(CONFIG_DIR, root.toString());
        Path outside = Files.write(tmp.resolve("outside.xml"), config("dfs.custom.key", "outside"));
        Files.createSymbolicLink(root.resolve("link.xml"), outside);
        Files.write(root.resolve("ok.xml"), config("dfs.custom.key", "inside"));
        for (String name : new String[] {outside.toString(), "link.xml", "ok.xml,link.xml", "outside.xml"}) {
            Assertions.assertThrows(IllegalArgumentException.class, () -> resolve(Map.of(
                    "_HADOOP_CONFIG_DIR_", tmp.toString(), "hadoop.config.resources", name)), name);
        }
        System.clearProperty(CONFIG_DIR);
        Assertions.assertThrows(IllegalArgumentException.class, () -> resolve(Map.of(
                "hadoop.config.resources", "ok.xml", "_HADOOP_CONFIG_DIR_", root.toString())));
    }

    @Test
    void operatorViewFsAndSqlTuningReachBothMaps() throws Exception {
        String link = "fs.viewfs.mounttable.ns.link./data";
        Files.write(tmp.resolve("mounts.xml"), config(link, "hdfs://ns1/data"));
        Files.write(tmp.resolve("tuning.xml"), config("dfs.client.use.datanode.hostname", "false"));
        Map<String, String> raw = Map.of("fs.defaultFS", "viewfs://ns",
                "hadoop.config.resources", "mounts.xml,tuning.xml", "dfs.client.use.datanode.hostname", "true");
        HdfsProperties props = new HdfsProperties(raw);
        props.initNormalizeAndCheckProps();
        Assertions.assertEquals(raw, props.matchedProperties());
        Assertions.assertEquals(props.toMap(), props.toHadoopConfigurationMap());
        Assertions.assertEquals("hdfs://ns1/data", props.toMap().get(link));
        Assertions.assertEquals("true", props.toMap().get("dfs.client.use.datanode.hostname"));
        Assertions.assertFalse(props.toMap().containsKey("hadoop.config.resources"));
        Map<String, String> override = new HashMap<>(raw);
        override.put(link, "hdfs://other/data");
        Assertions.assertThrows(IllegalArgumentException.class, () -> resolve(override));
    }

    @Test
    void rejectsInvalidValuesAndUndeclaredHaNodes() {
        Map<String, String> ha = haConfig();
        Assertions.assertDoesNotThrow(() -> resolve(ha));
        Map.of("fs.defaultFS", "unsupported://ns", "dfs.client.use.datanode.hostname", "maybe",
                "dfs.client.failover.proxy.provider.ns", "unsupported",
                "dfs.namenode.rpc-address.ns.nn1", "not-an-address",
                "dfs.namenode.rpc-address.ns.nn3", "host:8020",
                "hadoop.rpc.protection", "unknown", "dfs.data.transfer.protection", ",",
                "hadoop.username", "${unresolved}", "hdfs.authentication.kerberos.keytab", "${unresolved}",
                "hdfs.authentication.type", "unsupported").forEach((key, value) -> {
                    Map<String, String> changed = new HashMap<>(ha);
                    changed.put(key, value);
                    IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                            () -> resolve(changed));
                    Assertions.assertEquals("Unsupported Hadoop property: " + key, error.getMessage());
                });
    }

    @Test
    void xmlResourcesRejectParentDirectoryTraversal() {
        Map<String, String> raw = new HashMap<>();
        raw.put("fs.defaultFS", "hdfs://ns");
        raw.put("hadoop.config.resources", "../outside.xml");

        IllegalArgumentException exception = Assertions.assertThrows(
                IllegalArgumentException.class, () -> resolve(raw));

        Assertions.assertTrue(exception.getMessage().contains("parent-directory references"),
                exception.getMessage());
    }

    @Test
    void fsCacheFingerprintTracksXmlResourceContent() throws Exception {
        // Only the file *path* is a bound alias, so a fingerprint taken over matchedProperties()
        // alone would survive an edit of the file — and the patched FileSystem would keep handing
        // out the client built from the old contents.
        Path site = tmp.resolve("hdfs-site.xml");
        Map<String, String> raw = new HashMap<>();
        raw.put("fs.defaultFS", "hdfs://ns");
        raw.put("hadoop.config.resources", "hdfs-site.xml");

        Files.write(site, config("dfs.client.failover.proxy.provider.ns", "provider.A"));
        String before = fingerprint(raw);
        Assertions.assertEquals(before, fingerprint(raw), "fingerprint must be a pure function");

        Files.write(site, config("dfs.client.failover.proxy.provider.ns", "provider.B"));
        Assertions.assertNotEquals(before, fingerprint(raw));
    }

    @Test
    void fsCacheFingerprintTracksRawHadoopOverrides() {
        Map<String, String> hostA = haConfig();
        Map<String, String> hostB = new HashMap<>(hostA);
        hostB.put("dfs.namenode.rpc-address.ns.nn1", "hostB:8020");

        Assertions.assertNotEquals(fingerprint(hostA), fingerprint(hostB));
    }

    private static Map<String, String> haConfig() {
        return Map.of("fs.defaultFS", "hdfs://ns", "dfs.nameservices", "ns", "dfs.ha.namenodes.ns", "nn1,nn2",
                "dfs.namenode.rpc-address.ns.nn1", "hostA:8020", "dfs.namenode.rpc-address.ns.nn2", "hostC:8020",
                "dfs.client.failover.proxy.provider.ns",
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider");
    }

    private static byte[] config(String name, String value) {
        return ("<?xml version=\"1.0\"?><configuration><property><name>" + name
                + "</name><value>" + value + "</value></property></configuration>").getBytes();
    }

    private String fingerprint(Map<String, String> raw) {
        HdfsProperties props = new HdfsProperties(new HashMap<>(raw));
        props.initNormalizeAndCheckProps();
        return props.fsCacheFingerprint();
    }

    @Test
    void translationIsIdempotentOnAlreadyResolvedMap() {
        Map<String, String> raw = new HashMap<>();
        raw.put("fs.defaultFS", "hdfs://ns");
        raw.put("hdfs.authentication.type", "kerberos");
        raw.put("hdfs.authentication.kerberos.principal", "doris/host@REALM");
        raw.put("hdfs.authentication.kerberos.keytab", "/etc/security/doris.keytab");

        Map<String, String> once = resolve(raw);
        Map<String, String> twice = resolve(once);

        Assertions.assertEquals("kerberos", twice.get("hadoop.security.authentication"));
        Assertions.assertEquals("doris/host@REALM", twice.get("hadoop.kerberos.principal"));
        Assertions.assertEquals("/etc/security/doris.keytab", twice.get("hadoop.kerberos.keytab"));
        Assertions.assertTrue(HdfsConfigBuilder.isKerberosEnabled(twice));
    }
}
