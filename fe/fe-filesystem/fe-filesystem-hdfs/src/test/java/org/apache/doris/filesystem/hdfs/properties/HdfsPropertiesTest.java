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

import org.apache.hadoop.fs.viewfs.ViewFileSystem;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

class HdfsPropertiesTest {

    private Map<String, String> resolve(Map<String, String> raw) {
        HdfsProperties props = new HdfsProperties(raw);
        props.initNormalizeAndCheckProps();
        return props.getBackendConfigProperties();
    }

    @Test
    void resolvesSiteSelectorAgainstResourceOverrides(@TempDir Path tmp) throws Exception {
        String selector = "fs.viewfs.mounttable.default.name.key";
        String mount = "fs.viewfs.mounttable.team.reporting.link./warehouse";
        Path site = tmp.resolve("core-site.xml");
        Files.writeString(site, "<configuration><property><name>dfs.nameservices</name><value>team</value></property>"
                + "<property><name>" + selector + "</name><value>${dfs.nameservices}</value></property></configuration>");
        Map<String, String> resolved = resolve(Map.of(
                "hadoop.config.resources", site.toString(), "fs.defaultFS", "viewfs:///",
                "dfs.nameservices", "team.reporting", "dfs.ha.namenodes.team.reporting", "nn1,nn2",
                "dfs.namenode.rpc-address.team.reporting.nn1", "host1:8020",
                "dfs.namenode.rpc-address.team.reporting.nn2", "host2:8020",
                "dfs.client.failover.proxy.provider.team.reporting",
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider",
                mount, "hdfs://nn/reports"));
        Assertions.assertEquals("${dfs.nameservices}", resolved.get(selector));
        Assertions.assertEquals("team.reporting", HdfsConfigBuilder.build(resolved).get(selector));
        Assertions.assertEquals("hdfs://nn/reports", resolved.get(mount));
    }

    @ParameterizedTest
    @CsvSource({
            "viewfs://team%2Freporting/, team/reporting",
            "viewfs://team.linkNfly.prod%2Farchive/, team.linkNfly.prod/archive",
            "viewfs://team.linkNfly.prod/, team.linkNfly.prod",
            "viewfs://team%2ElinkRegex.prod/, team.linkRegex.prod",
            "viewfs:///, team"
    })
    void selectsSameMountAsHadoop(String path, String table) throws Exception {
        String mount = "fs.viewfs.mounttable." + table + ".link./warehouse";
        String target = "hdfs://nn/reports,2026";
        Map<String, String> props = resolve(Map.of(
                "uri", path + "warehouse/file", "fs.defaultFS", "viewfs://other",
                "fs.viewfs.mounttable.default.name.key", "team", mount, target));
        try (ViewFileSystem fs = new ViewFileSystem()) {
            fs.initialize(URI.create(path), HdfsConfigBuilder.build(props));
            ViewFileSystem.MountPoint[] points = fs.getMountPoints();
            Assertions.assertEquals(1, points.length);
            Assertions.assertEquals("/warehouse", points[0].getMountedOnPath().toString());
            Assertions.assertArrayEquals(new URI[] {URI.create(target)}, points[0].getTargetFileSystemURIs());
        }
    }

    @Test
    void selectsSupportedClientOptions() {
        Map<String, String> resolved = resolve(Map.of("dfs.replication", "2", "dfs.fixture.option", "unused"));
        Assertions.assertEquals("2", resolved.get("dfs.replication"));
        Assertions.assertFalse(resolved.containsKey("dfs.fixture.option"));
    }

    @Test
    void recognizesCompleteViewFsTableNameBeforeParsingLinkTypes() {
        for (String table : new String[] {"team.linkRegex.prod", "team.linkNfly.prod"}) {
            String prefix = "fs.viewfs.mounttable." + table + ".";
            Map<String, String> resource = Map.of(
                    "fs.defaultFS", "viewfs:///",
                    "fs.viewfs.mounttable.default.name.key", table,
                    prefix + "homedir", "/users",
                    prefix + "link./warehouse", "hdfs://nn/data,2026",
                    prefix + "linkRegex.^/dir.linkNfly.(.*)", "hdfs://nn/data/$1,2026");
            Map<String, String> resolved = resolve(resource);
            resource.forEach((key, value) -> Assertions.assertEquals(value, resolved.get(key)));
            Assertions.assertThrows(IllegalArgumentException.class, () -> resolve(Map.of(
                    "fs.viewfs.mounttable.default.name.key", table,
                    prefix + "linkMerge./dir.linkRegex.test", "hdfs://one/data,relative")));
        }
    }

    @Test
    void hdfsOverloadsUseTheNamedMountTableBeforeTheDefaultTable() {
        String mount = "fs.viewfs.mounttable.team.reporting.link./warehouse";
        for (String impl : new String[] {"org.apache.hadoop.fs.viewfs.ViewFileSystemOverloadScheme",
                "org.apache.hadoop.hdfs.ViewDistributedFileSystem"}) {
            Map<String, String> resource = Map.of(
                    "fs.hdfs.impl", impl,
                    "fs.defaultFS", "hdfs://team.reporting:8020",
                    "fs.viewfs.mounttable.default.name.key", "team",
                    mount, "hdfs://nn/reports");
            Assertions.assertEquals(resource.get(mount), resolve(resource).get(mount), impl);
        }
    }

    @Test
    void hdfsOverloadValidatesTheTableSelectedByThePathAndPortSetting() {
        Map<String, String> resource = new HashMap<>(Map.of(
                "fs.hdfs.impl", "org.apache.hadoop.hdfs.ViewDistributedFileSystem",
                "fs.defaultFS", "hdfs://other",
                "uri", "hdfs://team.linkRegex.prod:8020/warehouse/file",
                "fs.viewfs.mounttable.default.name.key", "team"));
        for (boolean ignorePort : new boolean[] {true, false}) {
            resource.put("fs.viewfs.ignore.port.in.mount.table.name", Boolean.toString(ignorePort));
            String table = ignorePort ? "team.linkRegex.prod" : "team.linkRegex.prod:8020";
            String mount = "fs.viewfs.mounttable." + table + ".linkMerge./warehouse";
            resource.put(mount, "hdfs://one/data,hdfs://two/data");
            Assertions.assertEquals(resource.get(mount), resolve(resource).get(mount));
            resource.put(mount, "hdfs://one/data,relative");
            Assertions.assertThrows(IllegalArgumentException.class, () -> resolve(resource));
            resource.remove(mount);
        }
    }

    @Test
    void selectsViewFsTableFromSiteDefaults(@TempDir Path tmp) throws Exception {
        Path site = tmp.resolve("core-site.xml");
        Files.write(site, config("fs.defaultFS", "viewfs://team.reporting"));
        String mount = "fs.viewfs.mounttable.team.reporting.link./warehouse";
        Map<String, String> resource = Map.of("hadoop.config.resources", site.toString(),
                "fs.viewfs.mounttable.default.name.key", "team", mount, "hdfs://nn/reports");
        Assertions.assertEquals(resource.get(mount), resolve(resource).get(mount));
    }

    @Test
    void selectsOverloadFromSiteReference(@TempDir Path tmp) throws Exception {
        Path site = tmp.resolve("core-site.xml");
        Files.writeString(site, "<configuration><property><name>fs.hdfs.impl</name><value>${impl}</value></property>"
                + "<property><name>impl</name><value>org.apache.hadoop.fs.viewfs.ViewFileSystemOverloadScheme"
                + "</value></property></configuration>");
        String mount = "fs.viewfs.mounttable.team.reporting.link./warehouse";
        Map<String, String> resource = Map.of("hadoop.config.resources", site.toString(),
                "fs.defaultFS", "hdfs://team.reporting:8020", "fs.viewfs.mounttable.default.name.key", "team",
                mount, "hdfs://nn/reports");
        Assertions.assertEquals(resource.get(mount), resolve(resource).get(mount));
    }

    @Test
    void hdfsOverloadUsesQualifiedHaNameservice() {
        String mount = "fs.viewfs.mounttable.team.reporting.link./warehouse";
        Map<String, String> resource = new HashMap<>(Map.of(
                "fs.hdfs.impl", "org.apache.hadoop.hdfs.ViewDistributedFileSystem",
                "fs.defaultFS", "hdfs://team.reporting", "fs.viewfs.mounttable.default.name.key", "team",
                "dfs.nameservices", "team.reporting", "dfs.ha.namenodes.team.reporting", "nn1,nn2",
                "dfs.namenode.rpc-address.team.reporting.nn1", "host1:8020",
                "dfs.namenode.rpc-address.team.reporting.nn2", "host2:8020",
                "dfs.client.failover.proxy.provider.team.reporting",
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider",
                mount, "hdfs://nn/reports"));
        for (String uri : new String[] {"hdfs://team.reporting/warehouse/file", "hdfs:///warehouse/file"}) {
            resource.put("uri", uri);
            HdfsProperties props = new HdfsProperties(resource);
            props.initNormalizeAndCheckProps();
            Assertions.assertEquals("hdfs://team.reporting/warehouse/file", props.validateAndNormalizeUri(uri));
            Assertions.assertEquals(resource.get(mount), props.getBackendConfigProperties().get(mount), uri);
        }
    }

    @Test
    void sharedViewFsConfigurationPreservesOtherMountTables() {
        String active = "fs.viewfs.mounttable.reporting.link./warehouse";
        String archived = "fs.viewfs.mounttable.archive.linkNfly.prod.link./warehouse";
        String home = "fs.viewfs.mounttable.archive.linkRegex.prod.homedir";
        Map<String, String> resource = new HashMap<>(Map.of(
                active, "hdfs://nn/reports", archived, "hdfs://nn/archive,2026", home, "/users"));
        for (String root : new String[] {"viewfs://reporting/", "viewfs:///"}) {
            resource.put("fs.defaultFS", root);
            resource.put("fs.viewfs.mounttable.default.name.key", "reporting");
            Map<String, String> resolved = resolve(resource);
            resource.forEach((key, value) -> Assertions.assertEquals(value, resolved.get(key)));
        }
    }

    @Test
    void preservesNflyTargetsWithTrailingCommaInViewFsResource() {
        String prefix = "fs.viewfs.mounttable.reporting.";
        Map<String, String> resource = Map.of(
                "fs.defaultFS", "viewfs://reporting/",
                prefix + "linkFallback", "hdfs://nn1:8020/shared",
                prefix + "linkNfly.minReplication=2./warehouse", "hdfs://nn1:8020/data,hdfs://nn2:8020/data,");
        Map<String, String> resolved = resolve(resource);
        resource.forEach((key, value) -> Assertions.assertEquals(value, resolved.get(key)));
    }

    @Test
    void rejectsUnrecognizedViewFsImplementations() {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> resolve(Map.of("fs.hdfs.impl", "test.Unconfigured")));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> resolve(Map.of("fs.viewfs.overload.scheme.target.hdfs.impl", "test.Unconfigured")));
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
    void xmlResourcesAreLoadedFromInjectedConfigDir(@TempDir Path tmp) throws Exception {
        Path site = tmp.resolve("my-hdfs-site.xml");
        Files.write(site, ("<?xml version=\"1.0\"?><configuration>"
                + "<property><name>dfs.custom.key</name><value>v1</value></property>"
                + "</configuration>").getBytes());

        Map<String, String> raw = new HashMap<>();
        raw.put("fs.defaultFS", "hdfs://ns");
        raw.put("hadoop.config.resources", "my-hdfs-site.xml");
        raw.put("_HADOOP_CONFIG_DIR_", tmp.toString() + "/");

        Map<String, String> resolved = resolve(raw);

        Assertions.assertEquals("v1", resolved.get("dfs.custom.key"));
    }

    @Test
    void xmlResourcesAreLoadedFromAbsolutePathWhenNoConfigDirInjected(@TempDir Path tmp) throws Exception {
        Path site = tmp.resolve("abs-hdfs-site.xml");
        Files.write(site, ("<?xml version=\"1.0\"?><configuration>"
                + "<property><name>dfs.custom.abs.key</name><value>v2</value></property>"
                + "</configuration>").getBytes());

        Map<String, String> raw = new HashMap<>();
        raw.put("fs.defaultFS", "hdfs://ns");
        // An absolute resource must remain absolute even when the configured Hadoop directory is set.
        raw.put("_HADOOP_CONFIG_DIR_", tmp.resolve("configured").toString() + "/");
        raw.put("hadoop.config.resources", site.toString());

        Map<String, String> resolved = resolve(raw);

        Assertions.assertEquals("v2", resolved.get("dfs.custom.abs.key"));
    }

    @Test
    void xmlResourcesRejectParentDirectoryTraversal(@TempDir Path tmp) {
        Map<String, String> raw = new HashMap<>();
        raw.put("fs.defaultFS", "hdfs://ns");
        raw.put("hadoop.config.resources", "../outside.xml");
        raw.put("_HADOOP_CONFIG_DIR_", tmp.toString() + "/");

        IllegalArgumentException exception = Assertions.assertThrows(
                IllegalArgumentException.class, () -> resolve(raw));

        Assertions.assertTrue(exception.getMessage().contains("parent-directory references"),
                exception.getMessage());
    }

    @Test
    void fsCacheFingerprintTracksXmlResourceContent(@TempDir Path tmp) throws Exception {
        // Only the file *path* is a bound alias, so a fingerprint taken over matchedProperties()
        // alone would survive an edit of the file — and the patched FileSystem would keep handing
        // out the client built from the old contents.
        Path site = tmp.resolve("hdfs-site.xml");
        Map<String, String> raw = new HashMap<>();
        raw.put("fs.defaultFS", "hdfs://ns");
        raw.put("hadoop.config.resources", site.toString());

        Files.write(site, config("dfs.client.failover.proxy.provider.ns", "provider.A"));
        String before = fingerprint(raw);
        Assertions.assertEquals(before, fingerprint(raw), "fingerprint must be a pure function");

        Files.write(site, config("dfs.client.failover.proxy.provider.ns", "provider.B"));
        Assertions.assertNotEquals(before, fingerprint(raw));
    }

    @Test
    void fsCacheFingerprintTracksRawHadoopOverrides() {
        // extractUserOverriddenHdfsConfig() copies these into the derived map, and every connector
        // overlays them onto its Configuration again; neither is a bound alias.
        Map<String, String> hostA = new HashMap<>();
        hostA.put("fs.defaultFS", "hdfs://ns");
        hostA.put("dfs.namenode.rpc-address.ns.nn1", "hostA:8020");

        Map<String, String> hostB = new HashMap<>(hostA);
        hostB.put("dfs.namenode.rpc-address.ns.nn1", "hostB:8020");

        Assertions.assertNotEquals(fingerprint(hostA), fingerprint(hostB));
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
