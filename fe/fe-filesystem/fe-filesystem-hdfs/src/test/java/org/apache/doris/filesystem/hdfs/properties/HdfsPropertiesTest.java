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

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.viewfs.ViewFileSystem;
import org.apache.hadoop.hdfs.DFSUtilClient;
import org.apache.hadoop.hdfs.client.impl.DfsClientConf;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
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

    @ParameterizedTest
    @CsvSource({
            "hdfs.authentication.type, kerberos",
            "hdfs.authentication.type, KeRbErOs",
            "hadoop.security.authentication, KERBEROS"
    })
    void kerberosAuthParamsAreTranslatedToHadoopKeys(String key, String value) {
        Map<String, String> raw = new HashMap<>();
        raw.put("fs.defaultFS", "hdfs://ns");
        raw.put(key, value);
        raw.put("hdfs.authentication.kerberos.principal", "doris/host@REALM");
        raw.put("hdfs.authentication.kerberos.keytab", "/etc/security/doris.keytab");

        Map<String, String> resolved = resolve(raw);

        Assertions.assertEquals(value, resolved.get("hdfs.security.authentication"));
        Assertions.assertEquals("kerberos", resolved.get("hadoop.security.authentication"));
        Assertions.assertEquals("doris/host@REALM", resolved.get("hadoop.kerberos.principal"));
        Assertions.assertEquals("/etc/security/doris.keytab", resolved.get("hadoop.kerberos.keytab"));
        Assertions.assertTrue(HdfsConfigBuilder.isKerberosEnabled(resolved));
    }

    @Test
    void trimsTypedAuthenticationAndFallbackBeforeCheckingTheirValues() {
        String fallback = "ipc.client.fallback-to-simple-auth-allowed";
        for (String auth : new String[] {"hdfs.authentication.type", "hadoop.security.authentication"}) {
            Map<String, String> resolved = resolve(Map.of(auth, "  simple  ", fallback, " false "));
            Assertions.assertEquals("simple", resolved.get("hdfs.security.authentication"));
            Assertions.assertEquals("false", resolved.get(fallback));
            Assertions.assertThrows(IllegalArgumentException.class, () -> resolve(Map.of(auth, " unsupported ")));
        }
        Assertions.assertThrows(IllegalArgumentException.class, () -> resolve(Map.of(fallback, " yes ")));
        Assertions.assertThrows(IllegalArgumentException.class, () -> resolve(Map.of(
                "hdfs.authentication.type", "simple", "hadoop.security.authentication", " unsupported ")));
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
    void changedNameserviceReportsMissingTopologyBeforeStaleKeys() {
        Map<String, String> altered = Map.of("dfs.nameservices", "ns2", "dfs.ha.namenodes.ns1", "nn1,nn2",
                "dfs.namenode.rpc-address.ns1.nn1", "host1:8020", "dfs.namenode.rpc-address.ns1.nn2", "host2:8020",
                "dfs.client.failover.proxy.provider.ns1",
                "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider");
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> resolve(altered));
        Assertions.assertEquals("Missing property: dfs.ha.namenodes.ns2", error.getMessage());
    }

    @Test
    void passesTuningValuesUnchangedToBothProjections() {
        // Binding preserves the text even when the Hadoop client may reject it later.
        Map<String, String> raw = Map.of(
                "dfs.client.hedged.read.threadpool.size", "-1",
                "dfs.client.hedged.read.threshold.millis", "3000000000",
                "dfs.client.retry.max.attempts", "0x3",
                "dfs.client.read.shortcircuit.metrics.sampling.percentage", "101",
                "dfs.client.failover.random.order", "default",
                "dfs.client.use.datanode.hostname", "maybe",
                "dfs.replication", "0",
                "dfs.blocksize", "client-defined",
                "hadoop.kerberos.min.seconds.before.relogin", "9223372036854775807");
        HdfsProperties props = new HdfsProperties(raw);
        props.initNormalizeAndCheckProps();
        Assertions.assertTrue(props.matchedProperties().entrySet().containsAll(raw.entrySet()));
        Assertions.assertTrue(props.toHadoopConfigurationMap().entrySet().containsAll(raw.entrySet()));
        Assertions.assertTrue(props.toMap().entrySet().containsAll(raw.entrySet()));
    }

    @Test
    void hadoopClientCanReadProjectedSizesAndThresholds() {
        Map<String, String> config = resolve(Map.of("dfs.blocksize", "64M",
                "dfs.client.retry.max.attempts", "0x3",
                "dfs.client.read.prefetch.size", "4194304",
                "dfs.client.hedged.read.threadpool.size", "8",
                "dfs.client.hedged.read.threshold.millis", "3000000000"));
        DfsClientConf client = new DfsClientConf(HdfsConfigBuilder.build(config));
        Assertions.assertEquals(64L << 20, client.getDefaultBlockSize());
        Assertions.assertEquals(3, client.getMaxRetryAttempts());
        Assertions.assertEquals(4L << 20, client.getPrefetchSize());
        Assertions.assertEquals(8, client.getHedgedReadThreadpoolSize());
        Assertions.assertEquals(3000000000L, client.getHedgedReadThresholdMillis());
    }

    @ParameterizedTest
    @CsvSource({
            "hadoop.security.authentication, simple, unsupported",
            "hadoop.security.authentication, SiMpLe, TOKEN",
            "hadoop.rpc.protection, privacy, unknown",
            "dfs.data.transfer.protection, 'integrity, privacy', 'privacy,'",
            "ipc.client.fallback-to-simple-auth-allowed, false, maybe",
            "hadoop.security.token.service.use_ip, true, maybe",
            "hadoop.kerberos.keytab.login.autorenewal.enabled, false, maybe",
            "fs.hdfs.support, true, maybe",
            "fs.oss-hdfs.support, false, maybe"
    })
    void validatesSecurityAndRoutingValues(String key, String valid, String invalid) {
        Assertions.assertEquals(valid, resolve(Map.of(key, valid)).get(key));
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> resolve(Map.of(key, invalid)));
        Assertions.assertEquals("Unsupported Hadoop property: " + key, error.getMessage());
    }

    @Test
    void defaultFsUsesTheSameNormalizationAsTheTypedProperty() {
        Assertions.assertEquals("hdfs://ns", resolve(Map.of("uri", "hdfs://ns/output", "fs.defaultFS", "  "))
                .get("fs.defaultFS"));
        Assertions.assertEquals("viewfs://ns", resolve(Map.of("fs.defaultFS", "  viewfs://ns  ")).get("fs.defaultFS"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> resolve(Map.of("fs.defaultFS", " file:/// ")));
    }

    @Test
    void legacyInputsDoNotLeakIntoHadoopConfiguration() {
        HdfsProperties props = new HdfsProperties(Map.of("hadoop.password", "unused",
                "fs.oss.connection.timeout", "3000", "fs.oss.connection.establish.timeout", "2000"));
        props.initNormalizeAndCheckProps();
        Assertions.assertTrue(props.matchedProperties().isEmpty());
        for (String key : props.rawProperties().keySet()) {
            Assertions.assertFalse(props.toHadoopConfigurationMap().containsKey(key), key);
            Assertions.assertFalse(props.toMap().containsKey(key), key);
        }
    }

    @Test
    void trimsHadoopBooleansWithoutRelaxingValidation() {
        for (String key : List.of("hadoop.security.token.service.use_ip",
                "hadoop.kerberos.keytab.login.autorenewal.enabled")) {
            Assertions.assertEquals("false", resolve(Map.of(key, " false ")).get(key));
            Assertions.assertThrows(IllegalArgumentException.class, () -> resolve(Map.of(key, " yes ")));
        }
    }

    @Test
    void relativeXmlListAllowsTrailingDelimiter() throws Exception {
        Files.write(tmp.resolve("site.xml"), config("dfs.custom.key", "site"));
        Assertions.assertEquals("site", resolve(Map.of("hadoop.config.resources", "site.xml,")).get("dfs.custom.key"));
        for (String invalid : List.of(",", "site.xml,,site.xml", "site.xml,../outside.xml,")) {
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> resolve(Map.of("hadoop.config.resources", invalid)), invalid);
        }
    }

    @Test
    void normalizesRpcUrisForDeclaredNodesOnly() throws Exception {
        Files.write(tmp.resolve("ha.xml"), config("dfs.nameservices", "ns"));
        Map<String, String> raw = new HashMap<>(haConfig());
        raw.remove("dfs.nameservices");
        raw.put("hadoop.config.resources", "ha.xml");
        String key = "dfs.namenode.rpc-address.ns.nn1";
        raw.put(key, "  nn1-host:8020  ");
        Assertions.assertEquals("nn1-host:8020", resolve(raw).get(key));
        raw.put(key, "  hdfs://nn1-host:8020/  ");
        Assertions.assertEquals("hdfs://nn1-host:8020", resolve(raw).get(key));
        Configuration conf = HdfsConfigBuilder.build(resolve(raw));
        conf.setBoolean("dfs.client.failover.lazy.resolved", true);
        conf.set("dfs.namenode.rpc-address.auxiliary-ports.ns.nn1", "8021");
        InetSocketAddress address = DFSUtilClient.getAddressesForNameserviceId(conf, "ns", null,
                "dfs.namenode.rpc-address").get("nn1");
        Assertions.assertEquals("nn1-host", address.getHostString());
        Assertions.assertEquals(8021, address.getPort());
        raw.put(key, "hdfs://nn1-host");
        Map<String, String> writerProperties = resolve(raw);
        Assertions.assertEquals("hdfs://nn1-host", writerProperties.get(key));
        Configuration writer = HdfsConfigBuilder.build(writerProperties);
        writer.setBoolean("dfs.client.failover.lazy.resolved", true);
        writer.set("dfs.namenode.rpc-address.auxiliary-ports.ns.nn1", "8022");
        InetSocketAddress target = DFSUtilClient.getAddressesForNameserviceId(writer, "ns", null,
                "dfs.namenode.rpc-address").get("nn1");
        Assertions.assertEquals("nn1-host", target.getHostString());
        Assertions.assertEquals(8022, target.getPort());
        Files.writeString(tmp.resolve("ha.xml"), "<configuration>"
                + "<property><name>dfs.nameservices</name><value>ns</value></property>"
                + "<property><name>dfs.namenode.rpc-address.auxiliary-ports.ns.nn1</name>"
                + "<value>8021</value></property></configuration>");
        Configuration auxiliary = HdfsConfigBuilder.build(resolve(raw));
        auxiliary.setBoolean("dfs.client.failover.lazy.resolved", true);
        InetSocketAddress endpoint = DFSUtilClient.getAddressesForNameserviceId(auxiliary, "ns", null,
                "dfs.namenode.rpc-address").get("nn1");
        Assertions.assertEquals("nn1-host", endpoint.getHostString());
        Assertions.assertEquals(8021, endpoint.getPort());
        Assertions.assertEquals("[::1]:8020", resolve(Map.of("dfs.namenode.rpc-address", "  [::1]:8020  "))
                .get("dfs.namenode.rpc-address"));
        for (String value : new String[] {"host:0", "host:65536", "  hdfs://host:8020/path  ",
                "host", "hdfs://host:", "hdfs://host:0", "other://host:8020", "  ", "nn 1:8020"}) {
            raw.put(key, value);
            Assertions.assertThrows(IllegalArgumentException.class, () -> resolve(raw), value);
        }
    }

    @Test
    void rejectsUndeclaredHadoopPropertiesBeforeCreatingAFileSystem() {
        for (String key : new String[] {"fs.unlisted", "dfs.unlisted", "hadoop.unlisted", "juicefs.unlisted",
                "dfs.client.retry.unlisted", "dfs.client.hedged.read.unlisted", "dfs.client.read.unlisted",
                "dfs.client.failover.proxy.provider.unlisted", "dfs.domain.socket.path", "dfs.datanode.unlisted",
                "dfs.client.use.legacy.blockreader.local", "fs.jfs.impl", "fs.oss.impl", "FS.Unlisted",
                "fs.hdfs.impl",
                "fs.viewfs.mounttable.ns.link./data", "dfs.ha.namenodes.unknown"}) {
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
    void resolvesShortCircuitSocketInTheConsumingProcess() throws Exception {
        String key = "doris.test.hdfs.socket.dir";
        String socket = "dfs.domain.socket.path";
        String expression = "${" + key + "}/dn._PORT";
        Files.write(tmp.resolve("socket.xml"), config(socket, expression));
        String previous = System.setProperty(key, "/fe");
        try {
            Map<String, String> props = resolve(Map.of("hadoop.config.resources", "socket.xml",
                    "dfs.client.read.shortcircuit", "true"));
            Assertions.assertEquals(expression, props.get(socket));
            Assertions.assertEquals("/fe/dn._PORT", HdfsConfigBuilder.build(props).getTrimmed(socket));
            System.setProperty(key, "/worker");
            Assertions.assertEquals("/worker/dn._PORT", HdfsConfigBuilder.build(props).getTrimmed(socket));
        } finally {
            if (previous == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, previous);
            }
        }
    }

    @Test
    void resolvesLegacyShortCircuitAfterMergingXmlAndSql() throws Exception {
        String flag = "dfs.client.read.shortcircuit";
        String legacy = "dfs.client.use.legacy.blockreader.local";
        Files.writeString(tmp.resolve("reader.xml"), "<configuration>"
                + "<property><name>local.reader</name><value>true</value></property>"
                + "<property><name>" + legacy + "</name><value>${local.reader}</value></property>"
                + "<property><name>" + flag + "</name><value>true</value></property></configuration>");

        Map<String, String> raw = Map.of("hadoop.config.resources", "reader.xml");
        HdfsProperties props = new HdfsProperties(raw);
        props.initNormalizeAndCheckProps();
        Assertions.assertEquals(raw, props.matchedProperties());
        Assertions.assertEquals("true", props.toMap().get(flag));
        Assertions.assertEquals("${local.reader}", props.toMap().get(legacy));
        DfsClientConf.ShortCircuitConf reader = new DfsClientConf.ShortCircuitConf(
                HdfsConfigBuilder.build(props.toHadoopConfigurationMap()));
        Assertions.assertTrue(reader.isUseLegacyBlockReaderLocal());
        Assertions.assertTrue(reader.isShortCircuitLocalReads());
        Assertions.assertEquals("false", resolve(Map.of("hadoop.config.resources", "reader.xml", flag, "false"))
                .get(flag));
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
        Map.of("fs.defaultFS", "unsupported://ns", "dfs.client.use.datanode.hostname", "${unresolved}",
                "dfs.client.failover.proxy.provider.ns", "unsupported",
                "dfs.namenode.rpc-address.ns.nn1", "not-an-address",
                "dfs.namenode.rpc-address.ns.nn3", "host:8020",
                "dfs.client.retry.max.attempts", "${unresolved}",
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

    @Test
    void trimsOnlyTheSurroundingWhitespaceOfAnAllowedFailoverClass() {
        Map<String, String> ha = new HashMap<>(haConfig());
        String key = "dfs.client.failover.proxy.provider.ns";
        String provider = ha.get(key);
        ha.put(key, "  " + provider + "  ");
        Assertions.assertEquals(provider, resolve(ha).get(key));
        ha.put(key, "  " + provider + "Other  ");
        Assertions.assertThrows(IllegalArgumentException.class, () -> resolve(ha));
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

    @Test
    void respectsDeclaredAuthenticationAliasesAndChecksBothValues() {
        Map<String, String> auth = resolve(Map.of(
                "hdfs.authentication.type", "simple", "hadoop.security.authentication", "kerberos"));
        Assertions.assertEquals("simple", auth.get("hdfs.security.authentication"));
        Assertions.assertEquals("simple", auth.get("hadoop.security.authentication"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> resolve(Map.of(
                "hdfs.authentication.type", "simple", "hadoop.security.authentication", "unsupported")));
    }

    @Test
    void directBindingDoesNotIntroduceNewUsernameAliases() {
        Assertions.assertEquals("reader", resolve(Map.of("hadoop.username", "reader")).get("hadoop.username"));
        for (String key : List.of("hadoop.user.name", "HADOOP.USERNAME")) {
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> resolve(Map.of(key, "reader")));
            Assertions.assertEquals("Unsupported Hadoop property: " + key, error.getMessage());
        }
    }

    @ParameterizedTest
    @CsvSource({"viewfs:///, default", "viewfs://team.reporting, team.reporting"})
    void operatorXmlSelectsNativeViewFsMount(String root, String table) throws Exception {
        String mount = "fs.viewfs.mounttable." + table + ".link./warehouse";
        String target = "hdfs://nn/reports";
        Files.writeString(tmp.resolve("mount.xml"), "<configuration><property><name>" + mount + "</name>"
                + "<value>" + target + "</value></property></configuration>");
        String path = root + (root.endsWith("/") ? "" : "/") + "warehouse/file";
        Map<String, String> props = resolve(Map.of("uri", path, "hadoop.config.resources", "mount.xml"));
        Assertions.assertEquals(root, props.get("fs.defaultFS"));
        try (ViewFileSystem fs = new ViewFileSystem()) {
            fs.initialize(URI.create(root), HdfsConfigBuilder.build(props));
            ViewFileSystem.MountPoint[] points = fs.getMountPoints();
            Assertions.assertEquals(1, points.length);
            Assertions.assertEquals("/warehouse", points[0].getMountedOnPath().toString());
            Assertions.assertArrayEquals(new URI[] {URI.create(target)}, points[0].getTargetFileSystemURIs());
        }
    }
}
