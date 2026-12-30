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

package org.apache.doris.catalog;

import org.apache.doris.datasource.storage.StorageAdapter;
import org.apache.doris.filesystem.hdfs.HdfsConfigBuilder;
import org.apache.doris.policy.StoragePolicy;
import org.apache.doris.task.PushStoragePolicyTask;
import org.apache.doris.thrift.THdfsConf;
import org.apache.doris.thrift.THdfsParams;
import org.apache.doris.thrift.TPushStoragePolicyReq;

import com.google.common.collect.ImmutableMap;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.client.impl.DfsClientConf;
import org.apache.hadoop.hdfs.shortcircuit.DomainSocketFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class HdfsResourceTest {
    @Test
    public void testShortCircuitDefaultWithoutXml() throws Exception {
        HdfsResource resource = new HdfsResource("hdfs");
        resource.setProperties(ImmutableMap.of(HdfsResource.HADOOP_SHORT_CIRCUIT, "true"));
        Assertions.assertEquals("false", resource.getCopiedProperties().get(HdfsResource.HADOOP_SHORT_CIRCUIT));
    }

    @Test
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    public void testShortCircuitWithXml(@TempDir Path dir) throws Exception {
        String flag = HdfsResource.HADOOP_SHORT_CIRCUIT;
        String xml = "hadoop.config.resources";
        String enabled = "<property><name>dfs.client.read.shortcircuit</name><value>true</value></property>";
        String socket = "<property><name>dfs.domain.socket.path</name><value>/test/socket</value></property>";
        String legacy = "<property><name>dfs.client.use.legacy.blockreader.local</name>"
                + "<value> true </value></property>";
        String variable = "<property><name>test.local.read</name><value>true</value></property>"
                + "<property><name>dfs.client.use.legacy.blockreader.local</name>"
                + "<value>${test.local.read}</value></property>";
        Files.writeString(dir.resolve("variable.xml"), "<configuration>" + enabled + variable + "</configuration>");
        Files.writeString(dir.resolve("legacy.xml"), "<configuration>" + enabled + legacy + "</configuration>");
        Files.writeString(dir.resolve("site.xml"), "<configuration>" + enabled + socket + "</configuration>");
        Files.writeString(dir.resolve("socket.xml"), "<configuration>" + socket + "</configuration>");
        Files.writeString(dir.resolve("disabled.xml"), "<configuration>"
                + "<property><name>test.enabled</name><value>false</value></property>"
                + "<property><name>dfs.client.read.shortcircuit</name><value>${test.enabled}</value></property>"
                + socket + "</configuration>");
        Files.writeString(dir.resolve("flag.xml"), "<configuration>" + enabled + "</configuration>");
        Files.writeString(dir.resolve("tuning.xml"), "<configuration>"
                + "<property><name>dfs.replication</name><value>1</value></property></configuration>");
        Files.writeString(dir.resolve("topology.xml"), "<configuration>"
                + "<property><name>dfs.ha.namenodes.cold</name><value>nn1,nn3</value></property></configuration>");
        String previous = System.setProperty("doris.hadoop.config.dir", dir.toString());
        try {
            checkShortCircuit(ImmutableMap.of(xml, "site.xml"), "true");
            checkShortCircuit(ImmutableMap.of(xml, "site.xml", flag, "false"), "false");
            checkShortCircuit(ImmutableMap.of(xml, "socket.xml", flag, "true"), "true");
            checkShortCircuit(ImmutableMap.of(xml, "flag.xml"), "true");
            checkShortCircuit(ImmutableMap.of(xml, "legacy.xml"), "true");
            checkShortCircuit(ImmutableMap.of(xml, "legacy.xml", flag, "false"), "false");
            // The receiving BE has the HA topology in its own hdfs-site.xml.
            Map<String, String> resource = new HashMap<>(Map.of("fs.defaultFS", "hdfs://cold",
                    "dfs.nameservices", "cold", "root_path", "/cold", xml, "site.xml"));
            THdfsParams params = HdfsResource.storagePolicyParams(new HashMap<>(resource));
            Assertions.assertEquals("hdfs://cold", params.getFsName());
            Map<String, String> sent = params.getHdfsConf().stream()
                    .collect(Collectors.toMap(THdfsConf::getKey, THdfsConf::getValue));
            Assertions.assertEquals("cold", sent.get("dfs.nameservices"));
            Assertions.assertEquals("/test/socket", sent.get(HdfsResource.HADOOP_SOCKET_PATH));
            checkStoragePolicyAddresses(resource);
            resource.put("fs.unlisted", "unsupported");
            Assertions.assertThrows(IllegalArgumentException.class, () -> HdfsResource.storagePolicyParams(resource));

            Map<String, String> policy = storagePolicyConf("socket.xml", "true");
            Assertions.assertEquals("/test/socket", policy.get(HdfsResource.HADOOP_SOCKET_PATH));
            Assertions.assertEquals("true", policy.get(flag));
            Assertions.assertEquals("false", storagePolicyConf("site.xml", "false").get(flag));
            Assertions.assertFalse(storagePolicyConf("socket.xml", null).containsKey(flag));
            Assertions.assertEquals("false", storagePolicyConf("disabled.xml", null).get(flag));
            Assertions.assertEquals("true", storagePolicyConf("disabled.xml", "true").get(flag));
            checkBackendShortCircuit(storagePolicyConf("tuning.xml", "true"));
            checkBackendShortCircuit(storagePolicyConf("flag.xml", null));
            Assertions.assertEquals("true", storagePolicyConf("variable.xml", "true")
                    .get("dfs.client.use.legacy.blockreader.local"));
            Assertions.assertEquals("true", storagePolicyConf("legacy.xml", "true")
                    .get("dfs.client.use.legacy.blockreader.local"));
        } finally {
            if (previous == null) {
                System.clearProperty("doris.hadoop.config.dir");
            } else {
                System.setProperty("doris.hadoop.config.dir", previous);
            }
        }
    }

    private static void checkBackendShortCircuit(Map<String, String> sent) {
        // A new BE without a socket must still be able to construct a TCP reader.
        Configuration defaults = new Configuration(false);
        sent.forEach(defaults::set);
        DfsClientConf.ShortCircuitConf reader = new DfsClientConf.ShortCircuitConf(defaults);
        Assertions.assertDoesNotThrow(() -> new DomainSocketFactory(reader));
        Assertions.assertFalse(reader.isShortCircuitLocalReads());
        Assertions.assertFalse(sent.containsKey(HdfsResource.HADOOP_SOCKET_PATH));

        Configuration local = new Configuration(false);
        local.setBoolean(HdfsResource.HADOOP_SHORT_CIRCUIT, true);
        local.set(HdfsResource.HADOOP_SOCKET_PATH, "/local/socket");
        sent.forEach(local::set);
        Assertions.assertTrue(new DfsClientConf.ShortCircuitConf(local).isShortCircuitLocalReads());
    }

    private static void checkStoragePolicyAddresses(Map<String, String> resource) {
        String rpc = "dfs.namenode.rpc-address.cold.nn2";
        Map<String, String> partial = new HashMap<>(resource);
        partial.put(rpc, "nn2:8020");
        Assertions.assertThrows(IllegalArgumentException.class, () -> StorageAdapter.ofHdfs(partial));
        partial.put("dfs.nameservices", "other");
        Assertions.assertThrows(IllegalArgumentException.class, () -> HdfsResource.storagePolicyParams(partial));
        partial.remove("dfs.nameservices");
        Assertions.assertThrows(IllegalArgumentException.class, () -> StorageAdapter.ofHdfs(partial));
        for (Map<String, String> invalid : List.of(
                Map.of(rpc, "nn2:8020", "hadoop.config.resources", "topology.xml"),
                Map.of(rpc, "nn2:8020", "dfs.ha.namenodes.cold", "nn1,nn3"),
                Map.of(rpc, "nn2:8020", "dfs.ha.namenodes.cold", ""),
                Map.of(rpc, "nn2:70000"),
                Map.of(rpc, "${host}:8020"),
                Map.of("dfs.namenode.rpc-address.other.nn2", "nn2:8020"),
                Map.of("dfs.namenode.rpc-address.cold.archive.nn2", "nn2:8020"),
                Map.of("dfs.namenode.rpc-address.cold.", "nn2:8020"))) {
            Map<String, String> snapshot = new HashMap<>(resource);
            snapshot.putAll(invalid);
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> HdfsResource.storagePolicyParams(snapshot), invalid::toString);
            snapshot.remove("dfs.nameservices");
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> HdfsResource.storagePolicyParams(snapshot), invalid::toString);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "hdfs://ns, ns, dfs.namenode.rpc-address.ns.nn2, nn2:8020",
        "hdfs://cold, , dfs.namenode.rpc-address.cold.nn2, nn2:8020",
        "jfs://volume, , juicefs.meta, redis://localhost:6379/0"
    })
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    public void testInvalidLegacyResourceDoesNotBlockPolicyBatch(String fs, String service, String key, String value,
            @TempDir Path dir) throws Exception {
        Files.writeString(dir.resolve("site.xml"), "<configuration>"
                + "<property><name>dfs.nameservices</name><value>analytics</value></property></configuration>");
        String previous = System.setProperty("doris.hadoop.config.dir", dir.toString());
        // The FE and the receiving BE can use the same service name with different node IDs.
        Configuration feSite = new Configuration(false);
        feSite.set("dfs.nameservices", "cold");
        feSite.set("dfs.ha.namenodes.cold", "nn1,nn3");
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<HdfsConfigBuilder> builder =
                        Mockito.mockStatic(HdfsConfigBuilder.class, Mockito.CALLS_REAL_METHODS)) {
            builder.when(() -> HdfsConfigBuilder.build(Map.of())).thenReturn(feSite);
            Env env = Mockito.mock(Env.class);
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            ResourceMgr manager = new ResourceMgr();
            Mockito.when(env.getResourceMgr()).thenReturn(manager);
            HdfsResource legacy = new HdfsResource("legacy");
            legacy.id = 1L;
            Map<String, String> saved = new HashMap<>(Map.of("fs.defaultFS", fs, "root_path", "/old",
                    "hadoop.config.resources", "site.xml", HdfsResource.HADOOP_SHORT_CIRCUIT, "true",
                    HdfsResource.HADOOP_SOCKET_PATH, "/old/socket"));
            // A cold backend can have both the nameservice and its nodes in its own hdfs-site.xml.
            if (service != null) {
                saved.put("dfs.nameservices", service);
            }
            saved.put(key, value);
            legacy.setProperties(ImmutableMap.copyOf(saved));
            manager.replayCreateResource(legacy);
            HdfsResource current = new HdfsResource("current");
            current.id = 2L;
            current.setProperties(ImmutableMap.of("fs.defaultFS", "hdfs://ns", "root_path", "/current"));
            manager.replayCreateResource(current);
            StoragePolicy oldPolicy = Mockito.mock(StoragePolicy.class);
            Mockito.when(oldPolicy.getStorageResource()).thenReturn(legacy.getName());
            StoragePolicy currentPolicy = Mockito.mock(StoragePolicy.class);
            Mockito.when(currentPolicy.getStorageResource()).thenReturn(current.getName());
            PushStoragePolicyTask task = new PushStoragePolicyTask(1L, List.of(oldPolicy, currentPolicy),
                    List.of(legacy, current), List.of(9L));
            TPushStoragePolicyReq fallback = task.toThrift();
            Assertions.assertEquals(2, fallback.getResourceSize());
            Assertions.assertEquals(2, fallback.getStoragePolicySize());
            THdfsParams sent = fallback.getResource().get(0).getHdfsStorageParam();
            Assertions.assertEquals(fs, sent.getFsName());
            Map<String, String> params = sent.getHdfsConf().stream()
                    .collect(Collectors.toMap(THdfsConf::getKey, THdfsConf::getValue));
            Assertions.assertEquals(service, params.get("dfs.nameservices"));
            Assertions.assertEquals(value, params.get(key));
            Assertions.assertFalse(params.containsKey(HdfsResource.HADOOP_SOCKET_PATH));
            Assertions.assertEquals("false", params.get(HdfsResource.HADOOP_SHORT_CIRCUIT));
            Assertions.assertEquals("/old/socket", legacy.getCopiedProperties().get(HdfsResource.HADOOP_SOCKET_PATH));
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> StorageAdapter.ofHdfs(legacy.getCopiedProperties()));

            Files.delete(dir.resolve("site.xml"));
            TPushStoragePolicyReq request = task.toThrift();
            Assertions.assertEquals(1, request.getResourceSize());
            Assertions.assertEquals(2L, request.getResource().get(0).getId());
            Assertions.assertEquals(1, request.getStoragePolicySize());
            Assertions.assertEquals(2L, request.getStoragePolicy().get(0).getResourceId());
            Assertions.assertEquals(List.of(9L), request.getDroppedStoragePolicy());
        } finally {
            if (previous == null) {
                System.clearProperty("doris.hadoop.config.dir");
            } else {
                System.setProperty("doris.hadoop.config.dir", previous);
            }
        }
    }

    private static Map<String, String> storagePolicyConf(String xml, String flag) throws Exception {
        HdfsResource resource = new HdfsResource("hdfs");
        Map<String, String> props = new HashMap<>(Map.of("fs.defaultFS", "hdfs://ns", "root_path", "/cold",
                "hadoop.config.resources", xml));
        if (flag != null) {
            props.put(HdfsResource.HADOOP_SHORT_CIRCUIT, flag);
        }
        resource.setProperties(ImmutableMap.copyOf(props));
        PushStoragePolicyTask task = new PushStoragePolicyTask(1L, List.of(), List.of(resource), List.of());
        THdfsParams params = task.toThrift().getResource().get(0).getHdfsStorageParam();
        Assertions.assertEquals("hdfs://ns", params.getFsName());
        Assertions.assertEquals("/cold", params.getRootPath());
        Assertions.assertFalse(resource.getCopiedProperties().containsKey(HdfsResource.HADOOP_SOCKET_PATH));
        return params.getHdfsConf().stream().collect(Collectors.toMap(THdfsConf::getKey, THdfsConf::getValue));
    }

    private static void checkShortCircuit(ImmutableMap<String, String> props, String expected) throws Exception {
        HdfsResource resource = new HdfsResource("hdfs");
        resource.setProperties(props);
        StorageAdapter adapter = StorageAdapter.ofHdfs(resource.getCopiedProperties());
        String flag = HdfsResource.HADOOP_SHORT_CIRCUIT;
        Assertions.assertEquals(expected, adapter.getBackendConfigProperties().get(flag));
        Assertions.assertEquals(expected, adapter.getSpiProperties().toHadoopProperties().orElseThrow()
                .toHadoopConfigurationMap().get(flag));
    }
}
