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

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.nio.file.Files;
import java.nio.file.Path;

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
        Files.writeString(dir.resolve("legacy.xml"), "<configuration>" + enabled + legacy + "</configuration>");
        Files.writeString(dir.resolve("site.xml"), "<configuration>" + enabled + socket + "</configuration>");
        Files.writeString(dir.resolve("socket.xml"), "<configuration>" + socket + "</configuration>");
        Files.writeString(dir.resolve("flag.xml"), "<configuration>" + enabled + "</configuration>");
        String previous = System.setProperty("doris.hadoop.config.dir", dir.toString());
        try {
            checkShortCircuit(ImmutableMap.of(xml, "site.xml"), "true");
            checkShortCircuit(ImmutableMap.of(xml, "site.xml", flag, "false"), "false");
            checkShortCircuit(ImmutableMap.of(xml, "socket.xml", flag, "true"), "true");
            checkShortCircuit(ImmutableMap.of(xml, "flag.xml"), "false");
            checkShortCircuit(ImmutableMap.of(xml, "legacy.xml"), "true");
            checkShortCircuit(ImmutableMap.of(xml, "legacy.xml", flag, "false"), "false");
        } finally {
            if (previous == null) {
                System.clearProperty("doris.hadoop.config.dir");
            } else {
                System.setProperty("doris.hadoop.config.dir", previous);
            }
        }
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
