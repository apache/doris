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

package org.apache.doris.thrift;

import org.apache.doris.rpc.HdfsParams;

import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

class HdfsParamsTest {
    @Test
    void preservesAuthenticationAndArbitraryConfigurationAcrossTheWire() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put("FS.DEFAULTFS", "hdfs://nameservice");
        properties.put("root_path", "/warehouse");
        properties.put("HADOOP.USERNAME", "reader");
        properties.put("hadoop.kerberos.principal", "reader@EXAMPLE.COM");
        properties.put("hadoop.kerberos.keytab", "/etc/reader.keytab");
        properties.put("dfs.nameservices", "nameservice");
        properties.put("hadoop.security.authentication", "kerberos");
        THdfsParams params = HdfsParams.fromProperties(properties);
        byte[] wire = new TSerializer(new TBinaryProtocol.Factory()).serialize(params);
        THdfsParams restored = new THdfsParams();
        new TDeserializer(new TBinaryProtocol.Factory()).deserialize(restored, wire);
        Assertions.assertEquals("hdfs://nameservice", restored.getFsName());
        Assertions.assertEquals("/warehouse", restored.getRootPath());
        Assertions.assertEquals("reader", restored.getUser());
        Assertions.assertEquals("reader@EXAMPLE.COM", restored.getHdfsKerberosPrincipal());
        Assertions.assertEquals("/etc/reader.keytab", restored.getHdfsKerberosKeytab());
        Map<String, String> conf = new HashMap<>();
        restored.getHdfsConf().forEach(entry -> conf.put(entry.getKey(), entry.getValue()));
        Assertions.assertEquals(Map.of("dfs.nameservices", "nameservice",
                "hadoop.security.authentication", "kerberos"), conf);
        Assertions.assertTrue(HdfsParams.fromProperties(Map.of()).getHdfsConf().isEmpty());
    }
}
