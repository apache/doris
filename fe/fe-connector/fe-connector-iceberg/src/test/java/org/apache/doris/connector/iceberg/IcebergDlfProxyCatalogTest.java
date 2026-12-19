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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.iceberg.dlf.DLFCatalog;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class IcebergDlfProxyCatalogTest {
    @ParameterizedTest
    @ValueSource(strings = {"METASTORE_ONLY", "METASTORE_DLF_FAILURE", "METASTORE_DLF_SUCCESS",
            "DLF_METASTORE_SUCCESS", "DLF_METASTORE_FAILURE"})
    void siblingProxyRetainsTheHmsConnectionAndCanonicalIdentity(String mode, @TempDir Path directory)
            throws Exception {
        Map<String, String> raw = new HashMap<>();
        raw.put("type", "hms");
        raw.put("hive.metastore.type", "dlf");
        raw.put("iceberg.catalog.type", "dlf");
        raw.put("dlf.proxy.mode", mode);
        raw.put("dlf.region", "test-region");
        raw.put("dlf.access_key", "test-key");
        raw.put("dlf.secret_key", "test-secret");
        raw.put("hive.metastore.uris", "thrift://hms.example.test:9083");
        raw.put("hive.metastore.authentication.type", "simple");
        raw.put("hive.metastore.username", "metastore-user");
        raw.put("hadoop.username", "storage-user");
        raw.put("hive.conf.resources", "proxy-site.xml");
        Files.writeString(directory.resolve("proxy-site.xml"), "<configuration><property>"
                + "<name>hive.metastore.test.marker</name><value>from-resource</value>"
                + "</property></configuration>");
        RecordingConnectorContext context = new RecordingConnectorContext();
        context.storageProperties = List.of(new FakeS3CompatibleStorageProperties("OSS")
                .region("test-region").endpoint("oss-test-region.aliyuncs.com")
                .accessKey("storage-key").secretKey("storage-secret"));
        IcebergConnector connector = new IcebergConnector(raw, context);
        String previous = System.getProperty("doris.hadoop.config.dir");
        System.setProperty("doris.hadoop.config.dir", directory + File.separator);
        try {
            Method get = IcebergConnector.class.getDeclaredMethod("getOrCreateCatalog");
            get.setAccessible(true);
            DLFCatalog catalog = (DLFCatalog) get.invoke(connector);
            Configuration conf = catalog.getConf();
            Assertions.assertEquals("thrift://hms.example.test:9083", conf.get("hive.metastore.uris"));
            Assertions.assertEquals("metastore-user", conf.get("hadoop.username"));
            Assertions.assertEquals("simple", conf.get("hive.metastore.authentication.type"));
            Assertions.assertEquals(mode, conf.get("dlf.catalog.proxyMode"));
            Assertions.assertEquals("from-resource", conf.get("hive.metastore.test.marker"));
            Assertions.assertEquals("test-key", conf.get("dlf.catalog.accessKeyId"));
            Assertions.assertEquals("storage-user", raw.get("hadoop.username"));
        } finally {
            try {
                connector.close();
            } finally {
                if (previous == null) {
                    System.clearProperty("doris.hadoop.config.dir");
                } else {
                    System.setProperty("doris.hadoop.config.dir", previous);
                }
            }
        }
    }
}
