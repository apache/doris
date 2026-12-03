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

package org.apache.doris.connector.metastore.paimon.dlf;

import org.apache.doris.connector.metastore.spi.AbstractDlfMetaStoreProperties;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class PaimonDlfMetaStorePropertiesTest {

    @Test
    public void trimEmptyAliasesMatchTheActualBoundDlfHolder() {
        for (String empty : new String[] {"\0", "\37"}) {
            Map<String, String> values = raw("warehouse", "file:///fixtures/lake",
                    "dlf.access_key", "fixture-access", "dlf.secret_key", "fixture-secret",
                    "dlf.endpoint", empty, "dlf.catalog.endpoint", "catalog.example.com",
                    "dlf.region", empty, "dlf.catalog.region", "test-region",
                    "dlf.access.public", empty, "dlf.catalog.accessPublic", "true",
                    "dlf.catalog.proxyMode", empty, "dlf.proxy.mode", "METASTORE_ONLY");
            PaimonDlfMetaStoreProperties holder = PaimonDlfMetaStoreProperties.of(values, Map.of());
            holder.validate();
            Assertions.assertEquals("METASTORE_ONLY", holder.toDlfCatalogConf().get("dlf.catalog.proxyMode"));
            Assertions.assertEquals("catalog.example.com", holder.toDlfCatalogConf().get("dlf.catalog.endpoint"));
            Assertions.assertTrue(AbstractDlfMetaStoreProperties.serviceEndpointValues(values).isEmpty());
            Assertions.assertTrue(AbstractDlfMetaStoreProperties.usesHmsClient(values));
            values.put("dlf.proxy.mode", "DLF_ONLY");
            Assertions.assertEquals(Map.of("dlf.catalog.endpoint", "catalog.example.com"),
                    AbstractDlfMetaStoreProperties.serviceEndpointValues(values));
        }
    }

    private static Map<String, String> raw(String... kv) {
        Map<String, String> result = new HashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            result.put(kv[i], kv[i + 1]);
        }
        return result;
    }

    @Test
    public void derivesPublicEndpointAndCatalogId() {
        PaimonDlfMetaStoreProperties props = PaimonDlfMetaStoreProperties.of(raw(
                "dlf.access_key", "ak",
                "dlf.secret_key", "sk",
                "dlf.region", "cn-hangzhou",
                "dlf.access.public", "true",
                "dlf.catalog.uid", "uid",
                "warehouse", "oss://bucket/wh"), Collections.emptyMap());

        props.validate();
        Map<String, String> conf = props.toDlfCatalogConf();
        Assertions.assertEquals("dlf.cn-hangzhou.aliyuncs.com", conf.get("dlf.catalog.endpoint"));
        Assertions.assertEquals("uid", conf.get("dlf.catalog.id"));
    }

    @Test
    public void rejectsRegionsThatChangeTheDerivedAuthority() {
        PaimonDlfMetaStoreProperties props = PaimonDlfMetaStoreProperties.of(raw(
                "dlf.access_key", "ak", "dlf.secret_key", "sk", "dlf.region", "cn@127.0.0.1:9083/",
                "warehouse", "oss://bucket/wh"), Collections.emptyMap());
        Assertions.assertThrows(IllegalArgumentException.class, props::validate);
        Assertions.assertThrows(IllegalArgumentException.class, props::toDlfCatalogConf);
    }

    @Test
    public void defersOssRequirementUntilResolvedStorageIsAvailable() {
        PaimonDlfMetaStoreProperties props = PaimonDlfMetaStoreProperties.of(raw(
                "dlf.access_key", "ak",
                "dlf.secret_key", "sk",
                "dlf.region", "cn-hangzhou",
                "warehouse", "oss://bucket/wh"), Collections.emptyMap());

        Assertions.assertDoesNotThrow(props::validate);
        Assertions.assertTrue(props.needsStorage());
    }

    @Test
    public void providerExposesEveryCredentialAliasAsSensitive() {
        Assertions.assertTrue(new PaimonDlfMetaStoreProvider().sensitivePropertyKeys().containsAll(
                java.util.Arrays.asList("dlf.access_key", "dlf.catalog.accessKeyId", "dlf.secret_key",
                        "dlf.catalog.secret_key", "dlf.catalog.accessKeySecret", "dlf.session_token",
                        "dlf.catalog.sessionToken", "dlf.catalog.securityToken")));
    }
}
