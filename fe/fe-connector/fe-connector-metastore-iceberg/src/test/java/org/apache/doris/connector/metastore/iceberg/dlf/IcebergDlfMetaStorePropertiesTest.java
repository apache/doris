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

package org.apache.doris.connector.metastore.iceberg.dlf;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class IcebergDlfMetaStorePropertiesTest {

    private static Map<String, String> raw(String... kv) {
        Map<String, String> result = new HashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            result.put(kv[i], kv[i + 1]);
        }
        return result;
    }

    private static IcebergDlfMetaStoreProperties of(Map<String, String> raw) {
        return IcebergDlfMetaStoreProperties.of(raw, Collections.emptyMap());
    }

    @Test
    public void validatesRequiredConnectionPropertiesInOrder() {
        Assertions.assertEquals("dlf.access_key is required",
                Assertions.assertThrows(IllegalArgumentException.class, () -> of(raw()).validate()).getMessage());
        Assertions.assertEquals("dlf.secret_key is required", Assertions.assertThrows(IllegalArgumentException.class,
                () -> of(raw("dlf.access_key", "ak")).validate()).getMessage());
        Assertions.assertEquals("dlf.endpoint is required.", Assertions.assertThrows(IllegalArgumentException.class,
                () -> of(raw("dlf.access_key", "ak", "dlf.secret_key", "sk")).validate()).getMessage());
    }

    @Test
    public void derivesVpcEndpointAndCatalogId() {
        Map<String, String> conf = of(raw(
                "dlf.access_key", "ak",
                "dlf.secret_key", "sk",
                "dlf.region", "cn-hangzhou",
                "dlf.catalog.uid", "uid")).toDlfCatalogConf();

        Assertions.assertEquals("dlf-vpc.cn-hangzhou.aliyuncs.com", conf.get("dlf.catalog.endpoint"));
        Assertions.assertEquals("uid", conf.get("dlf.catalog.id"));
        Assertions.assertEquals("DLF_ONLY", conf.get("dlf.catalog.proxyMode"));
    }

    @Test
    public void nonLiteralTruthyAccessPublicDerivesPublicEndpoint() {
        for (String truthy : java.util.Arrays.asList("yes", "ON", "y")) {
            Map<String, String> conf = of(raw(
                    "dlf.access_key", "ak",
                    "dlf.secret_key", "sk",
                    "dlf.region", "cn-hangzhou",
                    "dlf.access.public", truthy)).toDlfCatalogConf();

            Assertions.assertEquals("dlf.cn-hangzhou.aliyuncs.com", conf.get("dlf.catalog.endpoint"));
        }
    }

    @Test
    public void derivedEndpointRejectsRegionsThatAreNotDnsLabels() {
        for (String key : java.util.List.of("dlf.region", "dlf.catalog.region")) {
            for (String region : java.util.List.of("cn@127.0.0.1:9083/", "cn/redirect", "cn?redirect",
                    "cn#fragment", "cn${env.REGION}", "cn.test", "cn,other", "cn%2f", "-cn", "cn-",
                    "a".repeat(64))) {
                IcebergDlfMetaStoreProperties parsed = of(raw(
                        "dlf.access_key", "ak", "dlf.secret_key", "sk", key, region));
                Assertions.assertThrows(IllegalArgumentException.class, parsed::validate, key + ": " + region);
                Assertions.assertThrows(IllegalArgumentException.class, parsed::toDlfCatalogConf,
                        key + ": " + region);
            }
        }
    }

    @Test
    public void explicitEndpointDoesNotRestrictTheSigningRegion() {
        IcebergDlfMetaStoreProperties parsed = of(raw("dlf.access_key", "ak", "dlf.secret_key", "sk",
                "dlf.endpoint", "metadata.example.test", "dlf.region", "custom.region"));
        Assertions.assertDoesNotThrow(parsed::validate);
        Assertions.assertEquals("metadata.example.test", parsed.toDlfCatalogConf().get("dlf.catalog.endpoint"));
        Assertions.assertEquals("custom.region", parsed.toDlfCatalogConf().get("dlf.catalog.region"));
    }

    @Test
    public void invalidAccessPublicValueIsRejected() {
        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> of(raw(
                        "dlf.access_key", "ak",
                        "dlf.secret_key", "sk",
                        "dlf.endpoint", "dlf.cn-hangzhou.aliyuncs.com",
                        "dlf.access.public", "truthy")).toDlfCatalogConf());

        Assertions.assertTrue(e.getMessage().contains("dlf.access.public"), e.getMessage());
    }

    @Test
    public void providerExposesEveryCredentialAliasAsSensitive() {
        Assertions.assertTrue(new IcebergDlfMetaStoreProvider().sensitivePropertyKeys().containsAll(
                java.util.Arrays.asList("dlf.access_key", "dlf.catalog.accessKeyId", "dlf.secret_key",
                        "dlf.catalog.secret_key", "dlf.catalog.accessKeySecret", "dlf.session_token",
                        "dlf.catalog.sessionToken", "dlf.catalog.securityToken")));
    }

    @Test
    public void canonicalAliasesPopulateDlfConfiguration() {
        Map<String, String> conf = of(raw(
                "dlf.catalog.accessKeyId", "ak",
                "dlf.catalog.accessKeySecret", "sk",
                "dlf.catalog.securityToken", "token",
                "dlf.catalog.endpoint", "dlf.cn-hangzhou.aliyuncs.com")).toDlfCatalogConf();

        Assertions.assertEquals("ak", conf.get("dlf.catalog.accessKeyId"));
        Assertions.assertEquals("sk", conf.get("dlf.catalog.accessKeySecret"));
        Assertions.assertEquals("token", conf.get("dlf.catalog.securityToken"));
    }
}
