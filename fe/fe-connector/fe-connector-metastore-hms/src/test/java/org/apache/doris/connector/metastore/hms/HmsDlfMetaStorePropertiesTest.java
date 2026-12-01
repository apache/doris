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

package org.apache.doris.connector.metastore.hms;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

class HmsDlfMetaStorePropertiesTest {
    private Map<String, String> properties() {
        Map<String, String> properties = new LinkedHashMap<>();
        properties.put("hive.metastore.type", "dlf");
        properties.put("dlf.catalog.accessKeyId", "test-key");
        properties.put("dlf.catalog.accessKeySecret", "test-secret");
        properties.put("dlf.catalog.securityToken", "test-token");
        properties.put("dlf.catalog.region", "test-region");
        properties.put("dlf.catalog.uid", "test-account");
        return properties;
    }

    @Test
    void proxyConfigurationKeepsCanonicalHmsIdentityAfterStorageBinding() {
        Map<String, String> raw = properties();
        raw.put("dlf.proxy.mode", "METASTORE_ONLY");
        raw.put("hive.metastore.uris", "thrift://hms.example.test:9083");
        raw.put("hive.metastore.authentication.type", "simple");
        raw.put("hive.metastore.username", "metastore-user");
        raw.put("hadoop.username", "storage-user");
        Map<String, String> conf = DefaultHmsMetaStoreProperties.of(raw,
                Map.of("hadoop.username", "bound-storage-user")).toHiveConfOverrides("20");
        Assertions.assertEquals("metastore-user", conf.get("hadoop.username"));
        Assertions.assertEquals("storage-user", raw.get("hadoop.username"));
        Assertions.assertEquals("false", conf.get("hive.metastore.sasl.enabled"));
        Assertions.assertEquals("METASTORE_ONLY", conf.get("dlf.catalog.proxyMode"));
    }

    @Test
    void dlfOverlayDoesNotRestoreAnExplicitlyBlankHadoopUsername() {
        Map<String, String> raw = properties();
        raw.put("hadoop.username", "  ");
        Assertions.assertFalse(DefaultHmsMetaStoreProperties.of(raw, Map.of())
                .toHiveConfOverrides("20").containsKey("hadoop.username"));
    }

    @Test
    void gatewayRejectsRegionsThatChangeTheDerivedAuthority() {
        for (String key : java.util.List.of("dlf.region", "dlf.catalog.region")) {
            Map<String, String> raw = properties();
            raw.put(key, "cn@127.0.0.1:9083/");
            DefaultHmsMetaStoreProperties parsed = DefaultHmsMetaStoreProperties.of(raw, Map.of());
            Assertions.assertThrows(IllegalArgumentException.class, parsed::validate);
            Assertions.assertThrows(IllegalArgumentException.class, () -> parsed.toHiveConfOverrides("20"));
        }
    }

    @Test
    void canonicalRegionDerivesEndpointAndUidDefaultsCatalogId() {
        for (boolean publicAccess : new boolean[] {false, true}) {
            Map<String, String> properties = properties();
            properties.put("dlf.access.public", Boolean.toString(publicAccess));
            DefaultHmsMetaStoreProperties parsed = DefaultHmsMetaStoreProperties.of(properties, Map.of());
            Assertions.assertDoesNotThrow(parsed::validate);
            Map<String, String> conf = parsed.toHiveConfOverrides("20");
            Assertions.assertEquals((publicAccess ? "dlf." : "dlf-vpc.") + "test-region.aliyuncs.com",
                    conf.get("dlf.catalog.endpoint"));
            Assertions.assertEquals("test-region", conf.get("dlf.catalog.region"));
            Assertions.assertEquals("test-account", conf.get("dlf.catalog.id"));
            Assertions.assertEquals("test-token", conf.get("dlf.catalog.securityToken"));
        }
    }

    @Test
    void explicitRegionAndEndpointWinOverDerivedValues() {
        Map<String, String> properties = properties();
        properties.put("dlf.region", "explicit-region");
        properties.put("dlf.catalog.endpoint", "dlf.example.test");
        properties.put("dlf.catalog.id", "explicit-catalog");
        Map<String, String> conf = DefaultHmsMetaStoreProperties.of(properties, Map.of()).toHiveConfOverrides("20");
        Assertions.assertEquals("explicit-region", conf.get("dlf.catalog.region"));
        Assertions.assertEquals("dlf.example.test", conf.get("dlf.catalog.endpoint"));
        Assertions.assertEquals("explicit-catalog", conf.get("dlf.catalog.id"));
        Assertions.assertEquals("test-region", properties.get("dlf.catalog.region"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"METASTORE_ONLY", "METASTORE_DLF_FAILURE", "METASTORE_DLF_SUCCESS",
            "DLF_METASTORE_SUCCESS", "DLF_METASTORE_FAILURE"})
    void proxyModesRejectInconsistentHmsAuthentication(String mode) {
        for (String modeKey : List.of("dlf.proxy.mode", "dlf.catalog.proxyMode")) {
            for (Map<String, String> auth : List.of(
                    Map.of("hive.metastore.authentication.type", "kerberos"),
                    Map.of("hive.metastore.authentication.type", "kerberos",
                            "hive.metastore.client.principal", "client@EXAMPLE.COM"),
                    Map.of("hive.metastore.authentication.type", "kerberos",
                            "hive.metastore.client.keytab", "client.keytab"),
                    Map.of("hive.metastore.authentication.type", "simple",
                            "hive.metastore.client.principal", "client@EXAMPLE.COM"),
                    Map.of("hive.metastore.authentication.type", "simple",
                            "hive.metastore.client.keytab", "client.keytab"))) {
                Map<String, String> raw = properties();
                raw.put(modeKey, " " + mode + " ");
                raw.put("hive.metastore.uris", "thrift://hms.example.test:9083");
                raw.putAll(auth);
                IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                        () -> DefaultHmsMetaStoreProperties.of(raw, Map.of()).validate(), modeKey + ": " + mode);
                Assertions.assertTrue(error.getMessage().contains("hive.metastore.authentication.type"),
                        error.getMessage());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"METASTORE_ONLY", "METASTORE_DLF_FAILURE", "METASTORE_DLF_SUCCESS",
            "DLF_METASTORE_SUCCESS", "DLF_METASTORE_FAILURE"})
    void proxyModesAcceptConsistentAuthenticationAndResourceSuppliedUris(String mode) {
        for (String modeKey : List.of("dlf.proxy.mode", "dlf.catalog.proxyMode")) {
            Map<String, String> raw = properties();
            raw.put(modeKey, mode);
            raw.put("hive.conf.resources", "hive-site.xml");
            raw.put("hive.metastore.authentication.type", "simple");
            Assertions.assertDoesNotThrow(() -> DefaultHmsMetaStoreProperties.of(raw, Map.of()).validate());
            raw.put("hive.metastore.authentication.type", "kerberos");
            raw.put("hive.metastore.client.principal", "client@EXAMPLE.COM");
            raw.put("hive.metastore.client.keytab", "client.keytab");
            Assertions.assertDoesNotThrow(() -> DefaultHmsMetaStoreProperties.of(raw, Map.of()).validate());
        }
    }

    @Test
    void dlfOnlySkipsHmsAuthenticationRulesAndCanonicalModeWins() {
        Map<String, String> raw = properties();
        raw.put("hive.metastore.authentication.type", "kerberos");
        Assertions.assertDoesNotThrow(() -> DefaultHmsMetaStoreProperties.of(raw, Map.of()).validate());
        raw.put("dlf.proxy.mode", "METASTORE_ONLY");
        raw.put("dlf.catalog.proxyMode", " DLF_ONLY ");
        Assertions.assertDoesNotThrow(() -> DefaultHmsMetaStoreProperties.of(raw, Map.of()).validate());
        raw.put("dlf.proxy.mode", "DLF_ONLY");
        raw.put("dlf.catalog.proxyMode", "METASTORE_ONLY");
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> DefaultHmsMetaStoreProperties.of(raw, Map.of()).validate());
    }

    @Test
    void plainHmsStillRequiresThriftUriAndDoesNotEmitDlfConfiguration() {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> DefaultHmsMetaStoreProperties.of(Map.of(), Map.of()).validate());
        DefaultHmsMetaStoreProperties properties = DefaultHmsMetaStoreProperties.of(
                Map.of("hive.metastore.uris", "thrift://hms:9083"), Map.of());
        Assertions.assertDoesNotThrow(properties::validate);
        Assertions.assertFalse(properties.toHiveConfOverrides("20").containsKey("dlf.catalog.endpoint"));
        Assertions.assertFalse(new HmsMetaStoreProvider().supportsType("dlf"));
    }
}
