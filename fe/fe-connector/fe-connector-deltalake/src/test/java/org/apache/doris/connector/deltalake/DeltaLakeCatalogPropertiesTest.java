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


package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.metastore.FileSystemMetaStoreProperties;
import org.apache.doris.connector.metastore.deltalake.uc.UnityCatalogProperties;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

class DeltaLakeCatalogPropertiesTest {
    @Test
    void maintenanceRequiresExplicitOptIn() {
        String key = DeltaLakeCatalogProperties.MANAGED_MAINTENANCE;
        Map<String, String> raw = new HashMap<>(Map.of("warehouse", "/warehouse"));
        Assertions.assertFalse(DeltaLakeCatalogProperties.of(raw).managedMaintenanceEnabled());
        raw.put(key, "true");
        Assertions.assertTrue(DeltaLakeCatalogProperties.of(raw).managedMaintenanceEnabled());
        raw.put(key, "false");
        Assertions.assertFalse(DeltaLakeCatalogProperties.of(raw).managedMaintenanceEnabled());
        raw.put(key, "yes");
        Assertions.assertThrows(IllegalArgumentException.class, () -> DeltaLakeCatalogProperties.of(raw));
    }

    @Test
    void defaultsToFilesystemAndRequiresWarehouse() {
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> DeltaLakeCatalogProperties.of(Collections.emptyMap()));
        DeltaLakeCatalogProperties properties =
                DeltaLakeCatalogProperties.of(Collections.singletonMap("warehouse", "s3://bucket/warehouse"));
        Assertions.assertEquals(DeltaLakeCatalogType.FILESYSTEM, properties.getCatalogType());
        Assertions.assertInstanceOf(FileSystemMetaStoreProperties.class, properties.getMetastore());
    }

    @Test
    void bindsUnityCatalogWithoutWarehouseAndRejectsHms() {
        Map<String, String> raw = new HashMap<>(Map.of("deltalake.catalog.type", "UC",
                UnityCatalogProperties.URI_KEY, "https://example.org", UnityCatalogProperties.NAMESPACE, "main"));
        Assertions.assertInstanceOf(UnityCatalogProperties.class, DeltaLakeCatalogProperties.of(raw).getMetastore());
        raw.remove(UnityCatalogProperties.NAMESPACE);
        Assertions.assertThrows(IllegalArgumentException.class, () -> DeltaLakeCatalogProperties.of(raw));
        raw.put("deltalake.catalog.type", "hms");
        Assertions.assertThrows(IllegalArgumentException.class, () -> DeltaLakeCatalogProperties.of(raw));
    }

    @Test
    void bindsGlueWithoutAWarehouse() {
        DeltaLakeCatalogProperties properties = DeltaLakeCatalogProperties.of(Map.of(
                "deltalake.catalog.type", "GlUe", "glue.region", "us-west-2"));
        Assertions.assertEquals(DeltaLakeCatalogType.GLUE, properties.getCatalogType());
        Assertions.assertEquals("GLUE", properties.getMetastore().providerName());
        Assertions.assertTrue(properties.getMetastore().needsStorage());
    }

    @Test
    void rejectsUnknownMetastore() {
        IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                () -> DeltaLakeCatalogProperties.of(Collections.singletonMap("deltalake.catalog.type", "unsupported")));
        Assertions.assertTrue(error.getMessage().contains("unsupported"));
    }

    @Test
    void bindsMappingOptionsAndCopiesProperties() {
        Map<String, String> raw = new HashMap<>();
        raw.put("warehouse", "/warehouse");
        raw.put("enable.mapping.timestamp_tz", "true");
        raw.put("enable.mapping.varbinary", "true");
        DeltaLakeCatalogProperties properties = DeltaLakeCatalogProperties.of(raw);
        Assertions.assertTrue(properties.isMapTimestampTz());
        Assertions.assertTrue(properties.isMapVarbinary());
        raw.clear();
        Assertions.assertEquals("/warehouse", properties.getRaw().get("warehouse"));
    }

    @Test
    void validatesCachePropertiesAndRetainsSharedDisableSemantics() {
        for (String entry : new String[] {"latest", "snapshot", "statistics"}) {
            String prefix = "meta.cache.deltalake." + entry;
            for (Map.Entry<String, String> invalid : Map.of(".enable", "maybe", ".ttl-second", "-2",
                    ".capacity", "-1", ".max-weight", "0").entrySet()) {
                String key = prefix + invalid.getKey();
                IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                        () -> DeltaLakeCatalogProperties.of(Map.of("warehouse", "/warehouse",
                                key, invalid.getValue())));
                Assertions.assertTrue(error.getMessage().contains(key), error.getMessage());
            }
            Assertions.assertFalse(DeltaLakeSnapshotCache.spec(Map.of(prefix + ".enable", "false"), entry).isEnable());
            Assertions.assertEquals(0, DeltaLakeSnapshotCache.spec(
                    Map.of(prefix + ".ttl-second", "0"), entry).getTtlSecond());
            Assertions.assertEquals(-1, DeltaLakeSnapshotCache.spec(
                    Map.of(prefix + ".ttl-second", "-1"), entry).getTtlSecond());
            Assertions.assertEquals(1024, DeltaLakeSnapshotCache.spec(
                    Map.of(prefix + ".max-weight", "1KB"), entry).getMaxWeight().getAsLong());
        }
    }
}
