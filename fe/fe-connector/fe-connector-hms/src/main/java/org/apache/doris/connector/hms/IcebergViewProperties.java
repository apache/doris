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

package org.apache.doris.connector.hms;

import org.apache.doris.connector.cache.CacheSpec;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Catalog properties that control how Iceberg views are read. Iceberg catalogs and Hive catalogs, which read
 * the Iceberg views in their metastore through an embedded Iceberg connector, parse and validate them alike.
 * Every property is off by default, and off keeps the original view reading.
 */
public final class IcebergViewProperties {
    public static final String DIALECT_MODE = "iceberg.view.dialect-mode";
    public static final String COMPATIBLE_DIALECTS = "iceberg.view.compatible-dialects";
    public static final String CATALOG_MAPPING_PREFIX = "iceberg.view.catalog-mapping.";
    public static final String HMS_HIVE_VIEW_ENABLED = "iceberg.hms.hive-view.enabled";

    private static final String DEFAULT_COMPATIBLE_DIALECTS = "spark";

    private IcebergViewProperties() {
    }

    /** Whether the catalog reads Iceberg views by dialect rather than by the engine that wrote them. */
    public static boolean dialectModeEnabled(Map<String, String> properties) {
        return Boolean.parseBoolean(properties.get(DIALECT_MODE));
    }

    /** Whether an Iceberg HMS catalog also lists and reads the traditional Hive views in its metastore. */
    public static boolean hiveViewsEnabled(Map<String, String> properties) {
        return Boolean.parseBoolean(properties.get(HMS_HIVE_VIEW_ENABLED));
    }

    /** The dialects that may be translated once a translator exists, lowercased and without duplicates. */
    public static List<String> compatibleDialects(Map<String, String> properties) {
        return Arrays.stream(properties.getOrDefault(COMPATIBLE_DIALECTS, DEFAULT_COMPATIBLE_DIALECTS).split(","))
                .map(String::strip).filter(dialect -> !dialect.isEmpty())
                .map(dialect -> dialect.toLowerCase(Locale.ROOT)).distinct().toList();
    }

    /** Maps a catalog name used in a view's SQL to a Doris catalog name. */
    public static Map<String, String> catalogMapping(Map<String, String> properties) {
        Map<String, String> mapping = new LinkedHashMap<>();
        properties.forEach((key, value) -> {
            if (key.startsWith(CATALOG_MAPPING_PREFIX)) {
                mapping.put(key.substring(CATALOG_MAPPING_PREFIX.length()), value);
            }
        });
        return mapping;
    }

    /**
     * Validates the view properties at CREATE and ALTER CATALOG. Turning on a switch the catalog cannot honor
     * fails rather than being ignored.
     *
     * @param dialectModeSupported whether this catalog can read Iceberg views by dialect
     * @param hiveViewsSupported whether this catalog is an Iceberg catalog on a Hive Metastore
     */
    public static void validate(Map<String, String> properties, boolean dialectModeSupported,
            boolean hiveViewsSupported) {
        CacheSpec.checkBooleanProperty(properties.get(DIALECT_MODE), DIALECT_MODE);
        CacheSpec.checkBooleanProperty(properties.get(HMS_HIVE_VIEW_ENABLED), HMS_HIVE_VIEW_ENABLED);
        if (compatibleDialects(properties).stream().anyMatch(dialect -> !DEFAULT_COMPATIBLE_DIALECTS.equals(dialect))) {
            throw new IllegalArgumentException(COMPATIBLE_DIALECTS + " currently accepts only spark");
        }
        // A mapping without a source name is never looked up, and one without a Doris catalog would send the view's
        // tables to catalog "". Whether the target catalog exists is not checked: it can be created later.
        catalogMapping(properties).forEach((source, target) -> {
            if (source.isBlank() || target.isBlank()) {
                throw new IllegalArgumentException(CATALOG_MAPPING_PREFIX + source
                        + " needs a catalog name after the prefix and a Doris catalog name as its value");
            }
        });
        if (dialectModeEnabled(properties) && !dialectModeSupported) {
            throw new IllegalArgumentException(DIALECT_MODE + "=true is supported only by Iceberg REST and HMS "
                    + "catalogs and by Hive catalogs on a Hive Metastore");
        }
        if (hiveViewsEnabled(properties) && !hiveViewsSupported) {
            throw new IllegalArgumentException(HMS_HIVE_VIEW_ENABLED + "=true is supported only by Iceberg HMS "
                    + "catalogs");
        }
    }
}
