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

import org.apache.doris.connector.metastore.MetaStoreProperties;
import org.apache.doris.connector.metastore.spi.MetaStoreProviders;
import org.apache.doris.foundation.property.ConnectorPropertiesUtils;
import org.apache.doris.foundation.property.ConnectorProperty;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Catalog-owned choices; metastore and storage properties stay with their respective binders. */
final class DeltaLakeCatalogProperties {
    static final String CATALOG_TYPE = "deltalake.catalog.type";
    static final String COLLATION_MODE = "deltalake.collation_mode";

    @ConnectorProperty(names = {CATALOG_TYPE}, required = false,
            description = "Delta catalog backend (defaults to filesystem).")
    private String catalogType = DeltaLakeCatalogType.FILESYSTEM.token();

    @ConnectorProperty(names = {"enable.mapping.varbinary"}, required = false,
            description = "Map Delta binary columns to VARBINARY instead of STRING.")
    private boolean mapVarbinary;

    @ConnectorProperty(names = {COLLATION_MODE}, required = false,
            description = "Non-binary Delta strings: reject (default) or utf8_binary for Doris byte comparisons.")
    private String collationMode = "reject";

    static final String MANAGED_MAINTENANCE = "deltalake.enable_catalog_managed_maintenance";

    @ConnectorProperty(names = {MANAGED_MAINTENANCE}, required = false,
            description = "Allow OPTIMIZE and VACUUM on catalog-managed Unity Catalog tables.")
    private boolean managedMaintenance;

    private final Map<String, String> raw;
    private MetaStoreProperties metastore;

    private DeltaLakeCatalogProperties(Map<String, String> properties) {
        raw = Collections.unmodifiableMap(new LinkedHashMap<>(properties));
    }

    static DeltaLakeCatalogProperties of(Map<String, String> properties) {
        DeltaLakeCatalogProperties result = new DeltaLakeCatalogProperties(properties);
        ConnectorPropertiesUtils.bindConnectorProperties(result, properties);
        if (!"reject".equalsIgnoreCase(result.collationMode)
                && !"utf8_binary".equalsIgnoreCase(result.collationMode)) {
            throw new IllegalArgumentException(COLLATION_MODE + " must be reject or utf8_binary");
        }
        String maintenance = properties.get(MANAGED_MAINTENANCE);
        if (maintenance != null && !"true".equalsIgnoreCase(maintenance) && !"false".equalsIgnoreCase(maintenance)) {
            throw new IllegalArgumentException(MANAGED_MAINTENANCE + " must be true or false");
        }
        result.metastore = MetaStoreProviders.bindForType(result.getCatalogType().token(), result.raw,
                Collections.emptyMap());
        result.metastore.validate();
        DeltaLakeSnapshotCache.validate(properties);
        return result;
    }

    DeltaLakeCatalogType getCatalogType() {
        return DeltaLakeCatalogType.from(catalogType);
    }

    MetaStoreProperties getMetastore() {
        return metastore;
    }

    boolean managedMaintenanceEnabled() {
        return managedMaintenance;
    }

    boolean isMapTimestampTz() {
        // Match the FE's effective policy even for a connector built from missing or legacy
        // enable.mapping.timestamp_tz markers. OPTIMIZE uses the read schema for its rewrite:
        // converting an instant to a local DATETIMEV2 would lose the offset during a DST overlap.
        return true;
    }

    boolean isMapVarbinary() {
        return mapVarbinary;
    }

    boolean useBinaryCollation() {
        return "utf8_binary".equalsIgnoreCase(collationMode);
    }

    Map<String, String> getRaw() {
        return raw;
    }
}
