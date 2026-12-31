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

package org.apache.doris.connector.hive;

import org.apache.doris.connector.hms.HmsClientConfig;
import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.commons.lang3.StringUtils;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/** Keep the gateway's metastore, storage, authentication, type mapping and Paimon options together. */
final class PaimonSiblingProperties {
    private PaimonSiblingProperties() {
    }

    static Map<String, String> synthesize(Map<String, String> properties) {
        boolean dlfOnly = HmsClientConfig.isDlfOnlyMetastore(properties);
        Map<String, String> result = new HashMap<>(properties);
        // The connector selects its backend by paimon.catalog.type. The SDK also accepts a raw
        // metastore override through the paimon.* passthrough. Neither may redirect this sibling.
        result.keySet().removeIf(key -> "paimon.catalog.type".equalsIgnoreCase(key)
                || "paimon.metastore".equalsIgnoreCase(key));
        if (dlfOnly) {
            validateWarehouse(properties.get("warehouse"));
            result.keySet().removeIf(PaimonSiblingProperties::isDlfOverride);
        }
        // DLF_ONLY has no Thrift endpoint. Hybrid modes keep using the gateway's HMS connection.
        result.put("paimon.catalog.type", dlfOnly ? "dlf" : "hms");
        return result;
    }

    private static boolean isDlfOverride(String key) {
        String prefix = "paimon.";
        if (!key.regionMatches(true, 0, prefix, 0, prefix.length())) {
            return false;
        }
        // Paimon strips the prefix before Hadoop trims keys. For example, "paimon. dlf.catalog.id"
        // would replace the gateway's catalog ID when Paimon applies its options last.
        String option = key.substring(prefix.length()).trim().toLowerCase(Locale.ROOT);
        return option.startsWith("dlf.") || option.equals("doris.dlf.client-pool.identity")
                || option.equals("warehouse");
    }

    private static void validateWarehouse(String warehouse) {
        // Opening a Paimon catalog calls checkOrMkdirs even for a read. A local path would
        // create a directory on the FE before the first table lookup.
        if (StringUtils.isBlank(warehouse)) {
            throw new DorisConnectorException("Paimon tables in a DLF_ONLY Hive catalog require a warehouse");
        }
        try {
            URI uri = new URI(warehouse);
            if ("oss".equalsIgnoreCase(uri.getScheme()) && uri.getHost() != null
                    && uri.getRawAuthority().equals(uri.getHost()) && uri.getQuery() == null
                    && uri.getFragment() == null) {
                return;
            }
        } catch (URISyntaxException e) {
            // Report the expected form without echoing the configured location.
        }
        throw new DorisConnectorException("Paimon tables in a DLF_ONLY Hive catalog require an OSS warehouse "
                + "of the form oss://<bucket>/<path>");
    }
}
