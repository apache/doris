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

import java.util.HashMap;
import java.util.Map;

/** Keep the gateway's HMS, storage, authentication, type mapping and Paimon options together. */
final class PaimonSiblingProperties {
    private PaimonSiblingProperties() {
    }

    static Map<String, String> synthesize(Map<String, String> properties) {
        if (HmsClientConfig.isDlfOnlyMetastore(properties)) {
            throw new DorisConnectorException("Paimon tables in Hive catalogs require a Hive Metastore");
        }
        Map<String, String> result = new HashMap<>(properties);
        // The connector selects its backend by paimon.catalog.type. The SDK also accepts a raw
        // metastore override through the paimon.* passthrough. Neither may redirect this sibling.
        result.keySet().removeIf(key -> "paimon.catalog.type".equalsIgnoreCase(key)
                || "paimon.metastore".equalsIgnoreCase(key));
        result.put("paimon.catalog.type", "hms");
        return result;
    }
}
