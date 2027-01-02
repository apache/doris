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

import org.apache.doris.connector.metastore.spi.AbstractDlfMetaStoreProperties;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.foundation.property.ConnectorPropertiesUtils;

import org.apache.commons.lang3.StringUtils;

import java.net.URI;
import java.util.HashMap;
import java.util.Map;

/** One DLF catalog name and signing identity for discovery and both REST protocols. */
final class DlfRestProperties extends AbstractDlfMetaStoreProperties {
    static final String REST_ENDPOINT = "dlf.rest.endpoint";

    private final URI endpoint;
    private final URI restRoot;
    private final Map<String, String> connection;

    private DlfRestProperties(Map<String, String> raw) {
        super(raw, Map.of());
        ConnectorPropertiesUtils.bindConnectorProperties(this, raw);
        validate();
        connection = toDlfCatalogConf();
        endpoint = serviceRoot("dlf.endpoint", connection.get("dlf.catalog.endpoint"));
        // The VPC REST endpoint differs from the DLFNext OpenAPI endpoint.
        URI rest = raw.containsKey(REST_ENDPOINT) ? serviceRoot(REST_ENDPOINT, raw.get(REST_ENDPOINT)) : endpoint;
        restRoot = URI.create(rest.getScheme() + "://" + rest.getAuthority());
    }

    private static URI serviceRoot(String key, String address) {
        URI endpoint = URI.create(address.contains("://") ? address : "https://" + address);
        if (!("https".equalsIgnoreCase(endpoint.getScheme()) || "http".equalsIgnoreCase(endpoint.getScheme()))
                || endpoint.getHost() == null || endpoint.getUserInfo() != null || endpoint.getQuery() != null
                || endpoint.getFragment() != null || !endpoint.getPath().matches("/?")) {
            throw new IllegalArgumentException(key + " must be a DLF service address without a path");
        }
        return endpoint;
    }

    static DlfRestProperties of(Map<String, String> raw) {
        return new DlfRestProperties(raw);
    }

    @Override
    public void validate() {
        requireWarehouse();
        // The inherited region-only default points at Legacy DLF, a different service.
        if (StringUtils.isAllBlank(raw.get("dlf.endpoint"), raw.get("dlf.catalog.endpoint"))) {
            throw new IllegalArgumentException("dlf.endpoint is required for DLF REST");
        }
        if (StringUtils.isAllBlank(raw.get("dlf.region"), raw.get("dlf.catalog.region"))) {
            throw new IllegalArgumentException("dlf.region is required for DLF REST");
        }
        validateConnection();
    }

    URI endpoint() {
        return endpoint;
    }

    String region() {
        return connection.get("dlf.catalog.region");
    }

    String accessKey() {
        return connection.get("dlf.catalog.accessKeyId");
    }

    String secretKey() {
        return connection.get("dlf.catalog.accessKeySecret");
    }

    String token() {
        return connection.get("dlf.catalog.securityToken");
    }

    Map<String, String> siblingProperties(HiveTableType format) {
        // Forward common reader settings, but never let arbitrary SDK options redirect a signed request.
        Map<String, String> result = new HashMap<>();
        raw.forEach((key, value) -> {
            if (key.startsWith("meta.cache.") || key.startsWith("enable.mapping.")
                    || key.startsWith("paimon.table-option.") || key.startsWith("paimon.jni.")) {
                result.put(key, value);
            }
        });
        result.put("warehouse", warehouse);
        switch (format) {
            case PAIMON:
                result.put("paimon.catalog.type", "rest");
                result.put("paimon.rest.uri", restRoot.toString());
                result.put("paimon.rest.token.provider", "dlf");
                result.put("paimon.rest.dlf.region", region());
                result.put("paimon.rest.dlf.access-key-id", accessKey());
                result.put("paimon.rest.dlf.access-key-secret", secretKey());
                if (!token().isEmpty()) {
                    result.put("paimon.rest.dlf.security-token", token());
                }
                if (StringUtils.isNotBlank(raw.get("oss.endpoint"))) {
                    result.put("paimon.rest.dlf.oss-endpoint", raw.get("oss.endpoint"));
                }
                break;
            case ICEBERG:
                // Public DLFNext requires a different auth manager. Check only the Iceberg
                // reader so discovery and Paimon can still use the public endpoint.
                if (!(region() + "-vpc.dlf.aliyuncs.com").equalsIgnoreCase(restRoot.getHost())) {
                    throw new DorisConnectorException("DLF REST Iceberg requires the regional VPC endpoint. "
                            + "Set dlf.rest.endpoint to https://<region>-vpc.dlf.aliyuncs.com");
                }
                result.put("iceberg.catalog.type", "rest");
                result.put("iceberg.rest.uri", restRoot + "/iceberg");
                result.put("iceberg.rest.sigv4-enabled", "true");
                result.put("iceberg.rest.signing-name", "DlfNext");
                result.put("iceberg.rest.signing-region", region());
                result.put("iceberg.rest.access-key-id", accessKey());
                result.put("iceberg.rest.secret-access-key", secretKey());
                if (!token().isEmpty()) {
                    result.put("iceberg.rest.session-token", token());
                }
                result.put("iceberg.rest.vended-credentials-enabled", "true");
                result.put("iceberg.rest.io-impl", "org.apache.iceberg.rest.DlfFileIO");
                result.put("fs.oss.support", "true");
                break;
            default:
                throw new IllegalArgumentException("Unsupported DLF REST table format: " + format);
        }
        return result;
    }
}
