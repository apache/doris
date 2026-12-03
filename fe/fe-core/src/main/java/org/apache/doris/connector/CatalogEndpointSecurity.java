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

package org.apache.doris.connector;

import org.apache.doris.cloud.security.SecurityChecker;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.util.DatasourcePrintableMap;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.DebugPointUtil.DebugPoint;
import org.apache.doris.connector.spi.ConnectorSecuritySurface;
import org.apache.doris.filesystem.properties.HdfsEndpointProperties;
import org.apache.doris.filesystem.properties.StorageEndpointProperties;

import com.google.common.net.HostAndPort;
import com.google.common.net.InetAddresses;

import java.net.IDN;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Shared endpoint admission for root and indirectly created catalog connectors. */
public final class CatalogEndpointSecurity {
    private static final String REJECT_HOST_POINT = "CatalogEndpointSecurity.reject_host";

    private CatalogEndpointSecurity() {
    }

    public static boolean isEnabled() {
        return SecurityChecker.getInstance().isEnabled() || DebugPointUtil.isEnable(REJECT_HOST_POINT);
    }

    public static void validate(String catalogName, ConnectorSecuritySurface surface, Map<String, String> properties)
            throws DdlException {
        SecurityChecker checker = SecurityChecker.getInstance();
        DebugPoint rejection = DebugPointUtil.getDebugPoint(REJECT_HOST_POINT);
        if (!checker.isEnabled() && rejection == null) {
            return;
        }
        Map<String, Integer> storageEndpoints;
        Map<String, String> derivedStorageEndpoints;
        try {
            storageEndpoints = StorageEndpointProperties.endpoints(properties, DatasourcePrintableMap::isSensitiveKey);
            derivedStorageEndpoints = StorageEndpointProperties.derivedEndpointValues(properties);
        } catch (IllegalArgumentException e) {
            // Storage routing can fail before URI parsing; never expose credential-bearing option values.
            throw new DdlException("Cannot validate shared storage routing against the SSRF policy");
        }
        Map<String, Integer> endpoints = new LinkedHashMap<>(storageEndpoints);
        derivedStorageEndpoints.keySet().forEach(key -> endpoints.putIfAbsent(key, -1));
        for (String key : surface.ssrfEndpointKeys(properties)) {
            int defaultPort = surface.ssrfEndpointDefaultPort(key);
            endpoints.put(key, defaultPort < 0 ? endpoints.getOrDefault(key, -1) : defaultPort);
        }
        // Driver downloads can connect during pre-validation, before a connector's connectivity test.
        String flavor = surface.jdbcDriverUrlFlavorKey();
        String flavorValue = flavor == null ? "jdbc" : properties.getOrDefault(flavor, "").trim();
        if ("jdbc".equalsIgnoreCase(flavorValue)) {
            for (String key : surface.jdbcDriverUrlKeys()) {
                String value = properties.getOrDefault(key, "").trim().toLowerCase(Locale.ROOT);
                if (value.startsWith("http://") || value.startsWith("https://")) {
                    endpoints.put(key, -1);
                }
            }
        }
        // Validate every candidate on ALTER: a flavor/authentication change can activate a stored address
        // without modifying its key. Replays never enter this statement-time path.
        Map<String, List<HostAndPort>> parsedEndpoints = new LinkedHashMap<>();
        for (Map.Entry<String, Integer> entry : endpoints.entrySet()) {
            String key = entry.getKey();
            String value = properties.get(key);
            List<HostAndPort> destinations;
            try {
                destinations = new ArrayList<>();
                List<String> values = derivedStorageEndpoints.containsKey(key)
                        ? List.of(derivedStorageEndpoints.get(key)) : surface.ssrfEndpointValues(key, value);
                for (String endpoint : values) {
                    // A provider can derive destinations even when this raw property is absent.
                    if (endpoint == null || endpoint.trim().isEmpty()) {
                        continue;
                    }
                    if (endpoint.contains("${")) {
                        throw new DdlException("Endpoint property '" + key + "' must be literal under the SSRF policy; "
                                + "a placeholder can change its destination after validation");
                    }
                    if (storageEndpoints.getOrDefault(key, -1) == 8020) {
                        for (String authority : HdfsEndpointProperties.authorities(endpoint.trim(), properties)) {
                            destinations.add(parseAuthority(authority, 8020));
                        }
                    } else {
                        destinations.addAll(parseEndpoints(endpoint.trim(), entry.getValue()));
                    }
                }
            } catch (IllegalArgumentException e) {
                // Do not echo URLs: their authority or query can carry credentials.
                throw new DdlException("Cannot validate endpoint property '" + key + "' of catalog '"
                        + catalogName + "' against the SSRF policy: use an explicit network URI or host:port");
            }
            parsedEndpoints.put(key, destinations);
        }
        int rejectedPort = rejection == null ? -1 : rejection.param("port", -1);
        for (Map.Entry<String, List<HostAndPort>> entry : parsedEndpoints.entrySet()) {
            String key = entry.getKey();
            for (HostAndPort destination : entry.getValue()) {
                // A fail-only seam lets SQL regression tests exercise routing without the optional SDK.
                // It cannot bypass a real policy rejection or allow a connection.
                // Optional port matching distinguishes peers on one host; every real checker call remains below.
                if (rejection != null && destination.getHost().equals(rejection.param("host", "127.0.0.1"))
                        && (rejectedPort < 0 || destination.getPort() == rejectedPort)) {
                    throw new DdlException("Endpoint property '" + key + "' is rejected by the SSRF policy");
                }
                checker.checkEndpointForSsrf(destination.getHost(), destination.getPort());
            }
        }
    }

    /** Parses URI lists, multi-host authorities and scheme-less endpoints without splitting URL path commas. */
    public static List<HostAndPort> parseEndpoints(String value, int defaultPort) {
        String normalized = value.trim();
        List<HostAndPort> result = parseUnnormalizedEndpoints(normalized, defaultPort);
        if (normalized.regionMatches(true, 0, "jdbc:", 0, 5) && normalized.contains(" ")) {
            // Standalone JDBC strips spaces; Paimon and Iceberg pass the raw URL to their drivers.
            // Checking both interpretations prevents normalization from hiding an active host override.
            LinkedHashSet<HostAndPort> destinations = new LinkedHashSet<>(result);
            destinations.addAll(parseUnnormalizedEndpoints(normalized.replace(" ", ""), defaultPort));
            return new ArrayList<>(destinations);
        }
        return result;
    }

    private static List<HostAndPort> parseUnnormalizedEndpoints(String normalized, int defaultPort) {
        List<HostAndPort> result = new ArrayList<>();
        // JDBC-specific parameters and Oracle descriptors are not ordinary URI authorities.
        if (normalized.regionMatches(true, 0, "jdbc:mysql:", 0, 11)
                || normalized.regionMatches(true, 0, "jdbc:mysql+srv:", 0, 15)) {
            return JdbcEndpointParser.mysql(normalized);
        }
        if (normalized.startsWith("jdbc:mariadb:")) {
            return JdbcEndpointParser.mariaDb(normalized);
        }
        if (normalized.startsWith("jdbc:oceanbase:")) {
            return JdbcEndpointParser.oceanbase(normalized);
        }
        if (normalized.startsWith("jdbc:postgresql:")) {
            return JdbcEndpointParser.postgresql(normalized);
        }
        if (normalized.startsWith("jdbc:sqlserver://")) {
            return JdbcEndpointParser.sqlServer(normalized);
        }
        if (normalized.startsWith("jdbc:oracle:thin:")) {
            return JdbcEndpointParser.oracle(normalized);
        }
        if (normalized.startsWith("jdbc:clickhouse:") || normalized.startsWith("jdbc:ch:")) {
            return JdbcEndpointParser.clickhouse(normalized);
        }
        if (normalized.startsWith("jdbc:trino:") || normalized.startsWith("jdbc:presto:")) {
            return JdbcEndpointParser.trinoOrPresto(normalized);
        }
        if (normalized.startsWith("jdbc:sap:")) {
            return JdbcEndpointParser.sap(normalized);
        }
        if (normalized.startsWith("jdbc:db2:") || normalized.startsWith("jdbc:ibmdb:")
                || normalized.startsWith("jdbc:ids:") || normalized.startsWith("jdbc:informix-sqli:")
                || normalized.startsWith("jdbc:db2os390:") || normalized.startsWith("jdbc:db2os390sqlj:")) {
            return JdbcEndpointParser.db2(normalized);
        }
        if (normalized.startsWith("postgresql://") || normalized.startsWith("postgres://")) {
            validateNativePostgresql(normalized);
            parseSingle(normalized, defaultPort, result);
            return result;
        }
        if (normalized.startsWith("jdbc:")) {
            normalized = normalized.substring(5);
        }
        for (String endpoint : normalized.split(",(?=\\s*[A-Za-z][A-Za-z0-9+.-]*://)", -1)) {
            parseSingle(endpoint.trim(), defaultPort, result);
        }
        return result;
    }

    private static void validateNativePostgresql(String value) {
        int start = value.indexOf("://") + 3;
        int slash = value.indexOf('/', start);
        int query = value.indexOf('?', start);
        int at = value.indexOf('@', start);
        int authorityEnd = slash < 0 ? value.length() : slash;
        if (query >= 0) {
            authorityEnd = Math.min(authorityEnd, query);
        }
        int secondAt = at < 0 ? -1 : value.indexOf('@', at + 1);
        // libpq has no fragment syntax and scans userinfo up to the first slash, even across '?'.
        // Reject structures whose destination differs from Java URI authority parsing.
        if (value.indexOf('#') >= 0 || (at >= 0 && query >= 0 && query < at && (slash < 0 || at < slash))
                || (at >= 0 && at < authorityEnd && secondAt >= 0 && secondAt < authorityEnd)) {
            throw new IllegalArgumentException("Ambiguous native PostgreSQL URI");
        }
        if (query >= 0) {
            for (String token : value.substring(query + 1).split("&")) {
                String rawKey = token.split("=", 2)[0];
                // libpq percent-decodes keys once and preserves literal plus signs.
                String key = URLDecoder.decode(rawKey.replace("+", "%2B"), StandardCharsets.UTF_8);
                if (key.equals("host") || key.equals("hostaddr") || key.equals("port") || key.equals("service")) {
                    throw new IllegalArgumentException("Native PostgreSQL routing requires literal URI authorities");
                }
            }
        }
    }

    private static void parseSingle(String endpoint, int defaultPort, List<HostAndPort> result) {
        if (endpoint.isEmpty()) {
            throw new IllegalArgumentException("Empty endpoint");
        }
        if (endpoint.regionMatches(true, 0, "file:", 0, 5)) {
            try {
                URI local = new URI(endpoint);
                String authority = local.getRawAuthority();
                if (local.isOpaque() || (authority != null && !authority.isEmpty()
                        && !"localhost".equalsIgnoreCase(authority))) {
                    throw new IllegalArgumentException("Remote or opaque file URI");
                }
                return;
            } catch (URISyntaxException e) {
                throw new IllegalArgumentException("Invalid local file URI");
            }
        }
        if (!endpoint.contains("://")) {
            String authority = endpoint.split("/", 2)[0];
            for (String host : authority.split(",", -1)) {
                result.add(parseAuthority(host.trim(), defaultPort));
            }
            return;
        }
        URI uri;
        try {
            uri = new URI(endpoint);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("Invalid endpoint URI");
        }
        String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
        String authority = uri.getRawAuthority();
        if (authority == null || authority.isEmpty()) {
            throw new IllegalArgumentException("Missing endpoint authority");
        }
        authority = authority.substring(authority.lastIndexOf('@') + 1);
        int port = defaultPortForScheme(scheme, defaultPort);
        for (String host : authority.split(",", -1)) {
            result.add(parseAuthority(host, port));
        }
    }

    static HostAndPort parseAuthority(String value, int defaultPort) {
        HostAndPort address = HostAndPort.fromString(value);
        String host = address.getHost();
        if (host.isEmpty() || host.contains("%") || host.contains("\\") || host.contains("$") || host.contains("@")) {
            throw new IllegalArgumentException("Invalid endpoint host");
        }
        if (!host.contains(":")) {
            host = IDN.toASCII(host, IDN.USE_STD3_ASCII_RULES);
        }
        // libc/native clients accept octal, hex and shortened IPv4 forms that a JDK probe may resolve
        // differently or not at all. Require canonical IP spelling before admitting a native client's URL.
        if (host.matches("(?i)(0x[0-9a-f]+|[0-9]+)(\\.(0x[0-9a-f]+|[0-9]+)){0,3}")
                && !InetAddresses.isInetAddress(host)) {
            throw new IllegalArgumentException("Non-canonical numeric host");
        }
        int port = address.hasPort() ? address.getPort() : defaultPort;
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("Missing or invalid endpoint port");
        }
        return HostAndPort.fromParts(host, port);
    }

    private static int defaultPortForScheme(String scheme, int fallback) {
        switch (scheme) {
            case "http":
            case "grpc":
            case "grpc+tcp":
                return 80;
            case "https":
            case "grpcs":
            case "grpc+tls":
                return 443;
            case "mongodb":
            case "mongodb+srv":
                return 27017;
            case "postgres":
            case "postgresql":
                return 5432;
            case "mysql":
            case "mariadb":
                return 3306;
            case "sqlserver":
                return 1433;
            default:
                return fallback;
        }
    }
}
