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
import org.apache.doris.fs.FileSystemPluginManager;

import com.google.common.net.HostAndPort;
import com.google.common.net.InetAddresses;
import okhttp3.HttpUrl;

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
import java.util.Set;

/** Shared endpoint admission for root and indirectly created catalog connectors. */
public final class CatalogEndpointSecurity {
    private static final String REJECT_HOST_POINT = "CatalogEndpointSecurity.reject_host";

    private CatalogEndpointSecurity() {
    }

    public static boolean isEnabled() {
        // The admission decision consumes the point; callers may ask about availability more than once.
        return SecurityChecker.getInstance().isEnabled() || DebugPointUtil.isEnableWithoutCounting(REJECT_HOST_POINT);
    }

    public static void validate(String catalogName, ConnectorSecuritySurface surface, Map<String, String> properties)
            throws DdlException {
        validateAndRemember(catalogName, surface, properties, null);
    }

    /** A receipt is valid only within one CREATE statement and for the same checker instance. */
    static final class Admission {
        private final SecurityChecker checker;
        private final boolean enabled;
        private final Set<HostAndPort> destinations;

        private Admission(SecurityChecker checker, Set<HostAndPort> destinations) {
            this.checker = checker;
            this.enabled = checker.isEnabled();
            this.destinations = Set.copyOf(destinations);
        }
    }

    static Admission validateAndRemember(String catalogName, ConnectorSecuritySurface surface,
            Map<String, String> properties, Admission previous) throws DdlException {
        SecurityChecker checker = SecurityChecker.getInstance();
        DebugPoint rejection = DebugPointUtil.getDebugPoint(REJECT_HOST_POINT);
        if (!checker.isEnabled() && rejection == null) {
            return null;
        }
        Map<String, Integer> storageEndpoints;
        Map<String, List<String>> derivedStorageEndpoints;
        try {
            // Admission must use the same administrator-supplied Azure suffixes as bindAll's raw guesses.
            Map<String, String> probeProperties = FileSystemPluginManager.withProbeContext(properties);
            storageEndpoints = StorageEndpointProperties.endpoints(
                    probeProperties, DatasourcePrintableMap::isSensitiveKey);
            derivedStorageEndpoints = StorageEndpointProperties.derivedEndpointValues(probeProperties);
        } catch (IllegalArgumentException e) {
            // Storage routing can fail before URI parsing; never expose credential-bearing option values.
            throw new DdlException("Cannot validate shared storage routing against the SSRF policy");
        }
        Map<String, List<HostAndPort>> parsedEndpoints = new LinkedHashMap<>();
        Map<String, Integer> storageKeys = new LinkedHashMap<>(storageEndpoints);
        derivedStorageEndpoints.keySet().forEach(key -> storageKeys.putIfAbsent(key, -1));
        for (Map.Entry<String, Integer> entry : storageKeys.entrySet()) {
            String key = entry.getKey();
            int port = entry.getValue() < 0 ? surface.ssrfEndpointDefaultPort(key) : entry.getValue();
            List<String> values = derivedStorageEndpoints.getOrDefault(key,
                    properties.get(key) == null ? List.of() : List.of(properties.get(key)));
            appendEndpoints(catalogName, key, values, port, entry.getValue() == 8020, properties, parsedEndpoints);
        }
        Map<String, Integer> serviceKeys = new LinkedHashMap<>();
        for (String key : surface.ssrfEndpointKeys(properties)) {
            serviceKeys.put(key, surface.ssrfEndpointDefaultPort(key));
        }
        // Driver downloads can connect during pre-validation, before a connector's connectivity test.
        String flavor = surface.jdbcDriverUrlFlavorKey();
        String flavorValue = flavor == null ? "jdbc" : properties.getOrDefault(flavor, "").trim();
        if ("jdbc".equalsIgnoreCase(flavorValue)) {
            for (String key : surface.jdbcDriverUrlKeys()) {
                String value = properties.getOrDefault(key, "").trim().toLowerCase(Locale.ROOT);
                if (value.startsWith("http://") || value.startsWith("https://")) {
                    serviceKeys.put(key, -1);
                }
            }
        }
        // One property can feed metadata and storage clients with different normalization and ports.
        // Keep both interpretations; a provider's inactive metadata alias cannot erase a storage route.
        for (Map.Entry<String, Integer> entry : serviceKeys.entrySet()) {
            String key = entry.getKey();
            appendEndpoints(catalogName, key, surface.ssrfEndpointValues(key, properties.get(key)),
                    entry.getValue(), false, properties, parsedEndpoints);
        }
        Set<HostAndPort> admitted = new LinkedHashSet<>();
        if (previous != null && previous.checker == checker && previous.enabled == checker.isEnabled()) {
            admitted.addAll(previous.destinations);
        }
        int rejectedPort = rejection == null ? -1 : rejection.param("port", -1);
        for (Map.Entry<String, List<HostAndPort>> entry : parsedEndpoints.entrySet()) {
            String key = entry.getKey();
            for (HostAndPort destination : entry.getValue()) {
                // A fail-only seam cannot bypass real policy or allow a connection, including receipt reuse.
                if (rejection != null && destination.getHost().equals(rejection.param("host", "127.0.0.1"))
                        && (rejectedPort < 0 || destination.getPort() == rejectedPort)) {
                    throw new DdlException("Endpoint property '" + key + "' is rejected by the SSRF policy");
                }
                if (admitted.add(destination)) {
                    checker.checkEndpointForSsrf(destination.getHost(), destination.getPort());
                }
            }
        }
        return new Admission(checker, admitted);
    }

    private static void appendEndpoints(String catalogName, String key, List<String> values, int defaultPort,
            boolean hdfs, Map<String, String> properties, Map<String, List<HostAndPort>> parsed) throws DdlException {
        try {
            List<HostAndPort> destinations = parsed.computeIfAbsent(key, ignored -> new ArrayList<>());
            for (String endpoint : values) {
                if (endpoint == null || endpoint.trim().isEmpty()) {
                    continue;
                }
                if (endpoint.contains("${")) {
                    throw new DdlException("Endpoint property '" + key + "' must be literal under the SSRF policy; "
                            + "a placeholder can change its destination after validation");
                }
                if (hdfs) {
                    for (String authority : HdfsEndpointProperties.authorities(endpoint.trim(), properties)) {
                        destinations.add(parseAuthority(authority, 8020));
                    }
                } else {
                    destinations.addAll(parseEndpoints(endpoint.trim(), defaultPort));
                }
            }
        } catch (IllegalArgumentException e) {
            // Do not echo URLs: their authority or query can carry credentials.
            throw new DdlException("Cannot validate endpoint property '" + key + "' of catalog '"
                    + catalogName + "' against the SSRF policy: use an explicit network URI or host:port");
        }
    }

    /** Parses one endpoint value; providers split actual list properties before this boundary. */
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
        // An SRV seed is a discovery name, not a server at MongoDB's ordinary default port.
        // Until discovery peers are modeled, require literal mongodb:// authorities under enforcement.
        if (normalized.startsWith("mongodb+srv://")) {
            throw new IllegalArgumentException("Unsupported MongoDB SRV discovery routing");
        }
        if (normalized.startsWith("mongodb://")) {
            int authorityEnd = normalized.indexOf('/', "mongodb://".length());
            authorityEnd = authorityEnd < 0 ? normalized.length() : authorityEnd;
            int query = normalized.indexOf('?');
            if (query >= 0) {
                authorityEnd = Math.min(authorityEnd, query);
            }
            // MongoDB treats '#' in userinfo as ordinary bytes; Java URI ends its authority there.
            // Reject that disagreement before either the database or proxy endpoint is probed.
            int fragment = normalized.indexOf('#');
            if (fragment >= 0 && fragment < authorityEnd) {
                throw new IllegalArgumentException("Ambiguous MongoDB URI authority");
            }
            parseSingle(normalized, defaultPort, result);
            addMongoProxy(normalized, result);
            return result;
        }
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
        // URL-shaped text after a path/query comma is still part of this one client's request target.
        parseSingle(normalized, defaultPort, result);
        return result;
    }

    private static void addMongoProxy(String uri, List<HostAndPort> result) {
        int query = uri.indexOf('?');
        if (query < 0) {
            return;
        }
        Map<String, String> proxy = new LinkedHashMap<>();
        for (String part : uri.substring(query + 1).split("[&;]")) {
            String[] pair = part.split("=", 2);
            String key = pair[0].toLowerCase(Locale.ROOT);
            if (key.equals("proxyhost") || key.equals("proxyport")
                    || key.equals("proxyusername") || key.equals("proxypassword")) {
                // The driver rejects every repeated proxy option and decodes values exactly once.
                if (pair.length != 2 || proxy.containsKey(key)) {
                    throw new IllegalArgumentException("Ambiguous MongoDB proxy routing");
                }
                proxy.put(key, URLDecoder.decode(pair[1], StandardCharsets.UTF_8));
            }
        }
        if (proxy.isEmpty()) {
            return;
        }
        String host = proxy.get("proxyhost");
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("MongoDB proxy requires a literal host");
        }
        // MongoDB ProxySettings uses 1080 when the URI omits proxyPort; authentication stays opaque.
        int port = Integer.parseInt(proxy.getOrDefault("proxyport", "1080"));
        result.add(parseAuthority(HostAndPort.fromParts(host, port).toString(), -1));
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
        // DLF's scheme-less endpoints use URL authority semantics, including userinfo and suffixes.
        if ((defaultPort == 80 || defaultPort == 443)
                && !endpoint.matches("[A-Za-z][A-Za-z0-9+.-]*://.*")) {
            endpoint = (defaultPort == 80 ? "http://" : "https://") + endpoint;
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
        String authority = uri.getRawAuthority();
        // A relative URI can contain :// in its path or query without defining a network scheme.
        if (uri.getScheme() == null || authority == null || authority.isEmpty()) {
            throw new IllegalArgumentException("Missing endpoint authority");
        }
        String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
        authority = authority.substring(authority.lastIndexOf('@') + 1);
        int port = defaultPortForScheme(scheme, defaultPort);
        if ("http".equals(scheme) || "https".equals(scheme)) {
            // Web clients decode host escapes before connecting. Validate that interpretation before
            // HttpUrl canonicalizes numeric hosts, so alternate IPv4 spellings still fail closed.
            parseAuthority(URLDecoder.decode(authority.replace("+", "%2B"), StandardCharsets.UTF_8), port);
            HttpUrl target = HttpUrl.parse(endpoint);
            if (target == null) {
                throw new IllegalArgumentException("Invalid web endpoint");
            }
            result.add(HostAndPort.fromParts(target.host(), target.port()));
            return;
        }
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
