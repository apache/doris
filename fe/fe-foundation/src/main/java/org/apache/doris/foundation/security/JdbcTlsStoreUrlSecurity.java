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

package org.apache.doris.foundation.security;

import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.util.LinkedHashSet;
import java.util.List;

/** Projects JDBC TLS material destinations without loading a driver or opening a resource. */
public final class JdbcTlsStoreUrlSecurity {
    private static final List<String> UNMODELED_ENDPOINT = List.of("http://unmodeled-jdbc-tls-store:0");

    private JdbcTlsStoreUrlSecurity() {
    }

    /** These classic JDBC option names are case-sensitive in Connector/J. */
    public static boolean isStoreUrlProperty(String key) {
        return key.equals("clientCertificateKeyStoreUrl") || key.equals("trustCertificateKeyStoreUrl");
    }

    public static boolean isMariaDbStoreUrlProperty(String key) {
        // MariaDB binds native names and these Connector/J aliases case-insensitively.
        return "serverSslCert".equalsIgnoreCase(key) || "keyStore".equalsIgnoreCase(key)
                || "trustStore".equalsIgnoreCase(key) || "clientCertificateKeyStoreUrl".equalsIgnoreCase(key)
                || "trustCertificateKeyStoreUrl".equalsIgnoreCase(key);
    }

    public static boolean mayUseMariaDb(String uri, String driverClass) {
        if (driverClass != null && driverClass.trim().equals("org.mariadb.jdbc.Driver")) {
            return true;
        }
        if (uri == null) {
            return false;
        }
        String url = uri.trim();
        return url.startsWith("jdbc:mariadb:")
                || (url.startsWith("jdbc:mysql:") && url.contains("permitMysqlScheme"));
    }

    public static List<String> storePropertyEndpointValues(String key, String value, boolean mariaDb) {
        return storePropertyEndpointValues(key, value, true, mariaDb);
    }

    public static boolean mayUseConnectorJ(String... uris) {
        boolean mariaDbUri = false;
        for (String uri : uris) {
            if (uri == null) {
                continue;
            }
            String url = uri.trim();
            if (url.regionMatches(true, 0, "jdbc:mysql:", 0, 11)) {
                return true;
            }
            mariaDbUri |= url.startsWith("jdbc:mariadb:");
        }
        return !mariaDbUri;
    }

    public static List<String> storePropertyEndpointValues(
            String key, String value, boolean connectorJ, boolean mariaDb) {
        LinkedHashSet<String> endpoints = new LinkedHashSet<>();
        if (connectorJ && isStoreUrlProperty(key)) {
            endpoints.addAll(endpointValues(value));
        }
        if (mariaDb && isMariaDbStoreUrlProperty(key)) {
            // Connector/J cannot consume a MariaDB-only URI: its refusal of a local alias is inapplicable.
            // Where both drivers apply, retain both interpretations instead of erasing a remote peer.
            endpoints.addAll(mariaDbEndpointValues(value));
        }
        return List.copyOf(endpoints);
    }

    /** Store URLs accept url: syntax and credentials, so masking must not depend on optional name patterns. */
    public static List<String> sensitivePropertyKeys(String prefix) {
        return List.of(prefix + "clientCertificateKeyStoreUrl", prefix + "trustCertificateKeyStoreUrl",
                prefix + "clientCertificateKeyStorePassword", prefix + "trustCertificateKeyStorePassword",
                prefix + "serverSslCert", prefix + "keyStore", prefix + "trustStore",
                prefix + "keyStorePassword", prefix + "trustStorePassword", prefix + "keyPassword");
    }

    public static List<String> mariaDbEndpointValues(String value) {
        if (value == null || value.isEmpty()) {
            return List.of();
        }
        try {
            // MariaDB tries URI-to-URL before falling back to a local path or inline PEM.
            // Keep its strict URI syntax and raw bytes; no certificate or store is read here.
            URI uri = new URI(value);
            if (!uri.isAbsolute()) {
                return List.of();
            }
            URL location = uri.toURL();
            if (!location.getProtocol().equals("http") && !location.getProtocol().equals("https")
                    && !location.getProtocol().equals("file")) {
                return UNMODELED_ENDPOINT;
            }
            return projectLocation(location);
        } catch (URISyntaxException | MalformedURLException e) {
            // These failures precede URL opening in the driver; its fallback is local input.
            return List.of();
        }
    }

    /** Unsupported routes retain an invalid destination for the enabled policy gate to reject. */
    public static List<String> endpointValues(String value) {
        if (value == null || value.isEmpty()) {
            // Missing/empty options retain the driver's operator-controlled system-store fallback.
            return List.of();
        }
        String protocolValue = value.trim();
        if (protocolValue.regionMatches(true, 0, "url:", 0, 4)) {
            protocolValue = protocolValue.substring(4);
        }
        if (!protocolValue.regionMatches(true, 0, "http:", 0, 5)
                && !protocolValue.regionMatches(true, 0, "https:", 0, 6)
                && !protocolValue.regionMatches(true, 0, "file:", 0, 5)) {
            return UNMODELED_ENDPOINT;
        }
        try {
            // Connector/J uses URL(String): its url: prefix, file:relative and local path spaces differ from URI.
            // Parsing the original value preserves its single ASCII trim; no resource is opened here.
            return projectLocation(new URL(value));
        } catch (MalformedURLException e) {
            // Provider surfaces are also computed with checking disabled; defer refusal to the policy gate.
            return UNMODELED_ENDPOINT;
        }
    }

    private static List<String> projectLocation(URL location) {
        String host = location.getHost();
        if (location.getProtocol().equals("file")) {
            // The JDK file handler delegates other authorities to FTP, even though the scheme is file.
            return host == null || host.isEmpty() || host.equals("~") || host.equalsIgnoreCase("localhost")
                    ? List.of() : UNMODELED_ENDPOINT;
        }
        if (host == null || host.isEmpty()) {
            return UNMODELED_ENDPOINT;
        }
        int port = location.getPort() < 0 ? location.getDefaultPort() : location.getPort();
        String authority = host.indexOf(':') >= 0 && !host.startsWith("[") ? "[" + host + "]" : host;
        return List.of(location.getProtocol() + "://" + authority + ":" + port);
    }
}
