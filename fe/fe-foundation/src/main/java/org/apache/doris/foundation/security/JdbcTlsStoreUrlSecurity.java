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
import java.net.URL;
import java.util.List;

/** Projects Connector/J TLS keystore destinations without loading a JDBC driver or opening a store. */
public final class JdbcTlsStoreUrlSecurity {
    private static final List<String> UNMODELED_ENDPOINT = List.of("http://unmodeled-jdbc-tls-store:0");

    private JdbcTlsStoreUrlSecurity() {
    }

    /** These classic JDBC option names are case-sensitive in Connector/J. */
    public static boolean isStoreUrlProperty(String key) {
        return key.equals("clientCertificateKeyStoreUrl") || key.equals("trustCertificateKeyStoreUrl");
    }

    /** Store URLs accept url: syntax and credentials, so masking must not depend on optional name patterns. */
    public static List<String> sensitivePropertyKeys(String prefix) {
        return List.of(prefix + "clientCertificateKeyStoreUrl", prefix + "trustCertificateKeyStoreUrl",
                prefix + "clientCertificateKeyStorePassword", prefix + "trustCertificateKeyStorePassword");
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
            URL location = new URL(value);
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
        } catch (MalformedURLException e) {
            // Provider surfaces are also computed with checking disabled; defer refusal to the policy gate.
            return UNMODELED_ENDPOINT;
        }
    }
}
