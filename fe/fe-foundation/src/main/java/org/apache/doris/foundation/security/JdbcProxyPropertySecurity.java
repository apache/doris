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

import org.apache.doris.foundation.property.ConnectorPropertiesUtils;

import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Projects independent JDBC property routes without initializing the operator-selected driver. */
public final class JdbcProxyPropertySecurity {
    private static final List<String> UNMODELED_JDBC_ROUTE = List.of("http://unmodeled-jdbc-route:0");

    private JdbcProxyPropertySecurity() {
    }

    /** The metastore holders bind the first nonblank URI alias, independently of driver options. */
    public static String metastoreUriKey(Map<String, String> properties, String connectorAlias) {
        // Use the binder's String conversion: trim-empty control characters must reactivate the fallback.
        String uri = (String) ConnectorPropertiesUtils.convertValue(properties.get("uri"), String.class);
        return uri != null && !uri.isEmpty() ? "uri" : connectorAlias;
    }

    public static String postgresqlPropertyEndpointValue(String uri, Map<String, String> supplied) {
        String prefix = "jdbc:postgresql:";
        if (!uri.startsWith(prefix)) {
            return uri;
        }
        int query = uri.indexOf('?');
        String base = query < 0 ? uri : uri.substring(0, query);
        String server = base.substring(prefix.length());
        // An authority supplies both PGHOST and PGPORT, including its default port; Properties cannot replace them.
        if (server.startsWith("/") && !server.equals("//") && !server.equals("///")) {
            return uri;
        }
        List<String> defaults = new ArrayList<>();
        for (String key : List.of("PGHOST", "PGPORT")) {
            String value = supplied.get(key);
            if (value != null) {
                defaults.add(key + "=" + URLEncoder.encode(value, StandardCharsets.UTF_8));
            }
        }
        if (defaults.isEmpty()) {
            return uri;
        }
        // pgJDBC merges URL options before supplied Properties. Prepending keeps original URL options last.
        return base + "?" + String.join("&", defaults) + (query < 0 ? "" : "&" + uri.substring(query + 1));
    }

    public static List<String> mysqlPortEndpointValues(String uri, List<String> suppliedPorts) {
        if (uri == null) {
            return List.of();
        }
        String url = uri.trim();
        if (suppliedPorts.isEmpty() || !url.regionMatches(true, 0, "jdbc:mysql://", 0, 13)) {
            return List.of(url);
        }
        try {
            int fragment = url.indexOf('#');
            String literal = fragment < 0 ? url : url.substring(0, fragment);
            int query = literal.indexOf('?');
            String base = query < 0 ? literal : literal.substring(0, query);
            List<String> tokens = new ArrayList<>();
            if (query >= 0) {
                for (String token : literal.substring(query + 1).split("&")) {
                    int equals = token.indexOf('=');
                    String name = equals < 0 ? token : token.substring(0, equals);
                    if (!URLDecoder.decode(name.trim(), StandardCharsets.UTF_8).equalsIgnoreCase("port")) {
                        tokens.add(token);
                    }
                }
            }
            // Supplied Properties override query defaults, but explicit authority ports still win.
            // Two distinct case-alias values are enough to retain ambiguity in the shared parser;
            // never expand a large URI once per supplied alias.
            Set<String> candidates = new LinkedHashSet<>();
            for (String port : suppliedPorts) {
                candidates.add(port == null ? "" : port);
                if (candidates.size() == 2) {
                    break;
                }
            }
            int index = 0;
            for (String port : candidates) {
                tokens.add((index++ == 0 ? "port=" : "PORT=") + URLEncoder.encode(port, StandardCharsets.UTF_8));
            }
            List<String> values = new ArrayList<>();
            values.add(base + "?" + String.join("&", tokens));
            if (url.startsWith("jdbc:mysql:") && url.contains("permitMysqlScheme")) {
                // MariaDB ignores this global port and keeps raw fragment/TLS syntax from the original URL.
                values.add("jdbc:mariadb:" + url.substring("jdbc:mysql:".length()));
            }
            return List.copyOf(values);
        } catch (IllegalArgumentException e) {
            // Surface lookup also runs without checking; defer malformed-option refusal to admission.
            return UNMODELED_JDBC_ROUTE;
        }
    }

    public static List<String> driverPropertyEndpointValues(String key, String value) {
        // Connector/J names are exact: even an empty SOCKS host selects another transport,
        // while only true/yes switches a literal URL to DNS SRV discovery.
        if (("socksProxyHost".equals(key) && value != null)
                || ("dnsSrv".equals(key) && ("true".equalsIgnoreCase(value) || "yes".equalsIgnoreCase(value)))
                || (isOracleProxyProperty(key) && value != null)) {
            return UNMODELED_JDBC_ROUTE;
        }
        return hanaProxyEndpointValues(key, value);
    }

    public static boolean isOracleProxyProperty(String key) {
        // Full Oracle connection-property names bypass the Easy Connect alias table. The driver
        // retains empty hosts, and a port can inherit an operator-supplied host; do not guess that peer.
        return "oracle.net.socksProxyHost".equals(key) || "oracle.net.httpsProxyHost".equals(key)
                || "oracle.net.socksProxyPort".equals(key) || "oracle.net.httpsProxyPort".equals(key);
    }

    public static boolean isHanaProxyHostProperty(String key) {
        return "proxyHostName".equalsIgnoreCase(key);
    }

    public static List<String> hanaProxyEndpointValues(String key, String value) {
        // HANA canonicalizes names case-insensitively. A nonempty host enables SOCKS even with proxyHttp=false.
        // Surface lookup also runs with checking disabled; only enabled admission should refuse this route.
        return isHanaProxyHostProperty(key) && value != null && !value.isEmpty()
                ? UNMODELED_JDBC_ROUTE : List.of();
    }
}
