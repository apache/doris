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

import java.util.List;

/** Projects independent JDBC property routes without initializing the operator-selected driver. */
public final class JdbcProxyPropertySecurity {
    private static final List<String> UNMODELED_JDBC_ROUTE = List.of("http://unmodeled-jdbc-route:0");

    private JdbcProxyPropertySecurity() {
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
