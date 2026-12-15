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

import java.io.UnsupportedEncodingException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The mandatory, non-configurable {@code driver_url} security rule, shared by every connector that
 * loads a JDBC driver jar into the FE JVM.
 *
 * <p>Three catalog types reach the same {@code URLClassLoader} + {@code Class.forName(name, true, loader)}
 * sink from a user-supplied catalog property, so they must share one rule rather than each re-deriving it:
 * the {@code jdbc} catalog ({@code driver_url}), the Iceberg JDBC catalog
 * ({@code iceberg.jdbc.driver_url}) and the Paimon JDBC catalog
 * ({@code paimon.jdbc.driver_url} / {@code jdbc.driver_url}). This class is that single source of truth;
 * it lives in fe-foundation because that is the one module every properties holder already depends on.
 *
 * <p>The rule cannot be turned off:
 * <ul>
 *   <li>any {@code ..} path-traversal segment is rejected, for {@code file://} and {@code http(s)} alike,
 *       checked on the percent-decoded path so {@code %2e%2e} cannot slip past;</li>
 *   <li>a scheme-less driver_url must be a bare jar file name matching {@code [A-Za-z0-9._-]+.jar}
 *       (no directories, no special characters), which is then resolved under the connector's drivers
 *       directory.</li>
 * </ul>
 * Whether a remote/absolute URL is allowed <em>at all</em> remains governed by the fe.conf-only
 * {@code jdbc_driver_secure_path} / {@code jdbc_driver_url_white_list} configs, which the engine applies
 * separately; this rule only forbids traversal and enforces the bare-name charset.
 *
 * <p><b>Where callers invoke it: statement-time validation only.</b> The call sites are the property
 * holders' create-time-only hooks ({@code JdbcCatalogProperties.checkCreateTimeOnlyRules} and the
 * iceberg/paimon JDBC metastore holders' {@code validate()}), which the engine reaches from the
 * user-facing CREATE and ALTER CATALOG paths and never from edit-log replay or a catalog rebuild.
 * That placement is load-bearing: a catalog created before this rule existed must keep coming back
 * after an FE restart, so the rule must never run from a holder's {@code of()}.
 *
 * <p>Throws {@link IllegalArgumentException} so the engine wraps it into a {@code DdlException}
 * (and, on ALTER, triggers the property rollback).
 */
public final class JdbcDriverUrlSecurity {

    // A scheme-less driver_url must be a plain jar file name: letters, digits, dot, underscore, hyphen.
    // This intentionally forbids any path separator, so it can never escape the drivers directory.
    private static final Pattern SAFE_DRIVER_FILE_NAME = Pattern.compile("^[A-Za-z0-9._-]+\\.jar$");

    private static final String MYSQL_PREFIX = "jdbc:mysql";
    private static final Pattern MYSQL_URL_PREFIX = Pattern.compile("jdbc:mysql[\\w+:%]*\\s*(?<authority>//)?",
            Pattern.CASE_INSENSITIVE);
    private static final String ALLOW_LOAD_LOCAL_INFILE = "allowLoadLocalInfile";
    private static final String ALLOW_URL_IN_LOCAL_INFILE = "allowUrlInLocalInfile";
    private static final String ALLOW_LOAD_LOCAL_INFILE_IN_PATH = "allowLoadLocalInfileInPath";

    // Classic protocol aliases from Connector/J 8.4 PropertyKey.
    private static final Map<String, String> MYSQL_OPTION_ALIASES = Map.ofEntries(
            Map.entry("namedpipepath", "path"),
            Map.entry("allowslavedownconnections", "allowreplicadownconnections"),
            Map.entry("allowmasterdownconnections", "allowsourcedownconnections"),
            Map.entry("servertimezone", "connectiontimezone"),
            Map.entry("haenablejmx", "ha.enablejmx"),
            Map.entry("haloadbalancestrategy", "ha.loadbalancestrategy"),
            Map.entry("loadbalanceblacklisttimeout", "loadbalanceblocklisttimeout"),
            Map.entry("nullcatalogmeanscurrent", "nulldatabasemeanscurrent"),
            Map.entry("queriesbeforeretrymaster", "queriesbeforeretrysource"),
            Map.entry("parseinfocachefactory", "queryinfocachefactory"),
            Map.entry("readfrommasterwhennoslaves", "readfromsourcewhennoreplicas"),
            Map.entry("secondsbeforeretrymaster", "secondsbeforeretrysource"),
            Map.entry("enabledsslciphersuites", "tlsciphersuites"),
            Map.entry("enabledtlsprotocols", "tlsversions"));

    private JdbcDriverUrlSecurity() {
    }

    /**
     * Applies the rule to a raw, alias-resolved {@code driver_url}. A null/empty value means "use the
     * engine-provided driver" and is accepted; every other value must satisfy the rule above.
     */
    public static void check(String driverUrl) {
        if (driverUrl == null || driverUrl.isEmpty()) {
            return;
        }
        // Check traversal on the decoded path so percent-encoded segments (e.g. %2e%2e) — which the
        // driver-loading consumers decode — cannot slip a ".." past this rule.
        String pathToCheck = driverUrl;
        if (driverUrl.contains("://")) {
            try {
                String decoded = new URI(driverUrl).getPath();
                if (decoded != null) {
                    pathToCheck = decoded;
                }
            } catch (URISyntaxException e) {
                throw new IllegalArgumentException("Invalid driver_url: " + driverUrl);
            }
        }
        String probe = pathToCheck.replace('\\', '/');
        for (String segment : probe.split("/")) {
            if ("..".equals(segment)) {
                throw new IllegalArgumentException(
                        "Invalid driver_url: path traversal ('..') is not allowed: " + driverUrl);
            }
        }
        if (!driverUrl.contains("://")) {
            if (!SAFE_DRIVER_FILE_NAME.matcher(driverUrl).matches()) {
                throw new IllegalArgumentException(
                        "Invalid driver_url: a driver file name must match [A-Za-z0-9._-]+.jar (got: "
                                + driverUrl + ")");
            }
        }
    }

    /** Validates a MySQL catalog URL and prepares it for Connector/J versions with different defaults. */
    public static String prepareMySqlJdbcUrl(String url, String[] restrictedOptionNames) {
        if (url == null) {
            return null;
        }
        // Check the same space-stripped URL the connector will use, while retaining the original text.
        String jdbcUrl = url.replace(" ", "").trim();
        if (!jdbcUrl.regionMatches(true, 0, MYSQL_PREFIX, 0, MYSQL_PREFIX.length())) {
            return url;
        }
        int fragment = jdbcUrl.indexOf('#');
        String modernUrl = fragment < 0 ? jdbcUrl : jdbcUrl.substring(0, fragment).trim();
        int queryStart = modernUrl.indexOf('?');
        String base = queryStart < 0 ? modernUrl : modernUrl.substring(0, queryStart);
        Matcher prefix = MYSQL_URL_PREFIX.matcher(base);
        if (!prefix.lookingAt()
                || (prefix.group("authority") == null && prefix.end() < base.length()
                        && base.charAt(prefix.end()) != '/')) {
            throw new IllegalArgumentException("Invalid MySQL jdbc_url");
        }

        Map<String, String> restrictedOptions = new HashMap<>();
        for (String option : restrictedOptionNames) {
            restrictedOptions.putIfAbsent(normalizeMysqlOption(option), option);
        }

        String query = queryStart < 0 ? null : modernUrl.substring(queryStart + 1);
        boolean hasCanonicalLocalInfileOption = query != null && checkProperties(query, "&", restrictedOptions);
        boolean preserveQueryFragment = fragment >= 0 && query != null;
        if (preserveQueryFragment) {
            // Connector/J 5.1 includes the fragment in query values and reads any following options.
            checkLegacyMysqlQuery(jdbcUrl.substring(queryStart + 1), restrictedOptions);
        } else if (fragment >= 0) {
            // Keep stripping fragments outside the query, where 5.1 could read them as host or database text.
            url = url.substring(0, url.indexOf('#')).trim();
        }
        if (prefix.group("authority") != null) {
            checkHostProperties(base, prefix.end(), restrictedOptions);
        }
        if (restrictedOptions.containsKey(normalizeMysqlOption(ALLOW_LOAD_LOCAL_INFILE))
                && !hasCanonicalLocalInfileOption) {
            String defaultOption = ALLOW_LOAD_LOCAL_INFILE + "=false";
            if (preserveQueryFragment) {
                // Insert a separate option that both drivers see without splitting an existing value.
                int rawQueryStart = url.indexOf('?') + 1;
                return url.substring(0, rawQueryStart) + defaultOption + "&" + url.substring(rawQueryStart);
            }
            String separator = query == null ? "?" : (query.isEmpty() || modernUrl.endsWith("&") ? "" : "&");
            url += separator + defaultOption;
        }
        return url;
    }

    private static void checkHostProperties(String base, int start, Map<String, String> restrictedOptions) {
        boolean addressFormat = false;
        int previousEnd = start;
        for (int i = start; i < base.length(); i++) {
            char current = base.charAt(i);
            if (current == '/') {
                return;
            }
            if (current == ')') {
                throw new IllegalArgumentException("Invalid MySQL jdbc_url host properties");
            }
            if (current != '(') {
                continue;
            }
            String prefix = base.substring(previousEnd, i).trim();
            if (!prefix.isEmpty()) {
                addressFormat = prefix.toLowerCase(Locale.ROOT).endsWith("address=");
            }
            int groupEnd = findHostPropertyEnd(base, i + 1, addressFormat);
            String properties = base.substring(i + 1, groupEnd);
            // address=(key=value)(key=value) has one property per group.
            // A (key=value,key=value) host has a comma-separated list in one group.
            if (addressFormat) {
                checkProperty(properties, restrictedOptions, true);
            } else {
                checkProperties(properties, ",", restrictedOptions);
            }
            previousEnd = groupEnd + 1;
            i = groupEnd;
        }
    }

    private static int findHostPropertyEnd(String authority, int start, boolean addressFormat) {
        int rawGroupEnd = authority.indexOf(')', start);
        for (int i = start; i <= rawGroupEnd; i++) {
            char current = authority.charAt(i);
            if (current == ')') {
                return i;
            }
            if (current == '(' || current == '/') {
                break;
            }
            // Connector/J 5.1 allows quoted delimiters in legacy properties.
            // Connector/J 8.4 ends the group at the first raw ')', so a quoted span cannot cross it.
            if (addressFormat && (current == '\'' || current == '"')) {
                i = authority.indexOf(current, i + 1);
                if (i < 0 || i > rawGroupEnd) {
                    break;
                }
            }
        }
        throw new IllegalArgumentException("Invalid MySQL jdbc_url host properties");
    }

    private static boolean checkProperties(String properties, String separator,
            Map<String, String> restrictedOptions) {
        boolean hasCanonicalLocalInfileOption = false;
        for (String property : properties.split(separator)) {
            checkProperty(property, restrictedOptions, false);
            // Older Connector/J versions require the exact key spelling in the query string.
            hasCanonicalLocalInfileOption |= property.startsWith(ALLOW_LOAD_LOCAL_INFILE + "=");
        }
        return hasCanonicalLocalInfileOption;
    }

    private static void checkProperty(String property, Map<String, String> restrictedOptions, boolean addressFormat) {
        int equals = property.indexOf('=');
        String key = normalizeMysqlOption(decode(equals < 0 ? property : property.substring(0, equals)));
        String value = equals < 0 ? "" : property.substring(equals + 1);
        // The modern driver preserves quotes in directory values, so check that value without unquoting.
        if (addressFormat && !ALLOW_LOAD_LOCAL_INFILE_IN_PATH.equalsIgnoreCase(key)) {
            value = unquoteLegacyHostValue(value.trim());
        }
        checkRestrictedMysqlOption(key, value, restrictedOptions);
    }

    private static void checkLegacyMysqlQuery(String query, Map<String, String> restrictedOptions) {
        for (String property : query.split("&")) {
            int equals = property.indexOf('=');
            // Connector/J 5.1 keeps raw keys and reads only pairs with a nonempty key and value.
            if (equals > 0 && equals + 1 < property.length()) {
                String key = normalizeMysqlOption(property.substring(0, equals));
                checkRestrictedMysqlOption(key, property.substring(equals + 1), restrictedOptions);
            }
        }
    }

    private static void checkRestrictedMysqlOption(String key, String value, Map<String, String> restrictedOptions) {
        String option = key.isEmpty() ? null : restrictedOptions.get(key);
        if (option != null && !isAllowedValue(key, value)) {
            throw new IllegalArgumentException("MySQL jdbc_url disallows " + option);
        }
    }

    private static String unquoteLegacyHostValue(String value) {
        if (value.length() >= 2) {
            char quote = value.charAt(0);
            if ((quote == '\'' || quote == '"') && value.charAt(value.length() - 1) == quote) {
                return value.substring(1, value.length() - 1);
            }
        }
        return value;
    }

    private static String normalizeMysqlOption(String key) {
        String normalizedKey = key.trim().toLowerCase(Locale.ROOT);
        return MYSQL_OPTION_ALIASES.getOrDefault(normalizedKey, normalizedKey);
    }

    private static boolean isAllowedValue(String option, String rawValue) {
        if (option.equalsIgnoreCase(ALLOW_LOAD_LOCAL_INFILE_IN_PATH)) {
            return decode(rawValue).isEmpty();
        }
        if (option.equalsIgnoreCase(ALLOW_LOAD_LOCAL_INFILE) || option.equalsIgnoreCase(ALLOW_URL_IN_LOCAL_INFILE)) {
            String value = decode(rawValue);
            return value.equalsIgnoreCase("false") || value.equalsIgnoreCase("no");
        }
        return false;
    }

    private static String decode(String component) {
        try {
            return URLDecoder.decode(component.trim(), StandardCharsets.UTF_8.name());
        } catch (UnsupportedEncodingException e) {
            throw new AssertionError(e);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid percent encoding in MySQL jdbc_url");
        }
    }
}
