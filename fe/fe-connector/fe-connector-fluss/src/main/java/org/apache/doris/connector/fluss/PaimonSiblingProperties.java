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

package org.apache.doris.connector.fluss;

import org.apache.doris.connector.spi.DorisConnectorException;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Synthesizes the catalog-property map for the embedded paimon <em>sibling</em> connector that serves a
 * fluss lake table ({@code tbl$lake}). Mirrors the hive gateway's {@code HudiSiblingProperties} /
 * {@code IcebergSiblingProperties}: the sibling is built through
 * {@code ConnectorContext.createSiblingConnector("paimon", synthesize(...))} so its classes come from the
 * paimon plugin's own loader — the fluss plugin bundles no paimon at all.
 *
 * <p>The one structural difference from hive: hive's lake configuration is part of the CATALOG properties
 * the user typed, so its synthesis is a verbatim copy. Fluss's lives in the TABLE properties instead — the
 * fluss coordinator merges the cluster-level {@code datalake.paimon.*} settings into every datalake table's
 * properties under a {@code table.} prefix, and only while {@code table.datalake.enabled} is true
 * ({@code TableRegistration#toTableInfo}). So the input here is a table's property map and the mapping has
 * to strip that prefix:
 *
 * <pre>
 *   fluss cluster config      datalake.paimon.warehouse = /lake
 *   fluss table property      table.datalake.paimon.warehouse = /lake
 *   paimon catalog property   warehouse = /lake
 * </pre>
 *
 * <p>Two keys are renamed because Doris's paimon connector spells them differently from paimon itself;
 * everything else is synthesized with only the prefix removed. At the final connector boundary,
 * {@link FlussConnector} extracts storage keys ({@code s3.*} / {@code fs.*} / {@code dfs.*} / {@code
 * hadoop.*}) into the shared storage context and hands the remaining metadata options to Paimon.
 *
 * <p><b>What the table properties cannot contain is credentials.</b> The fluss cluster removes every lake
 * option whose name contains {@code key}, {@code secret} or {@code password} before it answers a metadata
 * request, so {@code s3.access-key} and its equivalents never leave the cluster. This is not a Doris-side
 * omission and there is no alias to fix: a lake on authenticated storage is readable only if the CATALOG
 * supplies those settings, which is what {@link FlussCatalogProperties#LAKE_OPTION_PREFIX} is for.
 *
 * <p>The result starts with the complete gateway catalog property map. This is intentional: engine-wide
 * type-mapping switches, paimon metadata-cache settings, Hadoop/Kerberos settings, and raw storage
 * options are all candidates for the Paimon connector. {@link FlussConnector} removes only the storage
 * subset after deriving the shared FE/BE configuration, so Paimon's catalog and filesystem clients see
 * the same values through {@code ConnectorStorageContext} rather than a second raw configuration path.
 */
final class PaimonSiblingProperties {

    /**
     * The prefix the fluss coordinator gives its injected paimon lake settings inside a table's property
     * map.
     */
    private static final String LAKE_OPTION_PREFIX = "table.datalake.paimon.";

    /** Paimon's own name for the metastore flavor; Doris's paimon connector calls it paimon.catalog.type. */
    private static final String FLUSS_METASTORE = "metastore";
    private static final String PAIMON_CATALOG_TYPE = "paimon.catalog.type";

    /** Same name on both sides, but required, so it is handled explicitly rather than by the tail. */
    private static final String WAREHOUSE = "warehouse";

    // The metastore flavors, in paimon's spelling (left) and Doris's paimon connector's (right). Only the
    // names differ; paimon's "hive" and Doris's "hms" are the same metastore. Paimon also has "jdbc",
    // deliberately not served here: nothing has read a lake through it, and an untried flavor is better
    // refused by name than half-supported.
    private static final String PAIMON_FILESYSTEM = "filesystem";
    private static final String PAIMON_HIVE = "hive";
    private static final String PAIMON_REST = "rest";
    private static final String DORIS_FILESYSTEM = "filesystem";
    private static final String DORIS_HMS = "hms";
    private static final String DORIS_REST = "rest";
    private static final String PAIMON_REST_PREFIX = "paimon.rest.";
    private static final String REST_PREFIX = "rest.";
    private static final String HADOOP_SECURITY_AUTHENTICATION =
            "hadoop.security.authentication";

    private PaimonSiblingProperties() {
    }

    /**
     * Returns a NEW paimon catalog-property map derived from one fluss table's properties, with the
     * catalog's own lake settings applied over them. Neither input is mutated nor aliased into the result.
     *
     * <p>The catalog wins, key by key: a catalog that states only what its cluster cannot report keeps
     * everything else the cluster does report. Both arguments are required — there is no single-argument
     * form — because the overrides have to be applied at every place a sibling is configured, and one call
     * site that forgot them would build a second, differently configured sibling for the same catalog.
     *
     * <p>The override happens BEFORE the checks below, not after: "the cluster reports no warehouse and the
     * catalog supplies one" is exactly the configuration this is for, and checking first would reject it.
     *
     * <p>Fails loud on a lake configuration this connector cannot serve, rather than handing the paimon
     * connector a half-built map and letting it fail with a message about a catalog nobody created.
     */
    static Map<String, String> synthesize(Map<String, String> gatewayCatalogProperties,
            Map<String, String> flussTableProperties, Map<String, String> catalogLakeOverrides) {
        Map<String, String> clusterLakeOptions = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : flussTableProperties.entrySet()) {
            if (entry.getKey().startsWith(LAKE_OPTION_PREFIX)) {
                clusterLakeOptions.put(
                        entry.getKey().substring(LAKE_OPTION_PREFIX.length()), entry.getValue());
            }
        }
        Map<String, String> lakeOptions = new LinkedHashMap<>(clusterLakeOptions);
        lakeOptions.putAll(catalogLakeOverrides);
        // The gateway owns the sibling flavor; an overlay must not enable an unsupported JDBC loader.
        if (lakeOptions.containsKey(PAIMON_CATALOG_TYPE)) {
            throw new DorisConnectorException("Lake option '" + PAIMON_CATALOG_TYPE
                    + "' is reserved; configure the lake metastore through '" + FLUSS_METASTORE + "'");
        }
        String catalogType = dorisCatalogType(lakeOptions.remove(FLUSS_METASTORE));

        String warehouse = lakeOptions.remove(WAREHOUSE);
        if (warehouse == null || warehouse.isEmpty()) {
            throw new DorisConnectorException(
                    "Cannot read the lake table: the fluss table carries no '"
                            + LAKE_OPTION_PREFIX + WAREHOUSE
                            + "'. Either the fluss cluster configures datalake.paimon." + WAREHOUSE
                            + ", or the catalog states it as '"
                            + FlussCatalogProperties.LAKE_OPTION_PREFIX + WAREHOUSE + "'");
        }

        // LinkedHashMap so a failure message or a log line renders the same order every time.
        Map<String, String> siblingProperties = new LinkedHashMap<>(gatewayCatalogProperties);
        siblingProperties.put(PAIMON_CATALOG_TYPE, catalogType);
        siblingProperties.put(WAREHOUSE, warehouse);
        siblingProperties.putAll(lakeOptions);
        // CatalogProperty folds connector-derived storage in as defaults, so an explicit direct
        // catalog key wins over the cluster/nested lake value. Paimon's raw authentication gate must
        // make the same choice; otherwise it can see "simple" while the effective shared storage is
        // Kerberos (or vice versa) and build the wrong plugin-classloader identity.
        if (gatewayCatalogProperties.containsKey(HADOOP_SECURITY_AUTHENTICATION)) {
            siblingProperties.put(HADOOP_SECURITY_AUTHENTICATION,
                    gatewayCatalogProperties.get(HADOOP_SECURITY_AUTHENTICATION));
        }
        if (DORIS_REST.equals(catalogType)) {
            normalizeRestOptions(siblingProperties, clusterLakeOptions,
                    gatewayCatalogProperties, catalogLakeOverrides);
        }
        return siblingProperties;
    }

    /**
     * Translates Fluss/Paimon native REST aliases into the namespace Doris's Paimon consumer binds.
     * Precedence is cluster defaults, then a direct gateway {@code paimon.rest.*} setting, then the
     * catalog's explicit {@code fluss.lake.paimon.*} override.
     */
    private static void normalizeRestOptions(Map<String, String> siblingProperties,
            Map<String, String> clusterLakeOptions, Map<String, String> gatewayCatalogProperties,
            Map<String, String> catalogLakeOverrides) {
        Map<String, String> normalized = new LinkedHashMap<>();
        copyRestOptions(clusterLakeOptions, normalized);
        catalogRestOptionKeys(gatewayCatalogProperties, catalogLakeOverrides).forEach((key, source) -> {
            String value = source.startsWith(FlussCatalogProperties.LAKE_OPTION_PREFIX)
                    ? catalogLakeOverrides.get(source.substring(FlussCatalogProperties.LAKE_OPTION_PREFIX.length()))
                    : gatewayCatalogProperties.get(source);
            normalized.put(key, value);
        });

        siblingProperties.keySet().removeIf(PaimonSiblingProperties::isRestAlias);
        siblingProperties.putAll(normalized);
    }

    static boolean pinsNonRestMetastore(Map<String, String> lakeOverrides) {
        String metastore = lakeOverrides.get(FLUSS_METASTORE);
        if (metastore == null || metastore.trim().isEmpty()) {
            return false;
        }
        try {
            return !DORIS_REST.equals(dorisCatalogType(metastore));
        } catch (DorisConnectorException ignored) {
            // Unknown or cluster-selected flavors cannot prove that saved REST options are dormant.
            return false;
        }
    }

    static Map<String, String> catalogHmsOptionKeys(Map<String, String> gateway, Map<String, String> lakeOverrides) {
        String metastore = lakeOverrides.get(FLUSS_METASTORE);
        if (metastore == null || !PAIMON_HIVE.equalsIgnoreCase(metastore.trim())) {
            return Map.of();
        }
        Map<String, String> origins = new LinkedHashMap<>();
        // The Hive sibling overlays lake options before the holder chooses its first trim-nonempty alias.
        for (String key : java.util.List.of("hive.metastore.uris", "uri", "metastore.thrift.uris")) {
            String value = lakeOverrides.containsKey(key) ? lakeOverrides.get(key) : gateway.get(key);
            if (value != null && !value.trim().isEmpty()) {
                origins.put(key, lakeOverrides.containsKey(key)
                        ? FlussCatalogProperties.LAKE_OPTION_PREFIX + key : key);
            }
        }
        if (origins.containsKey("hive.metastore.uris")) {
            origins.remove("uri");
        }
        return origins;
    }

    static Map<String, String> catalogRestOptionKeys(Map<String, String> gateway, Map<String, String> lakeOverrides) {
        Map<String, String> origins = new LinkedHashMap<>();
        gateway.keySet().forEach(key -> {
            if (key.startsWith(PAIMON_REST_PREFIX)) {
                origins.put(key, key);
            }
        });
        // Keep admission on the sibling's direct-then-nested precedence, including translated REST aliases.
        lakeOverrides.keySet().forEach(key -> {
            String normalized = restOptionName(key);
            if (normalized != null) {
                origins.put(normalized, FlussCatalogProperties.LAKE_OPTION_PREFIX + key);
            }
        });
        return origins;
    }

    private static void copyRestOptions(Map<String, String> source, Map<String, String> target) {
        for (Map.Entry<String, String> entry : source.entrySet()) {
            String normalized = restOptionName(entry.getKey());
            if (normalized != null) {
                target.put(normalized, entry.getValue());
            }
        }
    }

    static String restOptionName(String key) {
        if (key.startsWith(PAIMON_REST_PREFIX)) {
            return key;
        }
        if (key.startsWith(REST_PREFIX)) {
            return PAIMON_REST_PREFIX + key.substring(REST_PREFIX.length());
        }
        if ("uri".equals(key) || "token".equals(key) || "token.provider".equals(key)
                || key.startsWith("dlf.")) {
            return PAIMON_REST_PREFIX + key;
        }
        return null;
    }

    private static boolean isRestAlias(String key) {
        return restOptionName(key) != null;
    }

    /** Kept for narrow translation tests; production always supplies the gateway catalog map. */
    static Map<String, String> synthesize(Map<String, String> flussTableProperties,
            Map<String, String> catalogLakeOverrides) {
        return synthesize(java.util.Collections.emptyMap(), flussTableProperties, catalogLakeOverrides);
    }

    /**
     * Doris's name for the paimon metastore flavor {@code flussMetastore} names, which is the same
     * metastore under a different spelling.
     *
     * <p>An absent flavor is paimon's own default, filesystem. The catalog type is then stated explicitly
     * anyway: the paimon connector defaults on its own, and leaving it out would make what this lake is
     * read as depend on that default staying put.
     *
     * <p>The rest of a flavor's configuration is not checked here. Each one has its own required and
     * mutually exclusive settings (a metastore uri, kerberos, REST tokens), and the paimon connector
     * enforces them when it binds this map — a second copy of those rules would drift from the first and
     * reject configurations paimon accepts. Only the flavor itself is checked, because it is the one thing
     * this side chooses.
     */
    private static String dorisCatalogType(String flussMetastore) {
        if (flussMetastore == null || flussMetastore.trim().isEmpty()) {
            return DORIS_FILESYSTEM;
        }
        switch (flussMetastore.trim().toLowerCase(Locale.ROOT)) {
            case PAIMON_FILESYSTEM:
                return DORIS_FILESYSTEM;
            case PAIMON_HIVE:
                return DORIS_HMS;
            case PAIMON_REST:
                return DORIS_REST;
            default:
                // Exhaustive on purpose: a flavor added to the left has to be given a Doris name here,
                // and until it is, a lake behind it is refused by name rather than read as a filesystem.
                throw new DorisConnectorException(
                        "Cannot read the lake table: its paimon catalog is a '" + flussMetastore
                                + "' one (datalake.paimon." + FLUSS_METASTORE
                                + "), and the fluss connector supports " + PAIMON_FILESYSTEM + ", "
                                + PAIMON_HIVE + " and " + PAIMON_REST);
        }
    }
}
