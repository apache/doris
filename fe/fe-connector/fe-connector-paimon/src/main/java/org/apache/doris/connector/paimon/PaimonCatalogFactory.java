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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.metastore.MetaStoreProperties;
import org.apache.doris.connector.metastore.paimon.hms.PaimonHmsMetaStoreProperties;
import org.apache.doris.connector.metastore.paimon.jdbc.PaimonJdbcMetaStoreProperties;
import org.apache.doris.connector.metastore.paimon.rest.PaimonRestMetaStoreProperties;
import org.apache.doris.connector.metastore.spi.AbstractMetaStoreProperties;
import org.apache.doris.connector.metastore.spi.MetaStoreProviders;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.paimon.catalog.FileSystemCatalogFactory;
import org.apache.paimon.jdbc.JdbcCatalogFactory;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.function.BiConsumer;

/**
 * Pure, testable assembly core for the Paimon connector flavor switch — the paimon-SDK-specific bits
 * that stay in the connector after the P2-T03 cutover.
 *
 * <p>Mirrors the role of {@code MCConnectorClientFactory}: a stateless static holder that
 * {@link #buildCatalogOptions(Map) builds} the Paimon {@link Options} for a flavor. The option-key
 * logic ports the legacy fe-core {@code AbstractPaimonProperties} + each {@code Paimon*MetaStoreProperties}
 * Options assembly. {@code buildCatalogOptions} is PURE — it reads only the supplied props (no env, no
 * clock) — which is what makes it unit-testable offline.
 *
 * <p>It also holds two PURE Hadoop config helpers: {@link #buildHadoopConfiguration} (the filesystem/jdbc
 * storage {@code Configuration} from the pre-computed canonical object-store config) and
 * {@link #assembleHiveConf} (layers the shared-parser HiveConf overrides over an optional hive-site.xml
 * base for the hms flavor). The {@code storageHadoopConfig} arg is assembled by
 * {@code PaimonConnector} from {@code ConnectorStorageContext.getStorageProperties()} (fe-filesystem's
 * {@code toHadoopProperties().toHadoopConfigurationMap()}), so the helpers stay pure (Maps in, conf out)
 * and unit-testable offline; only the {@code CatalogFactory.createCatalog} call in
 * {@code PaimonConnector} needs a live metastore.
 *
 * <p>The metastore CONNECTION facts (validate rules, HMS HiveConf key sets, JDBC driver-url
 * resolution, alias arrays) were moved to the shared {@code fe-connector-metastore-spi}
 * ({@code MetaStoreProviders.bind} -&gt; {@code HmsMetaStoreProperties.toHiveConfOverrides(String)};
 * {@code JdbcDriverSupport.resolveDriverUrl}) — see P2-T03.
 */
public final class PaimonCatalogFactory {

    private static final String USER_PROPERTY_PREFIX = "paimon.";
    private static final String JDBC_PREFIX = "jdbc.";

    /**
     * Storage-config prefixes that are intentionally excluded from the catalog Options
     * passthrough — they belong in the Hadoop Configuration (see {@link #buildHadoopConfiguration}),
     * mirroring legacy {@code AbstractPaimonProperties.userStoragePrefixes}.
     */
    private static final String[] USER_STORAGE_PREFIXES = {
            "paimon.s3.", "paimon.s3a.", "paimon.fs.s3.", "paimon.fs.oss."};

    /** Hadoop S3A standard prefix (legacy {@code AbstractPaimonProperties.FS_S3A_PREFIX}). */
    private static final String FS_S3A_PREFIX = "fs.s3a.";
    static final String DLF_CLIENT_POOL_IDENTITY = "doris.dlf.client-pool.identity";
    private static final String[] DLF_CLIENT_IDENTITY_KEYS = {
            "dlf.catalog.id",
            "dlf.catalog.endpoint",
            "dlf.catalog.region",
            "dlf.catalog.uid",
            "dlf.catalog.proxyMode",
            "dlf.catalog.accessKeyId",
            "dlf.catalog.accessKeySecret",
            "dlf.catalog.securityToken"};


    private PaimonCatalogFactory() {
    }

    /**
     * Builds the Paimon catalog {@link Options} for the resolved flavor. PURE: depends only on
     * {@code catalogProperties}. Ports {@code AbstractPaimonProperties.appendCatalogOptions()} (common)
     * plus each flavor's {@code appendCustomCatalogOptions()}.
     */
    public static Options buildCatalogOptions(PaimonCatalogProperties catalogProperties) {
        Options options = assembleCatalogOptions(catalogProperties);
        // PaimonMetaCacheCatalog replaces the SDK CachingCatalog. The two cache layers cannot
        // coexist because a Doris invalidation cannot evict a frozen Table from the SDK wrapper.
        // Preserve the user's flag separately, but always disable the SDK wrapper itself.
        options.set(CatalogOptions.CACHE_ENABLED, false);
        return options;
    }

    static boolean isCatalogCacheEnabled(PaimonCatalogProperties catalogProperties) {
        return assembleCatalogOptions(catalogProperties).get(CatalogOptions.CACHE_ENABLED);
    }

    private static Options assembleCatalogOptions(PaimonCatalogProperties catalogProperties) {
        Options options = new Options();
        Map<String, String> props = catalogProperties.getRaw();
        String flavor = catalogProperties.getFlavor();
        // Resolve the metastore identifier BEFORE binding: an unknown flavor must keep failing with
        // this factory's own "Unknown paimon.catalog.type value" message rather than the metastore
        // dispatcher's "no provider supports these properties".
        String metastore = metastoreIdentifier(flavor);
        // Bind the flavor's typed facts and assemble from THOSE. The alias-resolved values were
        // already being computed here for validation; re-scanning the raw map for assembly is what let
        // a catalog validate one value and connect with another. Storage plays no part in the option
        // keys, so an empty storage map is enough (the connector binds its own storage-carrying
        // instance for the HiveConf).
        MetaStoreProperties bound = MetaStoreProviders.bind(props, Collections.emptyMap());

        appendCommonOptions(props, options, ((AbstractMetaStoreProperties) bound).getWarehouse());

        switch (flavor) {
            case PaimonCatalogProperties.HMS:
                ((PaimonHmsMetaStoreProperties) bound).toCatalogOptions().forEach(options::set);
                break;
            case PaimonCatalogProperties.REST:
                ((PaimonRestMetaStoreProperties) bound).toRestOptions().forEach(options::set);
                break;
            case PaimonCatalogProperties.JDBC:
                appendJdbcOptions(props, options, (PaimonJdbcMetaStoreProperties) bound);
                break;
            case PaimonCatalogProperties.DLF:
                appendDlfOptions(options);
                break;
            default:
                // filesystem: nothing custom.
                break;
        }
        // Typed validation and factory dispatch must agree after every generic or backend-specific overlay.
        options.set(CatalogOptions.METASTORE.key(), metastore);
        return options;
    }

    private static void appendCommonOptions(Map<String, String> props, Options options, String warehouse) {
        if (StringUtils.isNotBlank(warehouse)) {
            options.set(CatalogOptions.WAREHOUSE.key(), warehouse);
        }
        // FIXME(cmy): Rethink these custom properties (ported from AbstractPaimonProperties).
        // Re-key generic paimon.* props by stripping the prefix, excluding storage prefixes which
        // belong in the Hadoop Configuration (see buildHadoopConfiguration). #65955 also excludes the
        // paimon.table-option.* (a per-TABLE option, applied on table load -- see PaimonTableOptions)
        // and paimon.jni.* (a BE scanner knob, forwarded by PaimonScanPlanProvider) namespaces, which
        // are not catalog Options and would otherwise leak in as unknown catalog config.
        props.forEach((k, v) -> {
            if (k.toLowerCase(Locale.ROOT).startsWith(USER_PROPERTY_PREFIX)) {
                String newKey = k.substring(USER_PROPERTY_PREFIX.length());
                boolean excluded = isStoragePrefixed(k)
                        || PaimonTableOptions.isTableOptionProperty(k)
                        || PaimonTableOptions.isJniProperty(k);
                if (StringUtils.isNotBlank(newKey) && !excluded) {
                    options.set(newKey, v);
                }
            }
        });
    }

    private static String metastoreIdentifier(String flavor) {
        switch (flavor) {
            case PaimonCatalogProperties.FILESYSTEM:
                return FileSystemCatalogFactory.IDENTIFIER;
            case PaimonCatalogProperties.JDBC:
                return JdbcCatalogFactory.IDENTIFIER;
            case PaimonCatalogProperties.REST:
                return "rest";
            case PaimonCatalogProperties.HMS:
            case PaimonCatalogProperties.DLF:
                // = org.apache.paimon.hive.HiveCatalogOptions.IDENTIFIER; kept as a literal to
                // mirror the existing rest/jdbc style (this is a pure option string, not a type ref).
                return "hive";
            default:
                throw new IllegalArgumentException("Unknown paimon.catalog.type value: " + flavor);
        }
    }

    private static boolean isStoragePrefixed(String key) {
        for (String prefix : USER_STORAGE_PREFIXES) {
            if (key.startsWith(prefix)) {
                return true;
            }
        }
        return false;
    }

    private static void appendDlfOptions(Options options) {
        options.set("metastore.client.class", "com.aliyun.datalake.metastore.hive2.ProxyMetaStoreClient");
        // The hashed identity isolates Paimon's JVM-static pool without retaining credentials in its cache key.
        options.set("client-pool-cache.keys", "conf:" + DLF_CLIENT_POOL_IDENTITY);
    }

    static String dlfClientPoolIdentity(Map<String, String> dlfConf) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            for (String key : DLF_CLIENT_IDENTITY_KEYS) {
                digest.update(key.getBytes(StandardCharsets.UTF_8));
                digest.update((byte) 0);
                digest.update(dlfConf.getOrDefault(key, "").getBytes(StandardCharsets.UTF_8));
                digest.update((byte) 0);
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    private static void appendJdbcOptions(Map<String, String> props, Options options,
            PaimonJdbcMetaStoreProperties jdbc) {
        jdbc.toCatalogOptions().forEach(options::set);
        // Pass through any raw jdbc.* key not already set (legacy appendRawJdbcCatalogOptions). This is a
        // wildcard forward of keys the holder does not model, so it stays a raw read -- and it runs after
        // the bound keys so an alias-resolved user/password still wins.
        jdbcDriverOptionKeys(props).forEach((key, rawKey) -> {
            if (!options.keySet().contains(key)) {
                options.set(key, props.get(rawKey));
            }
        });
    }

    static Map<String, String> jdbcDriverOptionKeys(Map<String, String> props) {
        Map<String, String> keys = new LinkedHashMap<>();
        // Common options are written first and exact raw JDBC keys are only appended if absent.
        // Resolve this overlay before admission distinguishes genuinely ambiguous driver case aliases.
        props.keySet().forEach(key -> {
            if (key.toLowerCase(Locale.ROOT).startsWith(USER_PROPERTY_PREFIX)) {
                String option = key.substring(USER_PROPERTY_PREFIX.length());
                if (option.startsWith(JDBC_PREFIX)) {
                    keys.put(option, key);
                }
            }
        });
        props.keySet().forEach(key -> {
            if (key.startsWith(JDBC_PREFIX)) {
                keys.putIfAbsent(key, key);
            }
        });
        return keys;
    }

    // ---------------------------------------------------------------------
    // Hadoop Configuration / HiveConf builders (PURE — functions of props only)
    // ---------------------------------------------------------------------

    /**
     * Builds a minimal Hadoop {@link Configuration} for the storage layer (HDFS / S3 / OSS), from the
     * raw property map plus the pre-computed object-store storage config:
     *
     * <ul>
     *   <li>{@code storageHadoopConfig} carries the canonical object-store translation
     *       ({@code s3.*}/{@code oss.*}/{@code cos.*}/{@code obs.*}/{@code AWS_*} -&gt; {@code fs.s3a.*} /
     *       Jindo {@code fs.oss.*} / etc.), computed upstream by the connector from
     *       {@code ConnectorStorageContext.getStorageProperties()} via fe-filesystem's
     *       {@code toHadoopProperties().toHadoopConfigurationMap()} (P1-T03; replaces the legacy
     *       {@code StorageProperties.buildObjectStorageHadoopConfig(props)} call);</li>
     *   <li>{@code paimon.s3.*} / {@code paimon.s3a.*} / {@code paimon.fs.s3.*} / {@code paimon.fs.oss.*}
     *       are normalized to the Hadoop S3A prefix {@code fs.s3a.} (strip the matched prefix,
     *       re-key as {@code fs.s3a.} + remainder), matching legacy {@code normalizeS3Config};</li>
     *   <li>raw {@code fs.*} / {@code dfs.*} / {@code hadoop.*} keys are copied verbatim (these are
     *       already Hadoop-recognized keys the user passed through). Inline HDFS keys ride this passthrough;
     *       an HDFS catalog's {@code hadoop.config.resources} XML + HA + auth keys arrive via
     *       {@code storageHadoopConfig} (C2; fe-filesystem's HDFS model implements {@code HadoopStorageProperties}),
     *       and the passthrough re-applies the inline keys last (last-write-wins).</li>
     * </ul>
     *
     * <p>PURE: depends only on {@code props} and {@code storageHadoopConfig}.
     */
    public static Configuration buildHadoopConfiguration(Map<String, String> props,
            Map<String, String> storageHadoopConfig) {
        Configuration conf = new Configuration();
        // Pin the Configuration's classloader to the plugin loader (FIX-PAIMON-HADOOP-CLASSLOADER).
        // Hadoop resolves filesystem impls via Configuration.getClass("fs.<scheme>.impl", ...), which
        // loads through Configuration.classLoader (defaults to the thread-context CL = parent 'app').
        // With hadoop-aws (S3AFileSystem) bundled child-first, that default would still resolve
        // S3AFileSystem from the parent and fail the cast to the child-loaded FileSystem. Resolving
        // through the plugin loader keeps the whole FS class graph in one loader.
        conf.setClassLoader(PaimonCatalogFactory.class.getClassLoader());
        applyStorageConfig(storageHadoopConfig, props, conf::set);
        return conf;
    }

    /**
     * Applies the storage config via the given setter. Shared by {@link #buildHadoopConfiguration} and
     * the HiveConf builders (which overlay the same storage config onto the HiveConf, mirroring legacy
     * {@code appendUserHadoopConfig(hiveConf)} + {@code ossProps.getHadoopStorageConfig()}). Two steps,
     * in legacy precedence order:
     *
     * <ol>
     *   <li>the pre-computed {@code storageHadoopConfig} (canonical object-store translation, produced
     *       upstream from {@code ConnectorStorageContext.getStorageProperties()} via fe-filesystem's
     *       {@code toHadoopConfigurationMap()}; replaces the legacy
     *       {@code StorageProperties.buildObjectStorageHadoopConfig(props)} call);</li>
     *   <li>the original {@code paimon.s3./s3a./fs.s3./fs.oss.} re-key + raw {@code fs./dfs./hadoop.}
     *       passthrough, which run LAST and overlay the canonical translation (last-write-wins =
     *       legacy {@code addResource(getHadoopStorageConfig())} then {@code appendUserHadoopConfig}).</li>
     * </ol>
     */
    private static void applyStorageConfig(Map<String, String> storageHadoopConfig,
            Map<String, String> props, BiConsumer<String, String> setter) {
        // Pre-computed canonical storage config, assembled by PaimonConnector from
        // getStorageProperties().toHadoopProperties().toHadoopConfigurationMap() (fe-filesystem is the
        // single source of truth; P1-T03): object stores contribute fs.s3a.*/fs.oss.*/fs.cosn.*/fs.obs.*,
        // and an HDFS catalog contributes its hadoop.config.resources XML + HA + auth keys (C2; the
        // fe-filesystem HDFS map is defaults-free so it cannot clobber the object-store keys above). Inline
        // HDFS keys still ride the raw fs./dfs./hadoop. passthrough below (re-applied last, last-write-wins).
        storageHadoopConfig.forEach(setter);
        // Connector-specific (NOT in fe-filesystem): paimon.* prefix re-key + raw fs./dfs./hadoop. passthrough,
        // run LAST so explicit fs.s3a.* keys overlay the canonical translation (last-write-wins).
        props.forEach((key, value) -> {
            for (String prefix : USER_STORAGE_PREFIXES) {
                if (key.startsWith(prefix)) {
                    setter.accept(FS_S3A_PREFIX + key.substring(prefix.length()), value);
                    return; // stop after the first matching prefix (legacy normalizeS3Config)
                }
            }
            if (key.startsWith("fs.") || key.startsWith("dfs.") || key.startsWith("hadoop.")) {
                setter.accept(key, value);
            }
        });
    }

    /**
     * Assembles a {@link HiveConf} for the {@code hms} flavor.
     * Seeds the optional external {@code hive.conf.resources} hive-site.xml (resolved by this connector via
     * {@link #addConfResources}) FIRST, then applies the shared-parser {@code overrides} on top, so the
     * connection/user keys correctly OVERRIDE the file — matching the legacy precedence (file base, then
     * overrides). Overrides win because {@code set()} values live in the {@link Configuration} overlay,
     * which is applied after every {@code addResource}.
     *
     * <p>The {@code overrides} are produced by the shared metastore parsers
     * ({@code HmsMetaStoreProperties.toHiveConfOverrides(String)} — uri + verbatim {@code hive.*} + auth keys
     * + socket-timeout default + storage overlay + kerberos block last), which owns the ordering-sensitive
     * logic (storage overlay BEFORE the kerberos block). This
     * method only layers the file base under those facts. The real Kerberos UGI {@code doAs} is injected
     * by the FE via {@code ConnectorContext.executeAuthenticated}; the keys here only describe it.
     *
     * <p>PURE: a function of the two maps (plus {@link HiveConf}'s own classpath defaults).
     *
     * @param base      optional base keys (e.g. a resolved hive-site.xml); may be {@code null}/empty
     * @param overrides the connection-fact overrides; never {@code null}
     */
    public static HiveConf assembleHiveConf(String confResources, Map<String, String> overrides) {
        HiveConf hiveConf = new HiveConf();
        // Pin the conf classloader to the plugin loader, mirroring buildHadoopConfiguration (above).
        // HiveMetaStoreClient.loadFilterHooks resolves metastore.filter.hook via Configuration.getClass,
        // which uses the conf's OWN classLoader field (= the thread-context CL captured at new HiveConf(),
        // which here is still the parent 'app' loader because assembleHiveConf runs before the TCCL pin in
        // PaimonConnector.createCatalogFromContext). Under child-first plugin loading that resolves
        // DefaultMetaStoreFilterHookImpl from the parent while MetaStoreFilterHook is child-loaded, giving
        // "class DefaultMetaStoreFilterHookImpl not MetaStoreFilterHook". Pinning keeps the whole
        // hive-metastore class graph in one loader.
        hiveConf.setClassLoader(PaimonCatalogFactory.class.getClassLoader());
        addConfResources(hiveConf, confResources);
        overrides.forEach(hiveConf::set);
        return hiveConf;
    }

    /**
     * Resolves the FE's {@code hadoop_config_dir}. Mirrors {@code fe-filesystem-hdfs}'s
     * {@code HdfsConfigFileLoader.resolveHadoopConfigDir}: a connector plugin cannot import fe-core's
     * {@code Config}, so the engine bridges the operator-configured value in via the
     * {@code doris.hadoop.config.dir} system property ({@code FileSystemFactory.bindAllStorageProperties}
     * sets it). The fallback matches {@code Config.hadoop_config_dir}'s own default.
     */
    private static String resolveHadoopConfigDir() {
        String fromEngine = System.getProperty("doris.hadoop.config.dir");
        if (StringUtils.isNotBlank(fromEngine)) {
            return fromEngine;
        }
        String home = System.getenv("DORIS_HOME");
        if (StringUtils.isBlank(home)) {
            home = System.getProperty("doris.home", "");
        }
        return home + "/plugins/hadoop_conf/";
    }

    /**
     * Adds the comma-separated {@code hive.conf.resources} files (each resolved under
     * {@link #resolveHadoopConfigDir()}) onto {@code hiveConf}. Blank is a no-op; a missing file fails loud,
     * byte-identically to the legacy fe-common {@code CatalogConfigFileUtils} message.
     *
     * <p>The connector resolves and parses these itself rather than receiving pre-flattened keys from the
     * engine: the previous engine-side hook handed over its own {@code new HiveConf()} in full, force-setting
     * ~881 hive defaults computed from the ENGINE's hive version (3.1.1) on top of this plugin's own
     * hive 2.3.9 HiveConf — an unintended side effect of iterating a HiveConf, not a contract.
     */
    static void addConfResources(HiveConf hiveConf, String confResources) {
        if (StringUtils.isBlank(confResources)) {
            return;
        }
        String baseDir = resolveHadoopConfigDir();
        for (String resource : confResources.split(",")) {
            String resourcePath = baseDir + resource.trim();
            File file = new File(resourcePath);
            if (file.exists() && file.isFile()) {
                hiveConf.addResource(new Path(file.toURI()));
            } else {
                throw new IllegalArgumentException("Config resource file does not exist: " + resourcePath);
            }
        }
    }

}
