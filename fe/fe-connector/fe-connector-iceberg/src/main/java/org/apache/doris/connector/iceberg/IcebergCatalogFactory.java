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

package org.apache.doris.connector.iceberg;

import org.apache.doris.connector.cache.CacheSpec;
import org.apache.doris.connector.metastore.iceberg.glue.IcebergGlueMetaStoreProperties;
import org.apache.doris.connector.metastore.iceberg.jdbc.IcebergJdbcMetaStoreProperties;
import org.apache.doris.connector.metastore.iceberg.rest.IcebergRestMetaStoreProperties;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.filesystem.gcs.auth.GcpCredential;
import org.apache.doris.filesystem.gcs.auth.GcsAuth;
import org.apache.doris.filesystem.gcs.auth.GcsAuthResolver;
import org.apache.doris.filesystem.properties.GcsEndpointProperties;
import org.apache.doris.filesystem.properties.S3CompatibleFileSystemProperties;
import org.apache.doris.filesystem.properties.StorageProperties;

import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.aws.AssumeRoleAwsClientFactory;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.AwsProperties;
import org.apache.iceberg.aws.HttpClientProperties;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.io.NativeGcsResolvingFileIO;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.rest.auth.AuthProperties;
import org.apache.iceberg.rest.auth.OAuth2Properties;

import java.io.File;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pure, testable assembly core for the Iceberg connector flavor switch — the iceberg-SDK-specific bits
 * that stay in the connector. Mirrors the role of {@code PaimonCatalogFactory}: a stateless static
 * holder whose methods are PURE (they read only the supplied props — no env, no clock, no live
 * catalog), which is what makes them unit-testable offline.
 *
 * <p>P6.1 (this task) holds only the flavor resolution: {@link #resolveFlavor(Map)} (the lower-cased
 * {@code iceberg.catalog.type}) and {@link #resolveCatalogImpl(String)} (the catalog-impl class name
 * for the five {@code CatalogUtil}-built flavors plus the two bespoke ones). The full per-flavor
 * property / Hadoop-{@code Configuration} / {@code HiveConf} assembly currently dropped by the
 * skeleton — ported from the fe-core {@code AbstractIcebergProperties} + each
 * {@code Iceberg*MetaStoreProperties#initCatalog} — lands in a later task (P6-T05/T06/T07); this task
 * is a structural inversion only, with no behavior change.
 *
 * <p>Note: {@code s3tables} is listed here for completeness, but legacy does NOT build it via
 * {@code CatalogUtil.buildIcebergCatalog} (it hand-builds an {@code S3TablesClient}). Routing it through
 * the impl-name path is the existing skeleton behavior, preserved verbatim here.
 */
public final class IcebergCatalogFactory {

    // Manifest-cache derivation defaults — mirror fe-core IcebergExternalCatalog so the
    // meta.cache.iceberg.manifest.* -> io.manifest.cache-enabled derivation matches legacy exactly.
    private static final boolean DEFAULT_MANIFEST_CACHE_ENABLE = false;
    private static final long DEFAULT_MANIFEST_CACHE_TTL_SECOND = 48L * 60 * 60;
    private static final long DEFAULT_MANIFEST_CACHE_CAPACITY = 1024L;

    // Mirror of legacy AWSGlueMetaStoreBaseProperties.ENDPOINT_PATTERN: extracts the region from a glue
    // endpoint host (e.g. glue.us-east-1.amazonaws.com / glue-fips.us-east-1.api.aws) when no explicit
    // glue.region is set, before falling back to us-east-1.
    private static final Pattern GLUE_ENDPOINT_PATTERN = Pattern.compile(
            "^(?:https?://)?(?:glue|glue-fips)\\.([a-z0-9-]+)\\.(?:api\\.aws|amazonaws\\.com)$");

    // Region-field aliases scanned to propagate client.region when NO fe-filesystem S3 storage is bound
    // (e.g. REST vended credentials: no static AK/SK/role, so S3FileSystemProvider.supports is false and
    // chosenS3 is empty). Verbatim connector-side copy (fe-connector must not import fe-core) of the fe-core
    // S3Properties @ConnectorProperty(isRegionField=true) region aliases — the S3 subset of the alias set the
    // legacy getRegionFromProperties scanned; declared order preserved so s3.region still wins on conflict.
    // The OSS/COS/OBS/Minio subclass region aliases are deliberately excluded (irrelevant to an AWS-S3-backed
    // vended REST catalog). The raw s3.region copied by buildBaseCatalogProperties is inert because iceberg
    // S3FileIO reads client.region, not s3.region.
    private static final String[] S3_REGION_ALIASES = {
            "s3.region", "AWS_REGION", "region", "REGION", "aws.region", "glue.region",
            "aws.glue.region", "iceberg.rest.signing-region", "rest.signing-region", "client.region"};

    // ---------------------------------------------------------------------
    // Catalog-option keys and values this factory EMITS that are not iceberg-SDK constants. Keys that ARE
    // SDK constants (CatalogProperties / S3FileIOProperties / AwsProperties / AwsClientProperties /
    // OAuth2Properties) are referenced through the SDK rather than copied. These are private because this
    // class is the only writer of them -- an INPUT key a user writes is declared by the metastore
    // properties for its flavor instead.
    // ---------------------------------------------------------------------

    // REST.
    private static final String REST_PREFIX_KEY = "prefix";
    private static final String REST_VENDED_CREDENTIALS_HEADER = "header.X-Iceberg-Access-Delegation";
    private static final String REST_VENDED_CREDENTIALS_VALUE = "vended-credentials";
    private static final String REST_CONNECTION_TIMEOUT_MS_KEY = "rest.client.connection-timeout-ms";
    private static final String REST_SOCKET_TIMEOUT_MS_KEY = "rest.client.socket-timeout-ms";
    private static final String REST_SIGNING_NAME_KEY = "rest.signing-name";
    private static final String REST_SIGV4_ENABLED_KEY = "rest.sigv4-enabled";
    private static final String REST_SIGNING_REGION_KEY = "rest.signing-region";
    private static final String SECURITY_TYPE_OAUTH2 = "oauth2";
    private static final String SECURITY_TYPE_GOOGLE = "google";
    private static final String REST_GOOGLE_USER_PROJECT_HEADER = "header.x-goog-user-project";

    // GLUE.
    private static final String GLUE_CREDENTIALS_PROVIDER_KEY = "client.credentials-provider";
    private static final String GLUE_CREDENTIALS_PROVIDER_2X =
            "org.apache.doris.connector.iceberg.glue.ConfigurationAWSCredentialsProvider2x";
    private static final String GLUE_CREDENTIALS_PROVIDER_ACCESS_KEY =
            "client.credentials-provider.glue.access_key";
    private static final String GLUE_CREDENTIALS_PROVIDER_SECRET_KEY =
            "client.credentials-provider.glue.secret_key";
    private static final String GLUE_CREDENTIALS_PROVIDER_SESSION_TOKEN =
            "client.credentials-provider.glue.session_token";
    private static final String AWS_REGION_KEY = "aws.region";
    private static final String GLUE_CHECKED_WAREHOUSE = "s3://doris";
    private static final String GLUE_DEFAULT_REGION = "us-east-1";

    // JDBC. iceberg.jdbc.catalog_name is the one INPUT key named here: the assembly does not read it, it
    // REMOVES it from the options map (it is passed positionally as the catalog name instead).
    private static final String JDBC_CATALOG_NAME = "iceberg.jdbc.catalog_name";
    private static final String JDBC_USER_KEY = "jdbc.user";
    private static final String JDBC_PASSWORD_KEY = "jdbc.password";
    private static final String JDBC_INIT_CATALOG_TABLES_KEY = "jdbc.init-catalog-tables";
    private static final String JDBC_SCHEMA_VERSION_KEY = "jdbc.schema-version";
    private static final String JDBC_STRICT_MODE_KEY = "jdbc.strict-mode";

    private IcebergCatalogFactory() {
    }

    /**
     * Builds the COMMON iceberg catalog-property map shared by all five {@code CatalogUtil} flavors,
     * mirroring the legacy {@code AbstractIcebergProperties.initializeCatalog} base: (1) seed from ALL
     * raw props (legacy {@code getOrigProps()} copy-all — arbitrary user/iceberg keys pass through to
     * the SDK; the per-flavor appenders + the connector add the derived keys on top), (2) map
     * {@code warehouse} to {@link CatalogProperties#WAREHOUSE_LOCATION}, (3) add manifest-cache keys,
     * (4) default iceberg-aws's HTTP client to {@code urlconnection}. PURE: depends only on its arguments;
     * {@code metaCacheWeightLimited} is {@code IcebergConnector#hasMetaCacheWeightLimit}. The flavor's
     * {@code catalog-impl} and the {@code type} removal are applied by the caller (the connector / per-flavor
     * path).
     */
    public static Map<String, String> buildBaseCatalogProperties(Map<String, String> props,
            boolean metaCacheWeightLimited) {
        Map<String, String> opts = new HashMap<>(props);
        String warehouse = props.get(CatalogProperties.WAREHOUSE_LOCATION);
        if (StringUtils.isNotBlank(warehouse)) {
            opts.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse);
        }
        appendManifestCacheProperties(props, opts, metaCacheWeightLimited);
        applyDefaultAwsHttpClient(opts);
        return opts;
    }

    /**
     * Defaults iceberg-aws's HTTP client to {@code urlconnection} unless {@code opts} sets one. A blank value counts as
     * unset: iceberg-aws turns an empty type back into its own "apache" default. iceberg-aws's default
     * "apache" client type is Apache5HttpClient since iceberg 1.12, which needs an AWS SDK newer than the one Doris
     * pins (2.29.x, see #58566), so every S3FileIO / Glue / STS client iceberg builds from a map without this key fails
     * with NoClassDefFoundError; url-connection-client ships with that SDK. Every map that ends up building an
     * iceberg AWS client must go through here. The key travels with S3FileIO's properties, so the BE metadata
     * scanner, which rebuilds the FileIO from them, uses the same client.
     */
    static void applyDefaultAwsHttpClient(Map<String, String> opts) {
        if (StringUtils.isBlank(opts.get(HttpClientProperties.CLIENT_TYPE))) {
            opts.put(HttpClientProperties.CLIENT_TYPE, HttpClientProperties.CLIENT_TYPE_URLCONNECTION);
        }
    }

    /**
     * Mirrors legacy {@code AbstractIcebergProperties.addManifestCacheProperties}: pass through any
     * explicitly-set {@code io.manifest.cache.*} keys, then — only when the user did NOT set
     * {@code io.manifest.cache-enabled} directly — derive it to {@code "true"} from the FE meta-cache
     * spec ({@code meta.cache.iceberg.manifest.*}) using the same {@code enable && ttl != 0 &&
     * capacity != 0} rule. Default-disabled (legacy {@code DEFAULT_ICEBERG_MANIFEST_CACHE_ENABLE}).
     * Under a metadata cache weight limit the SDK cache, which keeps up to
     * {@code io.manifest.cache.max-total-bytes} of manifest content per FileIO outside that limit, is not
     * derived but switched off explicitly: an Iceberg REST server's {@code /config} defaults fill in a key the
     * client leaves out. The server's overrides and a table's own config still take precedence.
     */
    private static void appendManifestCacheProperties(Map<String, String> props, Map<String, String> opts,
            boolean metaCacheWeightLimited) {
        boolean hasExplicitEnabled = StringUtils.isNotBlank(props.get(CatalogProperties.IO_MANIFEST_CACHE_ENABLED));
        copyIfPresent(props, opts, CatalogProperties.IO_MANIFEST_CACHE_ENABLED);
        copyIfPresent(props, opts, CatalogProperties.IO_MANIFEST_CACHE_EXPIRATION_INTERVAL_MS);
        copyIfPresent(props, opts, CatalogProperties.IO_MANIFEST_CACHE_MAX_TOTAL_BYTES);
        copyIfPresent(props, opts, CatalogProperties.IO_MANIFEST_CACHE_MAX_CONTENT_LENGTH);
        if (hasExplicitEnabled) {
            return;
        }
        if (metaCacheWeightLimited) {
            opts.put(CatalogProperties.IO_MANIFEST_CACHE_ENABLED, "false");
            return;
        }
        CacheSpec spec = CacheSpec.fromProperties(props,
                IcebergConnector.MANIFEST_CACHE_ENABLE, DEFAULT_MANIFEST_CACHE_ENABLE,
                IcebergConnector.MANIFEST_CACHE_TTL_SECOND, DEFAULT_MANIFEST_CACHE_TTL_SECOND,
                IcebergConnector.MANIFEST_CACHE_CAPACITY, DEFAULT_MANIFEST_CACHE_CAPACITY);
        if (CacheSpec.isCacheEnabled(spec.isEnable(), spec.getTtlSecond(), spec.getCapacity())) {
            opts.put(CatalogProperties.IO_MANIFEST_CACHE_ENABLED, "true");
        }
    }

    private static void copyIfPresent(Map<String, String> props, Map<String, String> opts, String key) {
        String value = props.get(key);
        if (StringUtils.isNotBlank(value)) {
            opts.put(key, value);
        }
    }

    /**
     * Selects the S3-compatible storage whose iceberg S3FileIO config should be emitted, mirroring
     * legacy {@code AbstractIcebergProperties.toFileIOProperties}: prefer the first NON-generic-S3
     * provider (an explicit {@code OSS}/{@code COS}/{@code OBS} choice trumps the generic {@code S3}
     * fallback), else the first S3-compatible storage. The generic-S3 analog of legacy {@code
     * S3Properties} is identified by {@code providerName().equals("S3")} — note OSS/COS/OBS all report
     * {@code FileSystemType.S3}, so the provider NAME (not {@code type()}) is the discriminator. PURE.
     */
    public static Optional<S3CompatibleFileSystemProperties> chooseS3Compatible(
            List<? extends StorageProperties> storages) {
        S3CompatibleFileSystemProperties fallback = null;
        S3CompatibleFileSystemProperties target = null;
        for (StorageProperties sp : storages) {
            if (sp instanceof S3CompatibleFileSystemProperties) {
                S3CompatibleFileSystemProperties s3 = (S3CompatibleFileSystemProperties) sp;
                if (fallback == null) {
                    fallback = s3;
                }
                if (target == null && !"S3".equals(s3.providerName())) {
                    target = s3;
                }
            }
        }
        return Optional.ofNullable(target != null ? target : fallback);
    }

    /**
     * Selects the storage bindings Iceberg should consume together. All non-S3-compatible bindings are
     * preserved, while the S3-compatible family is reduced to the same single binding selected for S3FileIO:
     * a cloud-specific provider such as OSS/COS/OBS wins over the generic S3 fallback. Raw-property routing can
     * legitimately bind both (for legacy parity), but merging both maps would let a later generic S3 binding
     * overwrite the explicit provider's endpoint, credentials, and path-style setting.
     */
    public static List<StorageProperties> selectEffectiveStorages(
            List<? extends StorageProperties> storages) {
        S3CompatibleFileSystemProperties chosenS3 = chooseS3Compatible(storages).orElse(null);
        List<StorageProperties> selected = new ArrayList<>();
        for (StorageProperties storage : storages) {
            if (!(storage instanceof S3CompatibleFileSystemProperties) || storage == chosenS3) {
                selected.add(storage);
            }
        }
        return selected;
    }

    /**
     * Emits the iceberg {@code S3FileIO} catalog properties from the chosen fe-filesystem S3-compatible
     * storage, mirroring legacy {@code AbstractIcebergProperties.toS3FileIOProperties} (D-061): the
     * connector reads the typed {@link S3CompatibleFileSystemProperties} getters and writes the iceberg
     * S3FileIO dialect ({@code s3.*} + {@link AwsClientProperties#CLIENT_REGION}); the assume-role block
     * (the legacy {@code IcebergAwsAssumeRoleProperties} analog) is emitted only for the generic
     * {@code S3} provider (legacy {@code instanceof S3Properties}). Every put is blank-guarded. PURE.
     */
    public static void appendS3FileIOProperties(Map<String, String> opts, S3CompatibleFileSystemProperties s3) {
        putS3FileIODialect(opts, s3);
        if ("S3".equals(s3.providerName())) {
            appendAssumeRoleProperties(opts, s3);
        }
    }

    /**
     * Emits the S3FileIO dialect from the bound fe-filesystem S3 storage when present; otherwise (no bound
     * S3 storage, e.g. a REST catalog with vended credentials and no static AK/SK) still propagates
     * {@code client.region} from the raw catalog properties so S3FileIO does not fall through to the AWS
     * SDK {@code DefaultAwsRegionProviderChain} and fail the write commit with "Unable to load region".
     * Legacy parity with {@code AbstractIcebergProperties.toFileIOProperties}, whose {@code chosen == null}
     * branch supplied the region for exactly the rest/hadoop/jdbc flavors.
     */
    private static void appendS3FileIO(Map<String, String> opts, Map<String, String> props,
            Optional<S3CompatibleFileSystemProperties> chosenS3) {
        if (chosenS3.isPresent()) {
            appendS3FileIOProperties(opts, chosenS3.get());
        } else {
            putIfNotBlank(opts, AwsClientProperties.CLIENT_REGION, resolveS3Region(props));
        }
    }

    /**
     * Resolves the S3 region from the raw catalog props over {@link #S3_REGION_ALIASES} (the fe-core
     * {@code S3Properties} {@code isRegionField} set). Single source of truth for the region-alias fallback,
     * shared by {@link #appendS3FileIO} (the vended-cred S3FileIO branch) and the s3tables region gate
     * ({@code IcebergConnector.resolveS3TablesRegion}). Returns null when no alias is set.
     */
    public static String resolveS3Region(Map<String, String> props) {
        return firstNonBlank(props, S3_REGION_ALIASES);
    }

    /**
     * Emits ONLY the {@code s3.*} + {@link AwsClientProperties#CLIENT_REGION} S3FileIO dialect keys (no
     * credential-type block), shared by {@link #appendS3FileIOProperties} (rest/hadoop/jdbc/glue) and the
     * s3tables emitter. Every put is blank-guarded.
     */
    private static void putS3FileIODialect(Map<String, String> opts, S3CompatibleFileSystemProperties s3) {
        putIfNotBlank(opts, S3FileIOProperties.ENDPOINT, s3.getEndpoint());
        putIfNotBlank(opts, S3FileIOProperties.PATH_STYLE_ACCESS, s3.getUsePathStyle());
        putIfNotBlank(opts, AwsClientProperties.CLIENT_REGION, s3.getRegion());
        putIfNotBlank(opts, S3FileIOProperties.ACCESS_KEY_ID, s3.getAccessKey());
        putIfNotBlank(opts, S3FileIOProperties.SECRET_ACCESS_KEY, s3.getSecretKey());
        putIfNotBlank(opts, S3FileIOProperties.SESSION_TOKEN, s3.getSessionToken());
    }

    /**
     * Emits the s3tables S3FileIO credential block mirroring legacy
     * {@code IcebergAwsClientCredentialsProperties.putS3FileIOCredentialProperties} — the EXPLICIT-wins ladder,
     * which is DISTINCT from the generic {@link #appendS3FileIOProperties} ({@code toS3FileIOProperties}) used by
     * rest/hadoop/jdbc/glue: the {@code s3.*} dialect always, then ONLY the credential-type addition.
     * {@code EXPLICIT} (static AK/SK present) adds NOTHING — the static keys suffice and, per legacy
     * {@code getCredentialType}, EXPLICIT precedes ASSUME_ROLE so a role ARN is ignored when static creds are set.
     * {@code ASSUME_ROLE} (role ARN, no static) adds the assume-role block. {@code PROVIDER_CHAIN} sets
     * {@code client.credentials-provider} to the non-DEFAULT provider class the user selected (F14; DEFAULT ->
     * nothing, SDK default chain). PURE.
     */
    private static void appendS3TablesFileIOProperties(Map<String, String> opts, S3CompatibleFileSystemProperties s3,
            Map<String, String> props) {
        putS3FileIODialect(opts, s3);
        if (s3.hasStaticCredentials()) {
            return;
        }
        if (s3.hasAssumeRole()) {
            appendAssumeRoleProperties(opts, s3);
        } else {
            // F14: PROVIDER_CHAIN — pin the non-DEFAULT provider class (mirrors legacy putCredentialsProvider).
            putIfNotBlank(opts, AwsClientProperties.CLIENT_CREDENTIALS_PROVIDER,
                    AwsCredentialsProviderModes.classNameFor(props, AwsCredentialsProviderModes.S3_MODE_KEYS));
        }
    }

    /**
     * Mirrors legacy {@code IcebergAwsAssumeRoleProperties.putAssumeRoleProperties}: no-op unless the
     * role ARN is set; otherwise wires {@link AssumeRoleAwsClientFactory} + the {@code aws.region} alias
     * and {@code client.assume-role.*} keys (external-id only when present).
     */
    private static void appendAssumeRoleProperties(Map<String, String> opts, S3CompatibleFileSystemProperties s3) {
        if (StringUtils.isBlank(s3.getRoleArn())) {
            return;
        }
        opts.put(AwsProperties.CLIENT_FACTORY, AssumeRoleAwsClientFactory.class.getName());
        opts.put("aws.region", s3.getRegion());
        opts.put(AwsProperties.CLIENT_ASSUME_ROLE_REGION, s3.getRegion());
        opts.put(AwsProperties.CLIENT_ASSUME_ROLE_ARN, s3.getRoleArn());
        if (StringUtils.isNotBlank(s3.getExternalId())) {
            opts.put(AwsProperties.CLIENT_ASSUME_ROLE_EXTERNAL_ID, s3.getExternalId());
        }
    }

    private static void putIfNotBlank(Map<String, String> opts, String key, String value) {
        if (StringUtils.isNotBlank(value)) {
            opts.put(key, value);
        }
    }

    /**
     * Resolve the Iceberg catalog implementation class name from the catalog type string. PURE:
     * depends only on {@code catalogType}. Lifted verbatim from the former
     * {@code IcebergConnector.resolveCatalogImpl}.
     */
    public static String resolveCatalogImpl(String catalogType) {
        if (catalogType == null) {
            throw new DorisConnectorException(
                    "Missing '" + IcebergCatalogProperties.ICEBERG_CATALOG_TYPE + "' property");
        }
        switch (catalogType.toLowerCase(Locale.ROOT)) {
            case IcebergCatalogProperties.TYPE_REST:
                return "org.apache.iceberg.rest.RESTCatalog";
            case IcebergCatalogProperties.TYPE_HMS:
                return DorisHiveCatalog.class.getName();
            case IcebergCatalogProperties.TYPE_GLUE:
                return "org.apache.iceberg.aws.glue.GlueCatalog";
            case IcebergCatalogProperties.TYPE_DLF:
                return "org.apache.doris.connector.iceberg.dlf.DLFCatalog";
            case IcebergCatalogProperties.TYPE_HADOOP:
                return "org.apache.iceberg.hadoop.HadoopCatalog";
            case IcebergCatalogProperties.TYPE_JDBC:
                return "org.apache.iceberg.jdbc.JdbcCatalog";
            case IcebergCatalogProperties.TYPE_S3_TABLES:
                return "software.amazon.s3tables.iceberg.S3TablesCatalog";
            default:
                throw new DorisConnectorException(
                        "Unknown " + IcebergCatalogProperties.ICEBERG_CATALOG_TYPE + ": " + catalogType
                                + ". Supported types: rest, hms, glue, dlf, hadoop, jdbc, s3tables");
        }
    }

    /**
     * Assembles the full iceberg catalog OPTIONS map for one of the five {@code CatalogUtil}-built flavors
     * (rest / hms / glue / hadoop / jdbc), mirroring the legacy fe-core
     * {@code AbstractIcebergProperties.initializeCatalog} base + each {@code Iceberg*MetaStoreProperties#initCatalog}:
     * the common base (copy-all + warehouse + manifest cache), the flavor's {@code catalog-impl}, the
     * per-flavor derivations, the S3FileIO dialect (for rest/hadoop/jdbc; glue emits its own), the jdbc
     * {@code catalog_name} positional removal, and finally the removal of the {@code type} key (the iceberg SDK
     * forbids both {@code type} and {@code catalog-impl}). PURE: a function of {@code props} + {@code chosenS3} +
     * {@code metaCacheWeightLimited} (see {@link #buildBaseCatalogProperties}).
     *
     * <p>The metastore connection (HMS {@code HiveConf}) and storage {@code Configuration} are SEPARATE sinks
     * built by the connector ({@link #assembleHiveConf} / {@link #buildHadoopConfiguration}); they are not part
     * of this options map. {@code s3tables} is bespoke and falls through to the base +
     * impl only here (the existing skeleton behavior), so this method covers exactly the five SDK-built flavors.
     */
    public static Map<String, String> buildCatalogProperties(IcebergCatalogProperties catalogProps,
            Optional<S3CompatibleFileSystemProperties> chosenS3, boolean metaCacheWeightLimited) {
        Map<String, String> props = catalogProps.getRaw();
        // Replayed catalogs bypass statement validation; check before credential JSON reaches the SDK.
        IcebergGoogleCredentialValidator.validate(props);
        String flavor = catalogProps.getFlavor();
        Map<String, String> opts = buildBaseCatalogProperties(props, metaCacheWeightLimited);
        opts.put(CatalogProperties.CATALOG_IMPL, resolveCatalogImpl(flavor));
        switch (flavor) {
            case IcebergCatalogProperties.TYPE_REST:
                // Bound directly rather than through MetaStoreProviders: the flavor is already decided here, and
                // this class stays a PURE offline-testable function (a ServiceLoader lookup is neither).
                appendRestProperties(opts, IcebergRestMetaStoreProperties.of(props), props, chosenS3);
                appendS3FileIO(opts, props, chosenS3);
                break;
            case IcebergCatalogProperties.TYPE_GLUE:
                // glue emits its OWN s3.* (unconditional) + glue-client creds; it does NOT use the base
                // S3FileIO path (legacy IcebergGlueMetaStoreProperties ignores storagePropertiesList).
                appendGlueProperties(opts, IcebergGlueMetaStoreProperties.of(props), chosenS3);
                break;
            case IcebergCatalogProperties.TYPE_JDBC:
                appendJdbcProperties(opts, IcebergJdbcMetaStoreProperties.of(props));
                appendS3FileIO(opts, props, chosenS3);
                // iceberg.jdbc.catalog_name is the positional catalog NAME (see resolveCatalogName); legacy
                // removes it from the options map before building.
                opts.remove(JDBC_CATALOG_NAME);
                break;
            case IcebergCatalogProperties.TYPE_HMS:
                // No S3FileIO options: legacy iceberg HMS does not call toFileIOProperties; object-store access
                // rides the HiveConf (fs.s3a.* from storage), built by the connector via assembleHiveConf.
                break;
            case IcebergCatalogProperties.TYPE_HADOOP:
                appendS3FileIO(opts, props, chosenS3);
                break;
            default:
                // s3tables: bespoke instantiation. Preserve the skeleton's base+impl routing.
                break;
        }
        chosenS3.ifPresent(storage -> storage.toBackendProperties().ifPresent(backend -> {
            Optional<GcsAuth> auth = GcsAuthResolver.resolve(backend.toMap());
            // Keep explicit FileIO choices. The plugin bundles iceberg-gcp, so upstream ResolvingFileIO
            // routes gs to GCSFileIO whenever that class is loadable - independently of which GCS
            // credential mode is configured - and drops the fs.gs.* / fs.s3a.* configuration Doris
            // builds for GCS. Native ADC / COMPUTE_ENGINE bindings always get the pin (they emit the
            // S3FileIO dialect below). HMAC and anonymous bindings get it only on REST, the one flavor
            // whose SDK default is ResolvingFileIO; hms / hadoop / jdbc default to HadoopFileIO and glue
            // to S3FileIO, and HMS emits no S3FileIO options, so the pin would send its s3/s3a paths to
            // an unconfigured S3FileIO.
            auth.filter(gcsAuth -> gcsAuth.getNativeCredential().isPresent()
                            || IcebergCatalogProperties.TYPE_REST.equals(flavor))
                    .ifPresent(ignored -> opts.putIfAbsent(CatalogProperties.FILE_IO_IMPL,
                            NativeGcsResolvingFileIO.class.getName()));
            if (auth.filter(GcsAuth::isAnonymous).isPresent()) {
                // Glue and REST metadata can require AWS authentication even when GCS objects are public.
                opts.put(S3FileIOProperties.CLIENT_FACTORY, AnonymousS3FileIOAwsClientFactory.class.getName());
            }
            auth.flatMap(GcsAuth::getNativeCredential).ifPresent(credential -> {
                // HadoopCatalog resolves its namespace filesystem independently of S3FileIO.
                // Native GCS credentials configure fs.gs.*, so compatibility warehouse schemes
                // must select that same filesystem before HadoopCatalog initializes.
                String warehouse = opts.get(CatalogProperties.WAREHOUSE_LOCATION);
                if (IcebergCatalogProperties.TYPE_HADOOP.equals(flavor) && warehouse != null) {
                    if (warehouse.regionMatches(true, 0, "s3://", 0, 5)) {
                        opts.put(CatalogProperties.WAREHOUSE_LOCATION, "gs://" + warehouse.substring(5));
                    } else if (warehouse.regionMatches(true, 0, "s3a://", 0, 6)) {
                        opts.put(CatalogProperties.WAREHOUSE_LOCATION, "gs://" + warehouse.substring(6));
                    }
                }
                // Glue already emitted the object-store settings. Its shared client.region belongs
                // to the metadata client; the GCP FileIO factory resolves its own storage region.
                if (!IcebergCatalogProperties.TYPE_GLUE.equals(flavor)) {
                    putS3FileIODialect(opts, storage);
                }
                opts.put("provider", "GCP");
                opts.put(GcpCredential.CREDENTIAL_PROVIDER_TYPE, credential.getCredentialProviderType().name());
                putIfNotBlank(opts, GcpCredential.IMPERSONATION_SERVICE_ACCOUNT,
                        credential.getImpersonationServiceAccount());
                // S3 aliases use the GCP client factory; gs/HDFS stay on HadoopFileIO (pinned above)
                // with the native fs.gs.* configuration emitted here.
                opts.put(S3FileIOProperties.CLIENT_FACTORY, GcpS3FileIOAwsClientFactory.class.getName());
            });
        }));
        if (IcebergCatalogProperties.TYPE_REST.equals(flavor) && hasRawGcsHadoopProperties(props)) {
            // A REST catalog configured only through raw fs.gs.* keys (opaque warehouse, no typed GCS binding)
            // binds no storage above. Before iceberg-gcp was bundled, ResolvingFileIO could not load GCSFileIO
            // and fell back to HadoopFileIO, which honors those keys (buildHadoopConfiguration). Keep that
            // routing so gs:// does not silently switch to GCSFileIO with ADC. Explicit FileIO choices win.
            opts.putIfAbsent(CatalogProperties.FILE_IO_IMPL, NativeGcsResolvingFileIO.class.getName());
        }
        // The iceberg SDK forbids both "type" and "catalog-impl"; legacy buildIcebergCatalog removes "type".
        opts.remove(CatalogUtil.ICEBERG_CATALOG_TYPE);
        return opts;
    }

    static void preserveHadoopGcsFileIO(IcebergCatalogProperties catalogProps,
            Map<String, String> options, Configuration conf) {
        boolean rest = IcebergCatalogProperties.TYPE_REST.equals(catalogProps.getFlavor());
        String ioImpl = options.get(CatalogProperties.FILE_IO_IMPL);
        if (!ResolvingFileIO.class.getName().equals(ioImpl) && !(rest && ioImpl == null)) {
            return;
        }
        if (rest) {
            // Generic resolvers must validate table-load credentials, which arrive after catalog initialization.
            options.put(CatalogProperties.FILE_IO_IMPL, NativeGcsResolvingFileIO.class.getName());
            return;
        }
        // Effective configuration includes XML resources absent from the raw catalog map. An explicit
        // generic resolver must consume that configured identity rather than silently switching to ADC.
        for (Map.Entry<String, String> entry : conf) {
            if (entry.getKey().startsWith("fs.gs.")) {
                options.put(CatalogProperties.FILE_IO_IMPL, NativeGcsResolvingFileIO.class.getName());
                return;
            }
        }
    }

    static boolean usesStockHadoopFileIO(Map<String, String> props) {
        String flavor = props.getOrDefault(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, "").trim();
        if (!IcebergCatalogProperties.TYPE_HADOOP.equalsIgnoreCase(flavor)
                || GcsEndpointProperties.guessIsGcs(props)
                || "true".equalsIgnoreCase(props.get("fs.gcs.support")) || hasRawGcsHadoopProperties(props)) {
            return false;
        }
        // Stock HadoopCatalog/HadoopFileIO has no Google JSON consumer. Overrides remain conservatively checked.
        return props.keySet().stream().noneMatch(key -> key.equals(CatalogProperties.FILE_IO_IMPL)
                || key.endsWith(".io-impl") || key.endsWith(".impl") || key.endsWith(".resources")
                || key.equals("client.factory") || key.equals(S3FileIOProperties.CLIENT_FACTORY)
                || key.equals("client.credentials-provider") || key.startsWith("gcs.")
                || (key.startsWith("client.credentials-provider.")
                && !key.equals("client.credentials-provider.gcp.auth.credentials-json")));
    }

    private static boolean hasRawGcsHadoopProperties(Map<String, String> props) {
        return props.keySet().stream().anyMatch(key -> key.startsWith("fs.gs."));
    }

    /**
     * Assembles the iceberg catalog OPTIONS map for the BESPOKE {@code s3tables} flavor, mirroring the legacy
     * fe-core {@code AbstractIcebergProperties.initializeCatalog} base + {@code IcebergS3TablesMetaStoreProperties}
     * {@code buildS3CatalogProperties}: the common base (copy-all + warehouse=table-bucket ARN + manifest cache)
     * plus the {@code S3FileIO} dialect ({@code client.region} + {@code s3.*}) and the EXPLICIT-wins credential
     * block ({@link #appendS3TablesFileIOProperties}) — which, unlike the generic rest/hadoop/jdbc FileIO path,
     * suppresses the assume-role keys when static AK/SK are present (legacy {@code putS3FileIOCredentialProperties}
     * returns early for EXPLICIT). PURE: a function of {@code props} + {@code chosenS3} +
     * {@code metaCacheWeightLimited} (see {@link #buildBaseCatalogProperties}).
     *
     * <p>Unlike {@link #buildCatalogProperties}, this does NOT add a {@code catalog-impl} and does NOT remove the
     * {@code type} key: s3tables is built by the connector via {@code new S3TablesCatalog().initialize(name, opts,
     * client)} (the 3-arg path), NOT by {@code CatalogUtil.buildIcebergCatalog}, so neither the catalog-impl nor
     * the type-exclusion the SDK demands of the {@code CatalogUtil} path applies. The only hard requirement of the
     * 3-arg initialize is a non-blank {@code warehouse} (the table-bucket ARN), carried here by the base copy-all.
     * The control-plane {@code S3TablesClient} (region + credentials + endpoint + http) is built LIVE by the
     * connector ({@code IcebergConnector.buildS3TablesClient}); it is not part of this pure options map.
     */
    public static Map<String, String> buildS3TablesCatalogProperties(IcebergCatalogProperties catalogProps,
            Optional<S3CompatibleFileSystemProperties> chosenS3, boolean metaCacheWeightLimited) {
        Map<String, String> props = catalogProps.getRaw();
        Map<String, String> opts = buildBaseCatalogProperties(props, metaCacheWeightLimited);
        if (chosenS3.isPresent()) {
            appendS3TablesFileIOProperties(opts, chosenS3.get(), props);
        } else {
            // No bound S3 storage (e.g. an EC2 instance-profile s3tables catalog: region + warehouse ARN, no
            // static creds): still propagate client.region from the raw props so the data-plane S3FileIO honors
            // an explicit s3.region rather than only IMDS / DefaultAwsRegionProviderChain (mirrors the vended-
            // cred branch in appendS3FileIO). Credentials are left to the SDK default chain (none are bound).
            putIfNotBlank(opts, AwsClientProperties.CLIENT_REGION, resolveS3Region(props));
        }
        return opts;
    }

    /**
     * Resolves the catalog NAME to pass to {@code CatalogUtil.buildIcebergCatalog}. For the jdbc flavor this is
     * the required {@code iceberg.jdbc.catalog_name} (legacy passes it as the positional {@code catalogName} arg,
     * overriding the Doris catalog name); every other flavor uses {@code defaultName} (the Doris catalog name).
     */
    public static String resolveCatalogName(IcebergCatalogProperties catalogProps, String defaultName) {
        if (IcebergCatalogProperties.TYPE_JDBC.equals(catalogProps.getFlavor())) {
            String name = IcebergJdbcMetaStoreProperties.of(catalogProps.getRaw()).getJdbcCatalogName();
            if (StringUtils.isBlank(name)) {
                throw new DorisConnectorException(
                        JDBC_CATALOG_NAME + " is required for an iceberg jdbc catalog");
            }
            return name;
        }
        return defaultName;
    }

    // ---------------------------------------------------------------------
    // REST appender (mirror IcebergRestProperties.initIcebergRestCatalogProperties)
    // ---------------------------------------------------------------------

    /**
     * Mirrors legacy {@code IcebergRestProperties}: core ({@code uri} always, default empty), optional
     * ({@code prefix} / vended-credentials header / the two effectively-always timeouts), oauth2, and the glue
     * sigv4 signing block (with credentials sourced from the chosen S3 store for managed signing names, else
     * from the {@code iceberg.rest.*} aliases). PURE.
     *
     * <p>Every {@code iceberg.rest.*} value is read off the BOUND {@code rest} holder, which declares the alias
     * set once. {@code props} is still needed for the credential-provider mode, whose alias set spans the
     * s3/glue/rest namespaces and so belongs to no single flavor.
     */
    public static void appendRestProperties(Map<String, String> opts, IcebergRestMetaStoreProperties rest,
            Map<String, String> props, Optional<S3CompatibleFileSystemProperties> chosenS3) {
        // Core: uri is put UNCONDITIONALLY (legacy field default ""), alias priority iceberg.rest.uri > uri.
        opts.put(CatalogProperties.URI, rest.getUri());
        // Optional.
        putIfNotBlank(opts, REST_PREFIX_KEY, rest.getPrefix());
        if (rest.isVendedCredentialsEnabled()) {
            opts.put(REST_VENDED_CREDENTIALS_HEADER,
                    REST_VENDED_CREDENTIALS_VALUE);
        }
        // Timeouts: legacy fields default non-blank, so they are effectively always emitted.
        opts.put(REST_CONNECTION_TIMEOUT_MS_KEY, rest.getConnectionTimeoutMs());
        opts.put(REST_SOCKET_TIMEOUT_MS_KEY, rest.getSocketTimeoutMs());
        putIfNotBlank(opts, CatalogProperties.FILE_IO_IMPL, rest.getIoImpl());
        putIfNotBlank(opts, REST_GOOGLE_USER_PROJECT_HEADER, rest.getGoogleUserProject());
        appendRestOAuth2Properties(opts, rest);
        appendRestGoogleProperties(opts, rest);
        appendRestSigningProperties(opts, rest, props, chosenS3);
    }

    private static void appendRestGoogleProperties(Map<String, String> opts, IcebergRestMetaStoreProperties rest) {
        if (!SECURITY_TYPE_GOOGLE.equalsIgnoreCase(rest.getSecurityType())) {
            return;
        }
        opts.put(AuthProperties.AUTH_TYPE, AuthProperties.AUTH_MANAGER_IMPL_GOOGLE);
    }

    static boolean usesTypedRestOauthEndpoint(String securityType, String credential, String endpoint) {
        // Admission and option assembly must agree on when the typed endpoint overwrites the SDK alias.
        return SECURITY_TYPE_OAUTH2.equalsIgnoreCase(securityType)
                && StringUtils.isNotBlank(credential) && StringUtils.isNotBlank(endpoint);
    }

    private static void appendRestOAuth2Properties(Map<String, String> opts, IcebergRestMetaStoreProperties rest) {
        if (!SECURITY_TYPE_OAUTH2.equalsIgnoreCase(rest.getSecurityType())) {
            return;
        }
        String credential = rest.getOauth2Credential();
        if (StringUtils.isNotBlank(credential)) {
            // Client Credentials Flow.
            opts.put(OAuth2Properties.CREDENTIAL, credential);
            if (usesTypedRestOauthEndpoint(rest.getSecurityType(), credential, rest.getOauth2ServerUri())) {
                opts.put(OAuth2Properties.OAUTH2_SERVER_URI, rest.getOauth2ServerUri());
            }
            putIfNotBlank(opts, OAuth2Properties.SCOPE, rest.getOauth2Scope());
            // The holder cannot name the SDK's own default (it stays SDK-free), so it reports blank instead.
            String tokenRefreshEnabled = rest.getOauth2TokenRefreshEnabled();
            opts.put(OAuth2Properties.TOKEN_REFRESH_ENABLED, StringUtils.isNotBlank(tokenRefreshEnabled)
                    ? tokenRefreshEnabled : String.valueOf(OAuth2Properties.TOKEN_REFRESH_ENABLED_DEFAULT));
        } else {
            // Pre-configured Token Flow (validation guarantees a token here when credential is absent).
            opts.put(OAuth2Properties.TOKEN, nullToEmpty(rest.getOauth2Token()));
        }
    }

    private static void appendRestSigningProperties(Map<String, String> opts, IcebergRestMetaStoreProperties rest,
            Map<String, String> props, Optional<S3CompatibleFileSystemProperties> chosenS3) {
        String signingName = rest.getSigningName();
        if (StringUtils.isBlank(signingName)) {
            return;
        }
        // signing-name is case-sensitive; do not lower-case it.
        opts.put(REST_SIGNING_NAME_KEY, signingName);
        opts.put(REST_SIGV4_ENABLED_KEY, rest.getSigV4Enabled());
        opts.put(REST_SIGNING_REGION_KEY, rest.getSigningRegion());
        if (rest.usesS3CredentialsForRestSigning()) {
            // glue/s3tables/osstables: credentials come from the chosen S3-compatible store, switching on its type
            // (legacy getCredentialType precedence: EXPLICIT before ASSUME_ROLE before PROVIDER_CHAIN).
            if (chosenS3.isPresent()) {
                S3CompatibleFileSystemProperties s3 = chosenS3.get();
                if (s3.hasStaticCredentials()) {
                    putRestExplicitCredentials(opts, s3.getAccessKey(), s3.getSecretKey(), s3.getSessionToken());
                } else if (s3.hasAssumeRole()) {
                    appendAssumeRoleProperties(opts, s3);
                } else {
                    // F14: PROVIDER_CHAIN — pin the non-DEFAULT provider class the user selected via
                    // s3.credentials_provider_type (mirrors legacy putCredentialsProvider). DEFAULT/blank ->
                    // null -> nothing emitted (SDK default chain, the common case).
                    putIfNotBlank(opts, AwsClientProperties.CLIENT_CREDENTIALS_PROVIDER,
                            AwsCredentialsProviderModes.classNameFor(props, AwsCredentialsProviderModes.S3_MODE_KEYS));
                }
            }
        } else {
            // other signing-name: explicit iceberg.rest.* credentials, else the non-DEFAULT provider chain (F14).
            String restAccessKey = rest.getAccessKeyId();
            String restSecretKey = rest.getSecretAccessKey();
            if (StringUtils.isNotBlank(restAccessKey) && StringUtils.isNotBlank(restSecretKey)) {
                putRestExplicitCredentials(opts, restAccessKey, restSecretKey, rest.getSessionToken());
            } else {
                putIfNotBlank(opts, AwsClientProperties.CLIENT_CREDENTIALS_PROVIDER,
                        AwsCredentialsProviderModes.classNameForMode(rest.getCredentialsProviderType()));
            }
        }
    }

    /** Mirrors legacy {@code putExplicitRestCredentials}: emit rest.* creds only when AK and SK are both set. */
    private static void putRestExplicitCredentials(Map<String, String> opts, String accessKey, String secretKey,
            String sessionToken) {
        if (StringUtils.isBlank(accessKey) || StringUtils.isBlank(secretKey)) {
            return;
        }
        opts.put(AwsProperties.REST_ACCESS_KEY_ID, accessKey);
        opts.put(AwsProperties.REST_SECRET_ACCESS_KEY, secretKey);
        putIfNotBlank(opts, AwsProperties.REST_SESSION_TOKEN, sessionToken);
    }

    // ---------------------------------------------------------------------
    // GLUE appender (mirror IcebergGlueMetaStoreProperties.initCatalog)
    // ---------------------------------------------------------------------

    /**
     * Mirrors legacy {@code IcebergGlueMetaStoreProperties}: the 5 {@code s3.*} FileIO keys emitted
     * UNCONDITIONALLY from the chosen S3 store (legacy plain puts allow empty strings), {@code glue.endpoint},
     * exactly one credential branch (AK/SK provider OR assume-role), {@code client.region} (always, with the
     * endpoint-regex / us-east-1 fallback), and a {@code putIfAbsent} warehouse placeholder. {@code conf=null}.
     * PURE. NOTE (D-061): the s3.* values come from the fe-filesystem typed store, not legacy's
     * {@code S3Properties.of(origProps)}; for a glue catalog whose creds were supplied ONLY via {@code glue.*}
     * aliases (which fe-filesystem does not read into the S3 store) the s3.* FileIO creds may be absent — a
     * UT-invisible edge handled at the P6.6 docker gate (the glue-client creds below still come from glue.*).
     */
    public static void appendGlueProperties(Map<String, String> opts, IcebergGlueMetaStoreProperties glue,
            Optional<S3CompatibleFileSystemProperties> chosenS3) {
        chosenS3.ifPresent(s3 -> {
            opts.put(S3FileIOProperties.ACCESS_KEY_ID, nullToEmpty(s3.getAccessKey()));
            opts.put(S3FileIOProperties.SECRET_ACCESS_KEY, nullToEmpty(s3.getSecretKey()));
            opts.put(S3FileIOProperties.ENDPOINT, nullToEmpty(s3.getEndpoint()));
            opts.put(S3FileIOProperties.PATH_STYLE_ACCESS, nullToEmpty(s3.getUsePathStyle()));
            opts.put(S3FileIOProperties.SESSION_TOKEN, nullToEmpty(s3.getSessionToken()));
        });
        String glueEndpoint = glue.getGlueEndpoint();
        putIfNotBlank(opts, AwsProperties.GLUE_CATALOG_ENDPOINT, glueEndpoint);
        String glueRegion = resolveGlueRegion(glue.getGlueRegion(), glueEndpoint);
        String glueAccessKey = glue.getGlueAccessKey();
        String glueSecretKey = glue.getGlueSecretKey();
        if (StringUtils.isNotBlank(glueAccessKey) && StringUtils.isNotBlank(glueSecretKey)) {
            opts.put(GLUE_CREDENTIALS_PROVIDER_KEY,
                    GLUE_CREDENTIALS_PROVIDER_2X);
            opts.put(GLUE_CREDENTIALS_PROVIDER_ACCESS_KEY, glueAccessKey);
            opts.put(GLUE_CREDENTIALS_PROVIDER_SECRET_KEY, glueSecretKey);
            putIfNotBlank(opts, GLUE_CREDENTIALS_PROVIDER_SESSION_TOKEN,
                    glue.getGlueSessionToken());
        } else {
            String glueIamRole = glue.getGlueIamRole();
            if (StringUtils.isNotBlank(glueIamRole)) {
                opts.put(AwsProperties.CLIENT_FACTORY, AssumeRoleAwsClientFactory.class.getName());
                opts.put(AWS_REGION_KEY, glueRegion);
                opts.put(AwsProperties.CLIENT_ASSUME_ROLE_ARN, glueIamRole);
                opts.put(AwsProperties.CLIENT_ASSUME_ROLE_REGION, glueRegion);
                putIfNotBlank(opts, AwsProperties.CLIENT_ASSUME_ROLE_EXTERNAL_ID, glue.getGlueExternalId());
            }
        }
        opts.put(AwsClientProperties.CLIENT_REGION, glueRegion);
        opts.putIfAbsent(CatalogProperties.WAREHOUSE_LOCATION, GLUE_CHECKED_WAREHOUSE);
    }

    /**
     * Mirrors legacy {@code AWSGlueMetaStoreBaseProperties.checkAndInit} region resolution: an explicit
     * glue.region / aws.region / aws.glue.region wins; else extract from the endpoint host; else us-east-1.
     */
    private static String resolveGlueRegion(String region, String glueEndpoint) {
        if (StringUtils.isNotBlank(region)) {
            return region;
        }
        if (StringUtils.isNotBlank(glueEndpoint)) {
            Matcher matcher = GLUE_ENDPOINT_PATTERN.matcher(glueEndpoint.toLowerCase(Locale.ROOT));
            if (matcher.matches() && StringUtils.isNotBlank(matcher.group(1))) {
                return matcher.group(1);
            }
        }
        return GLUE_DEFAULT_REGION;
    }

    // ---------------------------------------------------------------------
    // JDBC appender (mirror IcebergJdbcMetaStoreProperties.initIcebergJdbcCatalogProperties)
    // ---------------------------------------------------------------------

    /**
     * Mirrors legacy {@code IcebergJdbcMetaStoreProperties}: {@code uri} (alias priority {@code uri} >
     * {@code iceberg.jdbc.uri}, required), the five dotted {@code jdbc.*} keys added only-if-non-blank from
     * their {@code iceberg.jdbc.*} aliases. The raw {@code jdbc.*} passthrough legacy performs is already
     * covered by the base copy-all ({@link #buildBaseCatalogProperties} seeds the map from all props), so it is
     * not repeated here. The {@code catalog_name} positional removal + driver registration are handled by the
     * connector. PURE.
     */
    public static void appendJdbcProperties(Map<String, String> opts, IcebergJdbcMetaStoreProperties jdbc) {
        opts.put(CatalogProperties.URI, jdbc.getUri());
        putIfNotBlank(opts, JDBC_USER_KEY, jdbc.getUser());
        putIfNotBlank(opts, JDBC_PASSWORD_KEY, jdbc.getPassword());
        putIfNotBlank(opts, JDBC_INIT_CATALOG_TABLES_KEY, jdbc.getInitCatalogTables());
        putIfNotBlank(opts, JDBC_SCHEMA_VERSION_KEY, jdbc.getSchemaVersion());
        putIfNotBlank(opts, JDBC_STRICT_MODE_KEY, jdbc.getStrictMode());
    }

    // ---------------------------------------------------------------------
    // Storage Configuration / HiveConf builders (mirror PaimonCatalogFactory)
    // ---------------------------------------------------------------------

    /**
     * Builds the storage Hadoop {@link Configuration} for the rest/hadoop/jdbc flavors, mirroring legacy
     * {@code new Configuration()} + each storage {@code getHadoopStorageConfig()}: the pre-computed canonical
     * object-store/HDFS config ({@code storageHadoopConfig}, from fe-filesystem's
     * {@code toHadoopConfigurationMap()}) plus the raw {@code fs.}/{@code dfs.}/{@code hadoop.} passthrough for
     * inline user keys. The conf classloader is pinned to the plugin loader so Hadoop's
     * {@code fs.<scheme>.impl} resolution stays in one loader (FIX-PAIMON-HADOOP-CLASSLOADER parity). PURE.
     */
    public static Configuration buildHadoopConfiguration(Map<String, String> props,
            Map<String, String> storageHadoopConfig) {
        Configuration conf = new Configuration();
        conf.setClassLoader(IcebergCatalogFactory.class.getClassLoader());
        storageHadoopConfig.forEach(conf::set);
        props.forEach((key, value) -> {
            if (key.startsWith("fs.") || key.startsWith("dfs.") || key.startsWith("hadoop.")) {
                conf.set(key, value);
            }
        });
        return conf;
    }

    /**
     * Assembles the {@link HiveConf} for the hms flavor, mirroring {@code PaimonCatalogFactory.assembleHiveConf}:
     * seed the optional external hive-site.xml named by {@code hive.conf.resources} first, then layer the
     * metastore-spi {@code toHiveConfOverrides} on top. Overrides still win: {@code set()} values live in the
     * {@link org.apache.hadoop.conf.Configuration} overlay, which is applied after every {@code addResource}.
     * The conf classloader is pinned to the plugin loader (HiveMetaStoreClient filter-hook resolution parity).
     */
    public static HiveConf assembleHiveConf(String confResources, Map<String, String> overrides) {
        HiveConf hiveConf = new HiveConf();
        hiveConf.setClassLoader(IcebergCatalogFactory.class.getClassLoader());
        addConfResources(hiveConf, confResources);
        overrides.forEach(hiveConf::set);
        return hiveConf;
    }

    /** Builds the plugin-local Hadoop configuration consumed by the DLF metastore client. */
    public static Configuration buildDlfConfiguration(Map<String, String> dlfCatalogConf) {
        return buildDlfConfiguration("", dlfCatalogConf);
    }

    static Configuration buildDlfConfiguration(String confResources, Map<String, String> dlfCatalogConf) {
        Configuration conf = StringUtils.isBlank(confResources)
                ? new Configuration() : assembleHiveConf(confResources, Map.of());
        conf.setClassLoader(IcebergCatalogFactory.class.getClassLoader());
        dlfCatalogConf.forEach(conf::set);
        conf.set("hive.metastore.type", "dlf");
        conf.set("type", "hms");
        return conf;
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
     * ~881 hive defaults computed from the ENGINE's hive version on top of this plugin's own HiveConf.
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

    // ---------------------------------------------------------------------
    // Pure helpers
    // ---------------------------------------------------------------------

    /**
     * Returns the first non-blank value among the given keys (alias priority), or {@code null} if none set.
     * The metastore keys are read off their bound holders instead; the sole remaining caller is the S3 region
     * scan, whose alias set belongs to the storage keys rather than to any one metastore flavor.
     */
    private static String firstNonBlank(Map<String, String> props, String... keys) {
        for (String key : keys) {
            String value = props.get(key);
            if (StringUtils.isNotBlank(value)) {
                return value;
            }
        }
        return null;
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }
}
