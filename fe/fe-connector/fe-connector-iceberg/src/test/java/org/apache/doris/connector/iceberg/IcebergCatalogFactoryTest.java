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

import org.apache.doris.connector.metastore.iceberg.glue.IcebergGlueMetaStoreProperties;
import org.apache.doris.connector.metastore.iceberg.jdbc.IcebergJdbcMetaStoreProperties;
import org.apache.doris.connector.metastore.iceberg.rest.IcebergRestMetaStoreProperties;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.filesystem.gcs.GcsFileSystemProperties;
import org.apache.doris.filesystem.properties.S3CompatibleFileSystemProperties;
import org.apache.doris.filesystem.properties.StorageProperties;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.HttpClientProperties;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.aws.s3.S3InputFile;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.hadoop.HadoopInputFile;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.NativeGcsResolvingFileIO;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider;
import software.amazon.awssdk.auth.credentials.WebIdentityTokenFileCredentialsProvider;
import software.amazon.awssdk.services.s3.S3Client;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Unit tests for {@link IcebergCatalogFactory}, the pure flavor-resolution core. Mirrors the role
 * of {@code PaimonCatalogFactoryTest}: every method is a pure transform over plain Maps / Strings
 * (no env, no clock, no live catalog), so the tests are entirely offline. No Mockito.
 *
 * <p>P6.1 baseline: the per-flavor catalog-impl class names MUST mirror the legacy fe-core
 * {@code IcebergConnector.resolveCatalogImpl} switch. Here we pin the impl-name routing the current
 * production code performs.
 */
public class IcebergCatalogFactoryTest {

    @Test
    public void stockHdfsOptionsSelectHadoopWithoutAGoogleFileIO() {
        Map<String, String> raw = props("iceberg.catalog.type", "hadoop",
                "warehouse", "hdfs://namenode.example.com:8020/lake",
                "gcp.auth.credentials-json", "{\"type\":\"service_account\","
                        + "\"token_uri\":\"https://auth.example.com/token\"}");
        Map<String, String> options = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(raw), Optional.empty(), false);
        Assertions.assertEquals("org.apache.iceberg.hadoop.HadoopCatalog", options.get("catalog-impl"));
        Assertions.assertNull(options.get("io-impl"));
        Assertions.assertTrue(IcebergCatalogFactory.usesStockHadoopFileIO(raw));
        raw.put("io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO");
        Assertions.assertFalse(IcebergCatalogFactory.usesStockHadoopFileIO(raw));
        options = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(raw), Optional.empty(), false);
        Assertions.assertEquals("org.apache.iceberg.gcp.gcs.GCSFileIO", options.get("io-impl"));
    }

    private static Map<String, String> props(String... kv) {
        Map<String, String> m = new HashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(kv[i], kv[i + 1]);
        }
        return m;
    }

    /**
     * Binds the raw map the way {@code buildCatalogProperties} does before calling the rest appender, so these
     * tests keep expressing their input as the properties a user writes.
     */
    private static void appendRest(Map<String, String> opts, Map<String, String> raw,
            Optional<S3CompatibleFileSystemProperties> chosenS3) {
        IcebergCatalogFactory.appendRestProperties(opts, IcebergRestMetaStoreProperties.of(raw), raw, chosenS3);
    }

    /** Same, for the glue appender. */
    private static void appendGlue(Map<String, String> opts, Map<String, String> raw,
            Optional<S3CompatibleFileSystemProperties> chosenS3) {
        IcebergCatalogFactory.appendGlueProperties(opts, IcebergGlueMetaStoreProperties.of(raw), chosenS3);
    }

    /** Same, for the jdbc appender. */
    private static void appendJdbc(Map<String, String> opts, Map<String, String> raw) {
        IcebergCatalogFactory.appendJdbcProperties(opts, IcebergJdbcMetaStoreProperties.of(raw));
    }

    // ---------------------------------------------------------------------
    // resolveCatalogImpl — per-flavor catalog-impl class name
    // ---------------------------------------------------------------------

    @Test
    public void resolveCatalogImplMapsRestToRestCatalog() {
        // WHY: each flavor must resolve to the EXACT catalog-impl class CatalogUtil/the bespoke path
        // instantiates; a wrong class name would build the wrong catalog backend. These names are the
        // parity contract with legacy IcebergConnector.resolveCatalogImpl. MUTATION: any wrong/empty
        // class name -> red.
        Assertions.assertEquals("org.apache.iceberg.rest.RESTCatalog",
                IcebergCatalogFactory.resolveCatalogImpl("rest"));
    }

    @Test
    public void resolveCatalogImplMapsHmsToHiveCatalog() {
        Assertions.assertEquals(DorisHiveCatalog.class.getName(),
                IcebergCatalogFactory.resolveCatalogImpl("hms"));
    }

    @Test
    public void resolveCatalogImplMapsGlueToGlueCatalog() {
        Assertions.assertEquals("org.apache.iceberg.aws.glue.GlueCatalog",
                IcebergCatalogFactory.resolveCatalogImpl("glue"));
    }

    @Test
    public void resolveCatalogImplMapsHadoopToHadoopCatalog() {
        Assertions.assertEquals("org.apache.iceberg.hadoop.HadoopCatalog",
                IcebergCatalogFactory.resolveCatalogImpl("hadoop"));
    }

    @Test
    public void resolveCatalogImplMapsJdbcToJdbcCatalog() {
        Assertions.assertEquals("org.apache.iceberg.jdbc.JdbcCatalog",
                IcebergCatalogFactory.resolveCatalogImpl("jdbc"));
    }

    @Test
    public void resolveCatalogImplMapsS3TablesToS3TablesCatalog() {
        Assertions.assertEquals("software.amazon.s3tables.iceberg.S3TablesCatalog",
                IcebergCatalogFactory.resolveCatalogImpl("s3tables"));
    }

    @Test
    public void resolveCatalogImplMapsDlfToDlfCatalog() {
        Assertions.assertEquals("org.apache.doris.connector.iceberg.dlf.DLFCatalog",
                IcebergCatalogFactory.resolveCatalogImpl("dlf"));
    }

    @Test
    public void resolveCatalogImplIsCaseInsensitive() {
        // WHY: the switch lower-cases its input, so mixed/upper-case flavors (e.g. from a user who
        // typed "REST"/"Hms") must still resolve. MUTATION: removing the toLowerCase in the switch ->
        // the default branch throws on "REST" -> red.
        Assertions.assertEquals("org.apache.iceberg.rest.RESTCatalog",
                IcebergCatalogFactory.resolveCatalogImpl("REST"));
        Assertions.assertEquals(DorisHiveCatalog.class.getName(),
                IcebergCatalogFactory.resolveCatalogImpl("Hms"));
    }

    @Test
    public void resolveCatalogImplThrowsOnNull() {
        // WHY: a null catalogType means the required iceberg.catalog.type property is missing; the
        // factory must fail fast with a DorisConnectorException rather than NPE or return null.
        // MUTATION: removing the null guard -> NPE on toLowerCase -> red (wrong exception type).
        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> IcebergCatalogFactory.resolveCatalogImpl(null));
        Assertions.assertTrue(ex.getMessage().contains("iceberg.catalog.type"),
                "the missing-property error must name the iceberg.catalog.type key");
    }

    @Test
    public void resolveCatalogImplThrowsOnUnknownType() {
        // WHY: an unrecognized flavor must be rejected loudly (not silently mapped to a default
        // backend), so a typo surfaces at catalog creation. MUTATION: a default branch that returns
        // some impl instead of throwing -> no exception -> red.
        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> IcebergCatalogFactory.resolveCatalogImpl("nosuchcatalog"));
        Assertions.assertTrue(ex.getMessage().contains("nosuchcatalog"),
                "the unknown-type error must echo the offending flavor value");
    }

    // ---------------------------------------------------------------------
    // buildBaseCatalogProperties — copy-all + warehouse + manifest cache (common base)
    // ---------------------------------------------------------------------

    @Test
    public void buildBaseCopiesAllPropsAndMapsWarehouse() {
        // WHY: legacy AbstractIcebergProperties.initializeCatalog seeds catalogProps from getOrigProps()
        // (copy-all) so arbitrary user/iceberg keys pass through to the SDK, then maps warehouse to
        // CatalogProperties.WAREHOUSE_LOCATION ("warehouse"). MUTATION: dropping the copy-all (selective
        // re-key) loses "foo"; a wrong warehouse key loses "warehouse" -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildBaseCatalogProperties(
                props("iceberg.catalog.type", "hadoop", "warehouse", "s3://b/wh", "foo", "bar"), false);
        Assertions.assertEquals("bar", opts.get("foo"));
        Assertions.assertEquals("s3://b/wh", opts.get("warehouse"));
    }

    @Test
    public void buildBaseDoesNotEnableManifestCacheByDefault() {
        // WHY: legacy DEFAULT_ICEBERG_MANIFEST_CACHE_ENABLE=false — with no explicit
        // io.manifest.cache-enabled and no meta.cache.iceberg.manifest.enable, the key must stay ABSENT
        // (not default-on). MUTATION: unconditionally putting "true" -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildBaseCatalogProperties(
                props("iceberg.catalog.type", "rest"), false);
        Assertions.assertNull(opts.get("io.manifest.cache-enabled"));
    }

    @Test
    public void buildBaseDerivesManifestCacheEnabledFromMetaCache() {
        // WHY: when the FE meta-cache is enabled (meta.cache.iceberg.manifest.enable=true) and
        // io.manifest.cache-enabled is not set directly, legacy derives io.manifest.cache-enabled=true.
        // The key is DOTTED ("io.manifest.cache-enabled"); the recon agent guessed a hyphenated spelling.
        // MUTATION: wrong key spelling OR skipping the derivation -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildBaseCatalogProperties(
                props("iceberg.catalog.type", "rest", "meta.cache.iceberg.manifest.enable", "true"), false);
        Assertions.assertEquals("true", opts.get("io.manifest.cache-enabled"));
    }

    @Test
    public void buildBaseExplicitManifestCacheDisabledWinsOverMetaCache() {
        // WHY: an explicit io.manifest.cache-enabled=false must short-circuit the meta-cache derivation
        // (legacy hasIoManifestCacheEnabled guard), so the user's false is preserved. MUTATION: letting
        // the derivation overwrite it to "true" -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildBaseCatalogProperties(
                props("iceberg.catalog.type", "rest", "io.manifest.cache-enabled", "false",
                        "meta.cache.iceberg.manifest.enable", "true"), false);
        Assertions.assertEquals("false", opts.get("io.manifest.cache-enabled"));
    }

    @Test
    public void buildBaseDefaultsIcebergAwsHttpClientToUrlConnection() {
        // WHY: iceberg 1.12's default "apache" client type is Apache5HttpClient, absent from the AWS SDK Doris
        // pins, so without this default every S3FileIO / Glue / STS client fails with NoClassDefFoundError.
        // Building a client here runs on the plugin's own SDK, so it fails exactly as production would.
        // MUTATION: dropping the default -> "apache" -> NoClassDefFoundError -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildBaseCatalogProperties(
                props("iceberg.catalog.type", "rest"), false);
        Assertions.assertEquals(HttpClientProperties.CLIENT_TYPE_URLCONNECTION,
                opts.get(HttpClientProperties.CLIENT_TYPE));
        Assertions.assertDoesNotThrow(
                () -> new HttpClientProperties(opts).applyHttpClientConfigurations(S3Client.builder()));
    }

    @Test
    public void buildBaseTreatsABlankHttpClientTypeAsUnset() {
        // WHY: iceberg-aws maps an empty http-client.type back to its "apache" default (Apache5HttpClient), so an
        // empty value set at CREATE or by ALTER must get the supported default too. MUTATION: putIfAbsent keeps "" ->
        // NoClassDefFoundError on the client build -> red.
        for (String blank : new String[] {"", " "}) {
            Map<String, String> opts = IcebergCatalogFactory.buildBaseCatalogProperties(
                    props("iceberg.catalog.type", "rest", HttpClientProperties.CLIENT_TYPE, blank), false);
            Assertions.assertEquals(HttpClientProperties.CLIENT_TYPE_URLCONNECTION,
                    opts.get(HttpClientProperties.CLIENT_TYPE));
            Assertions.assertDoesNotThrow(
                    () -> new HttpClientProperties(opts).applyHttpClientConfigurations(S3Client.builder()));
        }
    }

    @Test
    public void buildBaseKeepsAnExplicitHttpClientType() {
        // WHY: the default only fills a missing key; a user's choice is passed through (and "apache" is rejected
        // at CREATE/ALTER by IcebergCatalogProperties, not silently rewritten here). MUTATION: put instead of
        // putIfAbsent -> the user's value is overwritten -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildBaseCatalogProperties(
                props("iceberg.catalog.type", "rest", HttpClientProperties.CLIENT_TYPE, "apache"), false);
        Assertions.assertEquals("apache", opts.get(HttpClientProperties.CLIENT_TYPE));
    }

    @Test
    public void buildBaseMetaCacheEnabledButZeroTtlDoesNotEnable() {
        // WHY: legacy isCacheEnabled = enable && ttl != 0 && capacity != 0; an explicit ttl-second=0
        // disables the cache even when enable=true, so io.manifest.cache-enabled must NOT be derived.
        // MUTATION: deriving on enable alone (ignoring ttl/capacity==0) -> "true" -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildBaseCatalogProperties(
                props("iceberg.catalog.type", "rest", "meta.cache.iceberg.manifest.enable", "true",
                        "meta.cache.iceberg.manifest.ttl-second", "0"), false);
        Assertions.assertNull(opts.get("io.manifest.cache-enabled"));
    }

    @Test
    public void metaCacheWeightLimitTurnsTheSdkManifestCacheOff() {
        // WHY: the SDK manifest content cache keeps up to io.manifest.cache.max-total-bytes of manifests per FileIO
        // outside every Doris metadata cache weight limit, so under a limit it is not derived from
        // meta.cache.iceberg.manifest.* (branch-4.x AbstractIcebergProperties) but switched off outright, because
        // an Iceberg REST server's /config defaults fill in a key the client leaves out. An explicit user value
        // still wins. MUTATION: ignoring the limit flag -> "true" is derived -> red; leaving the key out -> the
        // REST server's default turns the cache on -> red.
        Map<String, String> metaCacheOnly = props("iceberg.catalog.type", "hadoop", "warehouse", "s3://b/wh",
                "meta.cache.iceberg.manifest.enable", "true");
        Assertions.assertEquals("false", IcebergCatalogFactory.buildBaseCatalogProperties(metaCacheOnly, true)
                .get("io.manifest.cache-enabled"));
        Assertions.assertEquals("false", IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(metaCacheOnly), Optional.empty(), true).get("io.manifest.cache-enabled"));

        Map<String, String> rest = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "rest", "uri", "https://rest")),
                Optional.empty(), true);
        ConfigResponse serverDefaultsOn = ConfigResponse.builder()
                .withDefault("io.manifest.cache-enabled", "true").build();
        Assertions.assertEquals("false", serverDefaultsOn.merge(rest).get("io.manifest.cache-enabled"),
                "a REST server's /config default must not turn the SDK manifest cache back on");

        Map<String, String> explicit = new HashMap<>(metaCacheOnly);
        explicit.put("io.manifest.cache-enabled", "true");
        Assertions.assertEquals("true", IcebergCatalogFactory.buildBaseCatalogProperties(explicit, true)
                .get("io.manifest.cache-enabled"));
    }

    // ---------------------------------------------------------------------
    // appendS3FileIOProperties — storage creds -> iceberg S3FileIO dialect (D-061)
    // ---------------------------------------------------------------------

    @Test
    public void appendS3FileIoMapsAllCredentialFields() {
        // WHY: mirror legacy toS3FileIOProperties — the connector reads the fe-filesystem typed
        // S3CompatibleFileSystemProperties getters and emits the iceberg S3FileIO dialect with the
        // VERIFIED SDK constants (region key is client.region, NOT aws.region). MUTATION: any wrong key
        // spelling -> the asserted key is absent -> red.
        Map<String, String> opts = new HashMap<>();
        IcebergCatalogFactory.appendS3FileIOProperties(opts,
                new FakeS3CompatibleStorageProperties("S3")
                        .endpoint("https://s3.us-east-1.amazonaws.com").region("us-east-1")
                        .accessKey("AK").secretKey("SK").sessionToken("TK").usePathStyle("true"));
        Assertions.assertEquals("https://s3.us-east-1.amazonaws.com", opts.get("s3.endpoint"));
        Assertions.assertEquals("true", opts.get("s3.path-style-access"));
        Assertions.assertEquals("us-east-1", opts.get("client.region"));
        Assertions.assertEquals("AK", opts.get("s3.access-key-id"));
        Assertions.assertEquals("SK", opts.get("s3.secret-access-key"));
        Assertions.assertEquals("TK", opts.get("s3.session-token"));
    }

    @Test
    public void appendS3FileIoOmitsBlankFields() {
        // WHY: legacy guards every put with isNotBlank, so an unset credential must NOT be emitted as an
        // empty value (which would override the real chain). MUTATION: unconditional put -> "" present -> red.
        Map<String, String> opts = new HashMap<>();
        IcebergCatalogFactory.appendS3FileIOProperties(opts,
                new FakeS3CompatibleStorageProperties("S3").region("us-east-1"));
        Assertions.assertEquals("us-east-1", opts.get("client.region"));
        Assertions.assertNull(opts.get("s3.access-key-id"));
        Assertions.assertNull(opts.get("s3.endpoint"));
    }

    @Test
    public void appendS3FileIoEmitsAssumeRoleForGenericS3() {
        // WHY: legacy putAssumeRoleProperties fires only for the generic S3 type (instanceof S3Properties)
        // and a non-blank role ARN; keys = client.factory + aws.region + client.assume-role.{region,arn,
        // external-id}. MUTATION: wrong keys / missing external-id -> red.
        Map<String, String> opts = new HashMap<>();
        IcebergCatalogFactory.appendS3FileIOProperties(opts,
                new FakeS3CompatibleStorageProperties("S3").region("us-west-2")
                        .roleArn("arn:aws:iam::1:role/r").externalId("eid"));
        Assertions.assertEquals("org.apache.iceberg.aws.AssumeRoleAwsClientFactory", opts.get("client.factory"));
        Assertions.assertEquals("us-west-2", opts.get("aws.region"));
        Assertions.assertEquals("us-west-2", opts.get("client.assume-role.region"));
        Assertions.assertEquals("arn:aws:iam::1:role/r", opts.get("client.assume-role.arn"));
        Assertions.assertEquals("eid", opts.get("client.assume-role.external-id"));
    }

    @Test
    public void appendS3FileIoSkipsAssumeRoleForNonGenericS3() {
        // WHY: legacy gates assume-role on instanceof S3Properties (generic AWS). OSS/COS/OBS
        // (providerName != "S3") must NOT get the assume-role block even with a role ARN. MUTATION:
        // gating on roleArn alone (ignoring provider) -> client.factory present -> red.
        Map<String, String> opts = new HashMap<>();
        IcebergCatalogFactory.appendS3FileIOProperties(opts,
                new FakeS3CompatibleStorageProperties("OSS").region("oss-cn").roleArn("arn:aws:iam::1:role/r"));
        Assertions.assertNull(opts.get("client.factory"));
        Assertions.assertNull(opts.get("client.assume-role.arn"));
    }

    // ---------------------------------------------------------------------
    // chooseS3Compatible — prefer explicit non-S3 subtype (mirror legacy)
    // ---------------------------------------------------------------------

    @Test
    public void chooseS3CompatiblePrefersNonS3Subtype() {
        // WHY: legacy toFileIOProperties prefers the first NON-S3Properties S3-compatible storage (an
        // explicit OSS/COS/OBS choice trumps the generic S3 fallback). MUTATION: returning the S3
        // fallback when an OSS is present -> red.
        List<StorageProperties> storages = Arrays.asList(
                new FakeS3CompatibleStorageProperties("S3"),
                new FakeS3CompatibleStorageProperties("OSS"));
        Optional<S3CompatibleFileSystemProperties> chosen = IcebergCatalogFactory.chooseS3Compatible(storages);
        Assertions.assertTrue(chosen.isPresent());
        Assertions.assertEquals("OSS", chosen.get().providerName());
    }

    @Test
    public void chooseS3CompatibleFallsBackToGenericS3() {
        // WHY: when only the generic S3 type is present it is the chosen one (fallback). MUTATION:
        // returning empty when an S3 is present -> red.
        Optional<S3CompatibleFileSystemProperties> chosen = IcebergCatalogFactory.chooseS3Compatible(
                Collections.singletonList(new FakeS3CompatibleStorageProperties("S3")));
        Assertions.assertTrue(chosen.isPresent());
        Assertions.assertEquals("S3", chosen.get().providerName());
    }

    @Test
    public void selectEffectiveStoragesDropsGenericS3WhenOssIsPresent() {
        FakeS3CompatibleStorageProperties genericS3 = new FakeS3CompatibleStorageProperties("S3");
        FakeS3CompatibleStorageProperties oss = new FakeS3CompatibleStorageProperties("OSS");

        List<StorageProperties> selected = IcebergCatalogFactory.selectEffectiveStorages(
                Arrays.asList(genericS3, oss));

        Assertions.assertEquals(Collections.singletonList(oss), selected);
    }

    @Test
    public void chooseS3CompatibleEmptyWhenNoS3Storage() {
        // WHY: a credential-less / HDFS-only catalog has no S3-compatible storage, so no S3FileIO props
        // are emitted (empty Optional). MUTATION: returning a present value -> red.
        Assertions.assertFalse(IcebergCatalogFactory.chooseS3Compatible(Collections.emptyList()).isPresent());
    }

    // ---------------------------------------------------------------------
    // appendRestProperties — mirror IcebergRestProperties
    // ---------------------------------------------------------------------

    @Test
    public void appendRestEmitsUriAlwaysWithAliasPriority() {
        // WHY: legacy puts CatalogProperties.URI UNCONDITIONALLY (field default ""), alias priority
        // iceberg.rest.uri > uri. MUTATION: only-if-nonblank put OR wrong alias order -> red.
        Map<String, String> opts = new HashMap<>();
        appendRest(opts,
                props("iceberg.rest.uri", "https://rest", "uri", "https://other"), Optional.empty());
        Assertions.assertEquals("https://rest", opts.get("uri"));

        Map<String, String> empty = new HashMap<>();
        appendRest(empty, props(), Optional.empty());
        Assertions.assertEquals("", empty.get("uri"), "uri must be emitted as empty string when no alias is set");
    }

    @Test
    public void appendRestEmitsPrefixOnlyWhenSet() {
        // WHY: legacy emits "prefix" only if iceberg.rest.prefix is non-blank. MUTATION: unconditional put -> red.
        Map<String, String> opts = new HashMap<>();
        appendRest(opts, props("iceberg.rest.prefix", "p1"), Optional.empty());
        Assertions.assertEquals("p1", opts.get("prefix"));
        Map<String, String> none = new HashMap<>();
        appendRest(none, props(), Optional.empty());
        Assertions.assertNull(none.get("prefix"));
    }

    @Test
    public void appendRestEmitsVendedCredentialsHeaderWhenEnabled() {
        // WHY: legacy puts header.X-Iceberg-Access-Delegation=vended-credentials iff
        // Boolean.parseBoolean(iceberg.rest.vended-credentials-enabled). MUTATION: wrong header key/value or
        // emitting when disabled -> red.
        Map<String, String> opts = new HashMap<>();
        appendRest(opts,
                props("iceberg.rest.vended-credentials-enabled", "true"), Optional.empty());
        Assertions.assertEquals("vended-credentials", opts.get("header.X-Iceberg-Access-Delegation"));
        Map<String, String> off = new HashMap<>();
        appendRest(off, props(), Optional.empty());
        Assertions.assertNull(off.get("header.X-Iceberg-Access-Delegation"));
    }

    @Test
    public void appendRestEmitsTimeoutsWithDefaults() {
        // WHY: legacy fields default non-blank (10000 / 60000) and are put effectively always under the literal
        // keys rest.client.connection-timeout-ms / rest.client.socket-timeout-ms. MUTATION: wrong defaults or
        // wrong literal keys -> red.
        Map<String, String> opts = new HashMap<>();
        appendRest(opts, props(), Optional.empty());
        Assertions.assertEquals("10000", opts.get("rest.client.connection-timeout-ms"));
        Assertions.assertEquals("60000", opts.get("rest.client.socket-timeout-ms"));
        Map<String, String> over = new HashMap<>();
        appendRest(over,
                props("iceberg.rest.connection-timeout-ms", "5000", "iceberg.rest.socket-timeout-ms", "7000"),
                Optional.empty());
        Assertions.assertEquals("5000", over.get("rest.client.connection-timeout-ms"));
        Assertions.assertEquals("7000", over.get("rest.client.socket-timeout-ms"));
    }

    @Test
    public void appendRestOAuth2CredentialBranchEmitsCredentialAndTokenRefreshDefault() {
        // WHY: when security.type=oauth2 and a credential is present, legacy emits credential + optional
        // server-uri/scope + token-refresh-enabled (default "true" from OAuth2Properties default).
        // MUTATION: emitting token instead, wrong keys, or dropping token-refresh-enabled -> red.
        Map<String, String> opts = new HashMap<>();
        appendRest(opts,
                props("iceberg.rest.security.type", "oauth2",
                        "iceberg.rest.oauth2.credential", "id:secret",
                        "iceberg.rest.oauth2.server-uri", " https://auth ",
                        "iceberg.rest.oauth2.scope", "catalog"),
                Optional.empty());
        Assertions.assertEquals("id:secret", opts.get("credential"));
        Assertions.assertEquals("https://auth", opts.get("oauth2-server-uri"));
        Assertions.assertEquals("catalog", opts.get("scope"));
        Assertions.assertEquals("true", opts.get("token-refresh-enabled"));
        Assertions.assertNull(opts.get("token"), "credential branch must NOT emit a token");
    }

    @Test
    public void appendRestOauthEndpointSelectionMatchesAdmission() {
        for (String typed : new String[] {" https://auth.example.com/token ", "/oauth/token", " "}) {
            Map<String, String> raw = props("iceberg.rest.security.type", "oauth2",
                    "iceberg.rest.oauth2.credential", "fixture-client:fixture-secret",
                    "iceberg.rest.oauth2.server-uri", typed);
            Map<String, String> opts = new HashMap<>();
            opts.put("oauth2-server-uri", "https://fallback.example.com/token");
            appendRest(opts, raw, Optional.empty());
            Assertions.assertEquals(typed.isBlank() ? "https://fallback.example.com/token" : typed.trim(),
                    opts.get("oauth2-server-uri"));
            Assertions.assertEquals(!typed.isBlank(), IcebergCatalogFactory.usesTypedRestOauthEndpoint(
                    "oauth2", "fixture-client:fixture-secret", typed.trim()));
        }
    }

    @Test
    public void appendRestOAuth2TokenBranchWhenNoCredential() {
        // WHY: oauth2 with no credential uses the pre-configured token flow: emit OAuth2Properties.TOKEN.
        // MUTATION: emitting credential / token-refresh-enabled here -> red.
        Map<String, String> opts = new HashMap<>();
        appendRest(opts,
                props("iceberg.rest.security.type", "oauth2", "iceberg.rest.oauth2.token", "tok"), Optional.empty());
        Assertions.assertEquals("tok", opts.get("token"));
        Assertions.assertNull(opts.get("credential"));
        Assertions.assertNull(opts.get("token-refresh-enabled"));
    }

    @Test
    public void appendRestOAuth2NotAppliedWhenSecurityNotOauth2() {
        // WHY: the oauth2 block is gated on security.type==oauth2 (default none). MUTATION: applying it
        // unconditionally would leak credential/token even for a non-oauth2 catalog -> red.
        Map<String, String> opts = new HashMap<>();
        appendRest(opts,
                props("iceberg.rest.oauth2.credential", "id:secret"), Optional.empty());
        Assertions.assertNull(opts.get("credential"));
    }

    @Test
    public void appendRestGoogleSecurityType() {
        Map<String, String> opts = new HashMap<>();
        appendRest(opts, props("iceberg.rest.security.type", "google"), Optional.empty());
        Assertions.assertEquals("org.apache.iceberg.gcp.auth.GoogleAuthManager", opts.get("rest.auth.type"));
        Assertions.assertFalse(opts.containsKey("credential"));
        Assertions.assertFalse(opts.containsKey("token"));
    }

    @Test
    public void appendRestGoogleWithIoImpl() {
        Map<String, String> opts = new HashMap<>();
        appendRest(opts, props("iceberg.rest.security.type", "google",
                "iceberg.rest.io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO"), Optional.empty());
        Assertions.assertEquals("org.apache.iceberg.gcp.gcs.GCSFileIO", opts.get("io-impl"));
    }

    @Test
    public void appendRestGoogleWithUserProject() {
        Map<String, String> opts = new HashMap<>();
        appendRest(opts, props("iceberg.rest.security.type", "google",
                "iceberg.rest.google.user-project", "my-billing-project"), Optional.empty());
        Assertions.assertEquals("my-billing-project", opts.get("header.x-goog-user-project"));
    }

    @Test
    public void appendRestGoogleSecurityTypeCaseInsensitive() {
        Map<String, String> opts = new HashMap<>();
        appendRest(opts, props("iceberg.rest.security.type", "GOOGLE"), Optional.empty());
        Assertions.assertEquals("org.apache.iceberg.gcp.auth.GoogleAuthManager", opts.get("rest.auth.type"));
    }

    @Test
    public void appendRestOptionalGooglePropertiesWithoutGoogleAuth() {
        Map<String, String> opts = new HashMap<>();
        appendRest(opts, props("iceberg.rest.io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO",
                "iceberg.rest.google.user-project", "billing-project"), Optional.empty());
        Assertions.assertEquals("org.apache.iceberg.gcp.gcs.GCSFileIO", opts.get("io-impl"));
        Assertions.assertEquals("billing-project", opts.get("header.x-goog-user-project"));
        Assertions.assertFalse(opts.containsKey("rest.auth.type"));
    }

    @Test
    public void appendRestBlankGoogleOptionsAreOmitted() {
        Map<String, String> opts = new HashMap<>();
        appendRest(opts, props("iceberg.rest.security.type", "google", "iceberg.rest.io-impl", " ",
                "iceberg.rest.google.user-project", " "), Optional.empty());
        Assertions.assertFalse(opts.containsKey("io-impl"));
        Assertions.assertFalse(opts.containsKey("header.x-goog-user-project"));
    }

    @Test
    public void googleRuntimeClassesAreAvailable() {
        // WHY: iceberg-gcp does not depend on the Google SDK (google-cloud-storage is compileOnly
        // upstream), so loading GoogleAuthManager/GCSFileIO by name succeeds even when the SDK is
        // missing and only fails later, at the first GCS call. MUTATION: drop google-cloud-storage
        // from the pom -> red (StorageOptions; GoogleCredentials also arrives via fe-filesystem-gcs).
        ClassLoader loader = IcebergCatalogFactory.class.getClassLoader();
        Assertions.assertDoesNotThrow(() -> Class.forName("org.apache.iceberg.gcp.auth.GoogleAuthManager", false, loader));
        Assertions.assertDoesNotThrow(() -> Class.forName("org.apache.iceberg.gcp.gcs.GCSFileIO", false, loader));
        Assertions.assertDoesNotThrow(() -> Class.forName("com.google.cloud.storage.StorageOptions", false, loader));
        Assertions.assertDoesNotThrow(() -> Class.forName("com.google.auth.oauth2.GoogleCredentials", false, loader));
    }

    @Test
    public void appendRestSigningBlockEmitsSigningKeysAndS3ExplicitCredentials() {
        // WHY: when signing-name is set, legacy emits rest.signing-name/sigv4-enabled/signing-region; for
        // managed signing names get credentials from the chosen S3 store, EXPLICIT (static AK/SK) -> rest.* creds
        // (AwsProperties.REST_*). MUTATION: wrong signing keys, or sourcing creds from the wrong place -> red.
        Map<String, String> opts = new HashMap<>();
        appendRest(opts,
                props("iceberg.rest.signing-name", "glue", "iceberg.rest.sigv4-enabled", "true",
                        "iceberg.rest.signing-region", "us-east-1"),
                Optional.of(new FakeS3CompatibleStorageProperties("S3").accessKey("AK").secretKey("SK")
                        .sessionToken("TK")));
        Assertions.assertEquals("glue", opts.get("rest.signing-name"));
        Assertions.assertEquals("true", opts.get("rest.sigv4-enabled"));
        Assertions.assertEquals("us-east-1", opts.get("rest.signing-region"));
        Assertions.assertEquals("AK", opts.get("rest.access-key-id"));
        Assertions.assertEquals("SK", opts.get("rest.secret-access-key"));
        Assertions.assertEquals("TK", opts.get("rest.session-token"));
    }

    @Test
    public void buildRestCatalogForOssTablesUsesSharedS3Credentials() {
        Map<String, String> opts = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(props("type", "iceberg",
                        "iceberg.catalog.type", "rest",
                        "iceberg.rest.uri", "https://cn-hangzhou.oss-tables.aliyuncs.com/iceberg",
                        "warehouse", "acs:osstables:cn-hangzhou:1234567890:bucket/my-table-bucket",
                        "iceberg.rest.signing-name", "osstables",
                        "iceberg.rest.signing-region", "cn-hangzhou",
                        "iceberg.rest.sigv4-enabled", "true",
                        "iceberg.rest.view-enabled", "false",
                        "io-impl", "org.apache.iceberg.aws.s3.S3FileIO")),
                Optional.of(new FakeS3CompatibleStorageProperties("OSS")
                        .endpoint("https://oss-cn-hangzhou.aliyuncs.com")
                        .region("cn-hangzhou")
                        .accessKey("OSS_AK")
                        .secretKey("OSS_SK")
                        .sessionToken("OSS_TOKEN")
                        .usePathStyle("false")), false);

        Assertions.assertEquals("https://cn-hangzhou.oss-tables.aliyuncs.com/iceberg", opts.get("uri"));
        Assertions.assertEquals("acs:osstables:cn-hangzhou:1234567890:bucket/my-table-bucket",
                opts.get("warehouse"));
        Assertions.assertEquals("org.apache.iceberg.aws.s3.S3FileIO", opts.get("io-impl"));
        Assertions.assertEquals("osstables", opts.get("rest.signing-name"));
        Assertions.assertEquals("cn-hangzhou", opts.get("rest.signing-region"));
        Assertions.assertEquals("true", opts.get("rest.sigv4-enabled"));
        Assertions.assertEquals("OSS_AK", opts.get("rest.access-key-id"));
        Assertions.assertEquals("OSS_SK", opts.get("rest.secret-access-key"));
        Assertions.assertEquals("OSS_TOKEN", opts.get("rest.session-token"));
        Assertions.assertEquals("https://oss-cn-hangzhou.aliyuncs.com", opts.get("s3.endpoint"));
        Assertions.assertEquals("cn-hangzhou", opts.get("client.region"));
        Assertions.assertEquals("OSS_AK", opts.get("s3.access-key-id"));
        Assertions.assertEquals("OSS_SK", opts.get("s3.secret-access-key"));
        Assertions.assertEquals("OSS_TOKEN", opts.get("s3.session-token"));
        Assertions.assertEquals("false", opts.get("s3.path-style-access"));
        Assertions.assertNull(opts.get("type"));
    }

    @Test
    public void appendRestSigningGlueAssumeRoleWhenNoStaticCreds() {
        // WHY: legacy getCredentialType precedence is EXPLICIT then ASSUME_ROLE; with no static AK/SK but a role
        // ARN the managed signing path emits the assume-role block (client.factory + client.assume-role.*).
        // MUTATION: emitting rest.access-key-id from a blank AK, or skipping assume-role -> red.
        Map<String, String> opts = new HashMap<>();
        appendRest(opts,
                props("iceberg.rest.signing-name", "s3tables", "iceberg.rest.sigv4-enabled", "true",
                        "iceberg.rest.signing-region", "us-west-2"),
                Optional.of(new FakeS3CompatibleStorageProperties("S3").region("us-west-2")
                        .roleArn("arn:aws:iam::1:role/r")));
        Assertions.assertEquals("org.apache.iceberg.aws.AssumeRoleAwsClientFactory", opts.get("client.factory"));
        Assertions.assertEquals("arn:aws:iam::1:role/r", opts.get("client.assume-role.arn"));
        Assertions.assertNull(opts.get("rest.access-key-id"), "no static creds -> no explicit rest creds");
    }

    @Test
    public void appendRestSigningOtherNameUsesIcebergRestCredentials() {
        // WHY: a non-managed signing name uses the iceberg.rest.* explicit creds (not the S3 store).
        // MUTATION: reading the S3 store here -> red.
        Map<String, String> opts = new HashMap<>();
        appendRest(opts,
                props("iceberg.rest.signing-name", "custom",
                        "iceberg.rest.access-key-id", "RAK", "iceberg.rest.secret-access-key", "RSK"),
                Optional.of(new FakeS3CompatibleStorageProperties("S3").accessKey("SHOULD_NOT_USE")
                        .secretKey("SHOULD_NOT_USE")));
        Assertions.assertEquals("RAK", opts.get("rest.access-key-id"));
        Assertions.assertEquals("RSK", opts.get("rest.secret-access-key"));
    }

    @Test
    public void appendRestSigningGlueProviderChainPinsNonDefaultProvider() {
        // F14: managed signing with NO static creds and NO role -> PROVIDER_CHAIN. A non-DEFAULT
        // s3.credentials_provider_type must pin client.credentials-provider to that provider class (was silently
        // dropped). MUTATION: dropping the else branch -> the key is absent -> red.
        Map<String, String> opts = new HashMap<>();
        appendRest(opts,
                props("iceberg.rest.signing-name", "glue", "s3.credentials_provider_type", "anonymous"),
                Optional.of(new FakeS3CompatibleStorageProperties("S3").region("us-east-1")));
        Assertions.assertEquals(AnonymousCredentialsProvider.class.getName(),
                opts.get("client.credentials-provider"));

        // DEFAULT / absent -> nothing emitted (SDK default chain, the common case).
        Map<String, String> defaultOpts = new HashMap<>();
        appendRest(defaultOpts,
                props("iceberg.rest.signing-name", "glue"),
                Optional.of(new FakeS3CompatibleStorageProperties("S3").region("us-east-1")));
        Assertions.assertNull(defaultOpts.get("client.credentials-provider"),
                "DEFAULT/absent provider mode must emit no client.credentials-provider");
    }

    @Test
    public void appendRestSigningOtherNameProviderChainPinsNonDefaultProvider() {
        // F14: a non-managed signing name with NO explicit iceberg.rest.* creds falls to PROVIDER_CHAIN;
        // iceberg.rest.credentials_provider_type pins the provider class. MUTATION: dropping the else -> absent.
        Map<String, String> opts = new HashMap<>();
        appendRest(opts,
                props("iceberg.rest.signing-name", "custom",
                        "iceberg.rest.credentials_provider_type", "web-identity"),
                Optional.of(new FakeS3CompatibleStorageProperties("S3")));
        Assertions.assertEquals(WebIdentityTokenFileCredentialsProvider.class.getName(),
                opts.get("client.credentials-provider"));
        Assertions.assertNull(opts.get("rest.access-key-id"), "no explicit rest creds were supplied");
    }

    @Test
    public void appendRestNoSigningBlockWhenSigningNameAbsent() {
        // WHY: the entire signing block is gated on a non-blank signing-name. MUTATION: emitting rest.signing-name
        // (even empty) without the gate -> red.
        Map<String, String> opts = new HashMap<>();
        appendRest(opts, props(), Optional.empty());
        Assertions.assertNull(opts.get("rest.signing-name"));
        Assertions.assertNull(opts.get("rest.sigv4-enabled"));
    }

    // ---------------------------------------------------------------------
    // appendGlueProperties — mirror IcebergGlueMetaStoreProperties
    // ---------------------------------------------------------------------

    @Test
    public void appendGlueEmitsS3KeysUnconditionallyFromChosenStore() {
        // WHY: legacy appendS3Props uses PLAIN puts (no isNotBlank guard) from S3Properties.of(origProps), so an
        // unset session token is written as "". MUTATION: blank-guarding these puts (like the base S3FileIO path)
        // -> the empty s3.session-token would be absent -> red.
        Map<String, String> opts = new HashMap<>();
        appendGlue(opts, props("glue.access_key", "a", "glue.secret_key", "b",
                        "glue.endpoint", "https://glue.us-east-1.amazonaws.com"),
                Optional.of(new FakeS3CompatibleStorageProperties("S3").accessKey("S3AK").secretKey("S3SK")
                        .endpoint("https://s3").usePathStyle("true")));
        Assertions.assertEquals("S3AK", opts.get("s3.access-key-id"));
        Assertions.assertEquals("S3SK", opts.get("s3.secret-access-key"));
        Assertions.assertEquals("https://s3", opts.get("s3.endpoint"));
        Assertions.assertEquals("true", opts.get("s3.path-style-access"));
        Assertions.assertEquals("", opts.get("s3.session-token"), "blank session token must be emitted as empty");
    }

    @Test
    public void appendGlueAccessKeyBranchEmitsProviderKeysAndWins() {
        // WHY: when glue access_key & secret_key are both set, emit the ConfigurationAWSCredentialsProvider2x
        // provider keys and RETURN (mutually exclusive with the IAM-role branch). MUTATION: wrong key/value, or
        // also emitting client.factory (IAM branch) -> red.
        Map<String, String> opts = new HashMap<>();
        appendGlue(opts,
                props("glue.access_key", "GAK", "glue.secret_key", "GSK", "aws.glue.session-token", "GST",
                        "glue.role_arn", "arn:aws:iam::1:role/should-not-fire",
                        "glue.endpoint", "https://glue.us-east-1.amazonaws.com"),
                Optional.empty());
        Assertions.assertEquals("org.apache.doris.connector.iceberg.glue.ConfigurationAWSCredentialsProvider2x",
                opts.get("client.credentials-provider"));
        Assertions.assertEquals("GAK", opts.get("client.credentials-provider.glue.access_key"));
        Assertions.assertEquals("GSK", opts.get("client.credentials-provider.glue.secret_key"));
        Assertions.assertEquals("GST", opts.get("client.credentials-provider.glue.session_token"));
        Assertions.assertNull(opts.get("aws.catalog.credentials.provider.factory.class"),
                "the factory key was only ever read by the removed thrift-generation Glue client");
        Assertions.assertNull(opts.get("client.factory"), "AK/SK branch must short-circuit the IAM-role branch");
    }

    @Test
    public void glueSessionTokenSurvivesToTheResolvedCredential() {
        // Drives the REAL iceberg plumbing end to end -- emit -> AwsClientProperties strips the
        // "client.credentials-provider." prefix -> DynMethods reflects into create(Map) -> we read the token.
        // Asserting the emission alone (see the test above) cannot catch the two halves drifting apart: the
        // provider used to read only ak/sk, so a supplied token was dropped here and AWS then rejected the
        // temporary credentials. MUTATION: dropping the token read in create() -> AwsBasicCredentials -> red.
        Map<String, String> opts = new HashMap<>();
        appendGlue(opts,
                props("glue.access_key", "GAK", "glue.secret_key", "GSK", "aws.glue.session-token", "GST",
                        "glue.endpoint", "https://glue.us-east-1.amazonaws.com"),
                Optional.empty());

        // null ak/sk so iceberg falls back to the named client.credentials-provider (the glue client's path).
        AwsCredentials resolved = new AwsClientProperties(opts)
                .credentialsProvider(null, null, null)
                .resolveCredentials();

        Assertions.assertInstanceOf(AwsSessionCredentials.class, resolved,
                "a supplied glue session token must yield session credentials, not basic ones");
        Assertions.assertEquals("GST", ((AwsSessionCredentials) resolved).sessionToken());
        Assertions.assertEquals("GAK", resolved.accessKeyId());
        Assertions.assertEquals("GSK", resolved.secretAccessKey());
    }

    @Test
    public void glueWithoutSessionTokenStaysBasicCredentials() {
        // The no-token path must keep today's behaviour. MUTATION: building session credentials unconditionally
        // -> AwsSessionCredentials.create accepts a blank token silently -> this turns red instead of AWS
        // rejecting it much later with a confusing 4xx.
        Map<String, String> opts = new HashMap<>();
        appendGlue(opts,
                props("glue.access_key", "GAK", "glue.secret_key", "GSK",
                        "glue.endpoint", "https://glue.us-east-1.amazonaws.com"),
                Optional.empty());

        AwsCredentials resolved = new AwsClientProperties(opts)
                .credentialsProvider(null, null, null)
                .resolveCredentials();

        Assertions.assertInstanceOf(AwsBasicCredentials.class, resolved);
        Assertions.assertEquals("GAK", resolved.accessKeyId());
        Assertions.assertEquals("GSK", resolved.secretAccessKey());
    }

    @Test
    public void appendGlueIamRoleBranchWhenNoAccessKey() {
        // WHY: with no glue AK/SK but a glue.role_arn, legacy emits the assume-role block (client.factory +
        // aws.region + client.assume-role.arn/region + optional external-id). MUTATION: wrong keys or skipping
        // external-id -> red.
        Map<String, String> opts = new HashMap<>();
        appendGlue(opts,
                props("glue.role_arn", "arn:aws:iam::1:role/r", "glue.external_id", "eid", "glue.region", "eu-west-1",
                        "glue.endpoint", "https://glue.eu-west-1.amazonaws.com"),
                Optional.empty());
        Assertions.assertEquals("org.apache.iceberg.aws.AssumeRoleAwsClientFactory", opts.get("client.factory"));
        Assertions.assertEquals("eu-west-1", opts.get("aws.region"));
        Assertions.assertEquals("arn:aws:iam::1:role/r", opts.get("client.assume-role.arn"));
        Assertions.assertEquals("eu-west-1", opts.get("client.assume-role.region"));
        Assertions.assertEquals("eid", opts.get("client.assume-role.external-id"));
    }

    @Test
    public void appendGlueEmitsEndpointAndClientRegionAlways() {
        // WHY: legacy always puts glue.endpoint (AwsProperties.GLUE_CATALOG_ENDPOINT) and client.region. MUTATION:
        // dropping either -> red.
        Map<String, String> opts = new HashMap<>();
        appendGlue(opts,
                props("glue.access_key", "a", "glue.secret_key", "b", "glue.region", "ap-south-1",
                        "glue.endpoint", "https://glue.ap-south-1.amazonaws.com"),
                Optional.empty());
        Assertions.assertEquals("https://glue.ap-south-1.amazonaws.com", opts.get("glue.endpoint"));
        Assertions.assertEquals("ap-south-1", opts.get("client.region"));
    }

    @Test
    public void appendGlueRegionFallsBackToEndpointRegexThenUsEast1() {
        // WHY: legacy resolves the region from glue.region first, else extracts it from the endpoint host via
        // ENDPOINT_PATTERN, else us-east-1. MUTATION: not extracting from the endpoint, or wrong fallback -> red.
        Map<String, String> fromEndpoint = new HashMap<>();
        appendGlue(fromEndpoint,
                props("glue.access_key", "a", "glue.secret_key", "b",
                        "glue.endpoint", "https://glue-fips.ca-central-1.api.aws"),
                Optional.empty());
        Assertions.assertEquals("ca-central-1", fromEndpoint.get("client.region"));

        Map<String, String> defaulted = new HashMap<>();
        appendGlue(defaulted,
                props("glue.access_key", "a", "glue.secret_key", "b", "glue.endpoint", "https://not-a-glue-host"),
                Optional.empty());
        Assertions.assertEquals("us-east-1", defaulted.get("client.region"));
    }

    @Test
    public void appendGluePutsWarehousePlaceholderOnlyWhenAbsent() {
        // WHY: legacy putIfAbsent(WAREHOUSE_LOCATION, "s3://doris") — fills the placeholder only when the user
        // did not supply a warehouse. MUTATION: an unconditional put would clobber the user's warehouse -> red.
        Map<String, String> defaulted = new HashMap<>();
        appendGlue(defaulted,
                props("glue.access_key", "a", "glue.secret_key", "b", "glue.endpoint", "https://glue.x.amazonaws.com"),
                Optional.empty());
        Assertions.assertEquals("s3://doris", defaulted.get("warehouse"));

        Map<String, String> userWh = new HashMap<>();
        userWh.put("warehouse", "s3://mybucket/wh");
        appendGlue(userWh,
                props("glue.access_key", "a", "glue.secret_key", "b", "glue.endpoint", "https://glue.x.amazonaws.com"),
                Optional.empty());
        Assertions.assertEquals("s3://mybucket/wh", userWh.get("warehouse"));
    }

    // ---------------------------------------------------------------------
    // appendJdbcProperties — mirror IcebergJdbcMetaStoreProperties
    // ---------------------------------------------------------------------

    @Test
    public void appendJdbcEmitsUriWithAliasPriority() {
        // WHY: legacy uri alias priority is {uri, iceberg.jdbc.uri} (uri wins). MUTATION: wrong order -> red.
        Map<String, String> opts = new HashMap<>();
        appendJdbc(opts,
                props("uri", "jdbc:mysql://h/db", "iceberg.jdbc.uri", "jdbc:other"));
        Assertions.assertEquals("jdbc:mysql://h/db", opts.get("uri"));
    }

    @Test
    public void appendJdbcAddsDottedKeysOnlyWhenSet() {
        // WHY: legacy addIfNotBlank maps each iceberg.jdbc.<x> to the dotted jdbc.<x> only when non-blank.
        // MUTATION: wrong emitted key spelling or emitting a blank value -> red.
        Map<String, String> opts = new HashMap<>();
        appendJdbc(opts,
                props("uri", "jdbc:mysql://h/db", "iceberg.jdbc.user", "u", "iceberg.jdbc.password", "p",
                        "iceberg.jdbc.init-catalog-tables", "true", "iceberg.jdbc.schema-version", "V1",
                        "iceberg.jdbc.strict-mode", "false"));
        Assertions.assertEquals("u", opts.get("jdbc.user"));
        Assertions.assertEquals("p", opts.get("jdbc.password"));
        Assertions.assertEquals("true", opts.get("jdbc.init-catalog-tables"));
        Assertions.assertEquals("V1", opts.get("jdbc.schema-version"));
        Assertions.assertEquals("false", opts.get("jdbc.strict-mode"));

        Map<String, String> bare = new HashMap<>();
        appendJdbc(bare, props("uri", "jdbc:mysql://h/db"));
        Assertions.assertNull(bare.get("jdbc.user"), "an unset jdbc.user must NOT be emitted");
    }

    // ---------------------------------------------------------------------
    // buildCatalogProperties — orchestrator (impl per flavor, type removed, jdbc catalog_name removed)
    // ---------------------------------------------------------------------

    @Test
    public void buildCatalogPropertiesSetsImplAndRemovesType() {
        // WHY: every flavor must set the correct catalog-impl and the iceberg SDK forbids both "type" and
        // "catalog-impl", so "type" (= iceberg.catalog.type's SDK alias) must be removed. The Doris-side
        // iceberg.catalog.type key is a separate raw key carried by copy-all and is harmless. MUTATION: not
        // setting impl, or leaving "type" -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "hadoop", "warehouse", "s3://b/wh", "type", "hadoop")), Optional.empty(), false);
        Assertions.assertEquals("org.apache.iceberg.hadoop.HadoopCatalog", opts.get("catalog-impl"));
        Assertions.assertNull(opts.get("type"), "the SDK 'type' key must be removed before building");
    }

    @Test
    public void buildCatalogPropertiesRemovesJdbcCatalogNameFromMap() {
        // WHY: iceberg.jdbc.catalog_name is the positional catalog NAME, removed from the options map by legacy
        // initCatalog. MUTATION: leaving it in the map -> red (iceberg would treat it as an unknown option).
        Map<String, String> opts = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "jdbc", "uri", "jdbc:mysql://h/db", "warehouse", "s3://b/wh",
                        "iceberg.jdbc.catalog_name", "mycat")), Optional.empty(), false);
        Assertions.assertEquals("org.apache.iceberg.jdbc.JdbcCatalog", opts.get("catalog-impl"));
        Assertions.assertNull(opts.get("iceberg.jdbc.catalog_name"),
                "the jdbc catalog_name must be consumed positionally, not left in the options map");
    }

    @Test
    public void buildCatalogPropertiesHmsEmitsNoS3FileIoKeys() {
        // WHY: legacy iceberg HMS does NOT call toFileIOProperties — object-store access rides the HiveConf, not
        // the s3.* options. MUTATION: appending the base S3FileIO for HMS -> s3.endpoint present -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "hms")),
                Optional.of(new FakeS3CompatibleStorageProperties("S3").endpoint("https://s3").accessKey("AK")), false);
        Assertions.assertEquals(DorisHiveCatalog.class.getName(), opts.get("catalog-impl"));
        Assertions.assertNull(opts.get("s3.endpoint"), "HMS must not emit S3FileIO options");
        Assertions.assertNull(opts.get("s3.access-key-id"));
    }

    @Test
    public void buildCatalogPropertiesRestVendedPropagatesClientRegionWithoutBoundS3() {
        // WHY: a REST catalog with vended credentials binds NO fe-filesystem S3 storage (no static AK/SK/role ->
        // chosenS3 empty), yet iceberg S3FileIO still needs client.region or it falls through to the AWS SDK
        // DefaultAwsRegionProviderChain and the write commit fails with "Unable to load region". The raw s3.region
        // carried by copy-all is inert (iceberg reads client.region). Legacy toFileIOProperties supplied this in
        // its chosen==null branch. MUTATION: dropping the empty-chosenS3 region fallback -> client.region absent -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "rest", "uri", "https://rest",
                        "iceberg.rest.vended-credentials-enabled", "true", "s3.endpoint", "https://minio:9000",
                        "s3.region", "us-east-1")), Optional.empty(), false);
        Assertions.assertEquals("us-east-1", opts.get("client.region"),
                "vended REST (no bound S3) must still translate s3.region -> client.region");
    }

    @Test
    public void buildCatalogPropertiesRestRawGcsHadoopKeysPinNativeGcsFileIo() {
        // WHY: a REST catalog with an opaque warehouse configured only through raw fs.gs.* keys binds no typed
        // GCS storage (chosenS3 empty). Before iceberg-gcp was bundled, ResolvingFileIO fell back to HadoopFileIO,
        // which honors the keyfile; without the pin gs:// now resolves to GCSFileIO with ADC and ignores it.
        // MUTATION: drop the raw fs.gs.* pin -> io-impl absent -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "rest", "uri", "https://rest",
                        "warehouse", "analytics",
                        "fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem",
                        "fs.gs.auth.type", "SERVICE_ACCOUNT_JSON_KEYFILE",
                        "fs.gs.auth.service.account.json.keyfile", "/etc/gcs/key.json")),
                Optional.empty(), false);
        Assertions.assertEquals(NativeGcsResolvingFileIO.class.getName(), opts.get("io-impl"));
    }

    @Test
    public void buildCatalogPropertiesRestRawGcsHadoopKeysKeepExplicitFileIo() {
        // WHY: the raw fs.gs.* pin is a default only. MUTATION: put instead of putIfAbsent -> red.
        Map<String, String> raw = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "rest", "uri", "https://rest",
                        "fs.gs.auth.type", "SERVICE_ACCOUNT_JSON_KEYFILE",
                        "io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")),
                Optional.empty(), false);
        Assertions.assertEquals("org.apache.iceberg.hadoop.HadoopFileIO", raw.get("io-impl"));
        Map<String, String> rest = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "rest", "uri", "https://rest",
                        "fs.gs.auth.type", "SERVICE_ACCOUNT_JSON_KEYFILE",
                        "iceberg.rest.io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO")),
                Optional.empty(), false);
        Assertions.assertEquals("org.apache.iceberg.gcp.gcs.GCSFileIO", rest.get("io-impl"));
    }

    @Test
    public void buildCatalogPropertiesNonRestRawGcsHadoopKeysKeepSdkDefaultFileIo() {
        // WHY: the raw fs.gs.* default is REST-only, like the typed-binding pin. hms / hadoop / jdbc default to
        // HadoopFileIO and glue to S3FileIO; HMS emits no S3FileIO options, so pinning there would send s3a:// to
        // an unconfigured S3FileIO. MUTATION: drop the TYPE_REST check from the raw fs.gs.* default
        // -> io-impl present -> red.
        for (String catalogType : List.of("hms", "hadoop", "jdbc", "glue")) {
            Map<String, String> raw = new HashMap<>(Map.of("iceberg.catalog.type", catalogType,
                    "uri", "thrift://localhost:9083", "warehouse", "s3a://bucket/warehouse",
                    "iceberg.jdbc.uri", "jdbc:postgresql://localhost/iceberg",
                    "jdbc.user", "user", "jdbc.password", "password"));
            raw.putAll(Map.of("glue.access_key", "glue-ak", "glue.secret_key", "glue-sk",
                    "glue.region", "us-east-1", "fs.gs.auth.type", "SERVICE_ACCOUNT_JSON_KEYFILE"));
            Map<String, String> options = IcebergCatalogFactory.buildCatalogProperties(
                    IcebergCatalogProperties.of(raw), Optional.empty(), false);
            Assertions.assertFalse(options.containsKey("io-impl"), catalogType + " raw fs.gs.*");
        }
    }

    @Test
    public void buildCatalogPropertiesRestWithoutGcsKeysKeepsSdkDefaultFileIo() {
        // WHY: the pin must not override a REST server's recommended io-impl on catalogs that never configured
        // GCS. MUTATION: pin every REST catalog -> io-impl present -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "rest", "uri", "https://rest",
                        "warehouse", "analytics", "fs.s3a.endpoint", "https://minio:9000")),
                Optional.empty(), false);
        Assertions.assertFalse(opts.containsKey("io-impl"));
    }

    @Test
    public void buildCatalogPropertiesRestVendedResolvesRegionFromWidenedAliases() {
        // WHY: the empty-chosenS3 region fallback must scan the SAME region aliases legacy getRegionFromProperties
        // did (the fe-core S3Properties isRegionField set), not just {s3.region, aws.region, region, client.region}.
        // A vended REST catalog whose region arrives only via AWS_REGION or iceberg.rest.signing-region would
        // otherwise yield no client.region -> AWS SDK DefaultAwsRegionProviderChain -> "Unable to load region".
        // RED before widening: AWS_REGION (uppercase) does not match the narrow lowercase aws.region and
        // iceberg.rest.signing-region is absent from the narrow 4-alias set -> client.region null.
        Map<String, String> viaAwsRegion = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "rest", "uri", "https://rest",
                        "iceberg.rest.vended-credentials-enabled", "true", "AWS_REGION", "us-east-1")), Optional.empty(), false);
        Assertions.assertEquals("us-east-1", viaAwsRegion.get("client.region"),
                "region supplied only via AWS_REGION must translate to client.region");

        Map<String, String> viaSigningRegion = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "rest", "uri", "https://rest",
                        "iceberg.rest.vended-credentials-enabled", "true",
                        "iceberg.rest.signing-region", "eu-west-1")), Optional.empty(), false);
        Assertions.assertEquals("eu-west-1", viaSigningRegion.get("client.region"),
                "region supplied only via iceberg.rest.signing-region must translate to client.region");
    }

    // ---------------------------------------------------------------------
    // buildS3TablesCatalogProperties — bespoke s3tables options (NO catalog-impl, NO type removal)
    // ---------------------------------------------------------------------

    @Test
    public void buildS3TablesCatalogPropertiesEmitsS3FileIoAndWarehouseNoImpl() {
        // WHY: s3tables is NOT built via CatalogUtil — legacy IcebergS3TablesMetaStoreProperties hands the
        // 3-arg S3TablesCatalog.initialize a props map = getOrigProps + warehouse(=table-bucket ARN) +
        // manifest-cache + S3FileIO creds, and adds NEITHER "catalog-impl" NOR removes "type" (those are the
        // CatalogUtil path's concern). MUTATION: adding catalog-impl, removing type, or dropping S3FileIO -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildS3TablesCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "s3tables", "type", "iceberg",
                        "warehouse", "arn:aws:s3tables:us-east-1:1:bucket/b")),
                Optional.of(new FakeS3CompatibleStorageProperties("S3")
                        .endpoint("https://s3.us-east-1.amazonaws.com").region("us-east-1")
                        .accessKey("AK").secretKey("SK").sessionToken("TK").usePathStyle("true")), false);
        Assertions.assertEquals("arn:aws:s3tables:us-east-1:1:bucket/b", opts.get("warehouse"),
                "the table-bucket ARN warehouse must be carried through for the 3-arg initialize");
        Assertions.assertEquals("AK", opts.get("s3.access-key-id"));
        Assertions.assertEquals("SK", opts.get("s3.secret-access-key"));
        Assertions.assertEquals("TK", opts.get("s3.session-token"));
        Assertions.assertEquals("https://s3.us-east-1.amazonaws.com", opts.get("s3.endpoint"));
        Assertions.assertEquals("us-east-1", opts.get("client.region"));
        Assertions.assertEquals("true", opts.get("s3.path-style-access"));
        Assertions.assertNull(opts.get("catalog-impl"),
                "bespoke s3tables initialize must not receive a catalog-impl");
        Assertions.assertEquals("iceberg", opts.get("type"),
                "bespoke s3tables path does not perform the CatalogUtil 'type' removal");
    }

    @Test
    public void buildS3TablesCatalogPropertiesEmitsAssumeRoleWhenNoStaticCreds() {
        // WHY: with no static AK/SK but a role ARN, the FileIO credential block is the generic-S3 assume-role
        // keys (client.factory + aws.region + client.assume-role.{region,arn,external-id}) — the same path the
        // legacy putS3FileIOCredentialProperties ASSUME_ROLE branch emits. MUTATION: missing assume-role keys
        // OR leaking static AK/SK -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildS3TablesCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "s3tables", "warehouse", "arn:aws:s3tables:us-west-2:1:bucket/b")),
                Optional.of(new FakeS3CompatibleStorageProperties("S3").region("us-west-2")
                        .roleArn("arn:aws:iam::1:role/r").externalId("eid")), false);
        Assertions.assertEquals("org.apache.iceberg.aws.AssumeRoleAwsClientFactory", opts.get("client.factory"));
        Assertions.assertEquals("arn:aws:iam::1:role/r", opts.get("client.assume-role.arn"));
        Assertions.assertEquals("us-west-2", opts.get("client.assume-role.region"));
        Assertions.assertEquals("eid", opts.get("client.assume-role.external-id"));
        Assertions.assertEquals("us-west-2", opts.get("client.region"));
        Assertions.assertNull(opts.get("s3.access-key-id"), "no static creds were supplied");
    }

    @Test
    public void buildS3TablesCatalogPropertiesEmitsProviderChainWhenNoStaticNoRole() {
        // F14: s3tables FileIO with NO static creds and NO role -> PROVIDER_CHAIN. A non-DEFAULT
        // s3.credentials_provider_type pins client.credentials-provider (mirrors legacy putCredentialsProvider).
        // MUTATION: dropping the else branch in appendS3TablesFileIOProperties -> the key is absent -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildS3TablesCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "s3tables", "warehouse", "arn:aws:s3tables:us-west-2:1:bucket/b",
                        "s3.credentials_provider_type", "ENV")),
                Optional.of(new FakeS3CompatibleStorageProperties("S3").region("us-west-2")), false);
        Assertions.assertEquals(EnvironmentVariableCredentialsProvider.class.getName(),
                opts.get("client.credentials-provider"));
        Assertions.assertNull(opts.get("client.factory"), "no role -> no assume-role block");
    }

    @Test
    public void buildS3TablesCatalogPropertiesExplicitStaticCredsSuppressAssumeRole() {
        // WHY: s3tables uses legacy putS3FileIOCredentialProperties, whose getCredentialType is EXPLICIT-wins —
        // static AK/SK present returns BEFORE any assume-role keys, EVEN when a role ARN is ALSO configured. This
        // differs from the generic toS3FileIOProperties (rest/hadoop/jdbc) which always emits assume-role-if-role.
        // The s3tables path must NOT reuse the always-emit appendS3FileIOProperties helper. MUTATION: emitting the
        // assume-role block (client.factory / client.assume-role.*) when static creds are present -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildS3TablesCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "s3tables", "warehouse", "arn:aws:s3tables:us-west-2:1:bucket/b")),
                Optional.of(new FakeS3CompatibleStorageProperties("S3").region("us-west-2")
                        .accessKey("AK").secretKey("SK").roleArn("arn:aws:iam::1:role/r")), false);
        Assertions.assertEquals("AK", opts.get("s3.access-key-id"));
        Assertions.assertEquals("SK", opts.get("s3.secret-access-key"));
        Assertions.assertNull(opts.get("client.factory"),
                "EXPLICIT static creds must suppress the assume-role block on the s3tables path");
        Assertions.assertNull(opts.get("client.assume-role.arn"));
    }

    @Test
    public void buildS3TablesCatalogPropertiesWithoutStorageOmitsS3FileIo() {
        // WHY: with no bound S3-compatible storage AND no region alias in the props, only the base keys are present
        // (warehouse + manifest-cache) — no s3.* credential keys are fabricated, and client.region stays absent
        // because there is no region to propagate. (When a region IS present it is now emitted; see
        // buildS3TablesCatalogPropertiesPropagatesClientRegionWithoutBoundS3.) MUTATION: fabricating any s3.* -> red.
        Map<String, String> opts = IcebergCatalogFactory.buildS3TablesCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "s3tables", "warehouse", "arn:aws:s3tables:us-east-1:1:bucket/b")),
                Optional.empty(), false);
        Assertions.assertEquals("arn:aws:s3tables:us-east-1:1:bucket/b", opts.get("warehouse"));
        Assertions.assertNull(opts.get("s3.access-key-id"));
        Assertions.assertNull(opts.get("client.region"));
        Assertions.assertNull(opts.get("catalog-impl"));
    }

    @Test
    public void buildS3TablesCatalogPropertiesPropagatesClientRegionWithoutBoundS3() {
        // WHY: an EC2 instance-profile s3tables catalog (no bound storage) must still propagate an explicit
        // s3.region to the data-plane S3FileIO as client.region, or S3FileIO falls to IMDS /
        // DefaultAwsRegionProviderChain. Parallels the REST vended-cred region test. RED at HEAD (the old
        // ifPresent-only path emitted nothing without a storage). No s3.* credential keys (none are bound).
        Map<String, String> opts = IcebergCatalogFactory.buildS3TablesCatalogProperties(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "s3tables", "warehouse", "arn:aws:s3tables:us-east-1:1:bucket/b",
                        "s3.region", "us-east-1")),
                Optional.empty(), false);
        Assertions.assertEquals("us-east-1", opts.get("client.region"),
                "no-storage s3tables must propagate s3.region -> client.region for the data-plane S3FileIO");
        Assertions.assertNull(opts.get("s3.access-key-id"), "no credentials are bound");
    }

    // ---------------------------------------------------------------------
    // resolveCatalogName — jdbc positional vs default (the flavor now comes from the properties,
    // so each fixture names its own iceberg.catalog.type rather than passing one alongside)
    // ---------------------------------------------------------------------

    @Test
    public void resolveCatalogNameUsesJdbcCatalogNameForJdbc() {
        // WHY: legacy passes iceberg.jdbc.catalog_name as the catalog NAME (overriding the Doris catalog name).
        // MUTATION: returning the default name for jdbc -> red.
        Assertions.assertEquals("mycat", IcebergCatalogFactory.resolveCatalogName(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "jdbc",
                        "iceberg.jdbc.catalog_name", "mycat")), "doris_cat"));
    }

    @Test
    public void resolveCatalogNameThrowsWhenJdbcCatalogNameMissing() {
        // WHY: iceberg.jdbc.catalog_name is required (legacy @ConnectorProperty required=true); a missing value
        // must fail loud rather than silently fall back to the Doris catalog name. MUTATION: returning the default
        // -> no exception -> red.
        DorisConnectorException ex = Assertions.assertThrows(DorisConnectorException.class,
                () -> IcebergCatalogFactory.resolveCatalogName(
                        IcebergCatalogProperties.of(props("iceberg.catalog.type", "jdbc")), "doris_cat"));
        Assertions.assertTrue(ex.getMessage().contains("iceberg.jdbc.catalog_name"));
    }

    @Test
    public void resolveCatalogNameUsesDefaultForNonJdbc() {
        // WHY: every non-jdbc flavor uses the Doris catalog name. MUTATION: reading catalog_name for hms -> red.
        Assertions.assertEquals("doris_cat", IcebergCatalogFactory.resolveCatalogName(
                IcebergCatalogProperties.of(props("iceberg.catalog.type", "hms",
                        "iceberg.jdbc.catalog_name", "ignored")), "doris_cat"));
    }

    // ---------------------------------------------------------------------
    // buildHadoopConfiguration / assembleHiveConf — storage + HiveConf sinks
    // ---------------------------------------------------------------------

    @Test
    public void buildHadoopConfigurationAppliesStorageThenRawPassthrough() {
        // WHY: the conf carries the pre-computed storage config plus the raw fs./dfs./hadoop. passthrough for
        // inline keys. MUTATION: dropping the passthrough or the storage map -> red.
        Map<String, String> storage = new HashMap<>();
        storage.put("fs.s3a.endpoint", "https://s3");
        Configuration conf = IcebergCatalogFactory.buildHadoopConfiguration(
                props("dfs.nameservices", "ns1", "unrelated.key", "x"), storage);
        Assertions.assertEquals("https://s3", conf.get("fs.s3a.endpoint"));
        Assertions.assertEquals("ns1", conf.get("dfs.nameservices"));
        Assertions.assertNull(conf.get("unrelated.key"), "non fs./dfs./hadoop. keys must not be copied into the conf");
    }

    @Test
    public void assembleHiveConfLayersOverridesOverBase(@TempDir java.nio.file.Path tmp) throws Exception {
        // WHY: the external hive-site.xml named by hive.conf.resources is seeded first, then the
        // metastore-spi overrides win, so a connection key in the overrides correctly overrides the file.
        // MUTATION: reversing the order -> the base value would win -> red.
        // The connector resolves the file itself, so this drives the REAL file->HiveConf path: it writes a
        // real XML and reads the values back off the HiveConf.
        java.nio.file.Files.write(tmp.resolve("hive-site.xml"),
                ("<?xml version=\"1.0\"?><configuration>"
                        + "<property><name>hive.metastore.uris</name><value>thrift://from-file:9083</value></property>"
                        + "<property><name>base.only</name><value>kept</value></property>"
                        + "</configuration>").getBytes(java.nio.charset.StandardCharsets.UTF_8));

        String prev = System.getProperty("doris.hadoop.config.dir");
        System.setProperty("doris.hadoop.config.dir", tmp.toString() + java.io.File.separator);
        try {
            Map<String, String> overrides = new HashMap<>();
            overrides.put("hive.metastore.uris", "thrift://override:9083");
            HiveConf conf = IcebergCatalogFactory.assembleHiveConf("hive-site.xml", overrides);
            Assertions.assertEquals("thrift://override:9083", conf.get("hive.metastore.uris"));
            Assertions.assertEquals("kept", conf.get("base.only"));
        } finally {
            if (prev == null) {
                System.clearProperty("doris.hadoop.config.dir");
            } else {
                System.setProperty("doris.hadoop.config.dir", prev);
            }
        }
    }

    @Test
    public void assembleHiveConfFailsLoudOnMissingFile(@TempDir java.nio.file.Path tmp) {
        // WHY: the operator named a file carrying connection-critical settings; a missing file must fail
        // loud, never degrade to "connect with defaults". MUTATION: swallowing the miss -> red.
        String prev = System.getProperty("doris.hadoop.config.dir");
        System.setProperty("doris.hadoop.config.dir", tmp.toString() + java.io.File.separator);
        try {
            IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> IcebergCatalogFactory.assembleHiveConf("absent.xml", Collections.emptyMap()));
            Assertions.assertTrue(e.getMessage().contains("Config resource file does not exist"),
                    "message must name the unresolvable file; was: " + e.getMessage());
        } finally {
            if (prev == null) {
                System.clearProperty("doris.hadoop.config.dir");
            } else {
                System.setProperty("doris.hadoop.config.dir", prev);
            }
        }
    }

    @Test
    void nativeGcpCatalogUsesBearerFileIoAndNativeHadoopConfiguration() {
        for (String source : new String[] {"DEFAULT", "COMPUTE_ENGINE"}) {
            Map<String, String> raw = Map.of("provider", "GCP", "warehouse", "gs://bucket/warehouse",
                    "gs.endpoint", "https://storage.googleapis.com",
                    "gs.credential_provider_type", source,
                    "gs.impersonation_service_account", "target@test.iam.gserviceaccount.com");
            GcsFileSystemProperties storage = GcsFileSystemProperties.of(raw);
            for (String catalogType : List.of("hadoop", "rest", "jdbc", "hms")) {
                Map<String, String> properties = new HashMap<>(raw);
                properties.put("iceberg.catalog.type", catalogType);
                properties.put("uri", "jdbc".equals(catalogType) ? "jdbc:postgresql://localhost/iceberg"
                        : "hms".equals(catalogType) ? "thrift://localhost:9083" : "http://localhost:8181");
                properties.put("jdbc.user", "user");
                properties.put("jdbc.password", "password");
                properties.put("iceberg.jdbc.uri", "jdbc:postgresql://localhost/iceberg");
                Map<String, String> options = IcebergCatalogFactory.buildCatalogProperties(
                        IcebergCatalogProperties.of(properties), Optional.of(storage), false);
                Assertions.assertEquals(NativeGcsResolvingFileIO.class.getName(), options.get("io-impl"));
                Assertions.assertEquals(GcpS3FileIOAwsClientFactory.class.getName(),
                        options.get(S3FileIOProperties.CLIENT_FACTORY));
                Assertions.assertEquals(source, options.get("gs.credential_provider_type"));
                Assertions.assertEquals("https://storage.googleapis.com", options.get("s3.endpoint"));
                Assertions.assertEquals("target@test.iam.gserviceaccount.com",
                        options.get("gs.impersonation_service_account"));
            }
            Assertions.assertEquals("com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem",
                    storage.toHadoopConfigurationMap().get("fs.gs.impl"));
        }
    }

    @Test
    void nativeGcpCatalogPreservesExplicitFileIo(@TempDir java.nio.file.Path temp) throws Exception {
        Map<String, String> raw = new HashMap<>(Map.of("provider", "GCP",
                "warehouse", "gs://bucket/warehouse", "iceberg.catalog.type", "rest",
                "uri", "http://localhost:8181", "gs.credential_provider_type", "COMPUTE_ENGINE",
                "io-impl", HadoopFileIO.class.getName()));
        GcsFileSystemProperties storage = GcsFileSystemProperties.of(raw);
        Map<String, String> options = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(raw), Optional.of(storage), false);
        Assertions.assertEquals(HadoopFileIO.class.getName(), options.get("io-impl"));
        Configuration conf = IcebergCatalogFactory.buildHadoopConfiguration(raw,
                storage.toHadoopConfigurationMap());
        java.nio.file.Path metadata = temp.resolve("metadata.json");
        Files.writeString(metadata, "metadata", StandardCharsets.UTF_8);
        try (FileIO io = CatalogUtil.loadFileIO(options.get("io-impl"), options, conf);
                SeekableInputStream in = io.newInputFile(metadata.toUri().toString()).newStream()) {
            Assertions.assertEquals("metadata", new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    @Test
    void nativeGcpRestCatalogRoutesMixedLocationsByScheme() throws Exception {
        Map<String, String> raw = Map.of("provider", "GCP", "warehouse", "gs://bucket/warehouse",
                "iceberg.catalog.type", "rest", "uri", "http://localhost:8181",
                "gs.credential_provider_type", "COMPUTE_ENGINE",
                "gs.impersonation_service_account", "target@test.iam.gserviceaccount.com");
        GcsFileSystemProperties storage = GcsFileSystemProperties.of(raw);
        Map<String, String> options = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(raw), Optional.of(storage), false);
        Configuration conf = IcebergCatalogFactory.buildHadoopConfiguration(raw,
                storage.toHadoopConfigurationMap());
        // Replace the Hadoop transports only, so the real FileIO dispatch runs without cloud/HDFS services.
        for (String scheme : List.of("gs", "hdfs")) {
            conf.set("fs." + scheme + ".impl", RawLocalFileSystem.class.getName());
            conf.setBoolean("fs." + scheme + ".impl.disable.cache", true);
        }
        try (FileIO io = CatalogUtil.loadFileIO(options.get("io-impl"), options, conf)) {
            for (String location : List.of("gs://bucket/metadata.json", "hdfs://namenode/metadata.json")) {
                InputFile input = io.newInputFile(location, 10);
                Assertions.assertInstanceOf(HadoopInputFile.class, input, location);
                HadoopInputFile hadoopInput = (HadoopInputFile) input;
                try (FileSystem fs = hadoopInput.getFileSystem()) {
                    Assertions.assertInstanceOf(RawLocalFileSystem.class, fs);
                    Assertions.assertEquals("COMPUTE_ENGINE", fs.getConf().get("fs.gs.auth.type"));
                    Assertions.assertEquals("target@test.iam.gserviceaccount.com",
                            fs.getConf().get("fs.gs.auth.impersonation.service.account"));
                }
            }
            for (String scheme : List.of("s3", "s3a")) {
                Assertions.assertInstanceOf(S3InputFile.class, io.newInputFile(scheme + "://bucket/metadata.json", 10));
            }
        }
    }

    @Test
    void gcsNonNativeRestCatalogPinsGcsOnHadoopFileIo() {
        // WHY: bundling iceberg-gcp makes upstream ResolvingFileIO route gs:// to GCSFileIO for every GCS
        // catalog, while the Doris HMAC/anonymous path is fs.gs.*/fs.s3a.* behind HadoopFileIO. The pin
        // therefore may not depend on the credential mode: neither of these catalogs has a native
        // credential, so a pin kept inside the native-credential branch leaves io-impl unset and the
        // FE reads gs:// through GCSFileIO with ADC instead of the configured keys.
        // RESTCatalog is the one flavor whose SDK default is ResolvingFileIO, so the pin is needed here.
        // MUTATION: pinning only when getNativeCredential() is present -> io-impl absent -> red.
        List<Map<String, String>> rawVariants = List.of(
                // Doris GCS HMAC: the S3-interoperability keys, read by the fs.s3a.* dialect.
                Map.of("provider", "GCP", "warehouse", "gs://bucket/warehouse",
                        "iceberg.catalog.type", "rest", "uri", "http://localhost:8181",
                        "gs.access_key", "ak", "gs.secret_key", "sk"),
                // Public bucket: no credential at all.
                Map.of("provider", "GCP", "warehouse", "gs://bucket/warehouse",
                        "iceberg.catalog.type", "rest", "uri", "http://localhost:8181",
                        "gs.credential_provider_type", "ANONYMOUS"));
        for (Map<String, String> raw : rawVariants) {
            GcsFileSystemProperties storage = GcsFileSystemProperties.of(raw);
            Assertions.assertTrue(storage.getAuth().getNativeCredential().isEmpty(),
                    "the test must exercise the non-ADC branch: " + storage.getAuth().getMode());
            Map<String, String> options = IcebergCatalogFactory.buildCatalogProperties(
                    IcebergCatalogProperties.of(raw), Optional.of(storage), false);
            Assertions.assertEquals(NativeGcsResolvingFileIO.class.getName(), options.get("io-impl"),
                    "credential mode " + storage.getAuth().getMode() + " must still pin gs on HadoopFileIO");
        }
    }

    @Test
    void gcsNonNativeNonRestCatalogsKeepTheirSdkDefaultFileIo() {
        // WHY: only RESTCatalog defaults to ResolvingFileIO; HiveCatalog / HadoopCatalog / JdbcCatalog default to
        // HadoopFileIO, which already reads gs/s3/s3a through the fs.* configuration Doris builds, and GlueCatalog
        // defaults to S3FileIO with the s3.* options it emits itself. HMS also emits no S3FileIO options, so
        // pinning NativeGcsResolvingFileIO there sends s3a:// to an unconfigured S3FileIO.
        // MUTATION: pinning for every GCS binding regardless of flavor, or for any flavor besides rest
        // -> io-impl present -> red.
        for (String catalogType : List.of("hms", "hadoop", "jdbc", "glue")) {
            for (Map<String, String> credential : List.of(Map.of("gs.access_key", "ak", "gs.secret_key", "sk"),
                    Map.of("gs.credential_provider_type", "ANONYMOUS"))) {
                Map<String, String> raw = new HashMap<>(credential);
                raw.putAll(Map.of("provider", "GCP", "warehouse", "s3a://bucket/warehouse",
                        "iceberg.catalog.type", catalogType, "uri", "thrift://localhost:9083",
                        "iceberg.jdbc.uri", "jdbc:postgresql://localhost/iceberg",
                        "jdbc.user", "user", "jdbc.password", "password"));
                raw.putAll(Map.of("glue.access_key", "glue-ak", "glue.secret_key", "glue-sk",
                        "glue.region", "us-east-1"));
                Map<String, String> options = IcebergCatalogFactory.buildCatalogProperties(
                        IcebergCatalogProperties.of(raw), Optional.of(GcsFileSystemProperties.of(raw)), false);
                Assertions.assertFalse(options.containsKey("io-impl"), catalogType + " " + credential.keySet());
            }
        }
    }

    @Test
    void gcsHmacHmsCatalogReadsS3aThroughHadoopFileIo() throws Exception {
        // WHY: an existing HMS catalog on GCS HMAC keys with s3a:// metadata locations reads them through
        // HiveCatalog's default HadoopFileIO and the fs.s3a.* configuration; routing s3a:// to S3FileIO fails
        // because the HMS options carry no s3.endpoint / keys / client.region.
        // MUTATION: pinning NativeGcsResolvingFileIO for HMS HMAC -> s3a:// resolves to S3FileIO -> red.
        Map<String, String> raw = Map.of("provider", "GCP", "warehouse", "s3a://bucket/warehouse",
                "iceberg.catalog.type", "hms", "uri", "thrift://localhost:9083",
                "gs.access_key", "ak", "gs.secret_key", "sk");
        GcsFileSystemProperties storage = GcsFileSystemProperties.of(raw);
        Map<String, String> options = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(raw), Optional.of(storage), false);
        Configuration conf = IcebergCatalogFactory.buildHadoopConfiguration(raw,
                storage.toHadoopConfigurationMap());
        // Replace the Hadoop transport only, so the real FileIO dispatch runs without a GCS service.
        conf.set("fs.s3a.impl", RawLocalFileSystem.class.getName());
        conf.setBoolean("fs.s3a.impl.disable.cache", true);
        // HiveCatalog.initialize: no io-impl -> new HadoopFileIO(conf), else CatalogUtil.loadFileIO.
        String ioImpl = options.get("io-impl");
        try (FileIO io = ioImpl == null ? new HadoopFileIO(conf) : CatalogUtil.loadFileIO(ioImpl, options, conf)) {
            Assertions.assertInstanceOf(HadoopInputFile.class,
                    io.newInputFile("s3a://bucket/warehouse/db/t/metadata/v1.metadata.json", 10));
        }
    }

    @Test
    void gcsRestCatalogPreservesExplicitGoogleFileIo() {
        // WHY: an operator naming GCSFileIO explicitly (the google security type's documented setup) must
        // keep it; the gs:// pin is a default, so it may only putIfAbsent.
        // MUTATION: opts.put(io-impl) in the GCS block -> this explicit choice is overwritten -> red.
        Map<String, String> raw = new HashMap<>(Map.of("provider", "GCP", "warehouse", "gs://bucket/warehouse",
                "iceberg.catalog.type", "rest", "uri", "http://localhost:8181",
                "gs.access_key", "ak", "gs.secret_key", "sk",
                "iceberg.rest.io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO"));
        GcsFileSystemProperties storage = GcsFileSystemProperties.of(raw);
        Map<String, String> options = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(raw), Optional.of(storage), false);
        Assertions.assertEquals("org.apache.iceberg.gcp.gcs.GCSFileIO", options.get("io-impl"));
    }

    @Test
    void nativeGcpWarehouseAliasesSelectGoogleHadoopFileSystem() throws Exception {
        for (String scheme : List.of("gs", "s3", "s3a", "S3A")) {
            Map<String, String> raw = Map.of("provider", "GCP", "warehouse", scheme + "://bucket/warehouse",
                    "iceberg.catalog.type", "hadoop", "gs.credential_provider_type", "COMPUTE_ENGINE");
            GcsFileSystemProperties storage = GcsFileSystemProperties.of(raw);
            Map<String, String> options = IcebergCatalogFactory.buildCatalogProperties(
                    IcebergCatalogProperties.of(raw), Optional.of(storage), false);
            String warehouse = options.get("warehouse");
            Assertions.assertEquals("gs://bucket/warehouse", warehouse);
            Configuration conf = IcebergCatalogFactory.buildHadoopConfiguration(raw,
                    storage.toHadoopConfigurationMap());
            Assertions.assertEquals("com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem",
                    FileSystem.getFileSystemClass(new Path(warehouse).toUri().getScheme(), conf).getName());
        }
    }

    @Test
    void anonymousGcpCatalogUsesUnsignedFileIo() {
        Map<String, String> raw = Map.of("provider", "GCP", "warehouse", "gs://bucket/warehouse",
                "iceberg.catalog.type", "hadoop", "gs.credential_provider_type", "ANONYMOUS");
        Map<String, String> options = IcebergCatalogFactory.buildCatalogProperties(
                IcebergCatalogProperties.of(raw),
                Optional.of(GcsFileSystemProperties.of(raw)), false);
        Assertions.assertEquals(AnonymousS3FileIOAwsClientFactory.class.getName(),
                options.get(S3FileIOProperties.CLIENT_FACTORY));
        Assertions.assertFalse(options.containsKey(AwsClientProperties.CLIENT_CREDENTIALS_PROVIDER));
    }
}
