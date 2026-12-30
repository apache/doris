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

package org.apache.doris.filesystem.gcs;

import org.apache.doris.filesystem.properties.FsCacheKeys;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

class GcsFileSystemPropertiesTest {

    @Test
    void bind_appliesLegacyGcsDefaults() {
        GcsFileSystemProperties properties = GcsFileSystemProperties.of(Map.of(
                "gs.access_key", "ak",
                "gs.secret_key", "sk"));

        Assertions.assertEquals("https://storage.googleapis.com", properties.getEndpoint());
        Assertions.assertEquals("us-east1", properties.getRegion());
        Assertions.assertEquals("ak", properties.getAccessKey());
        Assertions.assertEquals("sk", properties.getSecretKey());
        Assertions.assertEquals("false", properties.getUsePathStyle());
        Assertions.assertEquals("100", properties.getMaxConnections());
        Assertions.assertEquals("10000", properties.getRequestTimeoutMs());
        Assertions.assertEquals("10000", properties.getConnectionTimeoutMs());
        Assertions.assertEquals("GCS", properties.providerName());
    }

    @Test
    void bind_prefersGsAliasOverS3AndAwsAliases() {
        GcsFileSystemProperties properties = GcsFileSystemProperties.of(Map.of(
                "gs.endpoint", "https://gs.example.com",
                "s3.endpoint", "https://s3.example.com",
                "AWS_ENDPOINT", "https://aws.example.com",
                "gs.access_key", "gs-ak",
                "AWS_ACCESS_KEY", "aws-ak",
                "gs.secret_key", "gs-sk",
                "AWS_SECRET_KEY", "aws-sk"));

        Assertions.assertEquals("https://gs.example.com", properties.getEndpoint());
        Assertions.assertEquals("gs-ak", properties.getAccessKey());
        Assertions.assertEquals("gs-sk", properties.getSecretKey());
    }

    @Test
    void bind_acceptsLegacyConverterShapedMap() {
        GcsFileSystemProperties properties = GcsFileSystemProperties.of(Map.of(
                "_STORAGE_TYPE_", "GCS",
                "provider", "GCP",
                "AWS_ENDPOINT", "https://storage.googleapis.com",
                "AWS_REGION", "us-east1",
                "AWS_ACCESS_KEY", "ak",
                "AWS_SECRET_KEY", "sk",
                "AWS_MAX_CONNECTIONS", "100",
                "use_path_style", "false"));

        Assertions.assertEquals("https://storage.googleapis.com", properties.getEndpoint());
        Assertions.assertEquals("ak", properties.getAccessKey());
    }

    @Test
    void toS3CompatibleKv_delegatesHmacToCanonicalAwsKeys() {
        Map<String, String> kv = GcsFileSystemProperties.of(Map.of(
                "gs.access_key", "ak",
                "gs.secret_key", "sk")).toS3CompatibleKv();

        Assertions.assertEquals("https://storage.googleapis.com", kv.get("AWS_ENDPOINT"));
        Assertions.assertEquals("us-east1", kv.get("AWS_REGION"));
        Assertions.assertEquals("ak", kv.get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("sk", kv.get("AWS_SECRET_KEY"));
        Assertions.assertFalse(kv.containsKey("AWS_CREDENTIALS_PROVIDER_TYPE"));
    }

    @Test
    void toS3CompatibleKv_defaultsToAdcWithoutStaticCredentials() {
        Map<String, String> kv = GcsFileSystemProperties.of(Map.of(
                "gs.endpoint", "https://storage.googleapis.com")).toS3CompatibleKv();

        Assertions.assertEquals("DEFAULT", kv.get("gs.credential_provider_type"));
        Assertions.assertFalse(kv.containsKey("AWS_CREDENTIALS_PROVIDER_TYPE"));
    }

    @Test
    void toMap_tagsGcpProviderForBackendParity() {
        Map<String, String> kv = GcsFileSystemProperties.of(Map.of(
                "gs.access_key", "ak",
                "gs.secret_key", "sk")).toMap();

        Assertions.assertEquals("GCP", kv.get("provider"));
    }

    @Test
    void toHadoopConfigurationMap_usesNativeAdcWithoutStaticCredentials() {
        Map<String, String> cfg = GcsFileSystemProperties.of(Map.of(
                "gs.endpoint", "https://storage.googleapis.com")).toHadoopConfigurationMap();

        Assertions.assertEquals("com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem", cfg.get("fs.gs.impl"));
        Assertions.assertEquals("APPLICATION_DEFAULT", cfg.get("fs.gs.auth.type"));
        Assertions.assertFalse(cfg.containsKey("fs.s3a.aws.credentials.provider"));
    }

    @Test
    void nativeHadoopUsesConfiguredEndpoint() {
        for (String endpoint : new String[] {"storage.googleapis.com", "https://storage.googleapis.com/",
                "https://storage.us-central1.rep.googleapis.com", "https://us-central1-storage.googleapis.com"}) {
            GcsFileSystemProperties props = GcsFileSystemProperties.of(Map.of(
                    "gs.endpoint", endpoint, "gs.credential_provider_type", "COMPUTE_ENGINE"));
            String expected = endpoint.contains("://") ? endpoint : "https://" + endpoint;
            Assertions.assertEquals(expected.endsWith("/") ? expected : expected + "/",
                    props.toHadoopConfigurationMap().get("fs.gs.storage.root.url"));
        }
    }

    @Test
    void nativeOauthRejectsUntrustedEndpointsButPreservesHmacAndAnonymous() {
        for (String endpoint : new String[] {"https://attacker.example", "http://storage.googleapis.com",
                "https://storage.googleapis.com.attacker.example", "https://storage.googleapis.com@attacker.example",
                "https://storage.googleapis.com:8443", "https://bucket.storage.googleapis.com",
                "https://bucket.us-central1-storage.googleapis.com",
                "https://bucket.storage.us-central1.rep.googleapis.com"}) {
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> GcsFileSystemProperties.of(Map.of("gs.endpoint", endpoint)));
            Assertions.assertDoesNotThrow(() -> GcsFileSystemProperties.of(Map.of(
                    "gs.endpoint", endpoint, "gs.access_key", "ak", "gs.secret_key", "sk")));
            Assertions.assertDoesNotThrow(() -> GcsFileSystemProperties.of(Map.of(
                    "gs.endpoint", endpoint, "gs.credential_provider_type", "ANONYMOUS")));
        }
    }

    @Test
    void toHadoopConfigurationMap_simpleProviderWithStaticCredentials() {
        Map<String, String> cfg = GcsFileSystemProperties.of(Map.of(
                "gs.access_key", "ak",
                "gs.secret_key", "sk")).toHadoopConfigurationMap();

        Assertions.assertEquals("org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
                cfg.get("fs.s3a.aws.credentials.provider"));
        Assertions.assertEquals("ak", cfg.get("fs.s3a.access.key"));
        Assertions.assertEquals("sk", cfg.get("fs.s3a.secret.key"));
    }

    @Test
    void toHadoopConfigurationMap_keysFileSystemCacheByCredentialFingerprint() {
        GcsFileSystemProperties properties = GcsFileSystemProperties.of(Map.of(
                "gs.access_key", "ak",
                "gs.secret_key", "sk"));
        GcsFileSystemProperties otherCredentials = GcsFileSystemProperties.of(Map.of(
                "gs.access_key", "other-ak",
                "gs.secret_key", "other-sk"));

        Map<String, String> hadoopKv = properties.toHadoopConfigurationMap();

        // The Hadoop FileSystem cache stays on. Instead of the retired blanket
        // fs.<scheme>.impl.disable.cache=true, every scheme this storage can be opened with carries
        // its credential fingerprint, which the Doris-patched FileSystem folds into its cache key.
        for (String scheme : List.of("gs", "s3", "s3a")) {
            Assertions.assertNull(hadoopKv.get("fs." + scheme + ".impl.disable.cache"), scheme);
            Assertions.assertEquals(properties.fsCacheFingerprint(),
                    hadoopKv.get(FsCacheKeys.fsCacheKeyProperty(scheme)), scheme);
        }
        // Never the shared, scheme-less name: per-scheme names are what keep a merge lossless.
        Assertions.assertNull(hadoopKv.get(FsCacheKeys.FS_CACHE_KEY_PROPERTY));
        Assertions.assertNotEquals(properties.fsCacheFingerprint(), otherCredentials.fsCacheFingerprint());
    }

    @Test
    void of_rejectsInvalidUsePathStyle() {
        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> GcsFileSystemProperties.of(Map.of(
                        "gs.access_key", "ak",
                        "gs.secret_key", "sk",
                        "gs.use_path_style", "maybe")));
        Assertions.assertTrue(e.getMessage().contains("use_path_style"), e.getMessage());
    }

    @Test
    void of_rejectsSessionTokenWithoutStaticCredentials() {
        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> GcsFileSystemProperties.of(Map.of("gs.session_token", "token")));
        Assertions.assertTrue(e.getMessage().contains("session token"), e.getMessage());
    }

    @Test
    void validate_rejectsAccessKeyWithoutSecretKey() {
        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> GcsFileSystemProperties.of(Map.of("gs.access_key", "ak")));
        Assertions.assertTrue(e.getMessage().contains("gs.access_key and gs.secret_key"),
                e.getMessage());
    }

    @Test
    void validate_rejectsAwsOnlyCredentialOptions() {
        IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                () -> GcsFileSystemProperties.of(Map.of(
                        "gs.access_key", "ak",
                        "gs.secret_key", "sk",
                        "sts.role_arn", "arn:aws:iam::1:role/x")));
        Assertions.assertTrue(e.getMessage().contains("HMAC"), e.getMessage());
    }

    @Test
    void metadataCredentialsDoNotSelectOrInvalidateGcsAuthentication() {
        Map<String, String> metadata = Map.of(
                "glue.role_arn", "arn:aws:iam::1:role/metadata",
                "glue.external_id", "metadata-external-id",
                "glue.credentials_provider_type", "INSTANCE_PROFILE",
                "iceberg.rest.credentials_provider_type", "SYSTEM_PROPERTIES");
        for (String mode : List.of("DEFAULT", "COMPUTE_ENGINE", "ANONYMOUS", "HMAC")) {
            Map<String, String> raw = new HashMap<>(metadata);
            raw.put("provider", "GCP");
            if ("HMAC".equals(mode)) {
                raw.put("gs.access_key", "gcs-ak");
                raw.put("gs.secret_key", "gcs-sk");
            } else {
                raw.put("gs.credential_provider_type", mode);
            }
            GcsFileSystemProperties properties = GcsFileSystemProperties.of(raw);
            Map<String, String> backend = properties.toMap();
            Assertions.assertEquals(raw, properties.rawProperties());
            if ("ANONYMOUS".equals(mode)) {
                Assertions.assertEquals("ANONYMOUS", backend.get("AWS_CREDENTIALS_PROVIDER_TYPE"));
            } else {
                Assertions.assertFalse(backend.containsKey("AWS_CREDENTIALS_PROVIDER_TYPE"));
            }
            Assertions.assertEquals("", properties.getRoleArn());
            Assertions.assertEquals("", properties.getExternalId());
            for (String key : metadata.keySet()) {
                Assertions.assertFalse(backend.containsKey(key), key);
            }
            // Actual AWS storage credentials must still conflict with GCS authentication.
            for (Map.Entry<String, String> credential : Map.of(
                    "s3.role_arn", "arn:aws:iam::1:role/storage",
                    "sts.role_arn", "arn:aws:iam::1:role/storage",
                    "s3.credentials_provider_type", "INSTANCE_PROFILE").entrySet()) {
                Map<String, String> conflicting = new HashMap<>(raw);
                conflicting.put(credential.getKey(), credential.getValue());
                Assertions.assertThrows(IllegalArgumentException.class,
                        () -> GcsFileSystemProperties.of(conflicting), mode + ": " + credential.getKey());
            }
        }
    }

    @Test
    void toString_masksAllCredentials() {
        String rendered = GcsFileSystemProperties.of(Map.of(
                "gs.access_key", "gcs-ak-plain",
                "gs.secret_key", "gcs-sk-plain",
                "gs.session_token", "gcs-token-plain")).toString();

        Assertions.assertFalse(rendered.contains("gcs-sk-plain"), rendered);
        Assertions.assertFalse(rendered.contains("gcs-token-plain"), rendered);
        Assertions.assertFalse(rendered.contains("gcs-ak-plain"), rendered);
        Assertions.assertTrue(rendered.contains("accessKey=***"), rendered);
    }

    @Test
    void bind_readsBucketFromS3AliasThenAwsAlias() {
        // Legacy AbstractS3CompatibleProperties.getBucket() reads s3.bucket before AWS_BUCKET for
        // every S3-compatible dialect, so both spellings must bind and s3.bucket must win.
        Assertions.assertEquals("from-s3-alias", GcsFileSystemProperties.of(Map.of(
                "s3.bucket", "from-s3-alias")).getBucket());
        Assertions.assertEquals("from-aws-alias", GcsFileSystemProperties.of(Map.of(
                "AWS_BUCKET", "from-aws-alias")).getBucket());
        Assertions.assertEquals("from-s3-alias", GcsFileSystemProperties.of(Map.of(
                "s3.bucket", "from-s3-alias",
                "AWS_BUCKET", "from-aws-alias")).getBucket());
    }

    @Test
    void region_isFixedAndNotUserConfigurable() {
        // Legacy GCSProperties declares region as a plain constant with no @ConnectorProperty:
        // GCS resolves the region by bucket internally, the value exists only for S3 signing.
        Assertions.assertEquals("us-east1", GcsFileSystemProperties.of(Map.of(
                "gs.region", "europe-west1",
                "AWS_REGION", "europe-west1")).getRegion());
    }

    @Test
    void nativeModesPropagateToBackendHadoopAndCache() {
        for (String mode : new String[] {"DEFAULT", "COMPUTE_ENGINE"}) {
            for (String account : new String[] {"", "target@test.iam.gserviceaccount.com"}) {
                GcsFileSystemProperties props = GcsFileSystemProperties.of(Map.of(
                        "provider", "GCP", "gs.credential_provider_type", mode,
                        "gs.impersonation_service_account", account));
                Assertions.assertEquals(mode, props.toMap().get("gs.credential_provider_type"));
                Assertions.assertEquals(account, props.toMap().getOrDefault("gs.impersonation_service_account", ""));
                Assertions.assertFalse(props.toMap().containsKey("AWS_CREDENTIALS_PROVIDER_TYPE"));
                Assertions.assertEquals(mode.equals("DEFAULT") ? "APPLICATION_DEFAULT" : mode,
                        props.toHadoopConfigurationMap().get("fs.gs.auth.type"));
                Assertions.assertEquals(account,
                        props.toHadoopConfigurationMap().get("fs.gs.auth.impersonation.service.account"));
                Assertions.assertEquals(mode, props.matchedProperties().get("gs.credential_provider_type"));
                Assertions.assertEquals(account, props.matchedProperties().get("gs.impersonation_service_account"));
            }
        }
    }

    @Test
    void nativeHadoopEndpointCannotBeOverriddenByRawProperties() {
        for (String mode : new String[] {"DEFAULT", "COMPUTE_ENGINE"}) {
            for (String key : new String[] {"fs.gs.storage.root.url", "fs.gs.storage.service.path",
                    "fs.gs.token.server.url"}) {
                IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                        () -> GcsFileSystemProperties.of(Map.of("provider", "GCP",
                                "gs.credential_provider_type", mode, key, "https://untrusted.example/")));
                Assertions.assertTrue(error.getMessage().contains(key));
            }
        }
        GcsFileSystemProperties nativeProps = GcsFileSystemProperties.of(Map.of("provider", "GCP",
                "gs.endpoint", "https://us-central1-storage.googleapis.com"));
        Assertions.assertEquals("https://us-central1-storage.googleapis.com/",
                nativeProps.toHadoopConfigurationMap().get("fs.gs.storage.root.url"));
        // The restriction applies to native OAuth; preserve legacy HMAC Hadoop configuration.
        Assertions.assertDoesNotThrow(() -> GcsFileSystemProperties.of(Map.of("provider", "GCP",
                "gs.access_key", "ak", "gs.secret_key", "sk", "fs.gs.storage.root.url", "https://custom.example/")));
    }

    @Test
    void nativeHadoopAuthCannotBeOverriddenByRawProperties() {
        List<Map<String, String>> nativeModes = List.of(
                Map.of("provider", "GCP"),
                Map.of("provider", "GCP", "gs.credential_provider_type", "DEFAULT"),
                Map.of("provider", "GCP", "gs.credential_provider_type", "COMPUTE_ENGINE"));
        Map<String, String> overrides = Map.of(
                "fs.gs.auth.type", "UNAUTHENTICATED",
                "fs.gs.auth.impersonation.service.account", "other@test.iam.gserviceaccount.com",
                "fs.gs.auth.service.account.json.keyfile", "/tmp/other-service-account.json");
        for (Map<String, String> mode : nativeModes) {
            for (String account : new String[] {"", "target@test.iam.gserviceaccount.com"}) {
                overrides.forEach((key, value) -> {
                    Map<String, String> properties = new HashMap<>(mode);
                    if (!account.isEmpty()) {
                        properties.put("gs.impersonation_service_account", account);
                    }
                    properties.put(key, value);
                    IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                            () -> GcsFileSystemProperties.of(properties));
                    Assertions.assertTrue(error.getMessage().contains(key));
                    Assertions.assertTrue(error.getMessage().contains("gs.credential_provider_type"));
                    Assertions.assertTrue(error.getMessage().contains("gs.impersonation_service_account"));
                });
            }
        }
        // An empty raw value must not clear the selected impersonation identity either.
        Assertions.assertThrows(IllegalArgumentException.class, () -> GcsFileSystemProperties.of(Map.of(
                "provider", "GCP", "gs.impersonation_service_account", "target@test.iam.gserviceaccount.com",
                "fs.gs.auth.impersonation.service.account", "")));
    }

    @Test
    void nativeHadoopAuthValidationPreservesOtherModesAndUnrelatedProperties() {
        Assertions.assertDoesNotThrow(() -> GcsFileSystemProperties.of(Map.of(
                "provider", "GCP", "gs.access_key", "ak", "gs.secret_key", "sk",
                "fs.gs.auth.type", "UNAUTHENTICATED")));
        Assertions.assertDoesNotThrow(() -> GcsFileSystemProperties.of(Map.of(
                "provider", "GCP", "gs.credential_provider_type", "ANONYMOUS",
                "fs.gs.auth.type", "UNAUTHENTICATED")));
        GcsFileSystemProperties props = GcsFileSystemProperties.of(Map.of(
                "provider", "GCP", "gs.credential_provider_type", "COMPUTE_ENGINE",
                "gs.impersonation_service_account", "target@test.iam.gserviceaccount.com",
                "fs.gs.http.max.retry", "3"));
        Assertions.assertEquals("COMPUTE_ENGINE", props.toHadoopConfigurationMap().get("fs.gs.auth.type"));
        Assertions.assertEquals("target@test.iam.gserviceaccount.com",
                props.toHadoopConfigurationMap().get("fs.gs.auth.impersonation.service.account"));
    }

    @Test
    void explicitAnonymousUsesUnsignedBackendAndHadoop() {
        GcsFileSystemProperties props = GcsFileSystemProperties.of(Map.of(
                "provider", "GCP", "gs.credential_provider_type", "ANONYMOUS"));
        Assertions.assertEquals("ANONYMOUS", props.toMap().get("AWS_CREDENTIALS_PROVIDER_TYPE"));
        Assertions.assertFalse(props.toMap().containsKey("gs.credential_provider_type"));
        Assertions.assertEquals("org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider",
                props.toHadoopConfigurationMap().get("fs.s3a.aws.credentials.provider"));
    }

    @Test
    void inferredAdcAndExplicitAdcHaveSameAuthenticationCacheIdentity() {
        GcsFileSystemProperties implicit = GcsFileSystemProperties.of(Map.of("provider", "GCP"));
        GcsFileSystemProperties explicit = GcsFileSystemProperties.of(Map.of(
                "provider", "GCP", "gs.credential_provider_type", "DEFAULT"));
        Assertions.assertEquals(implicit.matchedProperties(), explicit.matchedProperties());
        Assertions.assertEquals(implicit.toMap(), explicit.toMap());
    }

    @Test
    void accessTokenPropertiesEmitBackendKeysAndRejectPersistenceOrHadoop() {
        GcsFileSystemProperties gsForm = GcsFileSystemProperties.of(Map.of(
                "gs.oauth2.token", "ya29.catalog-token",
                "gs.oauth2.token-expires-at", "4102444800000"));
        GcsFileSystemProperties explicitForm = GcsFileSystemProperties.of(Map.of(
                "gs.credential_provider_type", "ACCESS_TOKEN",
                "gs.oauth2.token", "ya29.catalog-token",
                "gs.oauth2.token-expires-at", "4102444800000"));
        Assertions.assertEquals(gsForm.matchedProperties(), explicitForm.matchedProperties());
        Assertions.assertEquals("ACCESS_TOKEN", gsForm.toMap().get("gs.credential_provider_type"));
        Assertions.assertEquals("ya29.catalog-token", gsForm.toMap().get("gs.oauth2.token"));
        Assertions.assertEquals("4102444800000", gsForm.toMap().get("gs.oauth2.token-expires-at"));
        Assertions.assertFalse(gsForm.toMap().containsKey("AWS_CREDENTIALS_PROVIDER_TYPE"));
        Assertions.assertThrows(IllegalArgumentException.class, gsForm::toHadoopConfigurationMap);
        Assertions.assertThrows(IllegalArgumentException.class, () -> new GcsFileSystemProvider()
                .resolveAuthentication(Map.of("gs.oauth2.token", "ya29.catalog-token")));

        // SDK-only gcs.oauth2.token on non-vended catalogs must leave static HMAC and Hadoop config intact.
        GcsFileSystemProperties hmacWithSdkToken = GcsFileSystemProperties.of(Map.of(
                "provider", "GCP",
                "gs.access_key", "ak",
                "gs.secret_key", "sk",
                "gcs.oauth2.token", "ya29.sdk-token"));
        Assertions.assertEquals("ak", hmacWithSdkToken.toMap().get("AWS_ACCESS_KEY"));
        Assertions.assertDoesNotThrow(hmacWithSdkToken::toHadoopConfigurationMap);
    }
}
