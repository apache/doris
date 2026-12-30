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

package org.apache.doris.filesystem.gcs.auth;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

public class GcsAuthResolverTest {
    @Test
    public void testExplicitS3FlagRejectsNativeKeysBeforeResolvingCredentials() {
        for (String key : new String[] {GcpCredential.CREDENTIAL_PROVIDER_TYPE,
                GcpCredential.IMPERSONATION_SERVICE_ACCOUNT}) {
            Map<String, String> props = new HashMap<>();
            props.put("fs.s3.support", "true");
            props.put(key, "");
            IllegalArgumentException failure = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> GcsAuthResolver.resolve(props));
            Assertions.assertTrue(failure.getMessage().contains("fs.s3.support"));
        }
    }

    @Test
    public void testDefaultAndExplicitModes() {
        Map<String, String> props = new HashMap<>();
        Assertions.assertFalse(GcsAuthResolver.resolve(props).isPresent());
        props.put("provider", "GCP");
        Assertions.assertEquals(GcsAuth.Mode.ADC, GcsAuthResolver.resolve(props).get().getMode());
        for (String provider : new String[] {"DEFAULT", "COMPUTE_ENGINE", "ANONYMOUS"}) {
            props.put(GcpCredential.CREDENTIAL_PROVIDER_TYPE, provider);
            GcsAuth auth = GcsAuthResolver.resolve(props).get();
            Assertions.assertEquals(provider.equals("DEFAULT") ? GcsAuth.Mode.ADC : GcsAuth.Mode.valueOf(provider),
                    auth.getMode());
            Assertions.assertEquals(!provider.equals("ANONYMOUS"), auth.getNativeCredential().isPresent());
        }
    }

    @Test
    public void testImpersonationAndFactoryUseResolvedCredentials() {
        Map<String, String> props = new HashMap<>();
        props.put(GcpCredential.IMPERSONATION_SERVICE_ACCOUNT, "target@test.iam.gserviceaccount.com");
        GcsAuth auth = GcsAuthResolver.resolve(props).get();
        Assertions.assertEquals(GcsAuth.Mode.ADC, auth.getMode());
        GcpCredential credential = auth.getNativeCredential().orElseThrow();
        Assertions.assertEquals(auth.getNativeCredential().get().getCredentialProviderType(),
                credential.getCredentialProviderType());
        Assertions.assertEquals("target@test.iam.gserviceaccount.com", credential.getImpersonationServiceAccount());
    }

    @Test
    public void testHmacAliasesDoNotAcquireAdc() {
        for (String[] keys : new String[][] {{"gs.access_key", "gs.secret_key"},
                {"s3.access_key", "s3.secret_key"}, {"AWS_ACCESS_KEY", "AWS_SECRET_KEY"},
                {"ACCESS_KEY", "SECRET_KEY"}}) {
            Map<String, String> props = new HashMap<>();
            props.put("provider", "GCP");
            props.put(keys[0], "ak");
            props.put(keys[1], "sk");
            Assertions.assertEquals(GcsAuth.Mode.HMAC, GcsAuthResolver.resolve(props).get().getMode());
            Assertions.assertFalse(GcsAuthResolver.resolve(props).get().getNativeCredential().isPresent());
            // Vault ALTER may supply just one HMAC field; it must not inject native credentials.
            props.remove(keys[1]);
            Assertions.assertEquals(GcsAuth.Mode.HMAC, GcsAuthResolver.resolve(props).get().getMode());
        }
    }

    @Test
    public void testLegacyS3HmacRequiresGcsSelector() {
        Map<String, String> props = new HashMap<>();
        props.put("provider", "S3");
        props.put("s3.access_key", "ak");
        props.put("s3.secret_key", "sk");
        Assertions.assertFalse(GcsAuthResolver.resolve(props).isPresent());
        props.put("s3.endpoint", "storage.googleapis.com");
        Assertions.assertEquals(GcsAuth.Mode.HMAC, GcsAuthResolver.resolve(props).get().getMode());
        for (String provider : new String[] {"AZURE", "OSS"}) {
            props.put("provider", provider);
            Assertions.assertFalse(GcsAuthResolver.resolve(props).isPresent());
        }
        props.put("provider", "S3");
        props.put(GcpCredential.CREDENTIAL_PROVIDER_TYPE, "DEFAULT");
        Assertions.assertThrows(IllegalArgumentException.class, () -> GcsAuthResolver.resolve(props));
    }

    @Test
    public void testExplicitS3OmittedAuthenticationPreservesDefaultChain() {
        Map<String, String> props = new HashMap<>();
        props.put("provider", "s3");
        Assertions.assertFalse(GcsAuthResolver.resolve(props).isPresent());
        props.put("s3.endpoint", "https://storage.googleapis.com");
        Assertions.assertFalse(GcsAuthResolver.resolve(props).isPresent());

        props.put("s3.credentials_provider_type", "DEFAULT");
        Assertions.assertFalse(GcsAuthResolver.resolve(props).isPresent());
        props.put("s3.credentials_provider_type", "ANONYMOUS");
        Assertions.assertEquals(GcsAuth.Mode.ANONYMOUS, GcsAuthResolver.resolve(props).get().getMode());
        props.remove("s3.credentials_provider_type");
        props.put("provider", "GCP");
        Assertions.assertEquals(GcsAuth.Mode.ADC, GcsAuthResolver.resolve(props).get().getMode());
        props.remove("provider");
        Assertions.assertEquals(GcsAuth.Mode.ADC, GcsAuthResolver.resolve(props).get().getMode());
    }

    @Test
    public void testLegacyGcpDefaultChainDoesNotAcquireAdc() {
        for (String key : new String[] {"s3.credentials_provider_type", "AWS_CREDENTIALS_PROVIDER_TYPE"}) {
            Map<String, String> props = new HashMap<>();
            props.put("provider", "GCP");
            props.put(key, " default ");
            GcsAuth auth = GcsAuthResolver.resolve(props).orElseThrow();
            Assertions.assertEquals(GcsAuth.Mode.HMAC, auth.getMode());
            Assertions.assertFalse(auth.getNativeCredential().isPresent());
            Assertions.assertFalse(auth.isAnonymous());
            // Native selectors still conflict with an explicitly selected AWS credential chain.
            props.put(GcpCredential.CREDENTIAL_PROVIDER_TYPE, "DEFAULT");
            Assertions.assertThrows(IllegalArgumentException.class, () -> GcsAuthResolver.resolve(props));
            props.remove(GcpCredential.CREDENTIAL_PROVIDER_TYPE);
            props.put(GcpCredential.IMPERSONATION_SERVICE_ACCOUNT, "target@test.iam.gserviceaccount.com");
            Assertions.assertThrows(IllegalArgumentException.class, () -> GcsAuthResolver.resolve(props));
        }
    }

    @Test
    public void testLegacyStaticKeysTakePrecedenceOverAnonymous() {
        for (String selector : new String[] {"s3.credentials_provider_type", "AWS_CREDENTIALS_PROVIDER_TYPE"}) {
            for (String[] keys : new String[][] {{"gs.access_key", "gs.secret_key"},
                    {"s3.access_key", "s3.secret_key"}, {"AWS_ACCESS_KEY", "AWS_SECRET_KEY"},
                    {"ACCESS_KEY", "SECRET_KEY"}}) {
                Map<String, String> props = new HashMap<>();
                props.put("provider", "GCP");
                props.put(selector, " anonymous ");
                props.put(keys[0], "ak");
                props.put(keys[1], "sk");
                GcsAuth auth = GcsAuthResolver.resolve(props).orElseThrow();
                Assertions.assertEquals(GcsAuth.Mode.HMAC, auth.getMode());
                Assertions.assertFalse(auth.isAnonymous());
                Assertions.assertTrue(auth.getNativeCredential().isEmpty());
                for (String mode : new String[] {"DEFAULT", "COMPUTE_ENGINE", "ANONYMOUS"}) {
                    props.put(GcpCredential.CREDENTIAL_PROVIDER_TYPE, mode);
                    Assertions.assertThrows(IllegalArgumentException.class, () -> GcsAuthResolver.resolve(props));
                }
                props.remove(GcpCredential.CREDENTIAL_PROVIDER_TYPE);
                props.put(GcpCredential.IMPERSONATION_SERVICE_ACCOUNT, "target@test.iam.gserviceaccount.com");
                Assertions.assertThrows(IllegalArgumentException.class, () -> GcsAuthResolver.resolve(props));
                props.remove(GcpCredential.IMPERSONATION_SERVICE_ACCOUNT);
                // Partial vault patches must also retain HMAC authentication.
                props.remove(keys[1]);
                Assertions.assertEquals(GcsAuth.Mode.HMAC, GcsAuthResolver.resolve(props).orElseThrow().getMode());
                props.remove(keys[0]);
                props.put(keys[1], "sk");
                Assertions.assertEquals(GcsAuth.Mode.HMAC, GcsAuthResolver.resolve(props).orElseThrow().getMode());
                props.remove(keys[1]);
                Assertions.assertTrue(GcsAuthResolver.resolve(props).orElseThrow().isAnonymous());
            }
        }
    }

    @Test
    public void testOtherProvidersAndConflictingNativeProperties() {
        for (String provider : new String[] {"S3", "AZURE", "OSS"}) {
            Map<String, String> props = new HashMap<>();
            props.put("provider", provider);
            props.put("s3.endpoint", "storage.googleapis.com");
            Assertions.assertFalse(GcsAuthResolver.resolve(props).isPresent());
            props.put(GcpCredential.CREDENTIAL_PROVIDER_TYPE, "DEFAULT");
            Assertions.assertThrows(IllegalArgumentException.class, () -> GcsAuthResolver.resolve(props));
        }
        Map<String, String> props = new HashMap<>();
        props.put(GcpCredential.CREDENTIAL_PROVIDER_TYPE, "");
        Assertions.assertThrows(IllegalArgumentException.class, () -> GcsAuthResolver.resolve(props));
    }

    @Test
    public void testEndpointAliasesResolveGcsByUriHost() {
        for (String key : new String[] {"s3.endpoint", "AWS_ENDPOINT", "endpoint", "ENDPOINT"}) {
            for (String endpoint : new String[] {"storage.googleapis.com", "storage.googleapis.com:443",
                    "https://storage.googleapis.com/", "https://storage.googleapis.com:443/",
                    "HTTPS://STORAGE.GOOGLEAPIS.COM", "https://storage.us-east1.rep.googleapis.com",
                    "https://us-east1-storage.googleapis.com", "https://bucket.storage.googleapis.com"}) {
                Map<String, String> props = new HashMap<>();
                props.put(key, endpoint);
                Assertions.assertTrue(GcsAuthResolver.guessIsGcs(props), endpoint);
                Assertions.assertEquals(GcsAuth.Mode.ADC, GcsAuthResolver.resolve(props).orElseThrow().getMode());
                props.put("s3.access_key", "ak");
                props.put("s3.secret_key", "sk");
                Assertions.assertEquals(GcsAuth.Mode.HMAC, GcsAuthResolver.resolve(props).orElseThrow().getMode());
            }
        }
    }

    @Test
    public void testEndpointInferenceRejectsForeignAndMalformedHosts() {
        for (String endpoint : new String[] {"https://notstorage.googleapis.com",
                "https://storage.googleapis.com.example.com", "https://example.com/storage.googleapis.com",
                "https://storage.googleapis.com@example.com", "https://[invalid", ""}) {
            Map<String, String> props = Map.of("s3.endpoint", endpoint);
            Assertions.assertFalse(GcsAuthResolver.guessIsGcs(props), endpoint);
            Assertions.assertFalse(GcsAuthResolver.resolve(props).isPresent(), endpoint);
        }
    }

    @Test
    public void testAccessTokenResolutionAndValidation() {
        Map<String, String> tokenProps = Map.of(
                GcpCredential.OAUTH2_TOKEN, "ya29.test_token-1",
                GcpCredential.OAUTH2_TOKEN_EXPIRES_AT, "4102444800000");
        Assertions.assertTrue(GcsAuthResolver.guessIsGcs(tokenProps));
        Assertions.assertTrue(GcsAuthResolver.hasNativeCredentialProperties(tokenProps));
        GcsAuth resolved = GcsAuthResolver.resolve(tokenProps).orElseThrow();
        Assertions.assertEquals(GcsAuth.Mode.ACCESS_TOKEN, resolved.getMode());
        GcpCredential credential = resolved.getNativeCredential().orElseThrow();
        Assertions.assertEquals(GcpCredentialProviderType.ACCESS_TOKEN, credential.getCredentialProviderType());
        Assertions.assertEquals("ya29.test_token-1", credential.getAccessToken());
        Assertions.assertEquals(4102444800000L, credential.getExpiresAtMillis());

        // Expiry-only malformed input must still be recognized as GCS and fail immediately.
        Map<String, String> expiryOnly = Map.of(GcpCredential.OAUTH2_TOKEN_EXPIRES_AT, "4102444800000");
        Assertions.assertTrue(GcsAuthResolver.guessIsGcs(expiryOnly));
        Assertions.assertThrows(IllegalArgumentException.class, () -> GcsAuthResolver.resolve(expiryOnly));

        // Invalid token syntax, non-positive expiry, and conflicting provider/impersonation fail.
        Assertions.assertThrows(IllegalArgumentException.class, () -> GcsAuthResolver.resolve(
                Map.of(GcpCredential.OAUTH2_TOKEN, "bad token")));
        Assertions.assertThrows(IllegalArgumentException.class, () -> GcsAuthResolver.resolve(
                Map.of(GcpCredential.OAUTH2_TOKEN, "ya29.valid",
                        GcpCredential.OAUTH2_TOKEN_EXPIRES_AT, "0")));
        Assertions.assertThrows(IllegalArgumentException.class, () -> GcsAuthResolver.resolve(
                Map.of(GcpCredential.OAUTH2_TOKEN, "ya29.valid",
                        GcpCredential.CREDENTIAL_PROVIDER_TYPE, "DEFAULT")));
        Assertions.assertThrows(IllegalArgumentException.class, () -> GcsAuthResolver.resolve(
                Map.of(GcpCredential.OAUTH2_TOKEN, "ya29.valid",
                        GcpCredential.IMPERSONATION_SERVICE_ACCOUNT, "target@test.iam.gserviceaccount.com")));

        // Explicit null OAuth fields must fail loud and never fall back to process ADC.
        Map<String, String> nullToken = new HashMap<>();
        nullToken.put(GcpCredential.OAUTH2_TOKEN, null);
        Assertions.assertTrue(GcsAuthResolver.guessIsGcs(nullToken));
        Assertions.assertThrows(IllegalArgumentException.class, () -> GcsAuthResolver.resolve(nullToken));

        Map<String, String> nullExpiryOnly = new HashMap<>();
        nullExpiryOnly.put(GcpCredential.OAUTH2_TOKEN_EXPIRES_AT, null);
        Assertions.assertTrue(GcsAuthResolver.guessIsGcs(nullExpiryOnly));
        Assertions.assertThrows(IllegalArgumentException.class, () -> GcsAuthResolver.resolve(nullExpiryOnly));

        Map<String, String> validTokenWithNullExpiry = new HashMap<>();
        validTokenWithNullExpiry.put(GcpCredential.OAUTH2_TOKEN, "ya29.valid");
        validTokenWithNullExpiry.put(GcpCredential.OAUTH2_TOKEN_EXPIRES_AT, null);
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> GcsAuthResolver.resolve(validTokenWithNullExpiry));

        // Iceberg SDK-only gcs.oauth2.* properties on non-vended catalogs must not hijack static HMAC or ADC.
        Map<String, String> hmacWithSdkToken = Map.of(
                "provider", "GCP",
                "gs.access_key", "ak",
                "gs.secret_key", "sk",
                "gcs.oauth2.token", "sdk-token");
        Assertions.assertFalse(GcsAuthResolver.hasNativeCredentialProperties(hmacWithSdkToken));
        Assertions.assertEquals(GcsAuth.Mode.HMAC, GcsAuthResolver.resolve(hmacWithSdkToken).orElseThrow().getMode());
    }

}
