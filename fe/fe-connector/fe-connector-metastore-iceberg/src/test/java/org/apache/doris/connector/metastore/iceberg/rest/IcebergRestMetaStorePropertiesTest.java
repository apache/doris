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

package org.apache.doris.connector.metastore.iceberg.rest;

import org.apache.doris.foundation.property.ConnectorPropertiesUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

/**
 * Parity for the iceberg REST backend (legacy {@code IcebergRestProperties.initNormalizeAndCheckProps}):
 * verbatim §4 messages + the observable fire order (enum checks → eager body-throws → ParamRules).
 */
public class IcebergRestMetaStorePropertiesTest {

    @Test
    public void vendedCredentialMaxAgeMustBePositive() {
        String key = "iceberg.rest.vended-credentials-max-age-seconds";
        Assertions.assertEquals(900, IcebergRestMetaStoreProperties.of(Map.of()).getVendedCredentialsMaxAgeSeconds());
        Assertions.assertEquals(60, IcebergRestMetaStoreProperties.of(Map.of(key, "60"))
                .getVendedCredentialsMaxAgeSeconds());
        for (String value : new String[] {"0", "-1", "invalid"}) {
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> IcebergRestMetaStoreProperties.of(Map.of(key, value)).validate());
        }
    }

    @Test
    public void formatVersionFenceRequiresExplicitCatalogOptIn() {
        Assertions.assertFalse(IcebergRestMetaStoreProperties.of(Map.of()).isFormatVersionFenceEnabled());
        Assertions.assertFalse(IcebergRestMetaStoreProperties.of(
                Map.of("iceberg.rest.enable-format-version-fence", "false")).isFormatVersionFenceEnabled());
        Assertions.assertTrue(IcebergRestMetaStoreProperties.of(
                Map.of("iceberg.rest.enable-format-version-fence", "true")).isFormatVersionFenceEnabled());
    }

    @Test
    public void accessKeyIdentifierIsMaskedWithoutChangingConnectionValues() {
        IcebergRestMetaStoreProperties properties = IcebergRestMetaStoreProperties.of(
                Map.of("iceberg.rest.access-key-id", "fixture-rest-access-key"));
        Assertions.assertEquals("fixture-rest-access-key", properties.getAccessKeyId());
        Assertions.assertFalse(ConnectorPropertiesUtils.toMaskedString(properties).contains("fixture-rest-access-key"));
        Assertions.assertTrue(ConnectorPropertiesUtils.getSensitiveKeys(IcebergRestMetaStoreProperties.class)
                .contains("iceberg.rest.access-key-id"));
    }

    @Test
    public void uriDiagnosticsMaskEveryAliasWithoutChangingConnectionValues() {
        String uri = "https://fixture:fixture-uri-secret@api.example.com/";
        for (String key : new String[] {"uri", "iceberg.rest.uri"}) {
            Map<String, String> raw = Map.of(key, uri, "warehouse", "s3://bucket.example.com/warehouse");
            IcebergRestMetaStoreProperties properties = IcebergRestMetaStoreProperties.of(raw);
            Assertions.assertEquals(uri, properties.getUri());
            Assertions.assertEquals(uri, raw.get(key));
            String rendered = ConnectorPropertiesUtils.toMaskedString(properties);
            Assertions.assertFalse(rendered.contains("fixture-uri-secret"), rendered);
            Assertions.assertTrue(rendered.contains("uri=***"), rendered);
        }
        Assertions.assertFalse(ConnectorPropertiesUtils.getSensitiveKeys(IcebergRestMetaStoreProperties.class)
                .contains("uri"), "The shared URI alias must retain value-aware catalog masking");
    }

    @Test
    public void dropWithPurgeDefaultsToTrueAndBindsExplicitValues() {
        Assertions.assertTrue(IcebergRestMetaStoreProperties.of(raw()).isDropWithPurgeEnabled());
        for (String value : new String[] {"true", "TRUE", "false", "FALSE"}) {
            Map<String, String> properties = raw("iceberg.rest.drop-with-purge-enabled", value);
            IcebergRestMetaStoreProperties bound = IcebergRestMetaStoreProperties.of(properties);
            bound.validate();
            Assertions.assertEquals(Boolean.parseBoolean(value), bound.isDropWithPurgeEnabled());
            Assertions.assertEquals(value, bound.matchedProperties().get("iceberg.rest.drop-with-purge-enabled"));
        }
    }

    @Test
    public void dropWithPurgeValidatesOnlyAtStatementTime() {
        for (String value : new String[] {"", "yes", "0", " false "}) {
            Map<String, String> properties = raw("iceberg.rest.drop-with-purge-enabled", value);
            Assertions.assertDoesNotThrow(() -> IcebergRestMetaStoreProperties.of(properties));
            Assertions.assertEquals("iceberg.rest.drop-with-purge-enabled must be true or false",
                    validateError(properties));
        }
    }

    private static Map<String, String> raw(String... kv) {
        Map<String, String> m = new HashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(kv[i], kv[i + 1]);
        }
        return m;
    }

    private static String validateError(Map<String, String> raw) {
        return Assertions.assertThrows(IllegalArgumentException.class,
                () -> IcebergRestMetaStoreProperties.of(raw).validate()).getMessage();
    }

    @Test
    public void noneSecurityWithNoCredentialsIsValid() {
        // Defaults: security.type=none, credentials_provider_type=DEFAULT, no oauth2/signing/AK-SK.
        IcebergRestMetaStoreProperties.of(raw()).validate();
        IcebergRestMetaStoreProperties.of(raw("iceberg.rest.uri", "http://r")).validate();
        Assertions.assertEquals("REST", IcebergRestMetaStoreProperties.of(raw()).providerName());
    }

    @Test
    public void rule1InvalidSecurityType() {
        Assertions.assertEquals("Invalid security type: bogus. Supported values are: none, oauth2, google",
                validateError(raw("iceberg.rest.security.type", "bogus")));
        // case-insensitive accept (mirrors Security.valueOf(toUpperCase)).
        IcebergRestMetaStoreProperties.of(raw("iceberg.rest.security.type", "OAuth2",
                "iceberg.rest.oauth2.token", "t")).validate();
    }

    @Test
    public void rule2UnsupportedCredentialsProviderMode() {
        Assertions.assertEquals("Unsupported AWS credentials provider mode: bogus",
                validateError(raw("iceberg.rest.credentials_provider_type", "bogus")));
        // blank => DEFAULT (no throw); a known mode with '-' normalization is accepted.
        IcebergRestMetaStoreProperties.of(raw("iceberg.rest.credentials_provider_type", "")).validate();
        IcebergRestMetaStoreProperties.of(raw("iceberg.rest.credentials_provider_type", "instance-profile")).validate();
    }

    @Test
    public void googleSecurityBindsOptionsWithoutStaticCredentials() {
        for (String security : new String[] {"google", "GOOGLE", "Google"}) {
            IcebergRestMetaStoreProperties properties = IcebergRestMetaStoreProperties.of(raw(
                    "iceberg.rest.security.type", security,
                    "iceberg.rest.io-impl", "org.apache.iceberg.gcp.gcs.GCSFileIO",
                    "iceberg.rest.google.user-project", "billing-project"));
            properties.validate();
            Assertions.assertEquals("org.apache.iceberg.gcp.gcs.GCSFileIO", properties.getIoImpl());
            Assertions.assertEquals("billing-project", properties.getGoogleUserProject());
        }
    }

    @Test
    public void googleSecurityPreservesOauth2UserSessionRequirement() {
        Assertions.assertEquals("iceberg.rest.session=user requires iceberg.rest.security.type=oauth2",
                validateError(raw("iceberg.rest.security.type", "google", "iceberg.rest.session", "user")));
    }

    @Test
    public void rule3OAuth2ScopeOnlyWithCredentialNotToken() {
        Assertions.assertEquals("OAuth2 scope is only applicable when using credential, not token",
                validateError(raw("iceberg.rest.oauth2.token", "t", "iceberg.rest.oauth2.scope", "s")));
    }

    @Test
    public void rule4OAuth2RequiresCredentialOrToken() {
        Assertions.assertEquals("OAuth2 requires either credential or token",
                validateError(raw("iceberg.rest.security.type", "oauth2")));
        // satisfied by either credential or token.
        IcebergRestMetaStoreProperties.of(raw("iceberg.rest.security.type", "oauth2",
                "iceberg.rest.oauth2.credential", "c")).validate();
    }

    @Test
    public void rule5RoleArnRejected() {
        Assertions.assertEquals("iceberg.rest.role_arn is not supported for Iceberg REST catalog. "
                        + "Use iceberg.rest.access-key-id and iceberg.rest.secret-access-key, "
                        + "or iceberg.rest.credentials_provider_type instead",
                validateError(raw("iceberg.rest.role_arn", "arn:aws:iam::1:role/r")));
    }

    @Test
    public void rule6ExternalIdRejected() {
        Assertions.assertEquals("iceberg.rest.external-id is not supported for Iceberg REST catalog. "
                        + "Use iceberg.rest.access-key-id and iceberg.rest.secret-access-key, "
                        + "or iceberg.rest.credentials_provider_type instead",
                validateError(raw("iceberg.rest.external-id", "xyz")));
    }

    @Test
    public void rule7OAuth2MutuallyExclusiveCredentialAndToken() {
        // security.type defaults to none, so rule 4 does not fire; the mutuallyExclusive ParamRule does.
        Assertions.assertEquals("OAuth2 cannot have both credential and token configured",
                validateError(raw("iceberg.rest.oauth2.credential", "c", "iceberg.rest.oauth2.token", "t")));
    }

    @Test
    public void managedSigningNamesRequireRegionAndSigV4() {
        Assertions.assertEquals(
                "Rest Catalog requires signing-region and sigv4-enabled set to true when signing-name is glue",
                validateError(raw("iceberg.rest.signing-name", "glue")));
        Assertions.assertEquals(
                "Rest Catalog requires signing-region and sigv4-enabled set to true when signing-name is s3tables",
                validateError(raw("iceberg.rest.signing-name", "s3tables")));
        Assertions.assertEquals(
                "Rest Catalog requires signing-region and sigv4-enabled set to true when signing-name is osstables",
                validateError(raw("iceberg.rest.signing-name", "osstables")));
        // satisfied when both region + sigv4-enabled present.
        IcebergRestMetaStoreProperties.of(raw("iceberg.rest.signing-name", "glue",
                "iceberg.rest.signing-region", "us-east-1", "iceberg.rest.sigv4-enabled", "true")).validate();
        // signing-name match is case-sensitive (ParamRules.requireIf uses Objects.equals): "Glue" != "glue"
        // so the rule does NOT fire. MUTATION: a case-insensitive match would throw here.
        IcebergRestMetaStoreProperties.of(raw("iceberg.rest.signing-name", "Glue")).validate();
    }

    @Test
    public void managedSigningNamesRejectDisabledSigV4() {
        for (String signingName : new String[] {"glue", "s3tables", "osstables"}) {
            Assertions.assertEquals(
                    "Rest Catalog requires sigv4-enabled set to true when signing-name is " + signingName,
                    validateError(raw("iceberg.rest.signing-name", signingName,
                            "iceberg.rest.signing-region", "us-east-1",
                            "iceberg.rest.sigv4-enabled", "false")));
        }
    }

    @Test
    public void rule10AccessKeyAndSecretMustBeSetTogether() {
        Assertions.assertEquals("iceberg.rest.access-key-id and iceberg.rest.secret-access-key must be set together",
                validateError(raw("iceberg.rest.access-key-id", "ak")));
        Assertions.assertEquals("iceberg.rest.access-key-id and iceberg.rest.secret-access-key must be set together",
                validateError(raw("iceberg.rest.secret-access-key", "sk")));
        // both present => OK.
        IcebergRestMetaStoreProperties.of(raw("iceberg.rest.access-key-id", "ak",
                "iceberg.rest.secret-access-key", "sk")).validate();
    }

    @Test
    public void fireOrderSecurityTypeBeforeEverythingElse() {
        // WHY: rule 1 (security type) runs first. Even with a role_arn (rule 5) and an AK-only (rule 10)
        // also violated, the security-type error must surface. MUTATION: reordering checks would surface a
        // different message.
        Assertions.assertEquals("Invalid security type: bogus. Supported values are: none, oauth2, google",
                validateError(raw("iceberg.rest.security.type", "bogus",
                        "iceberg.rest.role_arn", "arn", "iceberg.rest.access-key-id", "ak")));
    }

    @Test
    public void fireOrderEagerRoleArnBeforeDeferredRequireTogether() {
        // WHY: role_arn (rule 5) throws eagerly during buildRules(), before the requireTogether (rule 10)
        // ParamRule runs at validate(). So with BOTH role_arn set and AK-only set, role_arn wins.
        // MUTATION: if requireTogether were eager (or role_arn deferred), the AK/SK message would surface.
        Assertions.assertEquals("iceberg.rest.role_arn is not supported for Iceberg REST catalog. "
                        + "Use iceberg.rest.access-key-id and iceberg.rest.secret-access-key, "
                        + "or iceberg.rest.credentials_provider_type instead",
                validateError(raw("iceberg.rest.role_arn", "arn", "iceberg.rest.access-key-id", "ak")));
    }
}
