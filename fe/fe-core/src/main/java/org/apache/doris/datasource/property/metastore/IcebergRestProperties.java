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

package org.apache.doris.datasource.property.metastore;

import org.apache.doris.datasource.DelegatedCredential;
import org.apache.doris.datasource.SessionContext;
import org.apache.doris.datasource.iceberg.IcebergDelegatedCredentialUtils;
import org.apache.doris.datasource.iceberg.IcebergExternalCatalog;
import org.apache.doris.datasource.iceberg.IcebergVendedCredentials;
import org.apache.doris.datasource.iceberg.ReauthenticatingRestSessionCatalog;
import org.apache.doris.datasource.property.common.AwsCredentialsProviderMode;
import org.apache.doris.datasource.property.common.IcebergAwsClientCredentialsProperties;
import org.apache.doris.datasource.property.storage.OSSProperties;
import org.apache.doris.datasource.property.storage.S3Properties;
import org.apache.doris.datasource.property.storage.StorageProperties;
import org.apache.doris.foundation.property.ConnectorProperty;
import org.apache.doris.foundation.property.ParamRules;

import lombok.Getter;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.catalog.BaseViewSessionCatalog;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SessionCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.NativeGcsResolvingFileIO;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.rest.DorisRESTSessionCatalog;
import org.apache.iceberg.rest.HTTPClient;
import org.apache.iceberg.rest.RESTClient;
import org.apache.iceberg.rest.RESTSessionCatalog;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.auth.AuthProperties;
import org.apache.iceberg.rest.auth.OAuth2Properties;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.util.Strings;

import java.io.Closeable;
import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.LongSupplier;

public class IcebergRestProperties extends AbstractIcebergProperties {

    public static final String VENDED_CREDENTIALS_MAX_AGE = "iceberg.rest.vended-credentials-max-age-seconds";
    public static final String DROP_WITH_PURGE_ENABLED = "iceberg.rest.drop-with-purge-enabled";

    private static final Logger LOG = LogManager.getLogger(IcebergRestProperties.class);

    // REST catalog property constants
    private static final String PREFIX_PROPERTY = "prefix";
    private static final String VENDED_CREDENTIALS_HEADER = "header.X-Iceberg-Access-Delegation";
    private static final String VENDED_CREDENTIALS_VALUE = "vended-credentials";
    private static final String ICEBERG_REST_ROLE_ARN = "iceberg.rest.role_arn";
    private static final String ICEBERG_REST_EXTERNAL_ID = "iceberg.rest.external-id";

    private Map<String, String> icebergRestCatalogProperties;
    private S3Properties s3Properties;
    private OSSProperties ossProperties;

    // The session-aware Iceberg REST catalog. We build a RESTSessionCatalog directly (instead of the
    // all-in-one RESTCatalog) so that per-user delegated credentials can be attached per request via
    // asCatalog(SessionContext) / asViewCatalog(SessionContext), without reflecting RESTCatalog's private
    // sessionCatalog field. This is the single underlying catalog shared by the default and user-session
    // paths; IcebergMetadataOps reads it via getRestSessionCatalog() and owns no other REST catalog.
    // When the catalog authenticates with its own identity this is a ReauthenticatingRestSessionCatalog
    // wrapping the RESTSessionCatalog, so an expired/rejected token is recovered by rebuilding the client
    // instead of failing every request until the FE restarts.
    private BaseViewSessionCatalog restSessionCatalog;

    @Getter
    @ConnectorProperty(names = {DROP_WITH_PURGE_ENABLED},
            required = false,
            description = "Delete table data and metadata files when dropping an Iceberg REST table. Default: true.")
    private boolean icebergRestDropWithPurgeEnabled = true;

    @Getter
    @ConnectorProperty(names = {"iceberg.rest.uri", "uri"},
            description = "The uri of the iceberg rest catalog service.")
    private String icebergRestUri = "";

    @ConnectorProperty(names = {"iceberg.rest.prefix"},
            required = false,
            description = "The prefix of the iceberg rest catalog service.")
    private String icebergRestPrefix = "";

    @ConnectorProperty(names = {"iceberg.rest.security.type"},
            required = false,
            description = "The security type of the iceberg rest catalog service,"
                    + "optional: (none, oauth2, google), default: none.")
    private String icebergRestSecurityType = "none";

    @ConnectorProperty(names = {"iceberg.rest.io-impl"}, required = false,
            description = "The FileIO implementation for the iceberg rest catalog service.")
    private String icebergRestIoImpl;

    @ConnectorProperty(names = {"iceberg.rest.google.user-project"}, required = false,
            description = "The Google project billed for using the iceberg rest catalog service.")
    private String icebergRestGoogleUserProject;

    @ConnectorProperty(names = {"iceberg.rest.session"},
            required = false,
            description = "The session type of the iceberg rest catalog service,"
                    + "optional: (none, user), default: none.")
    private String icebergRestSession = "none";

    @ConnectorProperty(names = {"iceberg.rest.session-timeout"},
            required = false,
            description = "The session timeout of the iceberg rest catalog service.")
    private String icebergRestSessionTimeout = "0";

    @ConnectorProperty(names = {"iceberg.rest.oauth2.token"},
            required = false,
            sensitive = true,
            description = "The oauth2 token for the iceberg rest catalog service.")
    private String icebergRestOauth2Token;

    @ConnectorProperty(names = {"iceberg.rest.oauth2.credential"},
            required = false,
            sensitive = true,
            description = "The oauth2 credential for the iceberg rest catalog service.")
    private String icebergRestOauth2Credential;

    @ConnectorProperty(names = {"iceberg.rest.oauth2.scope"},
            required = false,
            description = "The oauth2 scope for the iceberg rest catalog service.")
    private String icebergRestOauth2Scope;

    @ConnectorProperty(names = {"iceberg.rest.oauth2.server-uri"},
            required = false,
            description = "The oauth2 server uri for fetching token.")
    private String icebergRestOauth2ServerUri;

    @ConnectorProperty(names = {"iceberg.rest.oauth2.token-refresh-enabled"},
            required = false,
            description = "Enable oauth2 token refresh for the iceberg rest catalog service.")
    private String icebergRestOauth2TokenRefreshEnabled = String.valueOf(
            OAuth2Properties.TOKEN_REFRESH_ENABLED_DEFAULT);

    @Getter
    @ConnectorProperty(names = {"iceberg.rest.oauth2.delegated-token-mode"},
            required = false,
            description = "How user delegated tokens are passed to the iceberg rest catalog."
                    + " Supported values are: access_token, token_exchange. Default: access_token.")
    private String icebergRestOauth2DelegatedTokenMode = DelegatedTokenMode.ACCESS_TOKEN.value;

    @ConnectorProperty(names = {"iceberg.rest.vended-credentials-enabled"},
            required = false,
            description = "Enable vended credentials for the iceberg rest catalog service.")
    private String icebergRestVendedCredentialsEnabled = "false";

    @ConnectorProperty(names = {VENDED_CREDENTIALS_MAX_AGE}, required = false,
            description = "Maximum age in seconds for vended S3 credentials, even when expiration is unknown.")
    private String vendedCredentialsMaxAgeSeconds = "900";

    @ConnectorProperty(names = {"iceberg.rest.nested-namespace-enabled"},
            required = false,
            description = "Enable nested namespace for the iceberg rest catalog service.")
    private String icebergRestNestedNamespaceEnabled = "false";

    @ConnectorProperty(names = {"iceberg.rest.view-enabled"},
            required = false,
            description = "Enable view operations for the iceberg rest catalog service.")
    private String icebergRestViewEnabled = "true";

    @ConnectorProperty(names = {"iceberg.rest.case-insensitive-name-matching"},
            required = false,
            supported = false,
            description = "Enable case insensitive name matching for the iceberg rest catalog service.")
    private String icebergRestCaseInsensitiveNameMatching = "false";

    @ConnectorProperty(names = {"iceberg.rest.case-insensitive-name-matching.cache-ttl"},
            required = false,
            supported = false,
            description = "The cache TTL for case insensitive name matching in ms.")
    private String icebergRestCaseInsensitiveNameMatchingCacheTtlMs = "0";

    // The following properties are specific to AWS Glue Rest Catalog
    @ConnectorProperty(names = {"iceberg.rest.sigv4-enabled"},
            required = false,
            description = "True for Glue Rest Catalog")
    private String icebergRestSigV4Enabled = "";

    @ConnectorProperty(names = {"iceberg.rest.signing-name"},
            required = false,
            description = "The signing name for the iceberg rest catalog service.")
    private String icebergRestSigningName = "";

    @ConnectorProperty(names = {"iceberg.rest.signing-region"},
            required = false,
            description = "The signing region for the iceberg rest catalog service.")
    private String icebergRestSigningRegion = "";

    @ConnectorProperty(names = {"iceberg.rest.access-key-id"},
            sensitive = true,
            required = false,
            description = "The access key ID for the iceberg rest catalog service.")
    private String icebergRestAccessKeyId = "";

    @ConnectorProperty(names = {"iceberg.rest.secret-access-key"},
            required = false,
            sensitive = true,
            description = "The secret access key for the iceberg rest catalog service.")
    private String icebergRestSecretAccessKey = "";

    @ConnectorProperty(names = {"iceberg.rest.session-token"},
            required = false,
            sensitive = true,
            description = "The session-token for the iceberg rest catalog service.")
    private String icebergRestSessionToken = "";

    @ConnectorProperty(names = {"iceberg.rest.credentials_provider_type"},
            required = false,
            description = "The credentials provider type for AWS authentication. "
                    + "Options are: DEFAULT, INSTANCE_PROFILE, ENV, SYSTEM_PROPERTIES, "
                    + "WEB_IDENTITY, CONTAINER. "
                    + "If not set, defaults to DEFAULT (provider chain).")
    private String icebergRestCredentialsProviderType = AwsCredentialsProviderMode.DEFAULT.name();

    private AwsCredentialsProviderMode icebergRestCredentialsProviderMode;

    @ConnectorProperty(names = {"iceberg.rest.connection-timeout-ms"},
            required = false,
            description = "Connection timeout in milliseconds for the REST catalog HTTP client. Default: 10000 (10s).")
    private String icebergRestConnectionTimeoutMs = "10000";

    @ConnectorProperty(names = {"iceberg.rest.socket-timeout-ms"},
            required = false,
            description = "Socket timeout in milliseconds for the REST catalog HTTP client. Default: 60000 (60s).")
    private String icebergRestSocketTimeoutMs = "60000";

    @Getter
    private DelegatedTokenMode delegatedTokenMode = DelegatedTokenMode.ACCESS_TOKEN;

    protected IcebergRestProperties(Map<String, String> props) {
        super(props);
    }

    @Override
    public String getIcebergCatalogType() {
        return IcebergExternalCatalog.ICEBERG_REST;
    }

    @Override
    public Catalog initCatalog(String catalogName, Map<String, String> catalogProps,
            List<StorageProperties> storagePropertiesList) {
        return initCatalog(catalogName, catalogProps, storagePropertiesList, SessionContext.empty());
    }

    @Override
    protected Catalog initCatalog(String catalogName, Map<String, String> catalogProps,
            List<StorageProperties> storagePropertiesList, SessionContext sessionContext) {
        catalogProps.putAll(getIcebergRestCatalogPropertiesForCatalogInit(sessionContext));
        Configuration configuration = new Configuration();
        toFileIOProperties(storagePropertiesList, catalogProps, configuration);
        // Build the REST catalog as a RESTSessionCatalog rather than the all-in-one RESTCatalog.
        // RESTSessionCatalog is session-aware: asCatalog(ctx)/asViewCatalog(ctx) attach per-user delegated
        // credentials per request. RESTCatalog internally does exactly this (its default delegate is
        // sessionCatalog.asCatalog(empty)), but hides the session catalog behind a private field; building
        // it ourselves keeps that capability without reflection. The "type" key is dropped because the
        // Iceberg SDK rejects "type" together with a concrete catalog impl.
        catalogProps.remove(CatalogUtil.ICEBERG_CATALOG_TYPE);
        RESTSessionCatalog rawSessionCatalog = buildRestSessionCatalog(catalogName, catalogProps, configuration);
        if (sessionContext == null || !sessionContext.hasDelegatedCredential()) {
            // The catalog authenticates with its own identity (e.g. an oauth2 client credential). If that
            // credential's token expires and the client cannot refresh it (auth server briefly unreachable at
            // refresh time), the RESTSessionCatalog is left rejecting every request with a 401 until the FE
            // restarts. Wrap it so a 401 rebuilds the client (fresh token) and retries once. The rebuild
            // supplier re-resolves from the same catalog-identity properties, so it can never capture a
            // per-user delegated credential.
            Map<String, String> frozenProps = Collections.unmodifiableMap(new HashMap<>(catalogProps));
            this.restSessionCatalog = new ReauthenticatingRestSessionCatalog(rawSessionCatalog,
                    () -> buildRestSessionCatalog(catalogName, frozenProps, configuration));
        } else {
            // Catalog initialization under a per-user delegated credential: recovery must not re-mint the
            // client with that user's token, so no wrapper — behavior is unchanged from before.
            this.restSessionCatalog = rawSessionCatalog;
        }
        // The default (non-delegated) Catalog is asCatalog(empty), identical to what RESTCatalog exposes.
        return restSessionCatalog.asCatalog(SessionCatalog.SessionContext.createEmpty());
    }

    /**
     * Builds and initializes the underlying {@link RESTSessionCatalog}. Extracted as a seam so tests can
     * capture the resolved catalog properties without performing real REST/OAuth network calls.
     */
    protected RESTSessionCatalog buildRestSessionCatalog(String catalogName, Map<String, String> catalogProps,
            Configuration configuration) {
        Function<Map<String, String>, RESTClient> clientBuilder = props -> HTTPClient.builder(props)
                .uri(props.get(CatalogProperties.URI)).withHeaders(RESTUtil.configHeaders(props)).build();
        // Both catalogs must resolve the merged server and table properties before wrapping S3 credentials.
        BiFunction<SessionCatalog.SessionContext, Map<String, String>, FileIO> ioBuilder = (context, props) -> {
            Map<String, String> ioProperties = new HashMap<>(props);
            String ioImpl = ioProperties.get(CatalogProperties.FILE_IO_IMPL);
            if (ioImpl == null || ResolvingFileIO.class.getName().equals(ioImpl)) {
                ioImpl = NativeGcsResolvingFileIO.class.getName();
            }
            ioProperties.put(CatalogProperties.FILE_IO_IMPL, ioImpl);
            return CatalogUtil.loadFileIO(ioImpl, ioProperties, configuration);
        };
        RESTSessionCatalog sessionCatalog = isIcebergRestVendedCredentialsEnabled()
                ? new DorisRESTSessionCatalog(clientBuilder, ioBuilder, new IcebergVendedCredentials(
                        Duration.ofSeconds(parseVendedCredentialsMaxAge(vendedCredentialsMaxAgeSeconds)),
                        credentialClock()))
                : new RESTSessionCatalog(clientBuilder, ioBuilder);
        CatalogUtil.configureHadoopConf(sessionCatalog, configuration);
        sessionCatalog.initialize(catalogName, catalogProps);
        return sessionCatalog;
    }

    /**
     * Returns the session-aware Iceberg REST catalog built by {@link #initCatalog}, or {@code null} if the
     * catalog has not been initialized yet. Callers use it to obtain per-request catalogs via
     * {@code asCatalog(SessionContext)} / {@code asViewCatalog(SessionContext)}.
     */
    public BaseViewSessionCatalog getRestSessionCatalog() {
        return restSessionCatalog;
    }

    /**
     * Closes the underlying {@link RESTSessionCatalog} and releases its REST client/auth resources.
     * Safe to call multiple times and before initialization.
     */
    public void closeRestSessionCatalog() {
        if (restSessionCatalog instanceof Closeable) {
            try {
                ((Closeable) restSessionCatalog).close();
            } catch (IOException e) {
                LOG.warn("Failed to close Iceberg REST session catalog", e);
            }
        }
        restSessionCatalog = null;
    }

    @Override
    public void initNormalizeAndCheckProps() {
        super.initNormalizeAndCheckProps();
        validateSecurityType();
        validateSessionType();
        delegatedTokenMode = DelegatedTokenMode.fromString(icebergRestOauth2DelegatedTokenMode);
        icebergRestCredentialsProviderMode =
                AwsCredentialsProviderMode.fromString(icebergRestCredentialsProviderType);
        buildRules().validate();
        if (shouldUseS3PropertiesForRestCredentials()) {
            if (isOssTables()) {
                ossProperties = OSSProperties.of(origProps);
            } else {
                s3Properties = S3Properties.of(origProps);
            }
        }
        initIcebergRestCatalogProperties();
    }

    @Override
    protected void checkRequiredProperties() {
    }

    private void validateSecurityType() {
        try {
            Security.valueOf(icebergRestSecurityType.toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid security type: " + icebergRestSecurityType
                    + ". Supported values are: none, oauth2, google");
        }
    }

    private void validateSessionType() {
        try {
            Session.valueOf(icebergRestSession.toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid session type: " + icebergRestSession
                    + ". Supported values are: none, user");
        }
        if (isIcebergRestUserSessionEnabled() && !"oauth2".equalsIgnoreCase(icebergRestSecurityType)) {
            throw new IllegalArgumentException("iceberg.rest.session=user requires oauth2 security type");
        }
    }

    private ParamRules buildRules() {
        ParamRules rules = new ParamRules()
                // OAuth2 requires either credential or token, but not both
                .mutuallyExclusive(icebergRestOauth2Credential, icebergRestOauth2Token,
                        "OAuth2 cannot have both credential and token configured");

        // Custom validation: OAuth2 scope should not be used with token
        if (Strings.isNotBlank(icebergRestOauth2Token) && Strings.isNotBlank(icebergRestOauth2Scope)) {
            throw new IllegalArgumentException("OAuth2 scope is only applicable when using credential, not token");
        }
        // Custom validation: If OAuth2 is enabled, require either credential or token
        if ("oauth2".equalsIgnoreCase(icebergRestSecurityType)) {
            boolean hasCredential = Strings.isNotBlank(icebergRestOauth2Credential);
            boolean hasToken = Strings.isNotBlank(icebergRestOauth2Token);
            if (!hasCredential && !hasToken && !isIcebergRestUserSessionEnabled()) {
                throw new IllegalArgumentException("OAuth2 requires either credential or token");
            }
        }

        // SigV4-backed REST catalogs require a signing region and SigV4 to be enabled.
        rules.requireIf(icebergRestSigningName, "glue",
                new String[] {icebergRestSigningRegion, icebergRestSigV4Enabled},
                "Rest Catalog requires signing-region and sigv4-enabled set to true when signing-name is glue");
        rules.requireIf(icebergRestSigningName, "s3tables",
                new String[] {icebergRestSigningRegion, icebergRestSigV4Enabled},
                "Rest Catalog requires signing-region and sigv4-enabled set to true when signing-name is s3tables");
        rules.requireIf(icebergRestSigningName, "osstables",
                new String[] {icebergRestSigningRegion, icebergRestSigV4Enabled},
                "Rest Catalog requires signing-region and sigv4-enabled set to true when signing-name is osstables");
        rules.check(() -> shouldUseS3PropertiesForRestCredentials()
                        && !"true".equalsIgnoreCase(icebergRestSigV4Enabled),
                "Rest Catalog requires sigv4-enabled set to true when signing-name is " + icebergRestSigningName);

        rejectUnsupportedAwsAssumeRoleProperty(ICEBERG_REST_ROLE_ARN);
        rejectUnsupportedAwsAssumeRoleProperty(ICEBERG_REST_EXTERNAL_ID);

        // access-key-id and secret-access-key must be set together when either is set
        rules.requireTogether(new String[] {icebergRestAccessKeyId, icebergRestSecretAccessKey},
                "iceberg.rest.access-key-id and iceberg.rest.secret-access-key must be set together");

        return rules;
    }

    private void rejectUnsupportedAwsAssumeRoleProperty(String propertyName) {
        if (Strings.isNotBlank(origProps.get(propertyName))) {
            throw new IllegalArgumentException(propertyName + " is not supported for Iceberg REST catalog. "
                    + "Use iceberg.rest.access-key-id and iceberg.rest.secret-access-key, "
                    + "or iceberg.rest.credentials_provider_type instead");
        }
    }

    private void initIcebergRestCatalogProperties() {
        icebergRestCatalogProperties = new HashMap<>();
        // Core catalog properties
        addCoreCatalogProperties();
        // Optional properties
        addOptionalProperties();
        // Authentication properties
        addAuthenticationProperties();
        // Glue Rest Catalog specific properties
        addGlueRestCatalogProperties();
    }

    private void addCoreCatalogProperties() {
        // See CatalogUtil.java
        icebergRestCatalogProperties.put(CatalogProperties.CATALOG_IMPL, CatalogUtil.ICEBERG_CATALOG_REST);
        // See CatalogProperties.java
        icebergRestCatalogProperties.put(CatalogProperties.URI, icebergRestUri);
    }

    private void addOptionalProperties() {
        if (Strings.isNotBlank(icebergRestIoImpl)) {
            icebergRestCatalogProperties.put(CatalogProperties.FILE_IO_IMPL, icebergRestIoImpl);
        }
        if (Strings.isNotBlank(icebergRestGoogleUserProject)) {
            icebergRestCatalogProperties.put("header.x-goog-user-project", icebergRestGoogleUserProject);
        }

        if (Strings.isNotBlank(icebergRestPrefix)) {
            icebergRestCatalogProperties.put(PREFIX_PROPERTY, icebergRestPrefix);
        }

        if (Strings.isNotBlank(warehouse)) {
            icebergRestCatalogProperties.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse);
        }

        if (isIcebergRestVendedCredentialsEnabled()) {
            icebergRestCatalogProperties.put(VENDED_CREDENTIALS_HEADER, VENDED_CREDENTIALS_VALUE);
        }

        if (Strings.isNotBlank(icebergRestConnectionTimeoutMs)) {
            icebergRestCatalogProperties.put("rest.client.connection-timeout-ms", icebergRestConnectionTimeoutMs);
        }
        if (Strings.isNotBlank(icebergRestSocketTimeoutMs)) {
            icebergRestCatalogProperties.put("rest.client.socket-timeout-ms", icebergRestSocketTimeoutMs);
        }

        if (isIcebergRestUserSessionEnabled() && Strings.isNotBlank(icebergRestSessionTimeout)
                && Long.parseLong(icebergRestSessionTimeout) > 0) {
            icebergRestCatalogProperties.put(CatalogProperties.AUTH_SESSION_TIMEOUT_MS, icebergRestSessionTimeout);
        }
    }

    private void addAuthenticationProperties() {
        Security security = Security.valueOf(icebergRestSecurityType.toUpperCase());
        if (security == Security.OAUTH2) {
            addOAuth2Properties();
        } else if (security == Security.GOOGLE) {
            icebergRestCatalogProperties.put(AuthProperties.AUTH_TYPE, AuthProperties.AUTH_MANAGER_IMPL_GOOGLE);
        }
    }

    private void addOAuth2Properties() {
        icebergRestCatalogProperties.put(AuthProperties.AUTH_TYPE, AuthProperties.AUTH_TYPE_OAUTH2);
        if (Strings.isNotBlank(icebergRestOauth2Credential)) {
            // Client Credentials Flow
            icebergRestCatalogProperties.put(OAuth2Properties.CREDENTIAL, icebergRestOauth2Credential);
            if (Strings.isNotBlank(icebergRestOauth2ServerUri)) {
                icebergRestCatalogProperties.put(OAuth2Properties.OAUTH2_SERVER_URI, icebergRestOauth2ServerUri);
            }
            if (Strings.isNotBlank(icebergRestOauth2Scope)) {
                icebergRestCatalogProperties.put(OAuth2Properties.SCOPE, icebergRestOauth2Scope);
            }
            icebergRestCatalogProperties.put(OAuth2Properties.TOKEN_REFRESH_ENABLED,
                    icebergRestOauth2TokenRefreshEnabled);
        } else if (Strings.isNotBlank(icebergRestOauth2Token)) {
            // Pre-configured Token Flow
            icebergRestCatalogProperties.put(OAuth2Properties.TOKEN, icebergRestOauth2Token);
        }
    }

    private void addGlueRestCatalogProperties() {
        if (Strings.isNotBlank(icebergRestSigningName)) {
            // signing-name is case sensible, do not use lowercase()
            icebergRestCatalogProperties.put("rest.signing-name", icebergRestSigningName);
            icebergRestCatalogProperties.put("rest.sigv4-enabled", icebergRestSigV4Enabled);
            icebergRestCatalogProperties.put("rest.signing-region", icebergRestSigningRegion);

            if (shouldUseS3PropertiesForRestCredentials()) {
                if (isOssTables()) {
                    IcebergAwsClientCredentialsProperties.putCredentialProviderProperties(
                            icebergRestCatalogProperties, ossProperties.getAccessKey(), ossProperties.getSecretKey(),
                            ossProperties.getSessionToken(), icebergRestCredentialsProviderMode);
                } else {
                    IcebergAwsClientCredentialsProperties.putCredentialProviderProperties(
                            icebergRestCatalogProperties, s3Properties);
                }
            } else {
                IcebergAwsClientCredentialsProperties.putCredentialProviderProperties(
                        icebergRestCatalogProperties, icebergRestAccessKeyId,
                        icebergRestSecretAccessKey, icebergRestSessionToken, icebergRestCredentialsProviderMode);
            }
        }
    }

    private boolean shouldUseS3PropertiesForRestCredentials() {
        return "glue".equals(icebergRestSigningName)
                || "s3tables".equals(icebergRestSigningName)
                || "osstables".equals(icebergRestSigningName);
    }

    private boolean isOssTables() {
        return "osstables".equals(icebergRestSigningName);
    }

    public Map<String, String> getIcebergRestCatalogProperties() {
        return Collections.unmodifiableMap(icebergRestCatalogProperties);
    }

    Map<String, String> getIcebergRestCatalogPropertiesForCatalogInit(SessionContext sessionContext) {
        Map<String, String> catalogProperties = new HashMap<>(icebergRestCatalogProperties);
        if (!isIcebergRestUserSessionEnabled() || sessionContext == null
                || !sessionContext.hasDelegatedCredential()) {
            return Collections.unmodifiableMap(catalogProperties);
        }

        DelegatedCredential credential = sessionContext.getDelegatedCredential().get();
        if (delegatedTokenMode == DelegatedTokenMode.ACCESS_TOKEN) {
            catalogProperties.remove(OAuth2Properties.CREDENTIAL);
            catalogProperties.remove(OAuth2Properties.OAUTH2_SERVER_URI);
            catalogProperties.remove(OAuth2Properties.SCOPE);
            catalogProperties.remove(OAuth2Properties.TOKEN_REFRESH_ENABLED);
            catalogProperties.put(OAuth2Properties.TOKEN, credential.getToken());
        } else {
            catalogProperties.put(IcebergDelegatedCredentialUtils.credentialKey(credential.getType()),
                    credential.getToken());
        }
        return Collections.unmodifiableMap(catalogProperties);
    }

    protected LongSupplier credentialClock() {
        return System::currentTimeMillis;
    }

    public static int parseVendedCredentialsMaxAge(String value) {
        try {
            int seconds = Integer.parseInt(value);
            if (seconds > 0) {
                return seconds;
            }
        } catch (NumberFormatException ignored) {
            // Use the same property-specific error for malformed and out-of-range values.
        }
        throw new IllegalArgumentException(VENDED_CREDENTIALS_MAX_AGE + " must be positive");
    }

    public boolean isIcebergRestVendedCredentialsEnabled() {
        return Boolean.parseBoolean(icebergRestVendedCredentialsEnabled);
    }

    public boolean isIcebergRestNestedNamespaceEnabled() {
        return Boolean.parseBoolean(icebergRestNestedNamespaceEnabled);
    }

    public boolean isIcebergRestViewEnabled() {
        return Boolean.parseBoolean(icebergRestViewEnabled);
    }

    public boolean isIcebergRestUserSessionEnabled() {
        return Session.USER.name().equalsIgnoreCase(icebergRestSession);
    }

    public enum Security {
        NONE,
        OAUTH2,
        GOOGLE,
    }

    public enum Session {
        NONE,
        USER,
    }

    public enum DelegatedTokenMode {
        ACCESS_TOKEN("access_token"),
        TOKEN_EXCHANGE("token_exchange");

        private final String value;

        DelegatedTokenMode(String value) {
            this.value = value;
        }

        public static DelegatedTokenMode fromString(String value) {
            for (DelegatedTokenMode mode : values()) {
                if (mode.value.equalsIgnoreCase(value)) {
                    return mode;
                }
            }
            throw new IllegalArgumentException("Invalid delegated token mode: " + value
                    + ". Supported values are: access_token, token_exchange");
        }
    }
}
