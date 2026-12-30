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

import org.apache.doris.connector.cache.RefreshingCredential;
import org.apache.doris.filesystem.gcs.auth.GcpCredential;
import org.apache.doris.filesystem.gcs.auth.GcpCredentialProviderType;
import org.apache.doris.filesystem.gcs.auth.GcsEndpoint;
import org.apache.doris.filesystem.gcs.auth.GcsOAuthTokenValidator;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.AwsProperties;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.gcp.gcs.GCSFileIO;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.DelegateFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.NativeGcsResolvingFileIO;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.iceberg.rest.RESTCatalogProperties;
import org.apache.iceberg.rest.credentials.Credential;
import org.apache.iceberg.rest.responses.LoadTableResponse;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** S3 and GCS vending policy for one REST session catalog. */
public final class IcebergVendedCredentials {
    private static final Duration REFRESH_AHEAD = Duration.ofMinutes(5);
    private static final List<String> SESSION_KEYS = List.of(S3FileIOProperties.ACCESS_KEY_ID,
            S3FileIOProperties.SECRET_ACCESS_KEY, S3FileIOProperties.SESSION_TOKEN);
    private static final String EXPIRY = S3FileIOProperties.SESSION_TOKEN_EXPIRES_AT_MS;
    private static final String HADOOP_GCS_VENDED_ERROR =
            "HadoopFileIO does not support GCS vended OAuth2 credentials; "
                    + "use NativeGcsResolvingFileIO or GCSFileIO instead";
    private static final Set<String> CONFLICTING_STATIC_RAW_KEYS = Set.of(
            GcpCredential.IMPERSONATION_SERVICE_ACCOUNT.toLowerCase(Locale.ROOT),
            "gs.access_key", "gs.secret_key", "gs.session_token",
            "s3.access_key", "s3.secret_key", "s3.session_token",
            "s3.credentials_provider_type", "s3.role_arn", "s3.external_id",
            "aws_access_key", "aws_secret_key", "aws_token",
            "aws_credentials_provider_type", "aws_role_arn", "aws_external_id",
            "access_key", "secret_key", "session_token",
            "fs.s3.support", "fs.gs.storage.root.url", "fs.gs.storage.service.path",
            "fs.gs.token.server.url");
    private static final List<String> CONFLICTING_STATIC_BE_KEYS = List.of(
            GcpCredential.IMPERSONATION_SERVICE_ACCOUNT,
            "AWS_ACCESS_KEY", "AWS_SECRET_KEY", "AWS_TOKEN",
            "AWS_CREDENTIALS_PROVIDER_TYPE", "AWS_ROLE_ARN", "AWS_EXTERNAL_ID");

    private final Duration maxAge;
    private final LongSupplier clock;

    // On 304 the SDK rebuilds FileIO from the same session's load response. A new FileIO must not
    // restart the age of that response. Weak identity keys isolate different loads of the same table.
    private final Cache<TableMetadata, RefreshingCredential<Map<String, String>>> credentials =
            Caffeine.newBuilder().weakKeys().build();

    IcebergVendedCredentials(Duration maxAge, LongSupplier clock) {
        this.maxAge = maxAge;
        this.clock = clock;
    }

    /**
     * Rejects explicit {@link HadoopFileIO} before {@code CatalogUtil.loadFileIO} can silently drop
     * GCS {@code storage-credentials} (since {@link HadoopFileIO} does not implement
     * {@link SupportsStorageCredentials}).
     */
    public void validateLoadTableResponse(Map<String, String> catalogProperties, LoadTableResponse response) {
        if (response == null) {
            return;
        }
        Map<String, String> tableConfig = response.config();
        String ioImpl = tableConfig != null && tableConfig.containsKey(CatalogProperties.FILE_IO_IMPL)
                ? tableConfig.get(CatalogProperties.FILE_IO_IMPL)
                : catalogProperties == null ? null : catalogProperties.get(CatalogProperties.FILE_IO_IMPL);
        if (!HadoopFileIO.class.getName().equals(ioImpl)) {
            return;
        }
        boolean hasGcsVended = hasGcsVendedConfig(tableConfig)
                || (response.credentials() != null
                        && response.credentials().stream().anyMatch(c -> hasGcsVendedConfig(c.config())));
        if (hasGcsVended) {
            throw new IllegalArgumentException(HADOOP_GCS_VENDED_ERROR);
        }
    }

    public FileIO wrap(FileIO io, Map<String, String> catalogProperties, TableMetadata metadata,
            String path, boolean advertised, Supplier<List<Credential>> load) {
        if (io instanceof HadoopFileIO && hasGcsVendedConfig(io.properties())) {
            throw new IllegalArgumentException(HADOOP_GCS_VENDED_ERROR);
        }
        if (io.getClass() != NativeGcsResolvingFileIO.class && io.getClass() != ResolvingFileIO.class
                && io.getClass() != S3FileIO.class && io.getClass() != GCSFileIO.class) {
            return io;
        }
        if (isGcsLocation(metadata.location())) {
            return io.getClass() == S3FileIO.class
                    ? io : wrapSingleScope(Protocol.GCS, io, catalogProperties, metadata, path, advertised, load);
        }
        if (io.getClass() == GCSFileIO.class || !isS3Location(metadata.location())) {
            return io;
        }
        return wrapSingleScope(Protocol.S3, io, catalogProperties, metadata, path, advertised, load);
    }

    private FileIO wrapSingleScope(Protocol protocol, FileIO io, Map<String, String> catalogProperties,
            TableMetadata metadata, String path, boolean advertised, Supplier<List<Credential>> load) {
        List<StorageCredential> scopes = ((SupportsStorageCredentials) io).credentials();
        // BE accepts one credential per scan. Never collapse multiple independent scopes into one provider.
        if (scopes.size() > 1) {
            return io;
        }
        // A config-only session has no declared scope. Keep routing limited to the table even
        // when the service later supplies a credential covering its parent directory.
        boolean declaredScope = !scopes.isEmpty();
        String prefix = declaredScope ? scopes.get(0).prefix() : metadata.location();
        if (!covers(prefix, metadata.location())) {
            return io;
        }
        Map<String, String> initial = declaredScope ? scopes.get(0).config() : io.properties();
        if (!protocol.isComplete(initial)) {
            return io;
        }
        // The SDK merges catalog options into every table. A catalog session inherited by a table
        // with unrelated overrides must not be replaced by a table-scoped credential.
        if (!declaredScope && initial.get(protocol.tokenKey)
                .equals(catalogProperties.get(protocol.tokenKey))) {
            return io;
        }
        Map<String, String> options = new HashMap<>(io.properties());
        options.putAll(initial);
        if (!protocol.supportsRefresh(options, path, advertised)) {
            return io;
        }
        RefreshingCredential<Map<String, String>> cache = credentials.get(metadata,
                ignored -> new RefreshingCredential<>(protocol.extractSession(initial), protocol::expiry,
                        REFRESH_AHEAD, maxAge, clock));
        Supplier<Map<String, String>> loader = () -> refreshed(protocol, load.get(), prefix, declaredScope);
        return protocol.wrap((DelegateFileIO) io, prefix, options, () -> cache.get(loader));
    }

    private enum Protocol {
        S3(S3FileIOProperties.SESSION_TOKEN,
                "Expected one complete S3 session credential for the original prefix") {
            @Override
            boolean isComplete(Map<String, String> config) {
                return complete(config);
            }

            @Override
            boolean supportsRefresh(Map<String, String> options, String path, boolean advertised) {
                return IcebergVendedCredentials.supportsRefresh(options, path, advertised);
            }

            @Override
            Map<String, String> extractSession(Map<String, String> config) {
                return session(config);
            }

            @Override
            OptionalLong expiry(Map<String, String> config) {
                return parseExpiry(config, EXPIRY);
            }

            @Override
            FileIO wrap(DelegateFileIO io, String prefix, Map<String, String> options,
                    Supplier<Map<String, String>> credentials) {
                return VendedFileIO.forS3(io, prefix, options, credentials);
            }
        },
        GCS(GCPProperties.GCS_OAUTH2_TOKEN,
                "Expected one complete GCS OAuth2 credential for the original prefix") {
            @Override
            boolean isComplete(Map<String, String> config) {
                return completeGcs(config);
            }

            @Override
            boolean supportsRefresh(Map<String, String> options, String path, boolean advertised) {
                return IcebergVendedCredentials.supportsGcsRefresh(options, path, advertised);
            }

            @Override
            Map<String, String> extractSession(Map<String, String> config) {
                return gcsSession(config);
            }

            @Override
            OptionalLong expiry(Map<String, String> config) {
                return parseExpiry(config, GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT);
            }

            @Override
            FileIO wrap(DelegateFileIO io, String prefix, Map<String, String> options,
                    Supplier<Map<String, String>> credentials) {
                return VendedFileIO.forGcs(io, prefix, options, credentials);
            }
        };

        private final String tokenKey;
        private final String invalidRefreshMessage;

        Protocol(String tokenKey, String invalidRefreshMessage) {
            this.tokenKey = tokenKey;
            this.invalidRefreshMessage = invalidRefreshMessage;
        }

        abstract boolean isComplete(Map<String, String> config);

        abstract boolean supportsRefresh(Map<String, String> options, String path, boolean advertised);

        abstract Map<String, String> extractSession(Map<String, String> config);

        abstract OptionalLong expiry(Map<String, String> config);

        abstract FileIO wrap(DelegateFileIO io, String prefix, Map<String, String> options,
                Supplier<Map<String, String>> credentials);
    }

    private static boolean supportsRefresh(Map<String, String> options, String path, boolean advertised) {
        if (!Boolean.parseBoolean(options.getOrDefault(AwsClientProperties.REFRESH_CREDENTIALS_ENABLED, "true"))
                || options.containsKey(S3FileIOProperties.CLIENT_FACTORY)
                || options.containsKey(AwsProperties.CLIENT_FACTORY)
                || options.containsKey(AwsClientProperties.CLIENT_CREDENTIALS_PROVIDER)
                || options.containsKey(RESTCatalogProperties.REMOTE_SIGNING_CONFIG)
                || Boolean.parseBoolean(options.get(S3FileIOProperties.REMOTE_SIGNING_ENABLED))
                || Boolean.parseBoolean(options.get(S3FileIOProperties.S3_ACCESS_GRANTS_ENABLED))
                || Boolean.parseBoolean(options.get(S3FileIOProperties.S3_ANALYTICS_ACCELERATOR_ENABLED))) {
            return false;
        }
        return matchesRefreshEndpoint(options, options.get(AwsClientProperties.REFRESH_CREDENTIALS_ENDPOINT),
                path, advertised);
    }

    private static boolean supportsGcsRefresh(Map<String, String> options, String path, boolean advertised) {
        if (!Boolean.parseBoolean(options.getOrDefault(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED, "true"))
                || Boolean.parseBoolean(options.get(GCPProperties.GCS_NO_AUTH))
                || options.containsKey(GCPProperties.GCS_IMPERSONATE_SERVICE_ACCOUNT)) {
            return false;
        }
        return matchesRefreshEndpoint(options, options.get(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT),
                path, advertised);
    }

    private static boolean matchesRefreshEndpoint(Map<String, String> options, String endpoint,
            String path, boolean advertised) {
        if (endpoint == null) {
            return advertised;
        }
        String base = options.get(CatalogProperties.URI);
        return endpoint.equals(path) || endpoint.equals("/" + path)
                || (base != null && endpoint.equals((base.endsWith("/") ? base : base + "/") + path));
    }

    private static boolean isS3Location(String location) {
        return location.startsWith("s3://") || location.startsWith("s3a://") || location.startsWith("s3n://");
    }

    private static boolean isGcsLocation(String location) {
        return location.startsWith("gs://");
    }

    private static boolean hasGcsVendedConfig(Map<String, String> properties) {
        return properties != null
                && (properties.containsKey(GCPProperties.GCS_OAUTH2_TOKEN)
                        || properties.containsKey(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT));
    }

    static boolean covers(String prefix, String location) {
        if (prefix == null || location == null) {
            return false;
        }
        int length = prefix.endsWith("/") ? prefix.length() - 1 : prefix.length();
        return length > 0 && location.regionMatches(0, prefix, 0, length)
                && (location.length() == length || location.charAt(length) == '/');
    }

    static boolean complete(Map<String, String> config) {
        return SESSION_KEYS.stream().allMatch(key -> !config.getOrDefault(key, "").isBlank());
    }

    static boolean completeGcs(Map<String, String> config) {
        return config != null && GcsOAuthTokenValidator.isValidToken(config.get(GCPProperties.GCS_OAUTH2_TOKEN));
    }

    private static Map<String, String> refreshed(Protocol protocol, List<Credential> response,
            String prefix, boolean declaredScope) {
        if (response.size() != 1 || !covers(response.get(0).prefix(), prefix)
                || (declaredScope && !covers(prefix, response.get(0).prefix()))
                || !protocol.isComplete(response.get(0).config())) {
            throw new IllegalStateException(protocol.invalidRefreshMessage);
        }
        return protocol.extractSession(response.get(0).config());
    }

    private static Map<String, String> session(Map<String, String> config) {
        // Only rotate the session tuple. A refresh must never redirect storage requests or replace the signer.
        Map<String, String> result = new HashMap<>();
        SESSION_KEYS.forEach(key -> result.put(key, config.get(key)));
        if (config.containsKey(EXPIRY)) {
            result.put(EXPIRY, config.get(EXPIRY));
        }
        return Map.copyOf(result);
    }

    private static Map<String, String> gcsSession(Map<String, String> config) {
        Map<String, String> result = new HashMap<>();
        result.put(GCPProperties.GCS_OAUTH2_TOKEN, config.get(GCPProperties.GCS_OAUTH2_TOKEN));
        if (config.containsKey(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT)) {
            result.put(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT,
                    config.get(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT));
        }
        return Map.copyOf(result);
    }

    private static OptionalLong parseExpiry(Map<String, String> config, String key) {
        if (!config.containsKey(key)) {
            return OptionalLong.empty();
        }
        try {
            return OptionalLong.of(Long.parseLong(config.get(key)));
        } catch (NumberFormatException e) {
            return OptionalLong.of(0);
        }
    }

    static StorageCredential matchCredential(List<StorageCredential> credentials, String targetLocation) {
        if (targetLocation == null || targetLocation.isEmpty()) {
            return null;
        }
        StorageCredential matched = null;
        for (StorageCredential credential : credentials) {
            String prefix = credential.prefix();
            if (covers(prefix, targetLocation)
                    && (matched == null || prefix.length() >= matched.prefix().length())) {
                matched = credential;
            }
        }
        return matched;
    }

    /** Maps Iceberg's {@code gcs.oauth2.*} token properties onto Doris's {@code gs.*} ACCESS_TOKEN dialect. */
    static Map<String, String> normalizeGcsVendedProperties(Map<String, String> properties) {
        boolean hasIcebergToken = properties.containsKey(GCPProperties.GCS_OAUTH2_TOKEN);
        boolean hasIcebergExpiry = properties.containsKey(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT);
        boolean hasCanonicalToken = properties.containsKey(GcpCredential.OAUTH2_TOKEN);
        boolean hasCanonicalExpiry = properties.containsKey(GcpCredential.OAUTH2_TOKEN_EXPIRES_AT);
        if (!hasIcebergToken && !hasIcebergExpiry && !hasCanonicalToken && !hasCanonicalExpiry) {
            return properties;
        }
        Map<String, String> result = new HashMap<>(properties);
        if (hasIcebergToken) {
            result.put(GcpCredential.OAUTH2_TOKEN, properties.get(GCPProperties.GCS_OAUTH2_TOKEN));
            result.remove(GCPProperties.GCS_OAUTH2_TOKEN);
            result.remove(GcpCredential.OAUTH2_TOKEN_EXPIRES_AT);
        }
        if (hasIcebergExpiry) {
            result.put(GcpCredential.OAUTH2_TOKEN_EXPIRES_AT,
                    properties.get(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT));
            result.remove(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT);
        }
        String serviceHost = properties.get(GCPProperties.GCS_SERVICE_HOST);
        String existingEndpoint = result.get("gs.endpoint");
        if (serviceHost != null && !serviceHost.isBlank()
                && (existingEndpoint == null || existingEndpoint.isBlank())
                && isValidGoogleStorageEndpoint(serviceHost)) {
            result.put("gs.endpoint", serviceHost);
        }
        result.put(GcpCredential.CREDENTIAL_PROVIDER_TYPE, GcpCredentialProviderType.ACCESS_TOKEN.name());
        result.keySet().removeIf(key -> {
            if (key == null) {
                return false;
            }
            String lower = key.toLowerCase(Locale.ROOT);
            return CONFLICTING_STATIC_RAW_KEYS.contains(lower) || lower.startsWith("fs.gs.auth.");
        });
        return result;
    }

    private static boolean isValidGoogleStorageEndpoint(String endpoint) {
        try {
            GcsEndpoint.validateEndpoint(endpoint);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /**
     * Overlays BE-canonical vended credentials onto static BE storage properties, clearing static
     * GCS/S3 identity keys that would otherwise conflict with a vended GCS ACCESS_TOKEN.
     */
    static void applyVendedBackendOverlay(Map<String, String> target, String keyPrefix,
            Map<String, String> vendedBeProps) {
        if (vendedBeProps == null || vendedBeProps.isEmpty()) {
            return;
        }
        boolean isGcsAccessToken = GcpCredentialProviderType.ACCESS_TOKEN.name().equalsIgnoreCase(
                vendedBeProps.get(GcpCredential.CREDENTIAL_PROVIDER_TYPE))
                || vendedBeProps.containsKey(GcpCredential.OAUTH2_TOKEN);
        if (isGcsAccessToken) {
            for (String key : CONFLICTING_STATIC_BE_KEYS) {
                target.remove(keyPrefix + key);
            }
        }
        vendedBeProps.forEach((k, v) -> target.put(keyPrefix + k, v));
    }
}
