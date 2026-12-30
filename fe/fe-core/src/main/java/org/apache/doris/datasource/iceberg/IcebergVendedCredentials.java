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

package org.apache.doris.datasource.iceberg;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.AwsProperties;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.io.DelegateFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.NativeGcsResolvingFileIO;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.iceberg.rest.credentials.Credential;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** S3 vending policy for one REST session catalog. */
public final class IcebergVendedCredentials {
    private static final Duration REFRESH_AHEAD = Duration.ofMinutes(5);
    private static final List<String> SESSION_KEYS = ImmutableList.of(S3FileIOProperties.ACCESS_KEY_ID,
            S3FileIOProperties.SECRET_ACCESS_KEY, S3FileIOProperties.SESSION_TOKEN);
    private static final String EXPIRY = S3FileIOProperties.SESSION_TOKEN_EXPIRES_AT_MS;

    private final Duration maxAge;
    private final LongSupplier clock;

    // On 304 the SDK rebuilds FileIO from the same session's load response. A new FileIO must not
    // restart the age of that response. Weak identity keys isolate different loads of the same table.
    private final Cache<TableMetadata, RefreshingCredential<Map<String, String>>> credentials =
            Caffeine.newBuilder().weakKeys().build();

    public IcebergVendedCredentials(Duration maxAge, LongSupplier clock) {
        this.maxAge = maxAge;
        this.clock = clock;
    }

    public FileIO wrap(FileIO io, Map<String, String> catalogProperties, TableMetadata metadata,
            String path, boolean advertised, Supplier<List<Credential>> load) {
        if (io.getClass() != NativeGcsResolvingFileIO.class && io.getClass() != ResolvingFileIO.class
                && io.getClass() != S3FileIO.class) {
            return io;
        }
        List<StorageCredential> scopes = ((SupportsStorageCredentials) io).credentials();
        // BE accepts one credential per scan. Never collapse multiple independent scopes into one provider.
        if (scopes.size() > 1 || !isS3Location(metadata.location())) {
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
        if (!complete(initial)) {
            return io;
        }
        // The SDK merges catalog options into every table. A catalog session inherited by a table
        // with unrelated overrides must not be replaced by a table-scoped credential.
        if (!declaredScope && initial.get(S3FileIOProperties.SESSION_TOKEN)
                .equals(catalogProperties.get(S3FileIOProperties.SESSION_TOKEN))) {
            return io;
        }
        Map<String, String> options = new HashMap<>(io.properties());
        options.putAll(initial);
        if (!supportsRefresh(options, path, advertised)) {
            return io;
        }
        RefreshingCredential<Map<String, String>> cache = credentials.get(metadata,
                ignored -> new RefreshingCredential<>(session(initial), IcebergVendedCredentials::expiry,
                        REFRESH_AHEAD, maxAge, clock));
        return new VendedS3FileIO((DelegateFileIO) io, prefix, options,
                () -> cache.get(() -> refreshed(load.get(), prefix, declaredScope)));
    }

    private static boolean supportsRefresh(Map<String, String> options, String path, boolean advertised) {
        if (!Boolean.parseBoolean(options.getOrDefault(AwsClientProperties.REFRESH_CREDENTIALS_ENABLED, "true"))
                || options.containsKey(S3FileIOProperties.CLIENT_FACTORY)
                || options.containsKey(AwsProperties.CLIENT_FACTORY)
                || options.containsKey(AwsClientProperties.CLIENT_CREDENTIALS_PROVIDER)
                || options.containsKey("rest.remote-signing.config")
                || Boolean.parseBoolean(options.get(S3FileIOProperties.REMOTE_SIGNING_ENABLED))
                || Boolean.parseBoolean(options.get(S3FileIOProperties.S3_ACCESS_GRANTS_ENABLED))
                || Boolean.parseBoolean(options.get(S3FileIOProperties.S3_ANALYTICS_ACCELERATOR_ENABLED))) {
            return false;
        }
        String endpoint = options.get(AwsClientProperties.REFRESH_CREDENTIALS_ENDPOINT);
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

    static boolean covers(String prefix, String location) {
        int length = prefix.endsWith("/") ? prefix.length() - 1 : prefix.length();
        return length > 0 && location.regionMatches(0, prefix, 0, length)
                && (location.length() == length || location.charAt(length) == '/');
    }

    static boolean complete(Map<String, String> config) {
        return SESSION_KEYS.stream().allMatch(key -> StringUtils.isNotBlank(config.get(key)));
    }

    private static Map<String, String> refreshed(List<Credential> response, String prefix, boolean declaredScope) {
        if (response.size() != 1 || !covers(response.get(0).prefix(), prefix)
                || (declaredScope && !covers(prefix, response.get(0).prefix()))
                || !complete(response.get(0).config())) {
            throw new IllegalStateException("Expected one complete S3 session credential for the original prefix");
        }
        return session(response.get(0).config());
    }

    private static Map<String, String> session(Map<String, String> config) {
        // Only rotate the session tuple. A refresh must never redirect storage requests or replace the signer.
        Map<String, String> result = new HashMap<>();
        SESSION_KEYS.forEach(key -> result.put(key, config.get(key)));
        if (config.containsKey(EXPIRY)) {
            result.put(EXPIRY, config.get(EXPIRY));
        }
        return ImmutableMap.copyOf(result);
    }

    private static OptionalLong expiry(Map<String, String> config) {
        if (!config.containsKey(EXPIRY)) {
            return OptionalLong.empty();
        }
        try {
            return OptionalLong.of(Long.parseLong(config.get(EXPIRY)));
        } catch (NumberFormatException e) {
            return OptionalLong.of(0);
        }
    }
}
