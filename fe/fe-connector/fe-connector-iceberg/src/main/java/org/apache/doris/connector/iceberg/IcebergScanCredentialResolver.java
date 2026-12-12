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

import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsStorageCredentials;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.UnaryOperator;

/**
 * Extracts and prefix-matches scan-scoped storage credentials returned by REST server-side scan
 * planning ({@code scan.fileIO().get()} after {@code planFiles()}).
 *
 * <p>Unlike table-level vended credentials, a scan plan may attach multiple
 * {@link StorageCredential} entries scoped to distinct path prefixes. Every planned data and delete
 * file path is matched by longest prefix using the same URI normalizer used for BE paths. If
 * matched credentials disagree on their config, or any file path is uncovered, planning fails
 * explicitly rather than silently mixing credentials.</p>
 */
final class IcebergScanCredentialResolver {

    /** SDK-internal scan property attached by RESTTableScan; must never be sent to BE or logged. */
    static final String REST_SCAN_PLAN_ID_KEY = "rest-scan-plan-id";

    private IcebergScanCredentialResolver() {}

    static final class ExtractedCredentials {
        private static final ExtractedCredentials FALLBACK =
                new ExtractedCredentials(false, Collections.emptyList(), Collections.emptyMap(), null);

        private final boolean scanScoped;
        private final List<StorageCredential> credentials;
        private final Map<String, String> sanitizedIoProps;
        private final String planFingerprint;

        private ExtractedCredentials(boolean scanScoped, List<StorageCredential> credentials,
                Map<String, String> sanitizedIoProps, String planFingerprint) {
            this.scanScoped = scanScoped;
            this.credentials = credentials;
            this.sanitizedIoProps = sanitizedIoProps;
            this.planFingerprint = planFingerprint;
        }

        String planFingerprint() {
            return planFingerprint;
        }

        static ExtractedCredentials fallbackToTable() {
            return FALLBACK;
        }

        static ExtractedCredentials scanScoped(List<StorageCredential> credentials,
                Map<String, String> sanitizedIoProps, String planFingerprint) {
            return new ExtractedCredentials(true, credentials, sanitizedIoProps, planFingerprint);
        }

        boolean isScanScoped() {
            return scanScoped;
        }

        List<StorageCredential> credentials() {
            return credentials;
        }

        Map<String, String> sanitizedIoProps() {
            return sanitizedIoProps;
        }
    }

    /**
     * Reads {@code executedScan.fileIO().get()} after {@code planFiles()} has populated the scan's
     * FileIO. Falls back to table credentials when the SDK reused {@code table.io()}.
     */
    static ExtractedCredentials extractAfterPlanning(Table table, TableScan executedScan) {
        if (executedScan == null || executedScan.fileIO() == null) {
            return ExtractedCredentials.fallbackToTable();
        }
        FileIO rawScanIO = executedScan.fileIO().get();
        if (rawScanIO == null) {
            return ExtractedCredentials.fallbackToTable();
        }
        FileIO unwrappedScanIO = unwrapFileIO(rawScanIO);
        FileIO unwrappedTableIO = table == null ? null : unwrapFileIO(table.io());
        if (unwrappedScanIO == unwrappedTableIO) {
            return ExtractedCredentials.fallbackToTable();
        }
        Map<String, String> props = new HashMap<>(unwrappedScanIO.properties());
        String planId = props.remove(REST_SCAN_PLAN_ID_KEY);
        List<StorageCredential> credentials = unwrappedScanIO instanceof SupportsStorageCredentials
                ? ((SupportsStorageCredentials) unwrappedScanIO).credentials()
                : Collections.emptyList();
        if (credentials == null || credentials.isEmpty()) {
            throw new DorisConnectorException("Cannot read Iceberg scan-scoped credentials from the scan FileIO");
        }
        return ExtractedCredentials.scanScoped(
                credentials, Collections.unmodifiableMap(props), fingerprint(planId));
    }

    // A plan ID can also authorize task retrieval. Only expose a short correlation hash.
    private static String fingerprint(String planId) {
        if (planId == null || planId.isEmpty()) {
            return null;
        }
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(planId.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest, 0, 8);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    /**
     * Resolves a single raw credential map covering all planned data and delete file paths.
     * Returns an empty map when no scan-scoped credentials apply (table-level fallback).
     */
    static Map<String, String> resolveForPaths(ExtractedCredentials extracted,
            Collection<String> rawFilePaths, UnaryOperator<String> uriNormalizer, String tableName) {
        if (extracted == null || !extracted.isScanScoped()) {
            return Collections.emptyMap();
        }
        return resolveForPaths(extracted.credentials(), extracted.sanitizedIoProps(),
                rawFilePaths, uriNormalizer, tableName);
    }

    static Map<String, String> resolveForPaths(List<StorageCredential> credentials,
            Map<String, String> sanitizedIoProps, Collection<String> rawFilePaths,
            UnaryOperator<String> uriNormalizer, String tableName) {
        if (credentials == null || credentials.isEmpty()) {
            return Collections.emptyMap();
        }
        UnaryOperator<String> normalizer = uriNormalizer != null ? uriNormalizer : UnaryOperator.identity();

        Map<String, String> matchedConfig = null;
        if (rawFilePaths == null || rawFilePaths.isEmpty()) {
            // Empty task set (e.g. residual pruned every split): require consistent configs if any exist.
            for (StorageCredential credential : credentials) {
                Map<String, String> sanitized = sanitizeConfig(credential.config());
                if (matchedConfig == null) {
                    matchedConfig = sanitized;
                } else if (!matchedConfig.equals(sanitized)) {
                    throw multipleDistinctCredentials(tableName);
                }
            }
        } else {
            for (String rawPath : rawFilePaths) {
                StorageCredential best = matchLongestPrefix(credentials, rawPath, normalizer);
                if (best == null) {
                    throw new DorisConnectorException(
                            "No scan-scoped storage credential prefix matches file path '" + rawPath
                                    + "' for table " + tableName);
                }
                Map<String, String> sanitized = sanitizeConfig(best.config());
                if (matchedConfig == null) {
                    matchedConfig = sanitized;
                } else if (!matchedConfig.equals(sanitized)) {
                    throw multipleDistinctCredentials(tableName);
                }
            }
        }

        Map<String, String> merged = new HashMap<>();
        if (sanitizedIoProps != null) {
            // Scan FileIO inherits catalog properties, including the previous identity and secrets.
            for (String key : List.of("s3.endpoint", "s3.region", "client.region", "s3.path-style-access")) {
                if (sanitizedIoProps.containsKey(key)) {
                    merged.put(key, sanitizedIoProps.get(key));
                }
            }
        }
        if (matchedConfig != null) {
            merged.putAll(matchedConfig);
        }
        merged.remove(REST_SCAN_PLAN_ID_KEY);
        return Collections.unmodifiableMap(merged);
    }

    static StorageCredential matchLongestPrefix(List<StorageCredential> credentials, String rawPath,
            UnaryOperator<String> uriNormalizer) {
        Objects.requireNonNull(rawPath, "rawPath");
        String normalizedPath = normalize(uriNormalizer, rawPath);
        StorageCredential best = null;
        int bestLen = -1;
        boolean ambiguous = false;
        for (StorageCredential credential : credentials) {
            if (credential == null || credential.prefix() == null || credential.prefix().isEmpty()) {
                continue;
            }
            String rawPrefix = credential.prefix();
            String normalizedPrefix = normalize(uriNormalizer, rawPrefix);
            int matchedLen = -1;
            if (prefixMatches(normalizedPath, normalizedPrefix)) {
                matchedLen = normalizedPrefix.length();
            } else if (prefixMatches(rawPath, rawPrefix)) {
                matchedLen = rawPrefix.length();
            }
            if (matchedLen > bestLen) {
                bestLen = matchedLen;
                best = credential;
                ambiguous = false;
            } else if (best != null && matchedLen == bestLen
                    && !sanitizeConfig(best.config()).equals(sanitizeConfig(credential.config()))) {
                ambiguous = true;
            }
        }
        if (ambiguous) {
            throw new DorisConnectorException("Conflicting Iceberg scan credentials for the same prefix");
        }
        return best;
    }

    private static boolean prefixMatches(String path, String prefix) {
        if (path == null || prefix == null || prefix.isEmpty()) {
            return false;
        }
        if (path.equals(prefix)) {
            return true;
        }
        if (prefix.endsWith("/")) {
            return path.startsWith(prefix);
        }
        return path.startsWith(prefix) && path.length() > prefix.length()
                && path.charAt(prefix.length()) == '/';
    }

    private static String normalize(UnaryOperator<String> normalizer, String uri) {
        String result = normalizer.apply(uri);
        return result != null ? result : uri;
    }

    private static Map<String, String> sanitizeConfig(Map<String, String> config) {
        if (config == null || config.isEmpty()) {
            return Collections.emptyMap();
        }
        if (!config.containsKey(REST_SCAN_PLAN_ID_KEY)) {
            return config;
        }
        Map<String, String> copy = new HashMap<>(config);
        copy.remove(REST_SCAN_PLAN_ID_KEY);
        return copy;
    }

    static FileIO unwrapFileIO(FileIO fileIO) {
        FileIO current = fileIO;
        while (current instanceof IcebergAuthenticatedFileIO || current instanceof IcebergRestEncryptionFileIO) {
            current = current instanceof IcebergAuthenticatedFileIO
                    ? ((IcebergAuthenticatedFileIO) current).delegate()
                    : ((IcebergRestEncryptionFileIO) current).delegate();
        }
        return current;
    }

    private static DorisConnectorException multipleDistinctCredentials(String tableName) {
        return new DorisConnectorException(
                "Multiple distinct scan-scoped storage credentials matched table " + tableName
                        + "; per-file credential switching is not supported");
    }
}
