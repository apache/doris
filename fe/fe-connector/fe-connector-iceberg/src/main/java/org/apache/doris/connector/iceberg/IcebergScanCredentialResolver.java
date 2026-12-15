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
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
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
        Map<String, String> props = new HashMap<>();
        // Iceberg 1.12 constructs the scan FileIO from catalog properties. LoadTable
        // properties can provide a more specific endpoint for this table.
        Map<String, String> scanProperties = unwrappedScanIO.properties();
        copyRoutingProperties(scanProperties, props);
        if (unwrappedTableIO != null) {
            copyRoutingProperties(unwrappedTableIO.properties(), props);
        }
        String planId = scanProperties.get(REST_SCAN_PLAN_ID_KEY);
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

    private static void copyRoutingProperties(Map<String, String> source, Map<String, String> target) {
        // Do not inherit keys or session tokens from the catalog or table identity.
        // Canonicalize aliases at each layer so a later client.region overrides an earlier s3.region.
        String region = source.getOrDefault("s3.region", source.get("client.region"));
        if (region != null) {
            target.put("s3.region", region);
        }
        for (String key : List.of("s3.endpoint", "s3.path-style-access")) {
            if (source.containsKey(key)) {
                target.put(key, source.get(key));
            }
        }
    }

    static Map<String, String> resolveForPaths(ExtractedCredentials extracted, Collection<String> rawFilePaths,
            Function<Map<String, String>, UnaryOperator<String>> normalizerFactory, String tableName) {
        if (extracted == null || !extracted.isScanScoped()) {
            return Collections.emptyMap();
        }
        return resolveForPaths(extracted.credentials(), extracted.sanitizedIoProps(),
                rawFilePaths, normalizerFactory, tableName);
    }

    private record Candidate(String prefix, String normalizedPrefix, Map<String, String> config,
            UnaryOperator<String> normalizer) {
        int matchLength(String path) {
            if (prefixMatches(normalize(normalizer, path), normalizedPrefix)) {
                return normalizedPrefix.length();
            }
            return prefixMatches(path, prefix) ? prefix.length() : -1;
        }
    }

    /** Resolve prefixes with the same endpoint and identity used to build the final scan ranges. */
    static Map<String, String> resolveForPaths(List<StorageCredential> credentials,
            Map<String, String> ioProps, Collection<String> rawFilePaths,
            Function<Map<String, String>, UnaryOperator<String>> normalizerFactory, String tableName) {
        if (credentials.isEmpty() || rawFilePaths.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<Map<String, String>, UnaryOperator<String>> normalizers = new HashMap<>();
        List<Candidate> candidates = new ArrayList<>();
        for (StorageCredential credential : credentials) {
            String prefix = credential.prefix();
            if (prefix == null || prefix.isEmpty() || !couldMatch(prefix, rawFilePaths)) {
                continue;
            }
            Map<String, String> config = new HashMap<>();
            copyRoutingProperties(ioProps, config);
            config.putAll(sanitizeConfig(credential.config()));
            copyRoutingProperties(credential.config(), config);
            config.remove("client.region");
            UnaryOperator<String> normalizer = normalizers.computeIfAbsent(config, normalizerFactory);
            candidates.add(new Candidate(prefix, normalize(normalizer, prefix), config, normalizer));
        }

        Map<String, String> matchedConfig = null;
        for (String path : rawFilePaths) {
            Map<String, String> best = matchLongestPrefix(candidates, path);
            if (best == null) {
                throw new DorisConnectorException("No scan-scoped storage credential prefix matches file path '"
                        + path + "' for table " + tableName);
            }
            if (matchedConfig != null && !matchedConfig.equals(best)) {
                throw multipleDistinctCredentials(tableName);
            }
            matchedConfig = best;
        }
        return Collections.unmodifiableMap(matchedConfig);
    }

    private static Map<String, String> matchLongestPrefix(List<Candidate> candidates, String path) {
        Map<String, String> best = null;
        int bestLen = -1;
        boolean ambiguous = false;
        for (Candidate candidate : candidates) {
            int matchedLen = candidate.matchLength(path);
            if (matchedLen > bestLen) {
                bestLen = matchedLen;
                best = candidate.config();
                ambiguous = false;
            } else if (best != null && matchedLen == bestLen && !best.equals(candidate.config())) {
                ambiguous = true;
            }
        }
        if (ambiguous) {
            throw new DorisConnectorException("Conflicting Iceberg scan credentials for the same prefix");
        }
        return best;
    }

    // A plan can list unrelated prefixes without the endpoint needed to build a storage
    // adapter for them. Rule out disjoint S3 keys before using their credentials. Leave
    // relative locations and unfamiliar schemes to the table's normalizer.
    private static boolean couldMatch(String prefix, Collection<String> paths) {
        if (!isS3Path(prefix)) {
            return true;
        }
        String keyPrefix = prefix.substring(prefix.indexOf(':') + 3);
        for (String path : paths) {
            if (!isS3Path(path) || prefixMatches(path.substring(path.indexOf(':') + 3), keyPrefix)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isS3Path(String path) {
        return path.startsWith("s3://") || path.startsWith("s3a://") || path.startsWith("s3n://");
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
